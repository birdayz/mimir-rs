//! Wrappers around Prometheus TSDB chunk encoders.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/prometheus_chunk.go.

use std::borrow::Cow;
use std::sync::Arc;

use bytes::Bytes;
use mimir_tsdb::chunkenc::{self, Encoding as TsdbEncoding, FloatHistogram, Histogram};

use super::chunk_data::{decode_tsdb_chunk, ChunkData};
use super::encoding::Encoding;
use super::iterator::{
    new_streaming_iterator, ChunkError, EncodedChunk, ErrorIterator, Iterator, SamplePair,
};

type TsdbChunk = chunkenc::EncodedChunk;
type AddedChunk = Result<Option<Box<dyn EncodedChunk>>, ChunkError>;

/// Builds an Arc-backed chunk from a raw Mimir encoding byte and received
/// bytes, aliasing the bytes without a copy (one allocation, zero copies).
pub fn new_arc_from_encoding_id_and_bytes(
    id: u8,
    buf: Bytes,
) -> Result<Arc<dyn EncodedChunk>, ChunkError> {
    let Some(encoding) = Encoding::from_u8(id) else {
        return Err(ChunkError::UnsupportedMessage(format!(
            "unknown chunk encoding: {id}"
        )));
    };
    macro_rules! build {
        ($ty:ident, $variant:ident) => {
            Arc::new($ty {
                chunk: Some(ChunkData::Shared {
                    encoding: TsdbEncoding::$variant,
                    bytes: buf,
                }),
            }) as Arc<dyn EncodedChunk>
        };
    }
    Ok(match encoding {
        Encoding::PrometheusXorChunk => build!(PrometheusXorChunk, Xor),
        Encoding::PrometheusHistogramChunk => build!(PrometheusHistogramChunk, Histogram),
        Encoding::PrometheusFloatHistogramChunk => {
            build!(PrometheusFloatHistogramChunk, FloatHistogram)
        }
        Encoding::PrometheusXor2Chunk => build!(PrometheusXor2Chunk, Xor2),
        Encoding::PrometheusHistogramSTChunk => build!(PrometheusHistogramSTChunk, HistogramSt),
        Encoding::PrometheusFloatHistogramSTChunk => {
            build!(PrometheusFloatHistogramSTChunk, FloatHistogramSt)
        }
    })
}

/// Builds a Box-backed chunk from a Mimir encoding and shared Bytes,
/// aliasing the bytes without a copy.
pub(super) fn new_box_from_encoding_and_bytes(
    encoding: Encoding,
    buf: Bytes,
) -> Box<dyn EncodedChunk> {
    macro_rules! build {
        ($ty:ident, $variant:ident) => {
            Box::new($ty {
                chunk: Some(ChunkData::Shared {
                    encoding: TsdbEncoding::$variant,
                    bytes: buf,
                }),
            }) as Box<dyn EncodedChunk>
        };
    }
    match encoding {
        Encoding::PrometheusXorChunk => build!(PrometheusXorChunk, Xor),
        Encoding::PrometheusHistogramChunk => build!(PrometheusHistogramChunk, Histogram),
        Encoding::PrometheusFloatHistogramChunk => {
            build!(PrometheusFloatHistogramChunk, FloatHistogram)
        }
        Encoding::PrometheusXor2Chunk => build!(PrometheusXor2Chunk, Xor2),
        Encoding::PrometheusHistogramSTChunk => build!(PrometheusHistogramSTChunk, HistogramSt),
        Encoding::PrometheusFloatHistogramSTChunk => {
            build!(PrometheusFloatHistogramSTChunk, FloatHistogramSt)
        }
    }
}

/// Builds a chunk for a raw Mimir encoding byte directly from its bytes,
/// without allocating a throwaway empty chunk first.
pub fn new_from_encoding_id_and_bytes(
    id: u8,
    buf: &[u8],
) -> Result<Box<dyn EncodedChunk>, ChunkError> {
    let Some(encoding) = Encoding::from_u8(id) else {
        return Err(ChunkError::UnsupportedMessage(format!(
            "unknown chunk encoding: {id}"
        )));
    };
    macro_rules! build {
        ($ty:ident, $variant:ident) => {
            Box::new($ty {
                chunk: Some(ChunkData::Owned(Arc::new(decode_tsdb_chunk(
                    TsdbEncoding::$variant,
                    buf,
                )?))),
            }) as Box<dyn EncodedChunk>
        };
    }
    Ok(match encoding {
        Encoding::PrometheusXorChunk => build!(PrometheusXorChunk, Xor),
        Encoding::PrometheusHistogramChunk => build!(PrometheusHistogramChunk, Histogram),
        Encoding::PrometheusFloatHistogramChunk => {
            build!(PrometheusFloatHistogramChunk, FloatHistogram)
        }
        Encoding::PrometheusXor2Chunk => build!(PrometheusXor2Chunk, Xor2),
        Encoding::PrometheusHistogramSTChunk => build!(PrometheusHistogramSTChunk, HistogramSt),
        Encoding::PrometheusFloatHistogramSTChunk => {
            build!(PrometheusFloatHistogramSTChunk, FloatHistogramSt)
        }
    })
}

macro_rules! impl_wrapper {
    ($name:ident, $encoding:expr, $tsdb_variant:ident, $new:expr) => {
        #[derive(Clone, Debug)]
        pub struct $name {
            chunk: Option<ChunkData>,
        }

        impl Default for $name {
            fn default() -> Self {
                Self { chunk: None }
            }
        }

        impl $name {
            pub fn new() -> Self {
                Self::default()
            }

            /// Returns the underlying TSDB chunk bytes, matching Go Marshal/Bytes.
            pub fn bytes(&self) -> &[u8] {
                match &self.chunk {
                    Some(c) => c.as_bytes(),
                    None => &[],
                }
            }

            pub fn is_set(&self) -> bool {
                self.chunk.is_some()
            }

            pub fn raw(&self) -> Cow<'_, TsdbChunk> {
                match &self.chunk {
                    Some(ChunkData::Owned(c)) => Cow::Borrowed(&**c),
                    Some(shared @ ChunkData::Shared { .. }) => Cow::Owned(shared.to_tsdb()),
                    None => {
                        static EMPTY: std::sync::OnceLock<TsdbChunk> = std::sync::OnceLock::new();
                        Cow::Borrowed(EMPTY.get_or_init(|| $new))
                    }
                }
            }

            pub fn into_raw(self) -> TsdbChunk {
                match self.chunk {
                    Some(ChunkData::Owned(c)) => {
                        Arc::try_unwrap(c).unwrap_or_else(|arc| (*arc).clone())
                    }
                    Some(shared @ ChunkData::Shared { .. }) => shared.to_tsdb(),
                    None => $new,
                }
            }
        }

        impl EncodedChunk for $name {
            fn add(&mut self, sample: SamplePair) -> AddedChunk {
                self.add_float_sample_impl(sample.timestamp, sample.value)
            }

            fn add_histogram(&mut self, timestamp: i64, histogram: &Histogram) -> AddedChunk {
                self.add_histogram_impl(timestamp, histogram)
            }

            fn add_float_histogram(
                &mut self,
                timestamp: i64,
                histogram: &FloatHistogram,
            ) -> AddedChunk {
                self.add_float_histogram_impl(timestamp, histogram)
            }

            fn new_iterator(&self, reuse: Option<Box<dyn Iterator>>) -> Box<dyn Iterator> {
                let Some(chunk) = &self.chunk else {
                    return Box::new(ErrorIterator::new("Prometheus chunk is not set"));
                };
                new_streaming_iterator(chunk.clone(), reuse)
            }

            fn marshal(&self) -> Result<Vec<u8>, ChunkError> {
                let Some(chunk) = &self.chunk else {
                    return Err(ChunkError::Unsupported("chunk data not set"));
                };
                Ok(chunk.as_bytes().to_vec())
            }

            fn unmarshal_from_buf(&mut self, buf: &[u8]) -> Result<(), ChunkError> {
                self.chunk = Some(ChunkData::Owned(Arc::new(decode_tsdb_chunk(
                    TsdbEncoding::$tsdb_variant,
                    buf,
                )?)));
                Ok(())
            }

            fn unmarshal_from_bytes(&mut self, buf: Bytes) -> Result<(), ChunkError> {
                self.chunk = Some(ChunkData::shared(TsdbEncoding::$tsdb_variant, buf)?);
                Ok(())
            }

            fn encoding(&self) -> Encoding {
                $encoding
            }

            fn len(&self) -> usize {
                self.chunk.as_ref().map_or(0, ChunkData::num_samples)
            }

            fn as_bytes(&self) -> &[u8] {
                self.bytes()
            }

            fn clone_box(&self) -> Box<dyn EncodedChunk> {
                Box::new(self.clone())
            }
        }
    };
}

impl_wrapper!(
    PrometheusXorChunk,
    Encoding::PrometheusXorChunk,
    Xor,
    TsdbChunk::Xor(chunkenc::XorChunk::from_bytes(Vec::new()))
);
impl_wrapper!(
    PrometheusXor2Chunk,
    Encoding::PrometheusXor2Chunk,
    Xor2,
    TsdbChunk::Xor2(chunkenc::Xor2Chunk::from_bytes(Vec::new()))
);
impl_wrapper!(
    PrometheusHistogramChunk,
    Encoding::PrometheusHistogramChunk,
    Histogram,
    TsdbChunk::Histogram(chunkenc::HistogramChunk::from_bytes(Vec::new()))
);
impl_wrapper!(
    PrometheusFloatHistogramChunk,
    Encoding::PrometheusFloatHistogramChunk,
    FloatHistogram,
    TsdbChunk::FloatHistogram(chunkenc::FloatHistogramChunk::from_bytes(Vec::new()))
);
impl_wrapper!(
    PrometheusHistogramSTChunk,
    Encoding::PrometheusHistogramSTChunk,
    HistogramSt,
    TsdbChunk::HistogramSt(chunkenc::HistogramStChunk::from_bytes(Vec::new()))
);
impl_wrapper!(
    PrometheusFloatHistogramSTChunk,
    Encoding::PrometheusFloatHistogramSTChunk,
    FloatHistogramSt,
    TsdbChunk::FloatHistogramSt(chunkenc::FloatHistogramStChunk::from_bytes(Vec::new()))
);

macro_rules! impl_float_add {
    ($name:ident, $fn:ident, $variant:ident, $new:expr) => {
        impl $name {
            fn $fn(&mut self, t: i64, v: f64) -> AddedChunk {
                let chunk = self
                    .chunk
                    .get_or_insert_with(|| ChunkData::Owned(Arc::new($new)));
                let TsdbChunk::$variant(c) = chunk.make_mut() else {
                    return Err(ChunkError::Unsupported("unexpected chunk type"));
                };
                let mut app = c.appender().map_err(ChunkError::from)?;
                app.append(0, t, v).map_err(ChunkError::from)?;
                Ok(None)
            }
        }
    };
}

impl_float_add!(
    PrometheusXorChunk,
    add_float_sample_impl,
    Xor,
    TsdbChunk::Xor(chunkenc::XorChunk::new())
);
impl_float_add!(
    PrometheusXor2Chunk,
    add_float_sample_impl,
    Xor2,
    TsdbChunk::Xor2(chunkenc::Xor2Chunk::new())
);

macro_rules! impl_reject_histograms {
    ($name:ident, $hist_fn:ident, $float_fn:ident, $float_msg:expr, $hist_msg:expr) => {
        impl $name {
            fn $float_fn(&mut self, _timestamp: i64, _histogram: &FloatHistogram) -> AddedChunk {
                Err(ChunkError::Unsupported($float_msg))
            }

            fn $hist_fn(&mut self, _timestamp: i64, _histogram: &Histogram) -> AddedChunk {
                Err(ChunkError::Unsupported($hist_msg))
            }
        }
    };
}

impl_reject_histograms!(
    PrometheusXorChunk,
    add_histogram_impl,
    add_float_histogram_impl,
    "cannot add histogram to sample chunk",
    "cannot add float histogram to sample chunk"
);
impl_reject_histograms!(
    PrometheusXor2Chunk,
    add_histogram_impl,
    add_float_histogram_impl,
    "cannot add histogram to sample chunk",
    "cannot add float histogram to sample chunk"
);

impl PrometheusHistogramChunk {
    fn add_float_sample_impl(&mut self, _timestamp: i64, _value: f64) -> AddedChunk {
        Err(ChunkError::Unsupported(
            "cannot add float sample to histogram chunk",
        ))
    }

    fn add_float_histogram_impl(
        &mut self,
        _timestamp: i64,
        _histogram: &FloatHistogram,
    ) -> AddedChunk {
        Err(ChunkError::Unsupported(
            "cannot add float histogram to histogram chunk",
        ))
    }

    fn add_histogram_impl(&mut self, timestamp: i64, histogram: &Histogram) -> AddedChunk {
        let chunk = self.chunk.get_or_insert_with(|| {
            ChunkData::Owned(Arc::new(TsdbChunk::Histogram(
                chunkenc::HistogramChunk::new(),
            )))
        });
        let TsdbChunk::Histogram(c) = chunk.make_mut() else {
            return Err(ChunkError::Unsupported("unexpected chunk type"));
        };
        let mut app = c.appender().map_err(ChunkError::from)?;
        let outcome = app
            .append_histogram(None, 0, timestamp, histogram, false)
            .map_err(ChunkError::from)?;
        Ok(match outcome {
            chunkenc::histogram::AppendHistogramOutcome::Appended { .. } => None,
            chunkenc::histogram::AppendHistogramOutcome::NewChunk(overflow) => {
                Some(Box::new(Self {
                    chunk: Some(ChunkData::Owned(Arc::new(TsdbChunk::Histogram(overflow)))),
                }))
            }
        })
    }
}

impl PrometheusFloatHistogramChunk {
    fn add_float_sample_impl(&mut self, _timestamp: i64, _value: f64) -> AddedChunk {
        Err(ChunkError::Unsupported(
            "cannot add float sample to histogram chunk",
        ))
    }

    fn add_histogram_impl(&mut self, _timestamp: i64, _histogram: &Histogram) -> AddedChunk {
        Err(ChunkError::Unsupported(
            "cannot add histogram sample to float histogram chunk",
        ))
    }

    fn add_float_histogram_impl(
        &mut self,
        timestamp: i64,
        histogram: &FloatHistogram,
    ) -> AddedChunk {
        let chunk = self.chunk.get_or_insert_with(|| {
            ChunkData::Owned(Arc::new(TsdbChunk::FloatHistogram(
                chunkenc::FloatHistogramChunk::new(),
            )))
        });
        let TsdbChunk::FloatHistogram(c) = chunk.make_mut() else {
            return Err(ChunkError::Unsupported("unexpected chunk type"));
        };
        let mut app = c.appender().map_err(ChunkError::from)?;
        let outcome = app
            .append_float_histogram(None, 0, timestamp, histogram, true)
            .map_err(ChunkError::from)?;
        match outcome {
            chunkenc::float_histogram::AppendFloatHistogramOutcome::Appended { .. }
            | chunkenc::float_histogram::AppendFloatHistogramOutcome::NewChunk(_) => Ok(None),
        }
    }
}

impl PrometheusHistogramSTChunk {
    fn add_float_sample_impl(&mut self, _timestamp: i64, _value: f64) -> AddedChunk {
        Err(ChunkError::Unsupported(
            "cannot add float sample to histogram ST chunk",
        ))
    }

    fn add_float_histogram_impl(
        &mut self,
        _timestamp: i64,
        _histogram: &FloatHistogram,
    ) -> AddedChunk {
        Err(ChunkError::Unsupported(
            "cannot add float histogram to histogram ST chunk",
        ))
    }

    fn add_histogram_impl(&mut self, timestamp: i64, histogram: &Histogram) -> AddedChunk {
        let chunk = self.chunk.get_or_insert_with(|| {
            ChunkData::Owned(Arc::new(TsdbChunk::HistogramSt(
                chunkenc::HistogramStChunk::new(),
            )))
        });
        let TsdbChunk::HistogramSt(c) = chunk.make_mut() else {
            return Err(ChunkError::Unsupported("unexpected chunk type"));
        };
        let mut app = c.appender().map_err(ChunkError::from)?;
        let outcome = app
            .append_histogram(None, 0, timestamp, histogram, false)
            .map_err(ChunkError::from)?;
        Ok(match outcome {
            chunkenc::histogram_st::AppendHistogramStOutcome::Appended { .. } => None,
            chunkenc::histogram_st::AppendHistogramStOutcome::NewChunk(overflow) => {
                Some(Box::new(Self {
                    chunk: Some(ChunkData::Owned(Arc::new(TsdbChunk::HistogramSt(overflow)))),
                }) as Box<dyn EncodedChunk>)
            }
        })
    }
}

impl PrometheusFloatHistogramSTChunk {
    fn add_float_sample_impl(&mut self, _timestamp: i64, _value: f64) -> AddedChunk {
        Err(ChunkError::Unsupported(
            "cannot add float sample to float histogram ST chunk",
        ))
    }

    fn add_histogram_impl(&mut self, _timestamp: i64, _histogram: &Histogram) -> AddedChunk {
        Err(ChunkError::Unsupported(
            "cannot add histogram sample to float histogram ST chunk",
        ))
    }

    fn add_float_histogram_impl(
        &mut self,
        timestamp: i64,
        histogram: &FloatHistogram,
    ) -> AddedChunk {
        let chunk = self.chunk.get_or_insert_with(|| {
            ChunkData::Owned(Arc::new(TsdbChunk::FloatHistogramSt(
                chunkenc::FloatHistogramStChunk::new(),
            )))
        });
        let TsdbChunk::FloatHistogramSt(c) = chunk.make_mut() else {
            return Err(ChunkError::Unsupported("unexpected chunk type"));
        };
        let mut app = c.appender().map_err(ChunkError::from)?;
        let outcome = app
            .append_float_histogram(None, 0, timestamp, histogram, true)
            .map_err(ChunkError::from)?;
        match outcome {
            chunkenc::float_histogram_st::AppendFloatHistogramStOutcome::Appended { .. }
            | chunkenc::float_histogram_st::AppendFloatHistogramStOutcome::NewChunk(_) => Ok(None),
        }
    }
}
