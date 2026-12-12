//! Wrappers around Prometheus TSDB chunk encoders.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/prometheus_chunk.go.

use std::sync::Arc;

use mimir_tsdb::chunkenc::{self, Encoding as TsdbEncoding, FloatHistogram, Histogram};

use super::encoding::Encoding;
use super::iterator::{
    new_decoded_iterator, ChunkError, EncodedChunk, ErrorIterator, Iterator, SamplePair,
};

type TsdbChunk = chunkenc::EncodedChunk;
type AddedChunk = Result<Option<Box<dyn EncodedChunk>>, ChunkError>;

macro_rules! impl_wrapper {
    ($name:ident, $encoding:expr, $tsdb_variant:ident, $new:expr) => {
        #[derive(Clone, Debug)]
        pub struct $name {
            chunk: Arc<TsdbChunk>,
            set: bool,
        }

        impl Default for $name {
            fn default() -> Self {
                Self {
                    chunk: Arc::new($new),
                    set: false,
                }
            }
        }

        impl $name {
            pub fn new() -> Self {
                Self::default()
            }

            /// Returns the underlying TSDB chunk bytes, matching Go Marshal/Bytes.
            pub fn bytes(&self) -> &[u8] {
                self.chunk.as_bytes()
            }

            pub fn is_set(&self) -> bool {
                self.set
            }

            pub fn raw(&self) -> &TsdbChunk {
                &self.chunk
            }

            pub fn into_raw(self) -> TsdbChunk {
                Arc::try_unwrap(self.chunk).unwrap_or_else(|arc| (*arc).clone())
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
                let _ = reuse;
                if !self.set {
                    return Box::new(ErrorIterator::new("Prometheus chunk is not set"));
                }
                new_decoded_iterator(&self.chunk)
            }

            fn marshal(&self) -> Result<Vec<u8>, ChunkError> {
                if !self.set {
                    return Err(ChunkError::Unsupported("chunk data not set"));
                }
                Ok(self.chunk.as_bytes().to_vec())
            }

            fn unmarshal_from_buf(&mut self, buf: &[u8]) -> Result<(), ChunkError> {
                let decoded = match TsdbEncoding::$tsdb_variant {
                    TsdbEncoding::Xor => {
                        TsdbChunk::Xor(chunkenc::XorChunk::from_bytes(buf.to_vec()))
                    }
                    TsdbEncoding::Xor2 => {
                        TsdbChunk::Xor2(chunkenc::Xor2Chunk::from_bytes(buf.to_vec()))
                    }
                    TsdbEncoding::Histogram => {
                        TsdbChunk::Histogram(chunkenc::HistogramChunk::from_bytes(buf.to_vec()))
                    }
                    TsdbEncoding::HistogramSt => {
                        TsdbChunk::HistogramSt(chunkenc::HistogramStChunk::from_bytes(buf.to_vec()))
                    }
                    TsdbEncoding::FloatHistogram => TsdbChunk::FloatHistogram(
                        chunkenc::FloatHistogramChunk::from_bytes(buf.to_vec()),
                    ),
                    TsdbEncoding::FloatHistogramSt => TsdbChunk::FloatHistogramSt(
                        chunkenc::FloatHistogramStChunk::from_bytes(buf.to_vec()),
                    ),
                    TsdbEncoding::None => {
                        return Err(ChunkError::Unsupported("unknown chunk encoding"));
                    }
                };
                self.chunk = Arc::new(decoded);
                self.set = true;
                Ok(())
            }

            fn encoding(&self) -> Encoding {
                $encoding
            }

            fn len(&self) -> usize {
                self.chunk.num_samples()
            }

            fn as_bytes(&self) -> &[u8] {
                if self.set {
                    self.chunk.as_bytes()
                } else {
                    &[]
                }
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
                if !self.set {
                    self.chunk = Arc::new($new);
                    self.set = true;
                }
                let TsdbChunk::$variant(c) = Arc::make_mut(&mut self.chunk) else {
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
        if !self.set {
            self.chunk = Arc::new(TsdbChunk::Histogram(chunkenc::HistogramChunk::new()));
            self.set = true;
        }
        let TsdbChunk::Histogram(c) = Arc::make_mut(&mut self.chunk) else {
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
                    chunk: Arc::new(TsdbChunk::Histogram(overflow)),
                    set: true,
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
        if !self.set {
            self.chunk = Arc::new(TsdbChunk::FloatHistogram(
                chunkenc::FloatHistogramChunk::new(),
            ));
            self.set = true;
        }
        let TsdbChunk::FloatHistogram(c) = Arc::make_mut(&mut self.chunk) else {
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
        if !self.set {
            self.chunk = Arc::new(TsdbChunk::HistogramSt(chunkenc::HistogramStChunk::new()));
            self.set = true;
        }
        let TsdbChunk::HistogramSt(c) = Arc::make_mut(&mut self.chunk) else {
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
                    chunk: Arc::new(TsdbChunk::HistogramSt(overflow)),
                    set: true,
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
        if !self.set {
            self.chunk = Arc::new(TsdbChunk::FloatHistogramSt(
                chunkenc::FloatHistogramStChunk::new(),
            ));
            self.set = true;
        }
        let TsdbChunk::FloatHistogramSt(c) = Arc::make_mut(&mut self.chunk) else {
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
