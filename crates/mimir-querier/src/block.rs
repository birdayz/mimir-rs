//! Block query chunk decoding and merging.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/block.go

use std::cmp::Ordering;
use std::sync::Arc;

use mimir_proto::storepb::{self, LabelMatcher};
use mimir_storage::chunk::{self, Chunk, EncodedChunk, Iterator as ChunkIterator, ValueType};
use mimir_storage::series::{Labels, SeriesIterator};
use mimir_tsdb::matcher::{LabelMatcher as TsdbMatcher, MatchType};
use thiserror::Error;

#[derive(Debug, Clone, Error)]
pub enum BlockChunkError {
    #[error(
        "cannot create new chunk for series {labels}: unknown encoded raw data type {encoding}"
    )]
    UnknownEncoding { labels: Labels, encoding: i32 },
    #[error("cannot create new chunk for series {labels}: {reason}")]
    NewChunk { labels: Labels, reason: String },
    #[error("cannot unmarshal chunk for series {labels}: {reason}")]
    UnmarshalChunk { labels: Labels, reason: String },
    #[error("cannot unmarshal chunk for series {labels}: {source}")]
    UnmarshalChunkTyped {
        labels: Labels,
        #[source]
        source: Arc<dyn std::error::Error + Send + Sync>,
    },
}

impl PartialEq for BlockChunkError {
    fn eq(&self, other: &Self) -> bool {
        self.to_string() == other.to_string()
    }
}

impl Eq for BlockChunkError {}

pub fn convert_matchers_to_label_matcher(matchers: &[TsdbMatcher]) -> Vec<LabelMatcher> {
    matchers
        .iter()
        .map(|matcher| {
            let match_type = match matcher.match_type {
                MatchType::Equal => 0,
                MatchType::NotEqual => 1,
                MatchType::RegexMatch => 2,
                MatchType::RegexNotMatch => 3,
            };
            LabelMatcher {
                r#type: match_type,
                name: matcher.name.clone(),
                value: matcher.value.clone(),
            }
        })
        .collect()
}

#[derive(Clone, Debug)]
enum MergedValue {
    Float {
        timestamp: i64,
        value: f64,
    },
    Histogram {
        timestamp: i64,
        histogram: chunk::Histogram,
    },
    FloatHistogram {
        timestamp: i64,
        histogram: chunk::FloatHistogram,
    },
}

impl MergedValue {
    fn timestamp(&self) -> i64 {
        match self {
            Self::Float { timestamp, .. }
            | Self::Histogram { timestamp, .. }
            | Self::FloatHistogram { timestamp, .. } => *timestamp,
        }
    }

    fn value_type(&self) -> ValueType {
        match self {
            Self::Float { .. } => ValueType::Float,
            Self::Histogram { .. } => ValueType::Histogram,
            Self::FloatHistogram { .. } => ValueType::FloatHistogram,
        }
    }
}

#[allow(dead_code)]
fn push_decoded_values(out: &mut Vec<MergedValue>, mut iter: Box<dyn ChunkIterator>) {
    loop {
        match iter.scan() {
            ValueType::None => break,
            ValueType::Float => {
                let sample = iter.value();
                out.push(MergedValue::Float {
                    timestamp: sample.timestamp,
                    value: sample.value,
                });
            }
            ValueType::Histogram => {
                let (timestamp, histogram) = iter.at_histogram();
                out.push(MergedValue::Histogram {
                    timestamp,
                    histogram,
                });
            }
            ValueType::FloatHistogram => {
                let (timestamp, histogram) = iter.at_float_histogram();
                out.push(MergedValue::FloatHistogram {
                    timestamp,
                    histogram,
                });
            }
        }
    }
}

fn raw_type_to_chunk_encoding(raw_type: i32) -> Option<chunk::Encoding> {
    match storepb::chunk::Encoding::try_from(raw_type) {
        Ok(storepb::chunk::Encoding::Chunk_XOR) => Some(chunk::Encoding::PrometheusXorChunk),
        Ok(storepb::chunk::Encoding::Chunk_Histogram) => {
            Some(chunk::Encoding::PrometheusHistogramChunk)
        }
        Ok(storepb::chunk::Encoding::Chunk_FloatHistogram) => {
            Some(chunk::Encoding::PrometheusFloatHistogramChunk)
        }
        Ok(storepb::chunk::Encoding::Chunk_XOR2) => Some(chunk::Encoding::PrometheusXor2Chunk),
        Ok(storepb::chunk::Encoding::Chunk_HistogramST) => {
            Some(chunk::Encoding::PrometheusHistogramSTChunk)
        }
        Ok(storepb::chunk::Encoding::Chunk_FloatHistogramST) => {
            Some(chunk::Encoding::PrometheusFloatHistogramSTChunk)
        }
        Err(_) => None,
    }
}

fn adapt_raw_store_chunks_owned(
    lbls: &Labels,
    chunks: Vec<mimir_proto::storepb_dec::RawAggrChunk>,
) -> Result<Vec<crate::batch::ChunkSlice>, BlockChunkError> {
    let mut adapted = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let Some(encoding) = raw_type_to_chunk_encoding(chunk.raw_type) else {
            return Err(BlockChunkError::UnknownEncoding {
                labels: lbls.clone(),
                encoding: chunk.raw_type,
            });
        };
        adapted.push(crate::batch::ChunkSlice::new(
            chunk.min_time,
            chunk.max_time,
            chunk::ChunkRef::Shared {
                encoding: encoding.tsdb_encoding(),
                bytes: chunk.data,
            },
        ));
    }
    Ok(adapted)
}

fn adapt_store_chunks_owned(
    lbls: &Labels,
    chunks: Vec<storepb::AggrChunk>,
) -> Result<Vec<crate::batch::ChunkSlice>, BlockChunkError> {
    let mut adapted = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let Some(encoding) = chunk.get_chunk_encoding() else {
            return Err(BlockChunkError::UnknownEncoding {
                labels: lbls.clone(),
                encoding: chunk.raw.r#type,
            });
        };
        if chunk::Encoding::from_u8(encoding as u8).is_none() {
            return Err(BlockChunkError::UnknownEncoding {
                labels: lbls.clone(),
                encoding: chunk.raw.r#type,
            });
        }
        adapted.push(
            crate::batch::ChunkSlice::from_encoding_id_and_bytes(
                chunk.min_time,
                chunk.max_time,
                encoding as u8,
                chunk.raw.data,
            )
            .map_err(|err| BlockChunkError::UnmarshalChunkTyped {
                labels: lbls.clone(),
                source: Arc::new(err),
            })?,
        );
    }
    Ok(adapted)
}

fn adapt_store_chunks(
    lbls: &Labels,
    chunks: &[storepb::AggrChunk],
) -> Result<Vec<crate::batch::ChunkSlice>, BlockChunkError> {
    let mut adapted = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let Some(encoding) = chunk.get_chunk_encoding() else {
            return Err(BlockChunkError::UnknownEncoding {
                labels: lbls.clone(),
                encoding: chunk.raw.r#type,
            });
        };
        if chunk::Encoding::from_u8(encoding as u8).is_none() {
            return Err(BlockChunkError::UnknownEncoding {
                labels: lbls.clone(),
                encoding: chunk.raw.r#type,
            });
        }
        adapted.push(
            crate::batch::ChunkSlice::from_encoding_id_and_bytes(
                chunk.min_time,
                chunk.max_time,
                encoding as u8,
                chunk.raw.data.clone(),
            )
            .map_err(|err| BlockChunkError::UnmarshalChunkTyped {
                labels: lbls.clone(),
                source: Arc::new(err),
            })?,
        );
    }
    Ok(adapted)
}

fn spans_to_proto(
    spans: &[mimir_storage::chunk::HistogramSpan],
) -> Vec<mimir_proto::compat::PromSpan> {
    spans
        .iter()
        .map(|span| mimir_proto::compat::PromSpan {
            offset: span.offset,
            length: span.length,
        })
        .collect()
}

pub(crate) fn integer_histogram_to_prom_for_batch(
    histogram: &mimir_storage::chunk::Histogram,
) -> mimir_proto::compat::PromHistogram {
    integer_histogram_to_prom(histogram)
}

pub(crate) fn float_histogram_to_prom_for_batch(
    histogram: &mimir_storage::chunk::FloatHistogram,
) -> mimir_proto::compat::PromFloatHistogram {
    float_histogram_to_prom(histogram)
}

fn integer_histogram_to_prom(
    histogram: &mimir_storage::chunk::Histogram,
) -> mimir_proto::compat::PromHistogram {
    mimir_proto::compat::PromHistogram {
        counter_reset_hint: histogram.counter_reset_hint as i32,
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count: histogram.zero_count,
        count: histogram.count,
        sum: histogram.sum,
        positive_spans: spans_to_proto(&histogram.positive_spans),
        negative_spans: spans_to_proto(&histogram.negative_spans),
        positive_buckets: histogram.positive_buckets.clone(),
        negative_buckets: histogram.negative_buckets.clone(),
        custom_values: histogram.custom_values.clone(),
    }
}

fn float_histogram_to_prom(
    histogram: &mimir_storage::chunk::FloatHistogram,
) -> mimir_proto::compat::PromFloatHistogram {
    mimir_proto::compat::PromFloatHistogram {
        counter_reset_hint: histogram.counter_reset_hint as i32,
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count: histogram.zero_count,
        count: histogram.count,
        sum: histogram.sum,
        positive_spans: spans_to_proto(&histogram.positive_spans),
        negative_spans: spans_to_proto(&histogram.negative_spans),
        positive_buckets: histogram.positive_buckets.clone(),
        negative_buckets: histogram.negative_buckets.clone(),
        custom_values: histogram.custom_values.clone(),
    }
}

/// K-way merge iterator over decoded store-gateway chunks.
pub struct BlockQuerierSeriesIterator {
    chunks: Vec<Vec<MergedValue>>,
    positions: Vec<usize>,
    current: Option<MergedValue>,
    err: Option<mimir_storage::series::StorageError>,
}

impl BlockQuerierSeriesIterator {
    #[allow(dead_code)]
    fn new(_labels: Labels, chunks: Vec<Vec<MergedValue>>) -> Self {
        let positions = vec![0; chunks.len()];
        Self {
            chunks,
            positions,
            current: None,
            err: None,
        }
    }

    fn advance(&mut self) -> ValueType {
        let mut best: Option<(usize, usize)> = None;
        for idx in 0..self.chunks.len() {
            let Some(value) = self.chunks[idx].get(self.positions[idx]) else {
                continue;
            };
            let replace = match best {
                None => true,
                Some((best_idx, best_pos)) => {
                    let current = &self.chunks[best_idx][best_pos];
                    value.timestamp() < current.timestamp()
                        || (value.timestamp() == current.timestamp() && idx < best_idx)
                }
            };
            if replace {
                best = Some((idx, self.positions[idx]));
            }
        }
        let Some((idx, pos)) = best else {
            self.current = None;
            return ValueType::None;
        };
        self.positions[idx] += 1;
        self.current = Some(self.chunks[idx][pos].clone());
        self.current
            .as_ref()
            .map_or(ValueType::None, MergedValue::value_type)
    }

    fn seek_to(&mut self, timestamp: i64) -> ValueType {
        if let Some(current) = &self.current {
            if current.timestamp() >= timestamp {
                return current.value_type();
            }
        }
        for (idx, values) in self.chunks.iter().enumerate() {
            let start = self.positions[idx].min(values.len());
            let offset = values[start..].partition_point(|value| value.timestamp() < timestamp);
            self.positions[idx] = start + offset;
        }
        self.current = None;
        self.advance()
    }

    #[allow(dead_code)]
    fn advance_from_current_positions(&mut self) -> ValueType {
        let mut best: Option<(usize, usize)> = None;
        for idx in 0..self.chunks.len() {
            let Some(value) = self.chunks[idx].get(self.positions[idx]) else {
                continue;
            };
            let replace = match best {
                None => true,
                Some((best_idx, best_pos)) => {
                    let current = &self.chunks[best_idx][best_pos];
                    value.timestamp() < current.timestamp()
                        || (value.timestamp() == current.timestamp() && idx < best_idx)
                }
            };
            if replace {
                best = Some((idx, self.positions[idx]));
            }
        }
        let Some((idx, pos)) = best else {
            self.current = None;
            return ValueType::None;
        };
        self.positions[idx] += 1;
        self.current = Some(self.chunks[idx][pos].clone());
        self.current
            .as_ref()
            .map_or(ValueType::None, MergedValue::value_type)
    }
}

impl SeriesIterator for BlockQuerierSeriesIterator {
    fn next(&mut self) -> ValueType {
        self.advance()
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
        self.seek_to(timestamp)
    }

    fn at(&self) -> (i64, f64) {
        match &self.current {
            Some(MergedValue::Float { timestamp, value }) => (*timestamp, *value),
            _ => (0, 0.0),
        }
    }

    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        match &self.current {
            Some(MergedValue::Histogram {
                timestamp,
                histogram,
            }) => (*timestamp, integer_histogram_to_prom(histogram)),
            _ => (0, Default::default()),
        }
    }

    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        match &self.current {
            Some(MergedValue::FloatHistogram {
                timestamp,
                histogram,
            }) => (*timestamp, float_histogram_to_prom(histogram)),
            Some(MergedValue::Histogram {
                timestamp,
                histogram,
            }) => (*timestamp, float_histogram_to_prom(&histogram.to_float())),
            _ => (0, Default::default()),
        }
    }

    fn at_tsdb_float_histogram(&self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        match &self.current {
            Some(MergedValue::FloatHistogram {
                timestamp,
                histogram,
            }) => (*timestamp, histogram.clone()),
            Some(MergedValue::Histogram {
                timestamp,
                histogram,
            }) => (*timestamp, histogram.to_float()),
            _ => (0, Default::default()),
        }
    }

    fn at_t(&self) -> i64 {
        self.current.as_ref().map_or(0, MergedValue::timestamp)
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.err.clone()
    }
}

/// Direct raw-chunk counterpart of [`new_block_querier_series_iterator`] that skips
/// building intermediate `storepb::AggrChunk` values.
pub(crate) fn new_block_querier_series_iterator_from_raw(
    lbls: Labels,
    chunks: Vec<mimir_proto::storepb_dec::RawAggrChunk>,
) -> Box<dyn SeriesIterator> {
    match adapt_raw_store_chunks_owned(&lbls, chunks) {
        Ok(adapted) => crate::batch::new_chunk_merge_iterator_owned(lbls, adapted),
        Err(err) => {
            mimir_storage::series::new_err_iterator(mimir_storage::series::StorageError::new(err))
        }
    }
}

/// Port of `newBlockQuerierSeriesIterator`.
pub fn new_block_querier_series_iterator(
    reuse: Option<Box<dyn SeriesIterator>>,
    lbls: Labels,
    chunks: Vec<storepb::AggrChunk>,
) -> Box<dyn SeriesIterator> {
    let _ = reuse;
    match adapt_store_chunks_owned(&lbls, chunks) {
        Ok(adapted) => crate::batch::new_chunk_merge_iterator_owned(lbls, adapted),
        Err(err) => {
            mimir_storage::series::new_err_iterator(mimir_storage::series::StorageError::new(err))
        }
    }
}

/// Same as [`new_block_querier_series_iterator`] for callers that keep owning the chunks.
pub fn new_block_querier_series_iterator_from_aggr_chunks(
    lbls: Labels,
    chunks: &[storepb::AggrChunk],
) -> Box<dyn SeriesIterator> {
    match adapt_store_chunks(&lbls, chunks) {
        Ok(adapted) => crate::batch::new_chunk_merge_iterator_owned(lbls, adapted),
        Err(err) => {
            mimir_storage::series::new_err_iterator(mimir_storage::series::StorageError::new(err))
        }
    }
}

/// Variant used by local callers that already have decoded storage chunks.
pub fn new_block_querier_series_iterator_from_chunks(
    reuse: Option<Box<dyn SeriesIterator>>,
    lbls: Labels,
    chunks: Vec<Chunk>,
) -> Box<dyn SeriesIterator> {
    let _ = reuse;
    let adapted: Vec<crate::batch::ChunkSlice> = chunks
        .into_iter()
        .filter_map(|chunk| {
            chunk
                .data
                .map(|data| crate::batch::ChunkSlice::new(chunk.from, chunk.through, data))
        })
        .collect();
    crate::batch::new_chunk_merge_iterator_owned(lbls, adapted)
}

pub fn merged_values_are_ordered(values: &[(i64, f64)]) -> bool {
    values.windows(2).all(|pair| {
        let left = MergedValue::Float {
            timestamp: pair[0].0,
            value: pair[0].1,
        };
        let right = MergedValue::Float {
            timestamp: pair[1].0,
            value: pair[1].1,
        };
        compare_timestamps(&left, &right) != Ordering::Greater
    })
}

fn compare_timestamps(a: &MergedValue, b: &MergedValue) -> Ordering {
    a.timestamp().cmp(&b.timestamp())
}

#[allow(dead_code)]
fn _assert_encoded_chunk(_: &dyn EncodedChunk) {}
