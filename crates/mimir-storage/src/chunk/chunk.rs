//! Core chunk types: metric metadata, encoded chunk trait and constructors.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/chunk.go.

use mimir_tsdb::chunkenc::{FloatHistogram, Histogram};
use mimir_tsdb::labels::Labels;

pub use super::chunk_data::ChunkData;
pub use super::encoding::{new_for_encoding, Encoding};
pub use super::iterator::{
    BatchSize, ChunkError, EncodedChunk, ErrorIterator, Iterator, SamplePair, SampleValue,
    BATCH_SIZE,
};
pub use super::prometheus_chunk::{
    PrometheusFloatHistogramChunk, PrometheusFloatHistogramSTChunk, PrometheusHistogramChunk,
    PrometheusHistogramSTChunk, PrometheusXor2Chunk, PrometheusXorChunk,
};

/// Length of a chunk in bytes, matching Go `chunk.ChunkLen`.
pub const CHUNK_LEN: usize = 1024;
/// Alias matching the upstream Go constant name.
#[allow(non_upper_case_globals)]
pub const ChunkLen: usize = CHUNK_LEN;

/// A chunk with metadata, matching Go `chunk.Chunk`.
#[derive(Clone, Debug)]
pub struct Chunk {
    pub from: i64,
    pub through: i64,
    pub metric: Labels,
    pub data: Option<Box<dyn EncodedChunk>>,
}

impl Chunk {
    /// Go `chunk.NewChunk`.
    pub fn new(metric: Labels, data: Box<dyn EncodedChunk>, from: i64, through: i64) -> Self {
        Self {
            from,
            through,
            metric,
            data: Some(data),
        }
    }

    pub fn data(&self) -> Option<&dyn EncodedChunk> {
        self.data.as_deref()
    }
}

/// Go `chunk.NewChunk`.
pub fn new_chunk(metric: Labels, data: Box<dyn EncodedChunk>, from: i64, through: i64) -> Chunk {
    Chunk::new(metric, data, from, through)
}

/// Compatibility type alias for the Prometheus histogram types used by the
/// `EncodedChunk` interface.
pub type HistogramSample = Histogram;
pub type FloatHistogramSample = FloatHistogram;
