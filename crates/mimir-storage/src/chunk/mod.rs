//! Storage chunk facade over Prometheus TSDB chunk codecs.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/chunk.go,
//! factory.go, json_helpers.go, and prometheus_chunk.go.

#[allow(clippy::module_inception)]
pub mod chunk;
pub mod chunk_data;
pub mod encoding;
pub mod histogram_pool;
pub mod iterator;
pub mod json_helpers;
pub mod prometheus_chunk;

pub use chunk::{new_chunk, Chunk, ChunkLen, FloatHistogramSample, HistogramSample, CHUNK_LEN};
pub use chunk_data::{ChunkData, ChunkRef};
pub use encoding::{new_for_encoding, new_for_encoding_id, Encoding};
pub use histogram_pool::HistogramPool;
pub use iterator::{
    Batch, BatchSize, ChunkError, ErrorIterator, Iterator, SamplePair, SampleValue, BATCH_SIZE,
};
pub use prometheus_chunk::{
    PrometheusFloatHistogramChunk, PrometheusFloatHistogramSTChunk, PrometheusHistogramChunk,
    PrometheusHistogramSTChunk, PrometheusXor2Chunk, PrometheusXorChunk,
};

pub use mimir_tsdb::chunkenc::{
    CounterResetHint, Encoding as TsdbEncoding, FloatHistogram, Histogram, HistogramSpan, ValueType,
};
pub use mimir_tsdb::labels::Labels;

/// Go-compatible alias for `chunk.EncodedChunk`.
pub use iterator::EncodedChunk;

/// JSON helpers (`decodeModelTime`, `encodeModelTime`, `decodeLabels`).
pub use json_helpers::{
    decode_labels_json, decode_model_time, encode_model_time, model_time_is_empty,
};
