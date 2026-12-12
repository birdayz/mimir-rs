//! Ported from github.com/grafana/mimir/pkg/storegateway/storepb/rpc.proto, types.proto, cache.proto and custom.go

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum SearchOrdering {
    ORDER_BY_VALUE_ASC = 0,
    ORDER_BY_VALUE_DESC = 1,
    ORDER_BY_SCORE_DESC = 2,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SeriesRequest {
    #[prost(int64, tag = "1")]
    pub min_time: i64,
    #[prost(int64, tag = "2")]
    pub max_time: i64,
    #[prost(message, repeated, tag = "3")]
    pub matchers: Vec<crate::storepb::LabelMatcher>,
    #[prost(bool, tag = "8")]
    pub skip_chunks: bool,
    #[prost(message, optional, tag = "14")]
    pub request_hints: Option<crate::storepb::SeriesRequestHints>,
    #[prost(int64, tag = "15")]
    pub limit: i64,
    #[prost(uint64, tag = "100")]
    pub streaming_chunks_batch_size: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SeriesRequestHints {
    #[prost(message, repeated, tag = "1")]
    pub block_matchers: Vec<crate::storepb::LabelMatcher>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Stats {
    #[prost(uint64, tag = "1")]
    pub fetched_index_bytes: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SeriesResponse {
    #[prost(oneof = "series_response::Result", tags = "2, 4, 5, 6, 7, 8")]
    pub result: Option<series_response::Result>,
}
pub mod series_response {
    use super::*;
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Result {
        #[prost(string, tag = "2")]
        Warning(String),
        #[prost(message, tag = "4")]
        Stats(crate::storepb::Stats),
        #[prost(message, tag = "5")]
        StreamingSeries(crate::storepb::StreamingSeriesBatch),
        #[prost(message, tag = "6")]
        StreamingChunks(crate::storepb::StreamingChunksBatch),
        #[prost(message, tag = "7")]
        StreamingChunksEstimate(crate::storepb::StreamingChunksEstimate),
        #[prost(message, tag = "8")]
        ResponseHints(crate::storepb::SeriesResponseHints),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SeriesResponseHints {
    #[prost(message, repeated, tag = "1")]
    pub queried_blocks: Vec<crate::storepb::Block>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Block {
    #[prost(string, tag = "1")]
    pub id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelNamesRequest {
    #[prost(int64, tag = "3")]
    pub start: i64,
    #[prost(int64, tag = "4")]
    pub end: i64,
    #[prost(message, repeated, tag = "6")]
    pub matchers: Vec<crate::storepb::LabelMatcher>,
    #[prost(int64, tag = "7")]
    pub limit: i64,
    #[prost(message, optional, tag = "8")]
    pub request_hints: Option<crate::storepb::LabelNamesRequestHints>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelNamesRequestHints {
    #[prost(message, repeated, tag = "1")]
    pub block_matchers: Vec<crate::storepb::LabelMatcher>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelNamesResponse {
    #[prost(string, repeated, tag = "1")]
    pub names: Vec<String>,
    #[prost(string, repeated, tag = "2")]
    pub warnings: Vec<String>,
    #[prost(message, optional, tag = "4")]
    pub response_hints: Option<crate::storepb::LabelNamesResponseHints>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelNamesResponseHints {
    #[prost(message, repeated, tag = "1")]
    pub queried_blocks: Vec<crate::storepb::Block>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelValuesRequest {
    #[prost(string, tag = "1")]
    pub label: String,
    #[prost(int64, tag = "4")]
    pub start: i64,
    #[prost(int64, tag = "5")]
    pub end: i64,
    #[prost(message, repeated, tag = "7")]
    pub matchers: Vec<crate::storepb::LabelMatcher>,
    #[prost(int64, tag = "8")]
    pub limit: i64,
    #[prost(message, optional, tag = "9")]
    pub request_hints: Option<crate::storepb::LabelValuesRequestHints>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelValuesRequestHints {
    #[prost(message, repeated, tag = "1")]
    pub block_matchers: Vec<crate::storepb::LabelMatcher>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelValuesResponse {
    #[prost(string, repeated, tag = "1")]
    pub values: Vec<String>,
    #[prost(string, repeated, tag = "2")]
    pub warnings: Vec<String>,
    #[prost(message, optional, tag = "4")]
    pub response_hints: Option<crate::storepb::LabelValuesResponseHints>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelValuesResponseHints {
    #[prost(message, repeated, tag = "1")]
    pub queried_blocks: Vec<crate::storepb::Block>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SearchFilter {
    #[prost(string, repeated, tag = "1")]
    pub terms: Vec<String>,
    #[prost(bool, tag = "2")]
    pub case_insensitive: bool,
    #[prost(enumeration = "crate::storepb::search_filter::FuzzAlg", tag = "3")]
    pub fuzz_alg: i32,
    #[prost(int32, tag = "4")]
    pub fuzz_threshold: i32,
}
pub mod search_filter {
    use super::*;
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum FuzzAlg {
        FUZZ_ALG_SUBSEQUENCE = 0,
        FUZZ_ALG_JARO_WINKLER = 1,
        FUZZ_ALG_SUBSTRING_LEFT = 2,
        FUZZ_ALG_SUBSTRING = 3,
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SearchLabelNamesRequest {
    #[prost(int64, tag = "1")]
    pub start: i64,
    #[prost(int64, tag = "2")]
    pub end: i64,
    #[prost(message, repeated, tag = "3")]
    pub matchers: Vec<crate::storepb::LabelMatcher>,
    #[prost(message, optional, tag = "4")]
    pub filter: Option<crate::storepb::SearchFilter>,
    #[prost(enumeration = "crate::storepb::SearchOrdering", tag = "5")]
    pub ordering: i32,
    #[prost(int64, tag = "6")]
    pub limit: i64,
    #[prost(message, optional, tag = "7")]
    pub request_hints: Option<crate::storepb::SearchLabelNamesRequestHints>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SearchLabelNamesRequestHints {
    #[prost(message, repeated, tag = "1")]
    pub block_matchers: Vec<crate::storepb::LabelMatcher>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SearchLabelValuesRequest {
    #[prost(int64, tag = "1")]
    pub start: i64,
    #[prost(int64, tag = "2")]
    pub end: i64,
    #[prost(string, tag = "3")]
    pub label: String,
    #[prost(message, repeated, tag = "4")]
    pub matchers: Vec<crate::storepb::LabelMatcher>,
    #[prost(message, optional, tag = "5")]
    pub filter: Option<crate::storepb::SearchFilter>,
    #[prost(enumeration = "crate::storepb::SearchOrdering", tag = "6")]
    pub ordering: i32,
    #[prost(int64, tag = "7")]
    pub limit: i64,
    #[prost(message, optional, tag = "8")]
    pub request_hints: Option<crate::storepb::SearchLabelValuesRequestHints>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SearchLabelValuesRequestHints {
    #[prost(message, repeated, tag = "1")]
    pub block_matchers: Vec<crate::storepb::LabelMatcher>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SearchResultBatch {
    #[prost(message, repeated, tag = "1")]
    pub results: Vec<crate::storepb::search_result_batch::Result>,
    #[prost(string, repeated, tag = "2")]
    pub warnings: Vec<String>,
    #[prost(message, optional, tag = "3")]
    pub response_hints: Option<crate::storepb::SearchResponseHints>,
}
pub mod search_result_batch {
    use super::*;
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Result {
        #[prost(string, tag = "1")]
        pub value: String,
        #[prost(double, tag = "2")]
        pub score: f64,
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SearchResponseHints {
    #[prost(message, repeated, tag = "1")]
    pub queried_blocks: Vec<crate::storepb::Block>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Chunk {
    #[prost(enumeration = "crate::storepb::chunk::Encoding", tag = "1")]
    pub r#type: i32,
    #[prost(bytes = "bytes", tag = "2")]
    pub data: bytes::Bytes,
}
pub mod chunk {
    use super::*;
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum Encoding {
        Chunk_XOR = 0,
        Chunk_Histogram = 1,
        Chunk_FloatHistogram = 2,
        Chunk_XOR2 = 3,
        Chunk_HistogramST = 4,
        Chunk_FloatHistogramST = 5,
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct StreamingSeries {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<crate::compat::LabelAdapter>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct StreamingSeriesBatch {
    #[prost(message, repeated, tag = "1")]
    pub series: Vec<crate::storepb::StreamingSeries>,
    #[prost(bool, tag = "2")]
    pub is_end_of_series_stream: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct StreamingChunks {
    #[prost(uint64, tag = "1")]
    pub series_index: u64,
    #[prost(message, repeated, tag = "2")]
    pub chunks: Vec<crate::storepb::AggrChunk>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct StreamingChunksBatch {
    #[prost(message, repeated, tag = "1")]
    pub series: Vec<crate::storepb::StreamingChunks>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct StreamingChunksEstimate {
    #[prost(uint64, tag = "1")]
    pub estimated_chunk_count: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct AggrChunk {
    #[prost(int64, tag = "1")]
    pub min_time: i64,
    #[prost(int64, tag = "2")]
    pub max_time: i64,
    #[prost(message, required, tag = "3")]
    pub raw: crate::storepb::Chunk,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelMatcher {
    #[prost(enumeration = "crate::storepb::label_matcher::Type", tag = "1")]
    pub r#type: i32,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub value: String,
}
pub mod label_matcher {
    use super::*;
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum Type {
        LabelMatcher_EQ = 0,
        LabelMatcher_NEQ = 1,
        LabelMatcher_RE = 2,
        LabelMatcher_NRE = 3,
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct CachedSeries {
    #[prost(message, repeated, tag = "1")]
    pub series: Vec<crate::cortexpb::Metric>,
    #[prost(bytes, tag = "5")]
    pub diff_encoded_postings: Vec<u8>,
}

/// Values of Mimir's `chunk.Encoding` (`pkg/storage/chunk/factory.go`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ChunkEncoding {
    PrometheusXorChunk = 4,
    PrometheusHistogramChunk = 5,
    PrometheusFloatHistogramChunk = 6,
    PrometheusXor2Chunk = 7,
    PrometheusHistogramSTChunk = 8,
    PrometheusFloatHistogramSTChunk = 9,
}

/// Ported from `NewStatsResponse` in `pkg/storegateway/storepb/custom.go`.
pub fn new_stats_response(index_bytes_fetched: usize) -> SeriesResponse {
    SeriesResponse {
        result: Some(series_response::Result::Stats(Stats {
            fetched_index_bytes: index_bytes_fetched as u64,
        })),
    }
}

/// Ported from `NewStreamingSeriesResponse`.
pub fn new_streaming_series_response(series: StreamingSeriesBatch) -> SeriesResponse {
    SeriesResponse {
        result: Some(series_response::Result::StreamingSeries(series)),
    }
}

/// Ported from `NewStreamingChunksResponse`.
pub fn new_streaming_chunks_response(series: StreamingChunksBatch) -> SeriesResponse {
    SeriesResponse {
        result: Some(series_response::Result::StreamingChunks(series)),
    }
}

/// Ported from `NewStreamingChunksEstimate`.
pub fn new_streaming_chunks_estimate(estimated_chunks: u64) -> SeriesResponse {
    SeriesResponse {
        result: Some(series_response::Result::StreamingChunksEstimate(
            StreamingChunksEstimate {
                estimated_chunk_count: estimated_chunks,
            },
        )),
    }
}

/// Ported from `NewHintsSeriesResponse`.
pub fn new_hints_series_response(hints: SeriesResponseHints) -> SeriesResponse {
    SeriesResponse {
        result: Some(series_response::Result::ResponseHints(hints)),
    }
}

macro_rules! impl_add_queried_block {
    ($($ty:ty),* $(,)?) => {
        $(
            impl $ty {
                /// Ported from `AddQueriedBlock` in `storepb/custom.go`.
                pub fn add_queried_block(&mut self, id: &str) {
                    self.queried_blocks.push(Block { id: id.to_string() });
                }
            }
        )*
    };
}

impl_add_queried_block!(
    SeriesResponseHints,
    LabelNamesResponseHints,
    LabelValuesResponseHints,
    SearchResponseHints,
);

/// Ported from `PromMatchersToMatchers` in `storepb/custom.go`.
pub fn prom_matchers_to_matchers(
    matchers: &[crate::client::compat::PromLabelMatcher],
) -> Result<Vec<LabelMatcher>, String> {
    matchers
        .iter()
        .map(|m| {
            let match_type = match m.match_type {
                crate::client::compat::PromMatchType::MatchEqual => {
                    label_matcher::Type::LabelMatcher_EQ
                }
                crate::client::compat::PromMatchType::MatchNotEqual => {
                    label_matcher::Type::LabelMatcher_NEQ
                }
                crate::client::compat::PromMatchType::MatchRegexp => {
                    label_matcher::Type::LabelMatcher_RE
                }
                crate::client::compat::PromMatchType::MatchNotRegexp => {
                    label_matcher::Type::LabelMatcher_NRE
                }
            };
            Ok(LabelMatcher {
                r#type: match_type as i32,
                name: m.name.clone(),
                value: m.value.clone(),
            })
        })
        .collect()
}

/// Ported from `MatchersToPromMatchers` in `storepb/custom.go`.
pub fn matchers_to_prom_matchers(
    matchers: &[LabelMatcher],
) -> Result<Vec<crate::client::compat::PromLabelMatcher>, String> {
    matchers
        .iter()
        .map(|m| {
            let match_type = match label_matcher::Type::try_from(m.r#type) {
                Ok(label_matcher::Type::LabelMatcher_EQ) => {
                    crate::client::compat::PromMatchType::MatchEqual
                }
                Ok(label_matcher::Type::LabelMatcher_NEQ) => {
                    crate::client::compat::PromMatchType::MatchNotEqual
                }
                Ok(label_matcher::Type::LabelMatcher_RE) => {
                    crate::client::compat::PromMatchType::MatchRegexp
                }
                Ok(label_matcher::Type::LabelMatcher_NRE) => {
                    crate::client::compat::PromMatchType::MatchNotRegexp
                }
                Err(_) => return Err(format!("unrecognized label matcher type {}", m.r#type)),
            };
            crate::client::compat::PromLabelMatcher::new(
                match_type,
                m.name.clone(),
                m.value.clone(),
            )
        })
        .collect()
}

impl AggrChunk {
    /// Ported from `AggrChunk.GetChunkEncoding` in `storepb/custom.go`.
    pub fn get_chunk_encoding(&self) -> Option<ChunkEncoding> {
        match chunk::Encoding::try_from(self.raw.r#type) {
            Ok(chunk::Encoding::Chunk_XOR) => Some(ChunkEncoding::PrometheusXorChunk),
            Ok(chunk::Encoding::Chunk_Histogram) => Some(ChunkEncoding::PrometheusHistogramChunk),
            Ok(chunk::Encoding::Chunk_FloatHistogram) => {
                Some(ChunkEncoding::PrometheusFloatHistogramChunk)
            }
            Ok(chunk::Encoding::Chunk_XOR2) => Some(ChunkEncoding::PrometheusXor2Chunk),
            Ok(chunk::Encoding::Chunk_HistogramST) => {
                Some(ChunkEncoding::PrometheusHistogramSTChunk)
            }
            Ok(chunk::Encoding::Chunk_FloatHistogramST) => {
                Some(ChunkEncoding::PrometheusFloatHistogramSTChunk)
            }
            Err(_) => None,
        }
    }
}
