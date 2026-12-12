//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/model.proto and model_extra.go

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

#[derive(Clone, PartialEq, prost::Message)]
pub struct PrometheusHeader {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, repeated, tag = "2")]
    pub values: Vec<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PrometheusResponse {
    #[prost(string, tag = "1")]
    pub status: String,
    #[prost(message, optional, tag = "2")]
    pub data: Option<crate::queryrangepb::PrometheusData>,
    #[prost(string, tag = "3")]
    pub error_type: String,
    #[prost(string, tag = "4")]
    pub error: String,
    #[prost(message, repeated, tag = "5")]
    pub headers: Vec<crate::queryrangepb::PrometheusHeader>,
    #[prost(string, repeated, tag = "6")]
    pub warnings: Vec<String>,
    #[prost(string, repeated, tag = "7")]
    pub infos: Vec<String>,
    #[prost(message, repeated, tag = "8")]
    pub node_cost: Vec<crate::queryrangepb::NodeQueryCost>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct NodeQueryCost {
    #[prost(int64, tag = "1")]
    pub node_id: i64,
    #[prost(int64, tag = "2")]
    pub samples_read: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PrometheusData {
    #[prost(string, tag = "1")]
    pub result_type: String,
    #[prost(message, repeated, tag = "2")]
    pub result: Vec<crate::queryrangepb::SampleStream>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SampleStream {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<crate::compat::LabelAdapter>,
    #[prost(message, repeated, tag = "2")]
    pub samples: Vec<crate::cortexpb::FloatSample>,
    #[prost(message, repeated, tag = "3")]
    pub histograms: Vec<crate::cortexpb::FloatHistogramPair>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct CachedError {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(string, tag = "2")]
    pub error_type: String,
    #[prost(string, tag = "3")]
    pub error_message: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct CachedResponse {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(message, repeated, tag = "2")]
    pub extents: Vec<crate::queryrangepb::Extent>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Extent {
    #[prost(int64, tag = "1")]
    pub start: i64,
    #[prost(int64, tag = "2")]
    pub end: i64,
    #[prost(string, tag = "4")]
    pub trace_id: String,
    #[prost(message, optional, tag = "5")]
    pub response: Option<prost_types::Any>,
    #[prost(int64, tag = "6")]
    pub query_timestamp_ms: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct QueryStatistics {
    #[prost(uint64, tag = "1")]
    pub estimated_series_count: u64,
    #[prost(string, tag = "2")]
    pub user_id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct CachedHTTPResponse {
    #[prost(string, tag = "1")]
    pub cache_key: String,
    #[prost(int32, tag = "2")]
    pub status_code: i32,
    #[prost(message, repeated, tag = "3")]
    pub headers: Vec<crate::queryrangepb::CachedHTTPHeader>,
    #[prost(bytes, tag = "4")]
    pub body: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct CachedHTTPHeader {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

/// Ported from `NewEmptyPrometheusResponse` in `querymiddleware/model_extra.go`.
pub fn new_empty_prometheus_response() -> PrometheusResponse {
    PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "matrix".to_string(),
            result: Vec::new(),
        }),
        error_type: String::new(),
        error: String::new(),
        headers: Vec::new(),
        warnings: Vec::new(),
        infos: Vec::new(),
        node_cost: Vec::new(),
    }
}

/// Minimal owned HTTP response representation used by
/// `EncodeCachedHTTPResponse` / `DecodeCachedHTTPResponse`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RawHttpResponse {
    pub status_code: i32,
    pub headers: Vec<CachedHTTPHeader>,
    pub body: Vec<u8>,
}

/// Ported from `EncodeCachedHTTPResponse` in `querymiddleware/model_extra.go`.
pub fn encode_cached_http_response(
    cache_key: &str,
    response: &RawHttpResponse,
) -> CachedHTTPResponse {
    CachedHTTPResponse {
        cache_key: cache_key.to_string(),
        status_code: response.status_code,
        headers: response.headers.clone(),
        body: response.body.clone(),
    }
}

/// Ported from `DecodeCachedHTTPResponse` in `querymiddleware/model_extra.go`.
pub fn decode_cached_http_response(response: &CachedHTTPResponse) -> RawHttpResponse {
    RawHttpResponse {
        status_code: response.status_code,
        headers: response.headers.clone(),
        body: response.body.clone(),
    }
}

/// Ported from `cloneHeaders` in `querymiddleware/model_extra.go`.
pub fn clone_headers(headers: &[PrometheusHeader]) -> Vec<PrometheusHeader> {
    headers
        .iter()
        .map(|header| PrometheusHeader {
            name: header.name.clone(),
            values: header.values.clone(),
        })
        .collect()
}
