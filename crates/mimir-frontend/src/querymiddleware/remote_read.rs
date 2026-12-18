//! Remote read request parsing and middleware.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/remote_read.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use prost::Message;
use serde::Serialize;

use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use super::roundtrip::{
    Context, MetricsQueryMiddleware, MetricsQueryRequest, MiddlewareError, RemoteReadQueryRequest,
    Response,
};

pub const START_LOG_KEY: &str = "start";
pub const END_LOG_KEY: &str = "end";
pub const HINTS_LOG_KEY: &str = "hints";
pub const MATCHERS_LOG_KEY: &str = "matchers";

pub const ERR_CANT_GET_QUERY_OPTS_FOR_REMOTE_READ_REQUEST: &str =
    "cannot get PromQL query options from remote read query request";

#[derive(Clone, PartialEq, Message)]
pub struct ReadRequest {
    #[prost(message, repeated, tag = "1")]
    pub queries: Vec<PromQuery>,
    #[prost(int32, repeated, tag = "2")]
    pub accepted_response_types: Vec<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PromQuery {
    #[prost(int64, tag = "1")]
    pub start_timestamp_ms: i64,
    #[prost(int64, tag = "2")]
    pub end_timestamp_ms: i64,
    #[prost(message, repeated, tag = "3")]
    pub matchers: Vec<PromLabelMatcher>,
    #[prost(message, optional, tag = "4")]
    pub hints: Option<ReadHints>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PromLabelMatcher {
    #[prost(int32, tag = "1")]
    pub r#type: i32,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub value: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ReadHints {
    #[prost(int64, tag = "1")]
    pub step_ms: i64,
    #[prost(string, tag = "2")]
    pub func: String,
    #[prost(int64, tag = "3")]
    pub start_ms: i64,
    #[prost(int64, tag = "4")]
    pub end_ms: i64,
    #[prost(string, repeated, tag = "5")]
    pub grouping: Vec<String>,
    #[prost(bool, tag = "6")]
    pub by: bool,
    #[prost(int64, tag = "7")]
    pub range_ms: i64,
}

/// Go unmarshalRemoteReadRequest passes req.ContentLength to ParseProtoReader,
/// so callers with an HTTP request use the Content-Length header (or -1 for
/// unknown). This helper keeps the old body-only entry point for tests.
pub fn unmarshal_remote_read_request(body: &[u8]) -> Result<ReadRequest, MiddlewareError> {
    let decoded = decode_remote_read_snappy(body, body.len() as i64)?;
    ReadRequest::decode(decoded.as_slice()).map_err(|err| {
        MiddlewareError::bad_data(format!("failed to unmarshal remote read request: {err}"))
    })
}

pub fn marshal_remote_read_request(request: &ReadRequest) -> Result<Vec<u8>, MiddlewareError> {
    let data = request.encode_to_vec();
    snap::raw::Encoder::new()
        .compress_vec(&data)
        .map_err(|err| MiddlewareError::internal(err.to_string()))
}

pub fn parse_remote_read_request_values_without_consuming_body(
    req: &http::Request<Vec<u8>>,
) -> Result<Option<BTreeMap<String, Vec<String>>>, MiddlewareError> {
    // Go's unmarshalRemoteReadRequest sees the request body even when it is
    // empty (httptest.NewRequest has a non-nil body), so ParseProtoReader's
    // Snappy decoder reports ErrCorrupt for the empty x-protobuf payload.
    let content_length = request_content_length(req);
    let decoded = decode_remote_read_snappy(req.body(), content_length)?;
    let request = ReadRequest::decode(decoded.as_slice()).map_err(|err| {
        MiddlewareError::bad_data(format!("failed to unmarshal remote read request: {err}"))
    })?;
    Ok(Some(parse_remote_read_request_values(&request)?))
}

/// Go's `req.ContentLength`: 0 when the caller did not set it. A negative
/// value means unknown length and must not trip the compressed-size limit.
fn request_content_length<B>(req: &http::Request<B>) -> i64 {
    req.headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0)
}

/// Go querier.MaxRemoteReadQuerySize.
pub const MAX_REMOTE_READ_QUERY_SIZE: usize = 1024 * 1024;

/// Go util.ParseProtoReader with RawSnappy:
/// - reject a Content-Length above MaxRemoteReadQuerySize as compressed;
/// - reject the decoded length as uncompressed;
/// - always report golang/snappy's ErrCorrupt instead of the Rust snap
///   crate's detailed error strings.
pub fn decode_remote_read_snappy(
    body: &[u8],
    content_length: i64,
) -> Result<Vec<u8>, MiddlewareError> {
    const ERR_CORRUPT: &str = "snappy: corrupt input";
    if content_length > MAX_REMOTE_READ_QUERY_SIZE as i64 {
        return Err(MiddlewareError::bad_data(format!(
            "the request has been rejected because its size of {content_length} bytes (compressed) exceeds the limit of {MAX_REMOTE_READ_QUERY_SIZE} bytes"
        )));
    }
    let decoded_len = go_snappy_decoded_len(body).ok_or_else(|| {
        MiddlewareError::bad_data(format!("getting snappy decoded length: {ERR_CORRUPT}"))
    })?;
    if decoded_len > MAX_REMOTE_READ_QUERY_SIZE {
        return Err(MiddlewareError::bad_data(format!(
            "the request has been rejected because its size of {decoded_len} bytes (uncompressed) exceeds the limit of {MAX_REMOTE_READ_QUERY_SIZE} bytes"
        )));
    }
    snap::raw::Decoder::new()
        .decompress_vec(body)
        .map_err(|_| MiddlewareError::bad_data(format!("decompress snappy: {ERR_CORRUPT}")))
}

/// snappy.DecodedLen: the varint must consume at least one byte and fit in
/// 32 bits. Empty input is corrupt input, matching golang/snappy.
fn go_snappy_decoded_len(body: &[u8]) -> Option<usize> {
    let mut value: u64 = 0;
    for (i, &byte) in body.iter().enumerate().take(10) {
        if byte < 0x80 {
            if i == 9 && byte > 1 {
                return None;
            }
            value |= u64::from(byte) << (7 * i);
            return (value <= 0xffff_ffff).then_some(value as usize);
        }
        value |= u64::from(byte & 0x7f) << (7 * i);
    }
    None
}

pub fn parse_remote_read_request_values(
    request: &ReadRequest,
) -> Result<BTreeMap<String, Vec<String>>, MiddlewareError> {
    let mut params: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut add = |index: usize, name: &str, value: String| {
        params.insert(format!("{name}_{index}"), vec![value]);
    };
    for (index, query) in request.queries.iter().enumerate() {
        add(index, START_LOG_KEY, query.start_timestamp_ms.to_string());
        add(index, END_LOG_KEY, query.end_timestamp_ms.to_string());
        add(
            index,
            MATCHERS_LOG_KEY,
            matchers_to_string(&query.matchers)?,
        );
        if let Some(hints) = &query.hints {
            let hints_json = serde_json::to_string(&RemoteReadHintsJson {
                step_ms: hints.step_ms,
                func: &hints.func,
                start_ms: hints.start_ms,
                end_ms: hints.end_ms,
                grouping: &hints.grouping,
                by: hints.by,
                range_ms: hints.range_ms,
            })
            .map_err(|err| MiddlewareError::internal(err.to_string()))?;
            add(index, HINTS_LOG_KEY, hints_json);
        }
    }
    Ok(params)
}

#[derive(Serialize)]
struct RemoteReadHintsJson<'a> {
    #[serde(skip_serializing_if = "is_zero_i64")]
    step_ms: i64,
    #[serde(skip_serializing_if = "str::is_empty")]
    func: &'a str,
    #[serde(skip_serializing_if = "is_zero_i64")]
    start_ms: i64,
    #[serde(skip_serializing_if = "is_zero_i64")]
    end_ms: i64,
    #[serde(skip_serializing_if = "slice_is_empty")]
    grouping: &'a [String],
    #[serde(skip_serializing_if = "is_false")]
    by: bool,
    #[serde(skip_serializing_if = "is_zero_i64")]
    range_ms: i64,
}

fn is_zero_i64(value: &i64) -> bool {
    *value == 0
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn slice_is_empty(value: &&[String]) -> bool {
    value.is_empty()
}

pub fn matchers_to_string(matchers: &[PromLabelMatcher]) -> Result<String, MiddlewareError> {
    let mut out = String::from("{");
    for (index, matcher) in matchers.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        let match_type = match matcher.r#type {
            0 => MatchType::Equal,
            1 => MatchType::NotEqual,
            2 => MatchType::RegexMatch,
            3 => MatchType::RegexNotMatch,
            _ => return Err(MiddlewareError::bad_data("invalid matcher type")),
        };
        let matcher = LabelMatcher::new(match_type, matcher.name.clone(), matcher.value.clone())
            .map_err(|err| MiddlewareError::bad_data(err.to_string()))?;
        out.push_str(&matcher.to_string());
    }
    out.push('}');
    Ok(out)
}

pub fn remote_read_to_metrics_query_request(
    path: &str,
    query: &PromQuery,
) -> Result<MetricsQueryRequest, MiddlewareError> {
    let prom_query = matchers_to_string(&query.matchers)?;
    Ok(MetricsQueryRequest::RemoteRead(RemoteReadQueryRequest {
        path: path.to_string(),
        headers: Vec::new(),
        start: query.start_timestamp_ms,
        end: query.end_timestamp_ms,
        query: prom_query,
        matchers: query
            .matchers
            .iter()
            .map(|m| (m.r#type, m.name.clone(), m.value.clone()))
            .collect(),
    }))
}

pub fn remote_read_query_with_start_end(query: &PromQuery, start: i64, end: i64) -> PromQuery {
    let mut cloned = query.clone();
    cloned.start_timestamp_ms = start;
    cloned.end_timestamp_ms = end;
    if let Some(hints) = &mut cloned.hints {
        if hints.start_ms < start {
            hints.start_ms = start;
        }
        if hints.end_ms > end {
            hints.end_ms = end;
        }
    }
    cloned
}

pub struct RemoteReadRoundTripper {
    pub next: Arc<dyn super::roundtrip::RoundTripper>,
    pub middleware: Arc<dyn MetricsQueryMiddleware>,
}

impl RemoteReadRoundTripper {
    pub fn new(
        next: Arc<dyn super::roundtrip::RoundTripper>,
        middleware: Arc<dyn MetricsQueryMiddleware>,
    ) -> Self {
        Self { next, middleware }
    }

    pub fn round_trip(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        if req.body().is_empty() {
            return self.next.round_trip(req);
        }
        let mut remote_read_req = {
            let decoded = decode_remote_read_snappy(req.body(), request_content_length(req))?;
            ReadRequest::decode(decoded.as_slice()).map_err(|err| {
                MiddlewareError::bad_data(format!("failed to unmarshal remote read request: {err}"))
            })?
        };
        let ctx = super::tripperware::context_from_request(req);
        let path = req.uri().path().to_string();
        for (index, query) in remote_read_req.queries.clone().iter().enumerate() {
            let orig = remote_read_to_metrics_query_request(&path, query)?;
            let updated: Arc<parking_lot::Mutex<Option<PromQuery>>> =
                Arc::new(parking_lot::Mutex::new(None));
            let handler = self.middleware.wrap(Arc::new({
                let updated = updated.clone();
                let original = query.clone();
                move |_ctx: &Context, req: &MetricsQueryRequest| {
                    if let MetricsQueryRequest::RemoteRead(remote) = req {
                        *updated.lock() = Some(prom_query_from_request(remote, &original));
                    }
                    Ok(Response::Prometheus(
                        mimir_proto::queryrangepb::new_empty_prometheus_response(),
                    ))
                }
            }));
            if let Err(err) = handler.do_req(&ctx, &orig) {
                let message = format!(
                    "remote read error ({MATCHERS_LOG_KEY}_{index}: {}): {err}",
                    orig.get_query()
                );
                let error_type = err
                    .clone()
                    .type_for_error(super::roundtrip::APIErrorType::Internal);
                return Err(MiddlewareError::from_api(super::roundtrip::APIError::new(
                    error_type, message,
                )));
            }
            let updated = updated.lock().clone();
            if let Some(updated) = updated {
                remote_read_req.queries[index] = updated;
            }
        }
        let body = marshal_remote_read_request(&remote_read_req)?;
        let mut out = req.clone();
        *out.body_mut() = body.clone();
        out.headers_mut()
            .insert("Content-Length", reqwest_content_length(body.len()));
        out.headers_mut()
            .insert("Content-Encoding", http::HeaderValue::from_static("snappy"));
        self.next.round_trip(&out)
    }
}

fn reqwest_content_length(len: usize) -> http::HeaderValue {
    http::HeaderValue::from_str(&len.to_string())
        .unwrap_or_else(|_| http::HeaderValue::from_static("0"))
}

fn prom_query_from_request(remote: &RemoteReadQueryRequest, original: &PromQuery) -> PromQuery {
    let mut query = remote_read_query_with_start_end(original, remote.start, remote.end);
    query.matchers = remote
        .matchers
        .iter()
        .map(|(r#type, name, value)| PromLabelMatcher {
            r#type: *r#type,
            name: name.clone(),
            value: value.clone(),
        })
        .collect();
    query
}

pub fn remote_read_min_t(query: &PromQuery) -> i64 {
    if let Some(hints) = &query.hints {
        if hints.start_ms > 0 {
            return hints.start_ms;
        }
    }
    query.start_timestamp_ms
}

pub fn remote_read_max_t(query: &PromQuery) -> i64 {
    if let Some(hints) = &query.hints {
        if hints.end_ms > 0 {
            return hints.end_ms;
        }
    }
    query.end_timestamp_ms
}
