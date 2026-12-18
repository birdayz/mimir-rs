//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/results_cache.go.
//!
//! Result-cache request/response extraction, cache-key generation and cache
//! extent management.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_proto::prost_types::Any;
use mimir_proto::queryrangepb::{
    CachedError, Extent, PrometheusData, PrometheusHeader, PrometheusResponse, QueryStatistics,
    SampleStream,
};
use prost::Message;

use crate::querymiddleware::model_extra::{
    new_empty_prometheus_response, PrometheusInstantQueryRequest, PrometheusRangeQueryRequest,
};

pub const RESULTS_CACHE_VERSION: i32 = 1;
pub const DEFAULT_MIN_CACHE_EXTENT: Duration = Duration::from_secs(5 * 60);
pub const CACHE_CONTROL_HEADER: &str = "Cache-Control";
pub const NO_STORE_VALUE: &str = "no-store";
pub const NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE: &str = "unaligned-time-range";
pub const NOT_CACHABLE_REASON_TOO_NEW: &str = "too-new";
pub const NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE: &str = "modifiers-not-cachable";
pub const NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE_FAILED_PARSE: &str =
    "has-modifiers-failed-parse";
pub const NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE_FAILED_PREPROCESS: &str =
    "has-modifiers-failed-preprocess";

const PROMETHEUS_RESPONSE_TYPE_URL: &str = "type.googleapis.com/queryrange.PrometheusResponse";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheKey {
    pub key: String,
    pub prefix: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryStatisticsEntry {
    pub estimated_series_count: u64,
    pub user_id: String,
}

#[derive(Debug, Clone, Default)]
pub struct ResultsCacheConfig {
    pub backend: String,
    pub memcached_addresses: Vec<String>,
    pub compression: String,
}

impl ResultsCacheConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.backend.is_empty() && self.backend != "memcached" {
            return Err(format!(
                "unsupported cache backend: {:?}, supported values: [memcached]",
                self.backend
            ));
        }
        if self.backend == "memcached" && self.memcached_addresses.is_empty() {
            return Err("no memcached addresses provided".to_string());
        }
        if !self.compression.is_empty()
            && !["snappy", "s2", "zstd"].contains(&self.compression.as_str())
        {
            return Err("unsupported compression".to_string());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    pub error_type: String,
    pub message: String,
}

impl ApiError {
    pub fn new(error_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_type: error_type.into(),
            message: message.into(),
        }
    }

    pub fn is_cacheable(&self) -> bool {
        matches!(
            self.error_type.as_str(),
            "bad_data" | "exec" | "too_large_entry"
        )
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

#[derive(Clone, Debug, PartialEq)]
pub enum Response {
    Prometheus(PrometheusResponse),
    Raw { status_code: i32, body: Vec<u8> },
}

impl Default for Response {
    fn default() -> Self {
        Self::Prometheus(new_empty_prometheus_response())
    }
}

impl Response {
    pub fn prometheus(response: PrometheusResponse) -> Self {
        Self::Prometheus(response)
    }

    pub fn get_headers(&self) -> Vec<PrometheusHeader> {
        match self {
            Self::Prometheus(response) => response.headers.clone(),
            Self::Raw { .. } => Vec::new(),
        }
    }

    pub fn get_prometheus_response(&self) -> Option<&PrometheusResponse> {
        match self {
            Self::Prometheus(response) => Some(response),
            Self::Raw { .. } => None,
        }
    }

    pub fn without_headers(&self) -> Response {
        match self {
            Self::Prometheus(response) => {
                let mut cloned = response.clone();
                cloned.headers.clear();
                Self::Prometheus(cloned)
            }
            Self::Raw { .. } => self.clone(),
        }
    }

    pub fn encoded_len(&self) -> usize {
        match self {
            Self::Prometheus(response) => response.encoded_len(),
            Self::Raw { body, .. } => body.len(),
        }
    }

    pub fn close(&self) {}
}
/// Common behavior needed from metrics query requests by the cache and
/// blocking middleware. Implemented by range and instant requests.
pub trait CacheRequest {
    fn get_start(&self) -> i64;
    fn get_end(&self) -> i64;
    fn get_step(&self) -> i64;
    fn get_query(&self) -> String;
    fn get_lookback_delta(&self) -> Duration;
    fn get_headers(&self) -> Vec<PrometheusHeader>;
    fn get_options(&self) -> crate::querymiddleware::model_extra::RequestOptions;
    fn with_start_end(&self, start: i64, end: i64) -> Result<Self, String>
    where
        Self: Sized;
    fn with_estimated_series_count_hint(&self, count: u64) -> Self;
}

impl CacheRequest for PrometheusRangeQueryRequest {
    fn get_start(&self) -> i64 {
        self.start
    }
    fn get_end(&self) -> i64 {
        self.end
    }
    fn get_step(&self) -> i64 {
        self.step
    }
    fn get_query(&self) -> String {
        self.get_query()
    }
    fn get_lookback_delta(&self) -> Duration {
        self.lookback_delta
    }
    fn get_headers(&self) -> Vec<PrometheusHeader> {
        self.headers.clone()
    }
    fn get_options(&self) -> crate::querymiddleware::model_extra::RequestOptions {
        self.options.clone()
    }
    fn with_start_end(&self, start: i64, end: i64) -> Result<Self, String> {
        Ok(PrometheusRangeQueryRequest::with_start_end(
            self, start, end,
        ))
    }
    fn with_estimated_series_count_hint(&self, count: u64) -> Self {
        PrometheusRangeQueryRequest::with_estimated_series_count_hint(self, count)
    }
}

impl CacheRequest for PrometheusInstantQueryRequest {
    fn get_start(&self) -> i64 {
        self.time
    }
    fn get_end(&self) -> i64 {
        self.time
    }
    fn get_step(&self) -> i64 {
        0
    }
    fn get_query(&self) -> String {
        self.get_query()
    }
    fn get_lookback_delta(&self) -> Duration {
        self.lookback_delta
    }
    fn get_headers(&self) -> Vec<PrometheusHeader> {
        self.headers.clone()
    }
    fn get_options(&self) -> crate::querymiddleware::model_extra::RequestOptions {
        self.options.clone()
    }
    fn with_start_end(&self, start: i64, _end: i64) -> Result<Self, String> {
        Ok(PrometheusInstantQueryRequest::with_start_end(
            self, start, 0,
        ))
    }
    fn with_estimated_series_count_hint(&self, count: u64) -> Self {
        PrometheusInstantQueryRequest::with_estimated_series_count_hint(self, count)
    }
}

impl CacheRequest for crate::querymiddleware::roundtrip::MetricsQueryRequest {
    fn get_start(&self) -> i64 {
        self.get_start()
    }
    fn get_end(&self) -> i64 {
        self.get_end()
    }
    fn get_step(&self) -> i64 {
        self.get_step()
    }
    fn get_query(&self) -> String {
        self.get_query()
    }
    fn get_lookback_delta(&self) -> Duration {
        self.get_lookback_delta()
    }
    fn get_headers(&self) -> Vec<PrometheusHeader> {
        self.get_headers()
    }
    fn get_options(&self) -> crate::querymiddleware::model_extra::RequestOptions {
        self.get_options()
    }
    fn with_start_end(&self, start: i64, end: i64) -> Result<Self, String> {
        self.with_start_end(start, end)
            .map_err(|err| err.to_string())
    }
    fn with_estimated_series_count_hint(&self, count: u64) -> Self {
        self.with_estimated_series_count_hint(count)
            .unwrap_or_else(|_| self.clone())
    }
}

/// Response extraction used by result-cache extents.
pub trait Extractor {
    fn extract(&self, start: i64, end: i64, from: &Response) -> Response;

    fn extract_owned(&self, start: i64, end: i64, from: Response) -> Response {
        self.extract(start, end, &from)
    }

    fn response_without_headers(&self, response: &Response) -> Response {
        response.without_headers()
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PrometheusResponseExtractor;

impl ExtentMerger for PrometheusResponseExtractor {
    fn merge_response(&self, responses: &[Response]) -> Result<Response, String> {
        use super::roundtrip::Response as QueryResponse;
        let inputs = responses
            .iter()
            .map(|response| match response {
                Response::Prometheus(r) => Ok(QueryResponse::Prometheus(r.clone())),
                Response::Raw { .. } => Err("expected a Prometheus response".to_string()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        match super::codec::merge_response(&inputs).map_err(|err| err.to_string())? {
            QueryResponse::Prometheus(response) => Ok(Response::Prometheus(response)),
            _ => Err("expected a Prometheus response".to_string()),
        }
    }
}

impl Extractor for PrometheusResponseExtractor {
    fn extract(&self, start: i64, end: i64, from: &Response) -> Response {
        let Some(response) = from.get_prometheus_response() else {
            return from.clone();
        };
        let data = response.data.as_ref().map(|data| PrometheusData {
            result_type: data.result_type.clone(),
            result: extract_matrix(start, end, &data.result),
        });
        Response::Prometheus(PrometheusResponse {
            status: response.status.clone(),
            data,
            error_type: response.error_type.clone(),
            error: response.error.clone(),
            headers: response.headers.clone(),
            warnings: response.warnings.clone(),
            infos: response.infos.clone(),
            node_cost: response.node_cost.clone(),
        })
    }

    fn extract_owned(&self, start: i64, end: i64, mut from: Response) -> Response {
        if let Response::Prometheus(response) = &mut from {
            if let Some(data) = response.data.as_mut() {
                let in_range = |ts: i64| start <= ts && ts <= end;
                for stream in &mut data.result {
                    if !stream.samples.iter().all(|s| in_range(s.timestamp_ms)) {
                        stream.samples.retain(|s| in_range(s.timestamp_ms));
                    }
                    if !stream.histograms.iter().all(|s| in_range(s.timestamp_ms)) {
                        stream.histograms.retain(|s| in_range(s.timestamp_ms));
                    }
                }
                data.result
                    .retain(|stream| !(stream.samples.is_empty() && stream.histograms.is_empty()));
            }
        }
        from
    }

    fn response_without_headers(&self, response: &Response) -> Response {
        response.without_headers()
    }
}

pub fn extract_matrix(start: i64, end: i64, matrix: &[SampleStream]) -> Vec<SampleStream> {
    matrix
        .iter()
        .filter_map(|stream| extract_sample_stream(start, end, stream))
        .collect()
}

fn extract_sample_stream(start: i64, end: i64, stream: &SampleStream) -> Option<SampleStream> {
    let samples: Vec<_> = stream
        .samples
        .iter()
        .filter(|sample| start <= sample.timestamp_ms && sample.timestamp_ms <= end)
        .cloned()
        .collect();
    let histograms: Vec<_> = stream
        .histograms
        .iter()
        .filter(|sample| start <= sample.timestamp_ms && sample.timestamp_ms <= end)
        .cloned()
        .collect();
    if samples.is_empty() && histograms.is_empty() {
        return None;
    }
    Some(SampleStream {
        labels: stream.labels.clone(),
        samples,
        histograms,
    })
}

pub fn response_headers_allow_caching(response: &Response) -> bool {
    for header in response.get_headers() {
        if header.name.eq_ignore_ascii_case(CACHE_CONTROL_HEADER)
            && header.values.iter().any(|value| value == NO_STORE_VALUE)
        {
            return false;
        }
    }
    true
}

pub fn is_request_step_aligned(request: &impl CacheRequest) -> bool {
    let step = request.get_step();
    step == 0 || (request.get_start() % step == 0 && request.get_end() % step == 0)
}

/// Upstream isRequestCachable.
pub fn is_request_cachable(
    request: &impl CacheRequest,
    max_cache_time: i64,
    cache_step_unaligned: bool,
) -> (bool, String) {
    if !cache_step_unaligned && !is_request_step_aligned(request) {
        return (false, NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE.to_string());
    }
    if request.get_start() > max_cache_time {
        return (false, NOT_CACHABLE_REASON_TOO_NEW.to_string());
    }
    are_evaluation_time_modifiers_cachable(request, max_cache_time)
}

/// Upstream areEvaluationTimeModifiersCachable.
pub fn are_evaluation_time_modifiers_cachable(
    request: &impl CacheRequest,
    max_cache_time: i64,
) -> (bool, String) {
    let query = request.get_query();
    if !query.contains('@') && !query.contains("offset") {
        return (true, String::new());
    }
    let (parsed, parsed_result) = mimir_promql::promqlext::parse_expr(&query);
    let expr = match parsed_result {
        Ok(()) => match parsed {
            Some(expr) => expr,
            None => {
                return (
                    false,
                    NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE_FAILED_PARSE.to_string(),
                )
            }
        },
        Err(_) => {
            return (
                false,
                NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE_FAILED_PARSE.to_string(),
            )
        }
    };

    let mut cacheable = true;
    walk_modifiers(&expr, &mut |timestamp_ms, offset_ms, start_or_end| {
        if offset_ms < 0 {
            cacheable = false;
            return;
        }
        let timestamp_ms = match timestamp_ms {
            Some(ts) => Some(ts),
            None if start_or_end == mimir_promql::ItemType::Start => Some(request.get_start()),
            None if start_or_end == mimir_promql::ItemType::End => Some(request.get_end()),
            None => None,
        };
        if let Some(ts) = timestamp_ms {
            if ts > request.get_end() || ts > max_cache_time {
                cacheable = false;
            }
        }
    });

    if cacheable {
        (true, String::new())
    } else {
        (
            false,
            NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE.to_string(),
        )
    }
}

fn walk_modifiers<F>(expr: &mimir_promql::Expr, f: &mut F)
where
    F: FnMut(Option<i64>, i64, mimir_promql::ItemType),
{
    use mimir_promql::Expr;
    match expr {
        Expr::VectorSelector(selector) => f(
            selector.timestamp,
            selector.original_offset_ns / 1_000_000,
            selector.start_or_end,
        ),
        Expr::MatrixSelector(selector) => {
            if let Expr::VectorSelector(vector) = selector.vector_selector.as_ref() {
                f(
                    vector.timestamp,
                    vector.original_offset_ns / 1_000_000,
                    vector.start_or_end,
                );
            }
        }
        Expr::Subquery(subquery) => f(
            subquery.timestamp,
            subquery.original_offset_ns / 1_000_000,
            subquery.start_or_end,
        ),
        _ => {}
    }
    for child in expr.children() {
        walk_modifiers(&child, f);
    }
}
#[derive(Clone, Debug)]
pub struct CacheExtent {
    pub start: i64,
    pub end: i64,
    pub response: Option<Any>,
    pub trace_id: String,
    pub query_timestamp_ms: i64,
}

impl CacheExtent {
    pub fn from_response(
        request: &impl CacheRequest,
        response: &Response,
        query_time_ms: i64,
        trace_id: impl Into<String>,
    ) -> Result<Self, String> {
        Ok(Self {
            start: request.get_start(),
            end: request.get_end(),
            response: Some(marshal_response_any(response)?),
            trace_id: trace_id.into(),
            query_timestamp_ms: query_time_ms,
        })
    }

    pub fn from_prometheus_response_without_headers(
        request: &impl CacheRequest,
        response: &mut PrometheusResponse,
        query_time_ms: i64,
        trace_id: impl Into<String>,
    ) -> Self {
        let headers = std::mem::take(&mut response.headers);
        let value = response.encode_to_vec();
        response.headers = headers;
        Self {
            start: request.get_start(),
            end: request.get_end(),
            response: Some(Any {
                type_url: PROMETHEUS_RESPONSE_TYPE_URL.to_string(),
                value,
            }),
            trace_id: trace_id.into(),
            query_timestamp_ms: query_time_ms,
        }
    }

    pub fn to_response(&self) -> Result<Response, String> {
        match &self.response {
            Some(any) => unmarshal_response_any(any),
            None => Err("cached extent has no response".to_string()),
        }
    }
}

impl From<&Extent> for CacheExtent {
    fn from(extent: &Extent) -> Self {
        Self {
            start: extent.start,
            end: extent.end,
            response: extent.response.clone(),
            trace_id: extent.trace_id.clone(),
            query_timestamp_ms: extent.query_timestamp_ms,
        }
    }
}

pub fn marshal_response_any(response: &Response) -> Result<Any, String> {
    match response {
        Response::Prometheus(response) => Ok(Any {
            type_url: PROMETHEUS_RESPONSE_TYPE_URL.to_string(),
            value: response.encode_to_vec(),
        }),
        Response::Raw { .. } => {
            Err("cannot marshal raw response as a Prometheus response".to_string())
        }
    }
}

pub fn unmarshal_response_any(any: &Any) -> Result<Response, String> {
    if any.type_url != PROMETHEUS_RESPONSE_TYPE_URL {
        return Err(format!("bad cached type {}", any.type_url));
    }
    let response = PrometheusResponse::decode(any.value.as_slice()).map_err(|e| e.to_string())?;
    Ok(Response::Prometheus(response))
}

/// Upstream partitionCacheExtents.
pub fn partition_cache_extents<R, E>(
    request: &R,
    extents: &[CacheExtent],
    min_cache_extent_ms: i64,
    extractor: &E,
) -> Result<(Vec<R>, Vec<Response>), String>
where
    R: CacheRequest,
    E: Extractor,
{
    let mut requests = Vec::new();
    let mut cached_responses = Vec::new();
    let mut start = request.get_start();

    for extent in extents {
        if extent.end < start || extent.start > request.get_end() {
            continue;
        }

        if request.get_start() != request.get_end()
            && request.get_end() - request.get_start() > min_cache_extent_ms
            && extent.end - extent.start < min_cache_extent_ms
        {
            continue;
        }

        if start < extent.start {
            requests.push(request.with_start_end(start, extent.start)?);
        }
        let response = extent.to_response()?;
        cached_responses.push(extractor.extract_owned(start, request.get_end(), response));

        let mut adjust = (request.get_start() - extent.end) % request.get_step();
        if adjust < 0 {
            adjust += request.get_step();
        }
        start = extent.end + adjust;
    }

    if start < request.get_end() {
        requests.push(request.with_start_end(start, request.get_end())?);
    }

    if request.get_start() == request.get_end() && cached_responses.is_empty() {
        requests.push(request.with_start_end(request.get_start(), request.get_end())?);
    }

    Ok((requests, cached_responses))
}

/// Upstream mergeCacheExtentsForRequest.
pub fn merge_cache_extents_for_request<E>(
    request: &impl CacheRequest,
    merger: &E,
    extents: Vec<CacheExtent>,
) -> Result<Vec<CacheExtent>, String>
where
    E: ExtentMerger,
{
    merge_cache_extents_for_request_with_trace(request, merger, extents, "")
}

/// mergeCacheExtentsForRequest with the trace ID Go's otelTraceID(ctx) would
/// attach to a merged accumulator.
pub fn merge_cache_extents_for_request_with_trace<E>(
    request: &impl CacheRequest,
    merger: &E,
    mut extents: Vec<CacheExtent>,
    trace_id: &str,
) -> Result<Vec<CacheExtent>, String>
where
    E: ExtentMerger,
{
    if extents.len() <= 1 {
        return Ok(extents);
    }

    extents.sort_by(|a, b| match a.start.cmp(&b.start) {
        std::cmp::Ordering::Equal => b.end.cmp(&a.end),
        ordering => ordering,
    });

    let mut accumulator = extents[0].clone();
    let mut accumulator_response = accumulator.to_response()?;
    let mut merged = Vec::with_capacity(extents.len());
    let step = request.get_step();

    for extent in extents.iter().skip(1) {
        if accumulator.end.saturating_add(step) < extent.start {
            accumulator.response = Some(marshal_response_any(&accumulator_response)?);
            merged.push(accumulator);
            accumulator = extent.clone();
            accumulator_response = accumulator.to_response()?;
            continue;
        }

        if accumulator.end >= extent.end {
            continue;
        }

        accumulator.end = extent.end;
        accumulator.trace_id = trace_id.to_string();
        let current = extent.to_response()?;
        accumulator_response = merger.merge_response(&[accumulator_response, current])?;
        accumulator.query_timestamp_ms =
            if accumulator.query_timestamp_ms > 0 && extent.query_timestamp_ms > 0 {
                accumulator
                    .query_timestamp_ms
                    .min(extent.query_timestamp_ms)
            } else {
                accumulator
                    .query_timestamp_ms
                    .max(extent.query_timestamp_ms)
            };
    }

    accumulator.response = Some(marshal_response_any(&accumulator_response)?);
    merged.push(accumulator);
    Ok(merged)
}

pub trait ExtentMerger {
    fn merge_response(&self, responses: &[Response]) -> Result<Response, String>;
}

/// Upstream filterRecentCacheExtents.
pub fn filter_recent_cache_extents<E>(
    request: &impl CacheRequest,
    max_cache_freshness: Duration,
    extractor: &E,
    mut extents: Vec<CacheExtent>,
) -> Result<Vec<CacheExtent>, String>
where
    E: Extractor,
{
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        .as_millis() as i64;
    let max_cache_time =
        (now_ms - max_cache_freshness.as_millis() as i64) / request.get_step() * request.get_step();

    for extent in &mut extents {
        if extent.end > max_cache_time {
            extent.end = max_cache_time;
            let response = extent.to_response()?;
            let extracted = extractor.extract(extent.start, max_cache_time, &response);
            extent.response = Some(marshal_response_any(&extracted)?);
        }
    }
    Ok(extents)
}

/// FNV-1a 64-bit, formatted like Go's hex.EncodeToString(hasher.Sum(nil)).
pub fn hash_cache_key(key: &str) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in key.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

#[derive(Clone, Debug)]
pub struct DefaultCacheKeyGenerator {
    pub interval: Duration,
    pub default_lookback_delta: Duration,
}

impl DefaultCacheKeyGenerator {
    pub fn new(interval: Duration, default_lookback_delta: Duration) -> Self {
        Self {
            interval,
            default_lookback_delta,
        }
    }

    pub fn query_request(&self, tenant_id: &str, request: &impl CacheRequest) -> String {
        let interval_ms = self.interval.as_millis() as i64;
        let start_interval = request.get_start() / interval_ms;
        let step = request.get_step();
        let step_offset = if step == 0 {
            0
        } else {
            request.get_start() % step
        };
        if request.get_lookback_delta() == self.default_lookback_delta {
            if step_offset == 0 {
                return format!(
                    "{tenant_id}:{}:{}:{start_interval}",
                    request.get_query(),
                    request.get_step()
                );
            }
            return format!(
                "{tenant_id}:{}:{}:{start_interval}:{step_offset}",
                request.get_query(),
                request.get_step()
            );
        }
        format!(
            "{tenant_id}:{}:{}:{start_interval}:{step_offset}:{}",
            request.get_query(),
            request.get_step(),
            format_go_duration(request.get_lookback_delta())
        )
    }

    pub fn query_request_error(&self, tenant_id: &str, request: &impl CacheRequest) -> String {
        let (mut start, mut end) = (request.get_start(), request.get_end());
        if start == end {
            start = 0;
            end = 0;
        }
        format!(
            "EC:{tenant_id}:{}:{start}:{end}:{}",
            request.get_query(),
            request.get_step()
        )
    }

    pub fn query_request_limiter(&self, tenant_id: &str, request: &impl CacheRequest) -> String {
        format!("QL:{tenant_id}:{}", request.get_query())
    }
}

fn format_go_duration(duration: Duration) -> String {
    let total = duration.as_secs();
    if total == 0 {
        let nanos = duration.subsec_nanos();
        if nanos == 0 {
            return "0s".to_string();
        }
        if nanos < 1_000 {
            return format!("{nanos}ns");
        }
        if nanos < 1_000_000 {
            return format_go_fraction(nanos as u128, 1_000, "us");
        }
        return format_go_fraction(nanos as u128, 1_000_000, "ms");
    }
    let hours = total / 3600;
    let minutes = (total % 3600) / 60;
    let seconds = total % 60;
    let fraction = format_go_seconds_fraction(duration.subsec_nanos());
    if hours > 0 {
        format!("{hours}h{minutes}m{seconds}{fraction}s")
    } else if minutes > 0 {
        format!("{minutes}m{seconds}{fraction}s")
    } else {
        format!("{seconds}{fraction}s")
    }
}

fn format_go_seconds_fraction(nanos: u32) -> String {
    if nanos == 0 {
        return String::new();
    }
    let fraction = format!("{nanos:09}");
    format!(".{}", fraction.trim_end_matches('0'))
}

fn format_go_fraction(nanos: u128, unit_nanos: u128, suffix: &str) -> String {
    let whole = nanos / unit_nanos;
    let fraction = nanos % unit_nanos;
    if fraction == 0 {
        return format!("{whole}{suffix}");
    }
    let width = match suffix {
        "us" => 3,
        "ms" => 6,
        _ => 9,
    };
    let fraction = format!("{fraction:0width$}");
    format!("{whole}.{fraction}{suffix}")
        .trim_end_matches('0')
        .to_string()
}

#[allow(dead_code)]
fn _assert_imports(
    _: HashMap<String, String>,
    _: Arc<dyn std::any::Any>,
    _: CachedError,
    _: QueryStatistics,
) {
}
