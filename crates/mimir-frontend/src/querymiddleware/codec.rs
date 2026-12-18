//! Request and response codec helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/codec.go.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_common::native_histogram::exponential_buckets_range;
use mimir_proto::queryrangepb::{PrometheusHeader, PrometheusResponse, SampleStream};
use prometheus::{HistogramOpts, HistogramVec, Registry};

use super::codec_json;
use super::codec_protobuf;
use super::model_extra::{MAX_TIME_MS, MIN_TIME_MS};
use super::roundtrip::{
    APIErrorType, MiddlewareError, PrometheusLabelsResponse, PrometheusSeriesResponse, Response,
};

pub const MAX_RESOLUTION_POINTS: i64 = 11_000;
pub const FORMAT_JSON: &str = "json";
pub const FORMAT_PROTOBUF: &str = "protobuf";

pub const ORG_ID_HEADER_NAME: &str = "X-Scope-OrgID";
pub const FORCE_FALLBACK_HEADER_NAME: &str = "X-Mimir-Force-Prometheus-Engine";
pub const CHUNK_INFO_LOGGING_HEADER: &str = "X-Mimir-Chunk-Info-Logger";
pub const READ_CONSISTENCY_HEADER: &str = "X-Read-Consistency";
pub const READ_CONSISTENCY_OFFSETS_HEADER: &str = "X-Read-Consistency-Offsets";
pub const READ_CONSISTENCY_MAX_DELAY_HEADER: &str = "X-Read-Consistency-Max-Delay";
pub const READ_CONSISTENCY_STRONG: &str = "strong";
pub const READ_CONSISTENCY_EVENTUAL: &str = "eventual";
pub const CACHE_CONTROL_HEADER: &str = "Cache-Control";
pub const NO_STORE_VALUE: &str = "no-store";
pub const TOTAL_SHARDS_CONTROL_HEADER: &str = "Sharding-Control";
pub const DEFAULT_LOOKBACK_DELTA: Duration = Duration::from_secs(5 * 60);
/// Longest URI `http::Uri` accepts; Go's `url.URL` has no such limit.
pub const MAX_URI_LEN: usize = (u16::MAX - 1) as usize;
const FORM_CONTENT_TYPE: &str = "application/x-www-form-urlencoded";

/// Go's codec sends query parameters as a GET URL. A URL that does not fit in `http::Uri` is
/// sent as a POST form body instead, which Go's `ParseForm` and `request_value_lists` read alike.
pub fn query_request_builder(path: &str, query: &str) -> (http::request::Builder, Vec<u8>) {
    if path.len() + 1 + query.len() <= MAX_URI_LEN {
        return (
            http::Request::builder()
                .method(http::Method::GET)
                .uri(format!("{path}?{query}")),
            Vec::new(),
        );
    }
    (
        http::Request::builder()
            .method(http::Method::POST)
            .uri(path)
            .header(http::header::CONTENT_TYPE, FORM_CONTENT_TYPE),
        query.as_bytes().to_vec(),
    )
}

/// Builds the request for a method and URL received over httpgrpc, moving the query string of a
/// GET whose URL does not fit in `http::Uri` into a form body.
pub fn http_request_builder_from_url(
    method: &str,
    url: &str,
    body: Vec<u8>,
) -> (http::request::Builder, Vec<u8>) {
    let method = if method.is_empty() { "GET" } else { method };
    if url.len() > MAX_URI_LEN && body.is_empty() && method.eq_ignore_ascii_case("GET") {
        if let Some((path, query)) = url.split_once('?') {
            return query_request_builder(path, query);
        }
    }
    (http::Request::builder().method(method).uri(url), body)
}

const DEFAULT_PROPAGATE_HEADERS_METRICS: &[&str] = &[
    FORCE_FALLBACK_HEADER_NAME,
    CHUNK_INFO_LOGGING_HEADER,
    READ_CONSISTENCY_OFFSETS_HEADER,
];
const DEFAULT_PROPAGATE_HEADERS_LABELS: &[&str] = &[READ_CONSISTENCY_OFFSETS_HEADER];

#[derive(Clone, Debug, Default)]
pub struct CodecContext {
    pub user_id: Option<String>,
    pub read_consistency: Option<String>,
    pub read_consistency_max_delay: Option<Duration>,
    pub headers_to_propagate: HashMap<String, Vec<String>>,
}

impl CodecContext {
    pub fn with_user_id(mut self, user_id: impl Into<String>) -> Self {
        self.user_id = Some(user_id.into());
        self
    }

    pub fn with_read_consistency(mut self, level: impl Into<String>) -> Self {
        self.read_consistency = Some(level.into());
        self
    }

    pub fn with_read_consistency_max_delay(mut self, delay: Duration) -> Self {
        self.read_consistency_max_delay = Some(delay);
        self
    }

    pub fn with_headers_to_propagate(mut self, headers: HashMap<String, Vec<String>>) -> Self {
        self.headers_to_propagate = headers;
        self
    }
}

pub fn context_with_headers_to_propagate(
    mut ctx: super::roundtrip::Context,
    headers: HashMap<String, Vec<String>>,
) -> super::roundtrip::Context {
    ctx = ctx.with_value("querymiddleware.headers_to_propagate", headers);
    ctx
}

pub fn headers_to_propagate_from_context(
    ctx: &super::roundtrip::Context,
) -> Option<HashMap<String, Vec<String>>> {
    ctx.value::<HashMap<String, Vec<String>>>("querymiddleware.headers_to_propagate")
        .map(|headers| (*headers).clone())
}

#[derive(Clone)]
pub struct CodecResponse {
    response: Response,
    closed: Arc<AtomicBool>,
    close_hooks: Arc<Vec<Arc<dyn Fn() + Send + Sync>>>,
}

impl CodecResponse {
    pub fn new(response: Response) -> Self {
        Self {
            response,
            closed: Arc::new(AtomicBool::new(false)),
            close_hooks: Arc::new(Vec::new()),
        }
    }

    pub fn with_close_hook(mut self, hook: Arc<dyn Fn() + Send + Sync>) -> Self {
        let mut hooks = (*self.close_hooks).clone();
        hooks.push(hook);
        self.close_hooks = Arc::new(hooks);
        self
    }

    pub fn response(&self) -> &Response {
        &self.response
    }

    pub fn into_response(self) -> Response {
        self.response.clone()
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            for hook in self.close_hooks.iter() {
                hook();
            }
        }
    }

    fn transfer_ownership(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

/// Go querymiddleware codecMetrics.
#[derive(Clone, Debug)]
pub struct CodecMetrics {
    pub duration: HistogramVec,
    pub size: HistogramVec,
}

impl CodecMetrics {
    pub fn new(registry: &Registry) -> Self {
        let duration = HistogramVec::new(
            HistogramOpts::new(
                "cortex_frontend_query_response_codec_duration_seconds",
                "Total time spent encoding or decoding query result payloads, in seconds.",
            )
            .buckets(exponential_buckets_range(0.001, 2.0, 10)),
            &["operation", "format"],
        )
        .unwrap_or_else(|_| std::process::abort());
        let size = HistogramVec::new(
            HistogramOpts::new(
                "cortex_frontend_query_response_codec_payload_bytes",
                "Total size of query result payloads, in bytes.",
            )
            .buckets(exponential_buckets_range(
                1024.0,
                512.0 * 1024.0 * 1024.0,
                10,
            )),
            &["operation", "format"],
        )
        .unwrap_or_else(|_| std::process::abort());
        let _ = registry.register(Box::new(duration.clone()));
        let _ = registry.register(Box::new(size.clone()));
        Self { duration, size }
    }

    fn observe(&self, operation: &str, format: &str, len: usize, start: Instant) {
        self.duration
            .with_label_values(&[operation, format])
            .observe(start.elapsed().as_secs_f64());
        self.size
            .with_label_values(&[operation, format])
            .observe(len as f64);
    }
}

#[derive(Clone, Debug)]
pub struct Codec {
    pub lookback_delta: Duration,
    pub preferred_format: String,
    pub propagate_headers_metrics: Vec<String>,
    pub propagate_headers_labels: Vec<String>,
    pub metrics: Option<Arc<CodecMetrics>>,
}

impl Default for Codec {
    fn default() -> Self {
        Self {
            lookback_delta: Duration::from_secs(5 * 60),
            preferred_format: FORMAT_JSON.to_string(),
            propagate_headers_metrics: DEFAULT_PROPAGATE_HEADERS_METRICS
                .iter()
                .map(|header| (*header).to_string())
                .collect(),
            propagate_headers_labels: DEFAULT_PROPAGATE_HEADERS_LABELS
                .iter()
                .map(|header| (*header).to_string())
                .collect(),
            metrics: None,
        }
    }
}

impl Codec {
    pub fn new(
        lookback_delta: Duration,
        preferred_format: impl Into<String>,
        extra_propagate_headers: &[String],
    ) -> Self {
        let mut codec = Self {
            lookback_delta,
            preferred_format: preferred_format.into(),
            ..Self::default()
        };
        codec
            .propagate_headers_metrics
            .extend(extra_propagate_headers.iter().cloned());
        codec
            .propagate_headers_labels
            .extend(extra_propagate_headers.iter().cloned());
        codec
    }

    pub fn with_registry(mut self, registry: &Registry) -> Self {
        self.metrics = Some(Arc::new(CodecMetrics::new(registry)));
        self
    }

    pub fn with_metrics(mut self, metrics: Arc<CodecMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    fn observe(&self, operation: &str, format: &str, len: usize, start: Instant) {
        if let Some(metrics) = &self.metrics {
            metrics.observe(operation, format, len, start);
        }
    }

    pub fn decode_metrics_query_request(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> Result<super::roundtrip::MetricsQueryRequest, MiddlewareError> {
        decode_metrics_query_request_with_headers(
            req,
            self.lookback_delta.as_millis() as i64,
            &self.propagate_headers_metrics,
        )
    }

    pub fn encode_metrics_query_request(
        &self,
        ctx: &CodecContext,
        req: &super::roundtrip::MetricsQueryRequest,
    ) -> Result<http::Request<Vec<u8>>, MiddlewareError> {
        encode_metrics_query_request_inner(
            req,
            &self.preferred_format,
            &self.propagate_headers_metrics,
            Some(ctx),
        )
    }

    pub fn decode_labels_series_query_request(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> Result<LabelsSeriesQueryRequest, MiddlewareError> {
        decode_labels_series_query_request(req)
    }

    pub fn encode_labels_series_query_request(
        &self,
        ctx: &CodecContext,
        req: &LabelsSeriesQueryRequest,
    ) -> Result<http::Request<Vec<u8>>, MiddlewareError> {
        encode_labels_series_query_request_inner(
            req,
            &self.preferred_format,
            &self.propagate_headers_labels,
            Some(ctx),
        )
    }

    pub fn encode_metrics_query_response(
        &self,
        response: &CodecResponse,
        accept: &str,
    ) -> Result<(String, Vec<u8>), MiddlewareError> {
        let start = Instant::now();
        let result = encode_metrics_query_response_inner(response, accept);
        if let (Some(metrics), Ok((content_type, body))) = (&self.metrics, &result) {
            let format = if content_type == codec_json::JSON_MIME_TYPE {
                FORMAT_JSON
            } else {
                FORMAT_PROTOBUF
            };
            metrics.observe("encode", format, body.len(), start);
        }
        if result.is_err() {
            response.close();
        } else {
            response.transfer_ownership();
        }
        result
    }

    pub fn encode_labels_series_query_response(
        &self,
        response: &CodecResponse,
        accept: &str,
        is_series: bool,
    ) -> Result<(String, Vec<u8>), MiddlewareError> {
        let start = Instant::now();
        let result = encode_labels_series_query_response_inner(response, accept, is_series);
        if let (Some(metrics), Ok((content_type, body))) = (&self.metrics, &result) {
            if content_type == codec_json::JSON_MIME_TYPE {
                metrics.observe("encode", FORMAT_JSON, body.len(), start);
            }
        }
        if result.is_err() {
            response.close();
        } else {
            response.transfer_ownership();
        }
        result
    }

    pub fn merge_response(
        &self,
        responses: &[CodecResponse],
    ) -> Result<CodecResponse, MiddlewareError> {
        let inputs = responses.to_vec();
        let merged = merge_response(
            &inputs
                .iter()
                .map(|response| response.response().clone())
                .collect::<Vec<_>>(),
        );
        let mut merged = match merged {
            Ok(response) => CodecResponse::new(response),
            Err(err) => {
                for response in &inputs {
                    response.close();
                }
                return Err(err);
            }
        };
        for response in &inputs {
            merged = merged.with_close_hook(Arc::new({
                let response = response.clone();
                move || response.close()
            }));
        }
        Ok(merged)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PrometheusLabelNamesQueryRequest {
    pub path: String,
    pub start: i64,
    pub end: i64,
    pub label_matcher_sets: Vec<String>,
    pub id: i64,
    pub limit: u64,
    pub headers: Vec<PrometheusHeader>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PrometheusLabelValuesQueryRequest {
    pub path: String,
    pub label_name: String,
    pub start: i64,
    pub end: i64,
    pub label_matcher_sets: Vec<String>,
    pub id: i64,
    pub limit: u64,
    pub headers: Vec<PrometheusHeader>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PrometheusSeriesQueryRequest {
    pub path: String,
    pub start: i64,
    pub end: i64,
    pub label_matcher_sets: Vec<String>,
    pub id: i64,
    pub limit: u64,
    pub headers: Vec<PrometheusHeader>,
}

macro_rules! label_request_accessors {
    ($type:ty, $label_name:expr) => {
        impl $type {
            pub fn get_label_name(&self) -> &str {
                $label_name(self)
            }
            pub fn get_start(&self) -> i64 {
                self.start
            }
            pub fn get_end(&self) -> i64 {
                self.end
            }
            pub fn get_start_or_default(&self) -> i64 {
                if self.start == 0 {
                    MIN_TIME_MS
                } else {
                    self.start
                }
            }
            pub fn get_end_or_default(&self) -> i64 {
                if self.end == 0 {
                    MAX_TIME_MS
                } else {
                    self.end
                }
            }
            pub fn get_label_matcher_sets(&self) -> &[String] {
                &self.label_matcher_sets
            }
            pub fn get_limit(&self) -> u64 {
                self.limit
            }
            pub fn get_headers(&self) -> &[PrometheusHeader] {
                &self.headers
            }
            pub fn with_headers(&self, headers: Vec<PrometheusHeader>) -> Self {
                let mut new = self.clone();
                new.headers = headers;
                new
            }
            pub fn with_label_matcher_sets(&self, sets: Vec<String>) -> Self {
                let mut new = self.clone();
                new.label_matcher_sets = sets;
                new
            }
        }
    };
}

label_request_accessors!(PrometheusLabelNamesQueryRequest, |_req: &Self| "");
label_request_accessors!(PrometheusSeriesQueryRequest, |_req: &Self| "");

impl PrometheusLabelValuesQueryRequest {
    pub fn get_label_name(&self) -> &str {
        &self.label_name
    }
    pub fn get_start(&self) -> i64 {
        self.start
    }
    pub fn get_end(&self) -> i64 {
        self.end
    }
    pub fn get_start_or_default(&self) -> i64 {
        if self.start == 0 {
            MIN_TIME_MS
        } else {
            self.start
        }
    }
    pub fn get_end_or_default(&self) -> i64 {
        if self.end == 0 {
            MAX_TIME_MS
        } else {
            self.end
        }
    }
    pub fn get_label_matcher_sets(&self) -> &[String] {
        &self.label_matcher_sets
    }
    pub fn get_limit(&self) -> u64 {
        self.limit
    }
    pub fn get_headers(&self) -> &[PrometheusHeader] {
        &self.headers
    }
    pub fn with_headers(&self, headers: Vec<PrometheusHeader>) -> Self {
        let mut new = self.clone();
        new.headers = headers;
        new
    }
    pub fn with_label_matcher_sets(&self, sets: Vec<String>) -> Self {
        let mut new = self.clone();
        new.label_matcher_sets = sets;
        new
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum LabelsSeriesQueryRequest {
    LabelNames(PrometheusLabelNamesQueryRequest),
    LabelValues(PrometheusLabelValuesQueryRequest),
    Series(PrometheusSeriesQueryRequest),
}

impl LabelsSeriesQueryRequest {
    pub fn get_label_name(&self) -> &str {
        match self {
            Self::LabelNames(req) => req.get_label_name(),
            Self::LabelValues(req) => req.get_label_name(),
            Self::Series(req) => req.get_label_name(),
        }
    }
    pub fn get_start(&self) -> i64 {
        match self {
            Self::LabelNames(req) => req.get_start(),
            Self::LabelValues(req) => req.get_start(),
            Self::Series(req) => req.get_start(),
        }
    }
    pub fn get_end(&self) -> i64 {
        match self {
            Self::LabelNames(req) => req.get_end(),
            Self::LabelValues(req) => req.get_end(),
            Self::Series(req) => req.get_end(),
        }
    }
    pub fn get_start_or_default(&self) -> i64 {
        match self {
            Self::LabelNames(req) => req.get_start_or_default(),
            Self::LabelValues(req) => req.get_start_or_default(),
            Self::Series(req) => req.get_start_or_default(),
        }
    }
    pub fn get_end_or_default(&self) -> i64 {
        match self {
            Self::LabelNames(req) => req.get_end_or_default(),
            Self::LabelValues(req) => req.get_end_or_default(),
            Self::Series(req) => req.get_end_or_default(),
        }
    }
    pub fn get_label_matcher_sets(&self) -> &[String] {
        match self {
            Self::LabelNames(req) => req.get_label_matcher_sets(),
            Self::LabelValues(req) => req.get_label_matcher_sets(),
            Self::Series(req) => req.get_label_matcher_sets(),
        }
    }
    pub fn get_limit(&self) -> u64 {
        match self {
            Self::LabelNames(req) => req.get_limit(),
            Self::LabelValues(req) => req.get_limit(),
            Self::Series(req) => req.get_limit(),
        }
    }
    pub fn get_headers(&self) -> &[PrometheusHeader] {
        match self {
            Self::LabelNames(req) => req.get_headers(),
            Self::LabelValues(req) => req.get_headers(),
            Self::Series(req) => req.get_headers(),
        }
    }
    pub fn get_path(&self) -> &str {
        match self {
            Self::LabelNames(req) => &req.path,
            Self::LabelValues(req) => &req.path,
            Self::Series(req) => &req.path,
        }
    }
    pub fn with_headers(&self, headers: Vec<PrometheusHeader>) -> Self {
        match self {
            Self::LabelNames(req) => Self::LabelNames(req.with_headers(headers)),
            Self::LabelValues(req) => Self::LabelValues(req.with_headers(headers)),
            Self::Series(req) => Self::Series(req.with_headers(headers)),
        }
    }
    pub fn with_label_matcher_sets(&self, sets: Vec<String>) -> Self {
        match self {
            Self::LabelNames(req) => Self::LabelNames(req.with_label_matcher_sets(sets)),
            Self::LabelValues(req) => Self::LabelValues(req.with_label_matcher_sets(sets)),
            Self::Series(req) => Self::Series(req.with_label_matcher_sets(sets)),
        }
    }
    pub fn with_label_name(&self, name: &str) -> Result<Self, MiddlewareError> {
        match self {
            Self::LabelValues(req) => {
                let mut new = req.clone();
                if let Some((prefix, _)) = super::roundtrip::label_values_path_parts(&req.path) {
                    new.path = format!("{prefix}{}", label_values_path(name));
                }
                new.label_name = name.to_string();
                Ok(Self::LabelValues(new))
            }
            _ => Err(MiddlewareError::internal(
                "WithLabelName is not implemented",
            )),
        }
    }
}

pub fn label_values_path(name: &str) -> String {
    format!("/api/v1/label/{name}/values")
}

pub fn encode_labels_series_query_request_inner(
    req: &LabelsSeriesQueryRequest,
    preferred_format: &str,
    propagate_headers: &[String],
    ctx: Option<&CodecContext>,
) -> Result<http::Request<Vec<u8>>, MiddlewareError> {
    let mut params = BTreeMap::<String, Vec<String>>::new();
    let (path, start, end, limit, matchers) = match req {
        LabelsSeriesQueryRequest::LabelNames(req) => (
            &req.path,
            req.start,
            req.end,
            req.limit,
            &req.label_matcher_sets,
        ),
        LabelsSeriesQueryRequest::LabelValues(req) => (
            &req.path,
            req.start,
            req.end,
            req.limit,
            &req.label_matcher_sets,
        ),
        LabelsSeriesQueryRequest::Series(req) => (
            &req.path,
            req.start,
            req.end,
            req.limit,
            &req.label_matcher_sets,
        ),
    };
    if start != 0 {
        params.insert("start".to_string(), vec![encode_time(start)]);
    }
    if end != 0 {
        params.insert("end".to_string(), vec![encode_time(end)]);
    }
    if !matchers.is_empty() {
        params.insert("match[]".to_string(), matchers.clone());
    }
    if limit > 0 {
        params.insert("limit".to_string(), vec![limit.to_string()]);
    }
    let query = encode_query_pairs(params);
    let path = if path.is_empty() { "/" } else { path.as_str() };
    let mut extra_headers = http::HeaderMap::new();
    for header in req.get_headers() {
        if !propagate_headers
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(&header.name))
        {
            continue;
        }
        for value in &header.values {
            append_header(&mut extra_headers, &header.name, value);
        }
    }
    if let Some(ctx) = ctx {
        apply_context_headers(&mut extra_headers, ctx);
    }
    let (builder, body) = query_request_builder(path, &query);
    let mut request = builder
        .header("Accept", accept_header(preferred_format)?)
        .body(body)
        .map_err(|err| MiddlewareError::bad_data(err.to_string()))?;
    request.headers_mut().extend(extra_headers);
    Ok(request)
}

fn encode_metrics_query_response_inner(
    response: &CodecResponse,
    accept: &str,
) -> Result<(String, Vec<u8>), MiddlewareError> {
    encode_metrics_query_response(response.response(), accept)
}

fn encode_labels_series_query_response_inner(
    response: &CodecResponse,
    accept: &str,
    is_series: bool,
) -> Result<(String, Vec<u8>), MiddlewareError> {
    encode_labels_series_query_response(response.response(), accept, is_series)
}

pub fn decode_labels_series_query_request(
    req: &http::Request<Vec<u8>>,
) -> Result<LabelsSeriesQueryRequest, MiddlewareError> {
    let path = req.uri().path();
    let values = request_value_lists(req)?;
    let first_values = first_request_values(&values);
    let (start, end) = decode_labels_series_query_time_params(&first_values)?;
    let label_matcher_sets = values.get("match[]").cloned().unwrap_or_default();
    let limit = match first_values.get("limit").map(String::as_str) {
        None | Some("") => 0,
        Some(value) => value.parse::<u64>().map_err(|_| {
            MiddlewareError::bad_data(format!(
                "limit parameter must be greater than or equal to 0, got {value}"
            ))
        })?,
    };
    let headers = http_headers_to_prom(req.headers());
    if super::roundtrip::is_series_query(path) {
        Ok(LabelsSeriesQueryRequest::Series(
            PrometheusSeriesQueryRequest {
                path: path.to_string(),
                start,
                end,
                label_matcher_sets,
                id: 0,
                limit,
                headers,
            },
        ))
    } else if super::roundtrip::is_label_names_query(path) {
        Ok(LabelsSeriesQueryRequest::LabelNames(
            PrometheusLabelNamesQueryRequest {
                path: path.to_string(),
                start,
                end,
                label_matcher_sets,
                id: 0,
                limit,
                headers,
            },
        ))
    } else if let Some((_, label_name)) = super::roundtrip::label_values_path_parts(path) {
        Ok(LabelsSeriesQueryRequest::LabelValues(
            PrometheusLabelValuesQueryRequest {
                path: path.to_string(),
                label_name: label_name.to_string(),
                start,
                end,
                label_matcher_sets,
                id: 0,
                limit,
                headers,
            },
        ))
    } else {
        Err(MiddlewareError::bad_data(format!(
            "unknown labels or series query API endpoint {path}"
        )))
    }
}

pub fn decode_range_query_time_params(
    values: &BTreeMap<String, String>,
) -> Result<(i64, i64, i64), MiddlewareError> {
    let start = required_time(values, "start")?;
    let end = required_time(values, "end")?;
    if end < start {
        return Err(MiddlewareError::bad_data(
            "invalid parameter \"end\": end timestamp must not be before start time",
        ));
    }
    let step = required_duration(values, "step")?;
    if step <= 0 {
        return Err(MiddlewareError::bad_data(
            "invalid parameter \"step\": zero or negative query resolution step widths are not accepted. Try a positive integer",
        ));
    }
    if (end - start) / step > MAX_RESOLUTION_POINTS {
        return Err(MiddlewareError::bad_data(
            "exceeded maximum resolution of 11,000 points per timeseries. Try decreasing the query resolution (?step=XX)",
        ));
    }
    Ok((start, end, step))
}

pub fn decode_instant_query_time_params(
    values: &BTreeMap<String, String>,
) -> Result<i64, MiddlewareError> {
    match values.get("time") {
        Some(value) if !value.is_empty() => parse_time(value).map_err(|err| decorate(err, "time")),
        _ => Ok(chrono::Utc::now().timestamp_millis()),
    }
}

pub fn decode_labels_series_query_time_params(
    values: &BTreeMap<String, String>,
) -> Result<(i64, i64), MiddlewareError> {
    let start = optional_time(values, "start")?;
    let end = optional_time(values, "end")?;
    if end != 0 && end < start {
        return Err(MiddlewareError::bad_data(
            "invalid parameter \"end\": end timestamp must not be before start time",
        ));
    }
    Ok((start, end))
}

pub fn decode_metrics_query_request(
    req: &http::Request<Vec<u8>>,
    lookback_delta_ms: i64,
) -> Result<super::roundtrip::MetricsQueryRequest, MiddlewareError> {
    decode_metrics_query_request_with_headers(req, lookback_delta_ms, &[])
}

fn decode_metrics_query_request_with_headers(
    req: &http::Request<Vec<u8>>,
    lookback_delta_ms: i64,
    propagate_headers: &[String],
) -> Result<super::roundtrip::MetricsQueryRequest, MiddlewareError> {
    let values = request_value_lists(req)?;
    let first_values = first_request_values(&values);
    let path = req.uri().path().to_string();
    let headers = http_headers_to_prom(req.headers());
    if super::roundtrip::is_range_query(&path) {
        let (start, end, step) = decode_range_query_time_params(&first_values)?;
        let lookback_delta = decode_lookback_delta(&first_values, lookback_delta_ms)?;
        let query = first_values.get("query").cloned().unwrap_or_default();
        let expr = parse_query_expr(&query)?;
        let options = decode_request_options(req.headers(), propagate_headers)?;
        Ok(super::roundtrip::MetricsQueryRequest::Range(
            super::model_extra::PrometheusRangeQueryRequest::new(
                path,
                headers,
                start,
                end,
                step,
                lookback_delta,
                Some(expr),
                options,
                None,
                first_values.get("stats").cloned().unwrap_or_default(),
                values.get("explain").cloned().unwrap_or_default(),
            ),
        ))
    } else if super::roundtrip::is_instant_query(&path) {
        let time = decode_instant_query_time_params(&first_values)?;
        let lookback_delta = decode_lookback_delta(&first_values, lookback_delta_ms)?;
        let query = first_values.get("query").cloned().unwrap_or_default();
        let expr = parse_query_expr(&query)?;
        let options = decode_request_options(req.headers(), propagate_headers)?;
        Ok(super::roundtrip::MetricsQueryRequest::Instant(
            super::model_extra::PrometheusInstantQueryRequest::new(
                path,
                headers,
                time,
                lookback_delta,
                Some(expr),
                options,
                None,
                first_values.get("stats").cloned().unwrap_or_default(),
                values.get("explain").cloned().unwrap_or_default(),
            ),
        ))
    } else {
        Err(MiddlewareError::bad_data(format!(
            "unknown metrics query API endpoint {path}"
        )))
    }
}

pub fn encode_metrics_query_request(
    req: &super::roundtrip::MetricsQueryRequest,
    preferred_format: &str,
) -> Result<http::Request<Vec<u8>>, MiddlewareError> {
    encode_metrics_query_request_inner(req, preferred_format, &[], None)
}

pub fn encode_metrics_query_request_inner(
    req: &super::roundtrip::MetricsQueryRequest,
    preferred_format: &str,
    propagate_headers: &[String],
    ctx: Option<&CodecContext>,
) -> Result<http::Request<Vec<u8>>, MiddlewareError> {
    let (path, query) = match req {
        super::roundtrip::MetricsQueryRequest::Range(range) => {
            let query_text = range.get_query();
            let mut query = String::with_capacity(query_text.len() + query_text.len() / 4 + 160);
            push_query_param(&mut query, "end", &encode_time(range.end));
            for value in &range.explain {
                push_query_param(&mut query, "explain", value);
            }
            if range.lookback_delta != std::time::Duration::ZERO {
                push_query_param(
                    &mut query,
                    "lookback_delta",
                    &encode_duration(range.lookback_delta),
                );
            }
            push_query_param(&mut query, "query", &query_text);
            push_query_param(&mut query, "start", &encode_time(range.start));
            if !range.stats.is_empty() {
                push_query_param(&mut query, "stats", &range.stats);
            }
            push_query_param(&mut query, "step", &encode_duration_ms(range.step));
            (range.path.clone(), query)
        }
        super::roundtrip::MetricsQueryRequest::Instant(instant) => {
            let query_text = instant.get_query();
            let mut query = String::with_capacity(query_text.len() + query_text.len() / 4 + 128);
            for value in &instant.explain {
                push_query_param(&mut query, "explain", value);
            }
            if instant.lookback_delta != std::time::Duration::ZERO {
                push_query_param(
                    &mut query,
                    "lookback_delta",
                    &encode_duration(instant.lookback_delta),
                );
            }
            push_query_param(&mut query, "query", &query_text);
            if !instant.stats.is_empty() {
                push_query_param(&mut query, "stats", &instant.stats);
            }
            push_query_param(&mut query, "time", &encode_time(instant.time));
            (instant.path.clone(), query)
        }
        super::roundtrip::MetricsQueryRequest::RemoteRead(_) => {
            return Err(MiddlewareError::bad_data("unsupported request type"));
        }
    };
    let path = if path.is_empty() { "/" } else { path.as_str() };
    let mut extra_headers = http::HeaderMap::new();
    let options = req.get_options();
    if options.cache_disabled {
        append_header(&mut extra_headers, CACHE_CONTROL_HEADER, NO_STORE_VALUE);
    }
    if options.sharding_disabled {
        append_header(&mut extra_headers, TOTAL_SHARDS_CONTROL_HEADER, "0");
    }
    if options.total_shards > 0 {
        append_header(
            &mut extra_headers,
            TOTAL_SHARDS_CONTROL_HEADER,
            &options.total_shards.to_string(),
        );
    }
    for header in req.get_headers() {
        if !propagate_headers
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(&header.name))
        {
            continue;
        }
        for value in header.values {
            append_header(&mut extra_headers, &header.name, &value);
        }
    }
    if let Some(ctx) = ctx {
        apply_context_headers(&mut extra_headers, ctx);
    }
    let (builder, body) = query_request_builder(path, &query);
    let mut request = builder
        .header("Accept", accept_header(preferred_format)?)
        .body(body)
        .map_err(|err| MiddlewareError::bad_data(err.to_string()))?;
    request.headers_mut().extend(extra_headers);
    Ok(request)
}

fn encode_query_pairs(params: BTreeMap<String, Vec<String>>) -> String {
    let mut out = String::new();
    for (name, values) in &params {
        for value in values {
            push_query_param(&mut out, &go_query_escape(name), value);
        }
    }
    out
}

/// Appends `name=value` to a query string; `name` must already be escaped.
fn push_query_param(out: &mut String, name: &str, value: &str) {
    if !out.is_empty() {
        out.push('&');
    }
    out.push_str(name);
    out.push('=');
    go_query_escape_into(out, value);
}

fn go_query_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    go_query_escape_into(&mut out, value);
    out
}

fn go_query_escape_into(out: &mut String, value: &str) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let bytes = value.as_bytes();
    let mut start = 0;
    for (i, &byte) in bytes.iter().enumerate() {
        if matches!(byte, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~') {
            continue;
        }
        // Runs between escapes are ASCII: every non-ASCII byte is escaped.
        if let Ok(run) = std::str::from_utf8(&bytes[start..i]) {
            out.push_str(run);
        }
        if byte == b' ' {
            out.push('+');
        } else {
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0xf) as usize] as char);
        }
        start = i + 1;
    }
    if let Ok(run) = std::str::from_utf8(&bytes[start..]) {
        out.push_str(run);
    }
}

fn append_header(headers: &mut http::HeaderMap, name: &str, value: &str) {
    let Ok(name) = http::HeaderName::from_bytes(name.as_bytes()) else {
        return;
    };
    let Ok(value) = http::HeaderValue::from_bytes(value.as_bytes()) else {
        return;
    };
    headers.append(name, value);
}

fn apply_context_headers(headers: &mut http::HeaderMap, ctx: &CodecContext) {
    for (name, values) in &ctx.headers_to_propagate {
        for value in values {
            append_header(headers, name, value);
        }
    }
    if let Some(level) = &ctx.read_consistency {
        append_header(headers, READ_CONSISTENCY_HEADER, level);
    }
    if let Some(delay) = ctx.read_consistency_max_delay.filter(|d| !d.is_zero()) {
        append_header(
            headers,
            READ_CONSISTENCY_MAX_DELAY_HEADER,
            &go_duration_string(delay),
        );
    }
    if let Some(user_id) = &ctx.user_id {
        append_header(headers, ORG_ID_HEADER_NAME, user_id);
    }
}

fn go_duration_string(duration: Duration) -> String {
    super::errors::go_duration_string(duration)
}

pub fn decode_metrics_query_response(
    status: u16,
    headers: &http::HeaderMap,
    body: &[u8],
) -> Result<Response, MiddlewareError> {
    Codec::default().decode_metrics_query_response(status, headers, body)
}

impl Codec {
    pub fn decode_metrics_query_response(
        &self,
        status: u16,
        headers: &http::HeaderMap,
        body: &[u8],
    ) -> Result<Response, MiddlewareError> {
        let content_type = headers
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        if content_type.is_empty() {
            let message = String::from_utf8_lossy(body).to_string();
            return Err(match status {
                503 => MiddlewareError::from_api(super::roundtrip::APIError::new(
                    APIErrorType::Unavailable,
                    message,
                )),
                429 => MiddlewareError::from_api(super::roundtrip::APIError::new(
                    APIErrorType::TooManyRequests,
                    message,
                )),
                413 => MiddlewareError::from_api(super::roundtrip::APIError::new(
                    APIErrorType::TooLargeEntry,
                    message,
                )),
                500..=599 => MiddlewareError::from_api(super::roundtrip::APIError::new(
                    APIErrorType::Internal,
                    message,
                )),
                _ => MiddlewareError::from_api(super::roundtrip::APIError::new(
                    APIErrorType::Internal,
                    format!("unknown response content type '{content_type}'"),
                )),
            });
        }
        let start = Instant::now();
        let mut response = if content_type == codec_json::JSON_MIME_TYPE {
            let decoded = codec_json::decode_query_response(body).map_err(|err| {
                MiddlewareError::internal(format!("error decoding response: {err}"))
            })?;
            self.observe("decode", FORMAT_JSON, body.len(), start);
            Response::Prometheus(decoded)
        } else if content_type == codec_protobuf::PROTOBUF_CONTENT_TYPE {
            let decoded = codec_protobuf::decode_query_response(body).map_err(|err| {
                MiddlewareError::internal(format!("error decoding response: {err}"))
            })?;
            self.observe("decode", FORMAT_PROTOBUF, body.len(), start);
            Response::Prometheus(decoded)
        } else {
            return Err(MiddlewareError::internal(format!(
                "unknown response content type '{content_type}'"
            )));
        };
        if let Response::Prometheus(prometheus) = &response {
            if prometheus.status == "error" {
                return Err(MiddlewareError::from_api(super::roundtrip::APIError::new(
                    api_error_type_from_str(&prometheus.error_type),
                    prometheus.error.clone(),
                )));
            }
        }
        match &mut response {
            Response::Prometheus(response) => response.headers.extend(http_headers(headers)),
            Response::Labels(response) => response.headers.extend(http_headers(headers)),
            Response::Series(response) => response.headers.extend(http_headers(headers)),
        }
        Ok(response)
    }
}

pub fn decode_labels_series_query_response(
    status: u16,
    headers: &http::HeaderMap,
    body: &[u8],
    is_series: bool,
) -> Result<Response, MiddlewareError> {
    Codec::default().decode_labels_series_query_response(status, headers, body, is_series)
}

impl Codec {
    pub fn decode_labels_series_query_response(
        &self,
        status: u16,
        headers: &http::HeaderMap,
        body: &[u8],
        is_series: bool,
    ) -> Result<Response, MiddlewareError> {
        let content_type = headers
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        if content_type != codec_json::JSON_MIME_TYPE {
            let message = String::from_utf8_lossy(body).to_string();
            if content_type.is_empty() {
                return Err(match status {
                    503 => MiddlewareError::from_api(super::roundtrip::APIError::new(
                        APIErrorType::Unavailable,
                        message,
                    )),
                    429 => MiddlewareError::from_api(super::roundtrip::APIError::new(
                        APIErrorType::TooManyRequests,
                        message,
                    )),
                    413 => MiddlewareError::from_api(super::roundtrip::APIError::new(
                        APIErrorType::TooLargeEntry,
                        message,
                    )),
                    500..=599 => MiddlewareError::from_api(super::roundtrip::APIError::new(
                        APIErrorType::Internal,
                        message,
                    )),
                    _ => MiddlewareError::internal("unknown response content type ''"),
                });
            }
            return Err(MiddlewareError::internal(format!(
                "unknown response content type '{content_type}'"
            )));
        }
        let decode_err = |err| MiddlewareError::internal(format!("error decoding response: {err}"));
        let check_status = |status: &str, typ: &str, message: &str| {
            if status == "error" {
                Err(MiddlewareError::from_api(super::roundtrip::APIError::new(
                    api_error_type_from_str(typ),
                    message,
                )))
            } else {
                Ok(())
            }
        };
        let start = Instant::now();
        if is_series {
            let mut response = codec_json::decode_series_response(body).map_err(decode_err)?;
            self.observe("decode", FORMAT_JSON, body.len(), start);
            check_status(&response.status, &response.error_type, &response.error)?;
            response.headers = http_headers(headers);
            Ok(Response::Series(response))
        } else {
            let mut response = codec_json::decode_labels_response(body).map_err(decode_err)?;
            self.observe("decode", FORMAT_JSON, body.len(), start);
            check_status(&response.status, &response.error_type, &response.error)?;
            response.headers = http_headers(headers);
            Ok(Response::Labels(response))
        }
    }
}

pub fn encode_metrics_query_response(
    response: &Response,
    accept: &str,
) -> Result<(String, Vec<u8>), MiddlewareError> {
    let Response::Prometheus(response) = response else {
        return Err(MiddlewareError::internal("invalid response format"));
    };
    let (content_type, formatter) = negotiate_content_type(accept)?;
    let body = match formatter {
        FORMAT_JSON => codec_json::encode_query_response(response),
        FORMAT_PROTOBUF => codec_protobuf::encode_query_response(response),
        _ => Err("unknown response format".to_string()),
    }
    .map_err(MiddlewareError::internal)?;
    Ok((content_type, body))
}

pub fn encode_labels_series_query_response(
    response: &Response,
    accept: &str,
    is_series: bool,
) -> Result<(String, Vec<u8>), MiddlewareError> {
    let (content_type, formatter) = negotiate_content_type(accept)?;
    if formatter != FORMAT_JSON {
        return Err(MiddlewareError::internal(if is_series {
            "protobuf series encoding is not supported"
        } else {
            "protobuf labels encoding is not supported"
        }));
    }
    let body = match (is_series, response) {
        (false, Response::Labels(response)) => codec_json::encode_labels_response(response),
        (true, Response::Series(response)) => codec_json::encode_series_response(response),
        _ => return Err(MiddlewareError::internal("invalid response format")),
    }
    .map_err(MiddlewareError::internal)?;
    Ok((content_type, body))
}

pub fn negotiate_content_type(accept: &str) -> Result<(String, &'static str), MiddlewareError> {
    if accept.is_empty() {
        return Ok((codec_json::JSON_MIME_TYPE.to_string(), FORMAT_JSON));
    }
    let mut clauses = Vec::new();
    for part in accept.split(',') {
        let mut tokens = part.trim_matches(' ').split(';');
        let media = tokens.next().unwrap_or_default();
        let (typ, subtype) = media.split_once('/').unwrap_or((media, ""));
        let typ = typ.trim_matches(' ');
        let subtype = match subtype {
            "" if typ == "*" => "*",
            "" => continue,
            rest => match rest.split_once('/') {
                Some((value, "")) => value.trim_matches(' '),
                Some(_) => continue,
                None => rest.trim_matches(' '),
            },
        };
        let mut q = 1.0_f32;
        for param in tokens {
            if let Some((name, value)) = param.split_once('=') {
                if name.trim_matches(' ') != "q" || value.is_empty() {
                    continue;
                }
                let value = match value.split_once('=') {
                    Some((v, "")) => v,
                    Some(_) => continue,
                    None => value,
                };
                q = value.parse::<f32>().unwrap_or(0.0);
            }
        }
        clauses.push((typ, subtype, q));
    }
    // goautoneg's comparator isn't a total order: specificity can win even at a lower q.
    mimir_common::gosort::sort_by(&mut clauses, |a, b| {
        a.2 > b.2 || (a.0 != "*" && b.0 == "*") || (a.1 != "*" && b.1 == "*")
    });
    for (typ, subtype, _) in clauses {
        if (typ == "*" && subtype == "*")
            || (typ == "application" && (subtype == "json" || subtype == "*"))
        {
            return Ok((codec_json::JSON_MIME_TYPE.to_string(), FORMAT_JSON));
        }
        if typ == "application" && subtype == "vnd.mimir.queryresponse+protobuf" {
            return Ok((
                codec_protobuf::PROTOBUF_CONTENT_TYPE.to_string(),
                FORMAT_PROTOBUF,
            ));
        }
    }
    Err(MiddlewareError::from_api(super::roundtrip::APIError::new(
        APIErrorType::NotAcceptable,
        "none of the content types in the Accept header are supported",
    )))
}

pub fn merge_response(responses: &[Response]) -> Result<Response, MiddlewareError> {
    if responses.is_empty() {
        return Ok(Response::Prometheus(
            mimir_proto::queryrangepb::new_empty_prometheus_response(),
        ));
    }
    let mut warnings = Vec::new();
    let mut infos = Vec::new();
    let mut responses_with_timestamps = Vec::new();
    for response in responses {
        let Response::Prometheus(response) = response else {
            return Err(MiddlewareError::internal(format!(
                "error invalid response type: {response:?}, expected a Prometheus response"
            )));
        };
        if response.status != "success" {
            return Err(MiddlewareError::internal(
                "can't merge an unsuccessful response",
            ));
        }
        let data = response
            .data
            .as_ref()
            .ok_or_else(|| MiddlewareError::internal("can't merge response with no data"))?;
        if data.result_type != "matrix" {
            return Err(MiddlewareError::internal(format!(
                "can't merge result type '{}'",
                data.result_type
            )));
        }
        for warning in &response.warnings {
            if !warnings.contains(warning) {
                warnings.push(warning.clone());
            }
        }
        for info in &response.infos {
            if !infos.contains(info) {
                infos.push(info.clone());
            }
        }
        responses_with_timestamps.push((first_series_timestamp(response), data.result.clone()));
    }
    responses_with_timestamps.sort_by_key(|(timestamp, _)| *timestamp);
    let matrix = responses_with_timestamps
        .into_iter()
        .flat_map(|(_, streams)| streams)
        .collect();
    Ok(Response::Prometheus(PrometheusResponse {
        status: "success".to_string(),
        data: Some(mimir_proto::queryrangepb::PrometheusData {
            result_type: "matrix".to_string(),
            result: codec_json::merge_series_by_labels(matrix),
        }),
        error_type: String::new(),
        error: String::new(),
        headers: Vec::new(),
        warnings,
        infos,
        node_cost: Vec::new(),
    }))
}

/// Like `merge_response` but consumes the responses, moving series instead of cloning them.
pub fn merge_responses_owned(responses: Vec<Response>) -> Result<Response, MiddlewareError> {
    if responses.is_empty() {
        return Ok(Response::Prometheus(
            mimir_proto::queryrangepb::new_empty_prometheus_response(),
        ));
    }
    let mut warnings: Vec<String> = Vec::new();
    let mut infos: Vec<String> = Vec::new();
    let mut parts = Vec::with_capacity(responses.len());
    for response in responses {
        let Response::Prometheus(response) = response else {
            return Err(MiddlewareError::internal(format!(
                "error invalid response type: {response:?}, expected a Prometheus response"
            )));
        };
        if response.status != "success" {
            return Err(MiddlewareError::internal(
                "can't merge an unsuccessful response",
            ));
        }
        let timestamp = first_series_timestamp(&response);
        let PrometheusResponse {
            data,
            warnings: response_warnings,
            infos: response_infos,
            ..
        } = response;
        let data =
            data.ok_or_else(|| MiddlewareError::internal("can't merge response with no data"))?;
        if data.result_type != "matrix" {
            return Err(MiddlewareError::internal(format!(
                "can't merge result type '{}'",
                data.result_type
            )));
        }
        for warning in response_warnings {
            if !warnings.contains(&warning) {
                warnings.push(warning);
            }
        }
        for info in response_infos {
            if !infos.contains(&info) {
                infos.push(info);
            }
        }
        parts.push((timestamp, data.result));
    }
    let result = if parts.len() == 1 {
        let streams = parts.pop().map(|(_, streams)| streams).unwrap_or_default();
        let ordered = streams
            .windows(2)
            .all(|w| mimir_proto::compat::compare_label_adapters(&w[0].labels, &w[1].labels) < 0);
        if ordered {
            streams
        } else {
            codec_json::merge_series_by_labels(streams)
        }
    } else {
        parts.sort_by_key(|(timestamp, _)| *timestamp);
        let total = parts.iter().map(|(_, streams)| streams.len()).sum();
        let mut matrix = Vec::with_capacity(total);
        for (_, streams) in parts {
            matrix.extend(streams);
        }
        codec_json::merge_series_by_labels(matrix)
    };
    Ok(Response::Prometheus(PrometheusResponse {
        status: "success".to_string(),
        data: Some(mimir_proto::queryrangepb::PrometheusData {
            result_type: "matrix".to_string(),
            result,
        }),
        error_type: String::new(),
        error: String::new(),
        headers: Vec::new(),
        warnings,
        infos,
        node_cost: Vec::new(),
    }))
}

pub fn first_series_timestamp(response: &PrometheusResponse) -> i64 {
    let Some(data) = &response.data else {
        return -1;
    };
    let Some(stream) = data.result.first() else {
        return -1;
    };
    let mut timestamp = -1;
    if let Some(sample) = stream.samples.first() {
        timestamp = sample.timestamp_ms;
    }
    if let Some(histogram) = stream.histograms.first() {
        if timestamp == -1 || histogram.timestamp_ms < timestamp {
            timestamp = histogram.timestamp_ms;
        }
    }
    timestamp
}

pub fn api_error_type_from_str(error_type: &str) -> APIErrorType {
    match error_type {
        "timeout" => APIErrorType::Timeout,
        "canceled" => APIErrorType::Canceled,
        "execution" => APIErrorType::Exec,
        "bad_data" => APIErrorType::BadData,
        "unavailable" => APIErrorType::Unavailable,
        "not_found" => APIErrorType::NotFound,
        "too_many_requests" => APIErrorType::TooManyRequests,
        "too_large_entry" => APIErrorType::TooLargeEntry,
        "not_acceptable" => APIErrorType::NotAcceptable,
        "cost_limit" => APIErrorType::CostLimit,
        _ => APIErrorType::Internal,
    }
}

pub fn http_headers(headers: &http::HeaderMap) -> Vec<PrometheusHeader> {
    let mut values: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, value) in headers {
        values
            .entry(name.as_str().to_string())
            .or_default()
            .push(value.to_str().unwrap_or_default().to_string());
    }
    values
        .into_iter()
        .map(|(name, values)| PrometheusHeader { name, values })
        .collect()
}

pub fn http_headers_to_prom(headers: &http::HeaderMap) -> Vec<PrometheusHeader> {
    http_headers(headers)
}

fn request_value_lists(
    req: &http::Request<Vec<u8>>,
) -> Result<BTreeMap<String, Vec<String>>, MiddlewareError> {
    let body = std::str::from_utf8(req.body())
        .map_err(|err| MiddlewareError::bad_data(err.to_string()))?;
    let content_type = req
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let mut values: BTreeMap<String, Vec<String>> = BTreeMap::new();
    if !body.is_empty() && content_type.starts_with("application/x-www-form-urlencoded") {
        for (key, value) in url::form_urlencoded::parse(body.as_bytes()) {
            values
                .entry(key.into_owned())
                .or_default()
                .push(value.into_owned());
        }
    }
    if let Some(query) = req.uri().query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            values
                .entry(key.into_owned())
                .or_default()
                .push(value.into_owned());
        }
    }
    Ok(values)
}

fn first_request_values(values: &BTreeMap<String, Vec<String>>) -> BTreeMap<String, String> {
    values
        .iter()
        .map(|(name, values)| (name.clone(), values.first().cloned().unwrap_or_default()))
        .collect()
}

pub fn request_values(
    req: &http::Request<Vec<u8>>,
) -> Result<BTreeMap<String, String>, MiddlewareError> {
    Ok(first_request_values(&request_value_lists(req)?))
}

fn required_time(values: &BTreeMap<String, String>, name: &str) -> Result<i64, MiddlewareError> {
    let value = values.get(name).ok_or_else(|| {
        MiddlewareError::bad_data(format!("missing required parameter \"{name}\""))
    })?;
    if value.is_empty() {
        return Err(MiddlewareError::bad_data(format!(
            "missing required parameter \"{name}\""
        )));
    }
    parse_time(value).map_err(|err| decorate(err, name))
}

fn required_duration(
    values: &BTreeMap<String, String>,
    name: &str,
) -> Result<i64, MiddlewareError> {
    let value = values.get(name).ok_or_else(|| {
        MiddlewareError::bad_data(format!("missing required parameter \"{name}\""))
    })?;
    if value.is_empty() {
        return Err(MiddlewareError::bad_data(format!(
            "missing required parameter \"{name}\""
        )));
    }
    parse_duration_ms(value).map_err(|err| decorate(err, name))
}

fn optional_time(values: &BTreeMap<String, String>, name: &str) -> Result<i64, MiddlewareError> {
    match values.get(name) {
        Some(value) if !value.is_empty() => parse_time(value).map_err(|err| decorate(err, name)),
        _ => Ok(0),
    }
}

fn parse_time(value: &str) -> Result<i64, String> {
    if let Ok(seconds) = value.parse::<f64>() {
        let integral = seconds.trunc();
        let fraction = (seconds.fract() * 1000.0).round() / 1000.0;
        return Ok((integral * 1000.0 + fraction * 1000.0) as i64);
    }
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|time| time.timestamp_millis())
        .map_err(|_| format!("cannot parse \"{value}\" to a valid timestamp"))
}

fn parse_duration_ms(value: &str) -> Result<i64, String> {
    if let Ok(seconds) = value.parse::<f64>() {
        let millis = seconds * 1000.0;
        if millis > i64::MAX as f64 || millis < i64::MIN as f64 {
            return Err(format!(
                "cannot parse \"{value}\" to a valid duration. It overflows int64"
            ));
        }
        return Ok(millis as i64);
    }
    let invalid = || format!("cannot parse {value:?} to a valid duration");
    let mut rest = value;
    let mut millis = 0_i64;
    let mut previous_unit = i64::MAX;
    if rest.is_empty() {
        return Err(invalid());
    }
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        let (number, tail) = rest.split_at(digits);
        let amount: i64 = number.parse().map_err(|_| invalid())?;
        let (unit, tail) = tail.split_at(
            tail.find(|c: char| c.is_ascii_digit())
                .unwrap_or(tail.len()),
        );
        let multiplier = match unit {
            "y" => 31_536_000_000,
            "w" => 604_800_000,
            "d" => 86_400_000,
            "h" => 3_600_000,
            "m" => 60_000,
            "s" => 1_000,
            "ms" => 1,
            _ => return Err(invalid()),
        };
        if multiplier >= previous_unit {
            return Err(invalid());
        }
        previous_unit = multiplier;
        millis = millis
            .checked_add(amount.checked_mul(multiplier).ok_or_else(invalid)?)
            .ok_or_else(invalid)?;
        // model.ParseDuration is bounded by Go's signed nanosecond duration.
        if millis > i64::MAX / 1_000_000 {
            return Err(invalid());
        }
        rest = tail;
    }
    Ok(millis)
}

fn decode_lookback_delta(
    values: &BTreeMap<String, String>,
    default_ms: i64,
) -> Result<Duration, MiddlewareError> {
    match values.get("lookback_delta") {
        None => Ok(Duration::from_millis(default_ms.max(0) as u64)),
        Some(value) if value.is_empty() => Err(decorate(
            "cannot parse \"\" to a valid duration",
            "lookback_delta",
        )),
        Some(value) => {
            let parsed = parse_duration_ms(value).map_err(|err| decorate(err, "lookback_delta"))?;
            if parsed <= 0 {
                return Err(decorate(
                    format!("must be greater than 0, got {value}"),
                    "lookback_delta",
                ));
            }
            Ok(Duration::from_millis(parsed as u64))
        }
    }
}

/// Go strconv.ParseInt(s, 10, 32) error text.
///
/// ParseUint on the unsigned magnitude first decides between invalid syntax
/// and a range error, then ParseInt applies the requested bit size. The
/// magnitude is parsed as u64 so values above i64::MAX still produce the
/// "value out of range" text Go reports.
pub(crate) fn parse_int_32_error(raw: &str) -> Option<String> {
    fn syntax_error(raw: &str) -> Option<String> {
        Some(format!(
            "strconv.ParseInt: parsing {}: invalid syntax",
            mimir_promql::ast::go_quote(raw)
        ))
    }
    fn range_error(raw: &str) -> Option<String> {
        Some(format!(
            "strconv.ParseInt: parsing {}: value out of range",
            mimir_promql::ast::go_quote(raw)
        ))
    }
    let bytes = raw.as_bytes();
    let (negative, digits) = match bytes.first() {
        Some(b'+') => (false, &raw[1..]),
        Some(b'-') => (true, &raw[1..]),
        _ => (false, raw),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return syntax_error(raw);
    }
    let Ok(magnitude) = digits.parse::<u64>() else {
        return range_error(raw);
    };
    let in_i32_range = if negative {
        magnitude <= i32::MAX as u64 + 1
    } else {
        magnitude <= i32::MAX as u64
    };
    if !in_i32_range {
        return range_error(raw);
    }
    None
}

fn decode_request_options(
    headers: &http::HeaderMap,
    propagate_headers: &[String],
) -> Result<super::model_extra::RequestOptions, MiddlewareError> {
    let mut options = super::model_extra::RequestOptions {
        cache_disabled: super::generic_query_cache::has_no_store(headers),
        ..Default::default()
    };
    for value in headers.get_all(TOTAL_SHARDS_CONTROL_HEADER).iter() {
        let raw = value.to_str().unwrap_or_default();
        if let Some(error) = parse_int_32_error(raw) {
            return Err(MiddlewareError::bad_data(format!(
                "invalid {TOTAL_SHARDS_CONTROL_HEADER} header: {error}"
            )));
        }
        let shards = raw.parse::<i32>().map_err(|err| {
            MiddlewareError::bad_data(format!(
                "invalid {TOTAL_SHARDS_CONTROL_HEADER} header: {err}"
            ))
        })?;
        options.total_shards = shards;
        if shards < 1 {
            options.sharding_disabled = true;
        }
    }
    for name in propagate_headers {
        let values = headers
            .get_all(name.as_str())
            .iter()
            .filter_map(|value| value.to_str().ok().map(str::to_string))
            .collect::<Vec<_>>();
        if !values.is_empty() {
            options
                .propagated_headers
                .insert(canonical_header_name(name), values);
        }
    }
    Ok(options)
}

fn canonical_header_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut upper = true;
    for ch in name.chars() {
        if ch == '-' {
            out.push(ch);
            upper = true;
        } else if upper {
            out.extend(ch.to_uppercase());
            upper = false;
        } else {
            out.extend(ch.to_lowercase());
        }
    }
    out
}

fn parse_query_expr(query: &str) -> Result<mimir_promql::Expr, MiddlewareError> {
    let (expr, result) = mimir_promql::promqlext::parse_expr(query);
    result.map_err(|err| decorate(err.to_string(), "query"))?;
    expr.ok_or_else(|| MiddlewareError::bad_data("invalid parameter \"query\": no expression"))
}

fn decorate(error: impl std::fmt::Display, field: &str) -> MiddlewareError {
    MiddlewareError::bad_data(format!("invalid parameter \"{field}\": {error}"))
}

fn accept_header(preferred_format: &str) -> Result<String, MiddlewareError> {
    match preferred_format {
        FORMAT_JSON => Ok(codec_json::JSON_MIME_TYPE.to_string()),
        FORMAT_PROTOBUF => Ok(format!(
            "{},{}",
            codec_protobuf::PROTOBUF_CONTENT_TYPE,
            codec_json::JSON_MIME_TYPE
        )),
        other => Err(MiddlewareError::from(format!(
            "unknown query result response format '{other}'"
        ))),
    }
}

fn encode_time(timestamp_ms: i64) -> String {
    format_float(timestamp_ms as f64 / 1000.0)
}

fn encode_duration_ms(duration_ms: i64) -> String {
    format_float(duration_ms as f64 / 1000.0)
}

fn encode_duration(duration: std::time::Duration) -> String {
    format_float(duration.as_secs_f64())
}

fn format_float(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        value.to_string()
    }
}

pub fn merge_labels_responses(
    responses: &[PrometheusLabelsResponse],
) -> Result<PrometheusLabelsResponse, MiddlewareError> {
    let mut data = Vec::new();
    let mut warnings = Vec::new();
    let mut infos = Vec::new();
    for response in responses {
        if response.status != "success" {
            return Err(MiddlewareError::internal(
                "can't merge an unsuccessful response",
            ));
        }
        data.extend(response.data.clone());
        warnings.extend(response.warnings.clone());
        infos.extend(response.infos.clone());
    }
    data.sort();
    data.dedup();
    Ok(PrometheusLabelsResponse {
        status: "success".to_string(),
        data,
        error_type: String::new(),
        error: String::new(),
        headers: Vec::new(),
        warnings,
        infos,
    })
}

pub fn merge_series_responses(
    responses: &[PrometheusSeriesResponse],
) -> Result<PrometheusSeriesResponse, MiddlewareError> {
    let mut data: Vec<HashMap<String, String>> = Vec::new();
    for response in responses {
        if response.status != "success" {
            return Err(MiddlewareError::internal(
                "can't merge an unsuccessful response",
            ));
        }
        for series in &response.data {
            if !data.contains(series) {
                data.push(series.clone());
            }
        }
    }
    Ok(PrometheusSeriesResponse {
        status: "success".to_string(),
        data,
        error_type: String::new(),
        error: String::new(),
        headers: Vec::new(),
        warnings: Vec::new(),
        infos: Vec::new(),
    })
}

pub fn sample_stream_labels(stream: &SampleStream) -> Vec<String> {
    stream
        .labels
        .iter()
        .map(|label| format!("{}={}", label.name, label.value))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use mimir_proto::compat::LabelAdapter;
    use mimir_proto::cortexpb::FloatSample;
    use mimir_proto::queryrangepb::PrometheusData;

    use super::super::model_extra::{PrometheusInstantQueryRequest, PrometheusRangeQueryRequest};
    use super::super::roundtrip::{MetricsQueryRequest, PrometheusLabelsResponse};

    fn stream(labels: &[(&str, &str)], samples: &[(i64, f64)]) -> SampleStream {
        SampleStream {
            labels: labels
                .iter()
                .map(|(name, value)| LabelAdapter {
                    name: name.to_string(),
                    value: value.to_string(),
                })
                .collect(),
            samples: samples
                .iter()
                .map(|(timestamp_ms, value)| FloatSample {
                    value: *value,
                    timestamp_ms: *timestamp_ms,
                })
                .collect(),
            histograms: Vec::new(),
        }
    }

    fn matrix(result: Vec<SampleStream>) -> Response {
        Response::Prometheus(PrometheusResponse {
            status: "success".to_string(),
            data: Some(PrometheusData {
                result_type: "matrix".to_string(),
                result,
            }),
            ..Default::default()
        })
    }

    fn matrix_with(result: Vec<SampleStream>, warnings: &[&str], infos: &[&str]) -> Response {
        let Response::Prometheus(mut response) = matrix(result) else {
            unreachable!()
        };
        response.warnings = warnings.iter().map(|w| w.to_string()).collect();
        response.infos = infos.iter().map(|w| w.to_string()).collect();
        Response::Prometheus(response)
    }

    fn assert_merge_parity(responses: Vec<Response>) {
        assert_eq!(
            format!("{:?}", merge_responses_owned(responses.clone())),
            format!("{:?}", merge_response(&responses)),
        );
    }

    #[test]
    fn merge_responses_owned_matches_merge_response() {
        assert_merge_parity(Vec::new());
        assert_merge_parity(vec![matrix(Vec::new())]);
        assert_merge_parity(vec![matrix_with(
            vec![
                stream(&[("a", "1")], &[(1, 1.0), (2, 2.0)]),
                stream(&[("a", "2")], &[(1, 1.0)]),
            ],
            &["w", "w"],
            &["i"],
        )]);
        assert_merge_parity(vec![matrix(vec![
            stream(&[("b", "1")], &[(1, 1.0)]),
            stream(&[("a", "1")], &[(1, 1.0)]),
            stream(&[("b", "1")], &[(2, 1.0)]),
        ])]);
        assert_merge_parity(vec![
            matrix_with(
                vec![stream(&[("a", "1")], &[(10, 1.0), (20, 2.0)])],
                &["w1"],
                &["i1"],
            ),
            matrix_with(
                vec![
                    stream(&[("a", "1")], &[(1, 0.5), (2, 0.6)]),
                    stream(&[("b", "1")], &[(5, 5.0)]),
                ],
                &["w2", "w1"],
                &["i1", "i2"],
            ),
            matrix_with(
                vec![stream(&[("a", "1")], &[(20, 2.0), (30, 3.0)])],
                &[],
                &[],
            ),
            matrix(Vec::new()),
        ]);
    }

    #[test]
    fn merge_responses_owned_single_response_keeps_series() {
        let merged = merge_responses_owned(vec![matrix_with(
            vec![
                stream(&[("a", "1")], &[(1, 1.0), (2, 2.0)]),
                stream(&[("a", "2")], &[(1, 1.0)]),
            ],
            &["w", "w"],
            &[],
        )])
        .unwrap();
        let Response::Prometheus(merged) = merged else {
            panic!("expected a prometheus response");
        };
        assert_eq!(merged.warnings, vec!["w".to_string()]);
        let data = merged.data.unwrap();
        assert_eq!(data.result_type, "matrix");
        assert_eq!(data.result.len(), 2);
        assert_eq!(data.result[0].samples.len(), 2);
    }

    #[test]
    fn merge_responses_owned_rejects_invalid_input() {
        let failed = PrometheusResponse {
            status: "error".to_string(),
            ..Default::default()
        };
        let vector = Response::Prometheus(PrometheusResponse {
            status: "success".to_string(),
            data: Some(PrometheusData {
                result_type: "vector".to_string(),
                result: Vec::new(),
            }),
            ..Default::default()
        });
        let no_data = Response::Prometheus(PrometheusResponse {
            status: "success".to_string(),
            ..Default::default()
        });
        for responses in [
            vec![Response::Prometheus(failed)],
            vec![vector],
            vec![no_data],
            vec![
                matrix(Vec::new()),
                Response::Labels(PrometheusLabelsResponse::default()),
            ],
        ] {
            let owned = merge_responses_owned(responses.clone());
            assert!(owned.is_err());
            assert_eq!(
                format!("{owned:?}"),
                format!("{:?}", merge_response(&responses))
            );
        }
    }

    fn old_query_string(params: BTreeMap<String, Vec<String>>) -> String {
        encode_query_pairs(params)
    }

    fn request_target(req: &http::Request<Vec<u8>>) -> (String, Vec<u8>) {
        (req.uri().to_string(), req.body().clone())
    }

    #[test]
    fn range_request_query_is_sorted_and_escaped() {
        let range = PrometheusRangeQueryRequest {
            path: "/api/v1/query_range".to_string(),
            start: 1_000,
            end: 61_500,
            step: 15_000,
            lookback_delta: Duration::from_millis(1500),
            stats: "all & ~x y".to_string(),
            explain: vec!["a b".to_string(), "ü/é".to_string()],
            ..Default::default()
        };
        let encoded =
            encode_metrics_query_request(&MetricsQueryRequest::Range(range.clone()), "json")
                .unwrap();
        let mut params = BTreeMap::<String, Vec<String>>::new();
        params.insert("start".to_string(), vec![encode_time(range.start)]);
        params.insert("end".to_string(), vec![encode_time(range.end)]);
        params.insert("step".to_string(), vec![encode_duration_ms(range.step)]);
        params.insert("query".to_string(), vec![range.get_query()]);
        params.insert(
            "lookback_delta".to_string(),
            vec![encode_duration(range.lookback_delta)],
        );
        params.insert("stats".to_string(), vec![range.stats.clone()]);
        params.insert("explain".to_string(), range.explain.clone());
        let query = old_query_string(params);
        let (builder, body) = query_request_builder("/api/v1/query_range", &query);
        let expected = builder.body(body).unwrap();
        assert_eq!(request_target(&encoded), request_target(&expected));
        assert!(query.starts_with("end="));
        assert!(query.contains("&explain=a+b&explain=%C3%BC%2F%C3%A9&lookback_delta="));
        assert!(query.contains("&stats=all+%26+~x+y&"));
    }

    #[test]
    fn instant_request_query_is_sorted_and_escaped() {
        for (lookback, stats, explain) in [
            (Duration::ZERO, "", Vec::new()),
            (Duration::from_secs(300), "all", vec!["x=y".to_string()]),
        ] {
            let instant = PrometheusInstantQueryRequest {
                path: "/api/v1/query".to_string(),
                time: 123_456,
                lookback_delta: lookback,
                stats: stats.to_string(),
                explain: explain.clone(),
                ..Default::default()
            };
            let encoded = encode_metrics_query_request(
                &MetricsQueryRequest::Instant(instant.clone()),
                "json",
            )
            .unwrap();
            let mut params = BTreeMap::<String, Vec<String>>::new();
            params.insert("time".to_string(), vec![encode_time(instant.time)]);
            params.insert("query".to_string(), vec![instant.get_query()]);
            if lookback != Duration::ZERO {
                params.insert(
                    "lookback_delta".to_string(),
                    vec![encode_duration(lookback)],
                );
            }
            if !stats.is_empty() {
                params.insert("stats".to_string(), vec![stats.to_string()]);
            }
            if !explain.is_empty() {
                params.insert("explain".to_string(), explain.clone());
            }
            let (builder, body) = query_request_builder("/api/v1/query", &old_query_string(params));
            let expected = builder.body(body).unwrap();
            assert_eq!(request_target(&encoded), request_target(&expected));
        }
    }

    #[test]
    fn go_query_escape_matches_reference() {
        let reference = |value: &str| {
            let mut out = String::new();
            for byte in value.bytes() {
                match byte {
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                        out.push(byte as char)
                    }
                    b' ' => out.push('+'),
                    _ => out.push_str(&format!("%{byte:02X}")),
                }
            }
            out
        };
        let mut seed = 5u64;
        let mut values = vec![
            String::new(),
            "plain-text_1.~".to_string(),
            "sum(rate(http_requests_total{job=\"a b\"}[5m])) by (le)".to_string(),
            "héllo wörld ✓ \u{1F600} +&=%".to_string(),
        ];
        for _ in 0..500 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let len = (seed >> 60) as usize;
            let text: String = (0..len)
                .map(|i| {
                    seed = seed
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(i as u64 + 1);
                    char::from_u32(((seed >> 40) % 0x3000) as u32).unwrap_or('x')
                })
                .collect();
            values.push(text);
        }
        for value in values {
            assert_eq!(go_query_escape(&value), reference(&value), "{value:?}");
        }
    }
}
