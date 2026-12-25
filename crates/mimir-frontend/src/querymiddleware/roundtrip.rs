//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/roundtrip.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use http::HeaderMap;
use mimir_promql::promqlext::parse_expr;
use mimir_promql::Expr;
use mimir_proto::queryrangepb::{PrometheusHeader, PrometheusResponse};

use super::model_extra::{
    PrometheusInstantQueryRequest, PrometheusRangeQueryRequest, RequestOptions,
};

pub const QUERY_RANGE_PATH_SUFFIX: &str = "/api/v1/query_range";
pub const INSTANT_QUERY_PATH_SUFFIX: &str = "/api/v1/query";
pub const CARDINALITY_LABEL_NAMES_PATH_SUFFIX: &str = "/api/v1/cardinality/label_names";
pub const CARDINALITY_LABEL_VALUES_PATH_SUFFIX: &str = "/api/v1/cardinality/label_values";
pub const CARDINALITY_ACTIVE_SERIES_PATH_SUFFIX: &str = "/api/v1/cardinality/active_series";
pub const CARDINALITY_ACTIVE_NATIVE_HISTOGRAM_METRICS_PATH_SUFFIX: &str =
    "/api/v1/cardinality/active_native_histogram_metrics";
pub const LABEL_NAMES_PATH_SUFFIX: &str = "/api/v1/labels";
pub const REMOTE_READ_PATH_SUFFIX: &str = "/api/v1/read";
pub const SERIES_PATH_SUFFIX: &str = "/api/v1/series";

pub const QUERY_TYPE_INSTANT: &str = "query";
pub const QUERY_TYPE_RANGE: &str = "query_range";
pub const QUERY_TYPE_REMOTE_READ: &str = "remote_read";
pub const QUERY_TYPE_CARDINALITY: &str = "cardinality";
pub const QUERY_TYPE_LABELS: &str = "label_names_and_values";
pub const QUERY_TYPE_ACTIVE_SERIES: &str = "active_series";
pub const QUERY_TYPE_ACTIVE_NATIVE_HISTOGRAM_METRICS: &str = "active_native_histogram_metrics";
pub const QUERY_TYPE_OTHER: &str = "other";

pub const FORMAT_JSON: &str = "json";
pub const FORMAT_PROTOBUF: &str = "protobuf";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryDetails {
    pub start: i64,
    pub end: i64,
    pub min_t: i64,
    pub max_t: i64,
    pub step_ms: i64,
    pub lookback_delta: Duration,
    pub response_series_count: usize,
    pub response_samples_count: usize,
}

impl Default for QueryDetails {
    fn default() -> Self {
        Self {
            start: 0,
            end: 0,
            min_t: 0,
            max_t: 0,
            step_ms: 0,
            lookback_delta: Duration::ZERO,
            response_series_count: 0,
            response_samples_count: 0,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Cancellation {
    parent: Option<Arc<Cancellation>>,
    cause: Arc<parking_lot::Mutex<Option<String>>>,
    notify: Arc<tokio::sync::Notify>,
}

impl Cancellation {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self, cause: impl Into<String>) {
        let mut state = self.cause.lock();
        if state.is_none() {
            *state = Some(cause.into());
            drop(state);
            self.notify.notify_waiters();
        }
    }

    /// Resolves once this token or any of its parents is cancelled (Go `<-ctx.Done()`).
    pub async fn cancelled(&self) {
        let chain: Vec<&Cancellation> =
            std::iter::successors(Some(self), |c| c.parent.as_deref()).collect();
        loop {
            let mut waits: Vec<_> = chain
                .iter()
                .map(|c| Box::pin(c.notify.notified()))
                .collect();
            for wait in &mut waits {
                wait.as_mut().enable();
            }
            if self.is_cancelled() {
                return;
            }
            futures::future::select_all(waits).await;
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cause().is_some()
    }

    pub fn cause(&self) -> Option<String> {
        self.cause
            .lock()
            .clone()
            .or_else(|| self.parent.as_ref().and_then(|p| p.cause()))
    }

    pub(super) fn child_of(parent: Option<&Self>) -> Self {
        Self {
            parent: parent.cloned().map(Arc::new),
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Context {
    pub tenant_ids: Vec<String>,
    pub query_details: Option<Arc<parking_lot::Mutex<QueryDetails>>>,
    pub request_hints: Option<super::model_extra::Hints>,
    pub read_consistency: Option<String>,
    pub read_consistency_max_delay: Option<Duration>,
    pub cancellation: Option<Cancellation>,
    values: Arc<HashMap<&'static str, Arc<dyn std::any::Any + Send + Sync>>>,
}

impl Context {
    pub fn background() -> Self {
        Self::default()
    }

    pub fn with_tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant_ids = vec![tenant.into()];
        self
    }

    pub fn with_tenants(mut self, tenants: Vec<String>) -> Self {
        self.tenant_ids = tenants;
        self
    }

    pub fn with_query_details(mut self, details: Arc<parking_lot::Mutex<QueryDetails>>) -> Self {
        self.query_details = Some(details);
        self
    }

    pub fn with_cancellation(mut self, cancellation: Cancellation) -> Self {
        self.cancellation = Some(cancellation);
        self
    }

    pub fn cancel_cause(&self) -> Option<String> {
        self.cancellation.as_ref().and_then(Cancellation::cause)
    }

    pub fn with_value<T: Send + Sync + 'static>(mut self, key: &'static str, value: T) -> Self {
        let mut values = (*self.values).clone();
        values.insert(key, Arc::new(value));
        self.values = Arc::new(values);
        self
    }

    pub fn value<T: Send + Sync + 'static>(&self, key: &'static str) -> Option<Arc<T>> {
        self.values
            .get(key)
            .and_then(|value| value.clone().downcast::<T>().ok())
    }
}

pub fn tenant_ids(ctx: &Context) -> std::result::Result<Vec<String>, MiddlewareError> {
    if ctx.tenant_ids.is_empty() {
        Err(MiddlewareError::bad_data("no org id"))
    } else {
        Ok(ctx.tenant_ids.clone())
    }
}

pub fn join_tenant_ids(ids: &[String]) -> String {
    ids.join("|")
}

pub fn split_tenant_ids(ids: &str) -> Vec<String> {
    ids.split('|').map(str::to_string).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum APIErrorType {
    None,
    Timeout,
    Canceled,
    Exec,
    BadData,
    Internal,
    Unavailable,
    NotFound,
    TooManyRequests,
    TooLargeEntry,
    NotAcceptable,
    CostLimit,
}

impl APIErrorType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Timeout => "timeout",
            Self::Canceled => "canceled",
            Self::Exec => "execution",
            Self::BadData => "bad_data",
            Self::Internal => "internal",
            Self::Unavailable => "unavailable",
            Self::NotFound => "not_found",
            Self::TooManyRequests => "too_many_requests",
            Self::TooLargeEntry => "too_large_entry",
            Self::NotAcceptable => "not_acceptable",
            Self::CostLimit => "cost_limit",
        }
    }

    pub fn status_code(self) -> u16 {
        match self {
            Self::BadData => 400,
            Self::Exec | Self::CostLimit => 422,
            Self::Canceled => 499,
            Self::Timeout | Self::Unavailable => 503,
            Self::NotFound => 404,
            Self::TooManyRequests => 429,
            Self::TooLargeEntry => 413,
            Self::NotAcceptable => 406,
            _ => 500,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct APIError {
    pub error_type: APIErrorType,
    pub message: String,
}

impl APIError {
    pub fn new(error_type: APIErrorType, message: impl Into<String>) -> Self {
        Self {
            error_type,
            message: message.into(),
        }
    }

    pub fn status_code(&self) -> u16 {
        self.error_type.status_code()
    }
}

impl std::fmt::Display for APIError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for APIError {}

#[derive(Clone, Debug, Default)]
pub struct MiddlewareError {
    pub api_error: Option<APIError>,
    pub message: String,
}

impl MiddlewareError {
    pub fn bad_data(message: impl Into<String>) -> Self {
        Self {
            api_error: Some(APIError::new(APIErrorType::BadData, message)),
            message: String::new(),
        }
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            api_error: Some(APIError::new(APIErrorType::Internal, message)),
            message: String::new(),
        }
    }

    pub fn from_api(api_error: APIError) -> Self {
        Self {
            api_error: Some(api_error),
            message: String::new(),
        }
    }

    pub fn type_for_error(self, fallback: APIErrorType) -> APIErrorType {
        self.api_error
            .as_ref()
            .map(|e| e.error_type)
            .unwrap_or(fallback)
    }

    pub fn into_api_error(self, fallback: APIErrorType) -> APIError {
        self.api_error
            .unwrap_or_else(|| APIError::new(fallback, self.message))
    }
}

impl std::fmt::Display for MiddlewareError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(err) = &self.api_error {
            write!(f, "{}", err.message)
        } else {
            f.write_str(&self.message)
        }
    }
}

impl std::error::Error for MiddlewareError {}

impl From<APIError> for MiddlewareError {
    fn from(value: APIError) -> Self {
        Self::from_api(value)
    }
}

impl From<String> for MiddlewareError {
    fn from(value: String) -> Self {
        Self {
            api_error: None,
            message: value,
        }
    }
}

impl From<&str> for MiddlewareError {
    fn from(value: &str) -> Self {
        Self::from(value.to_string())
    }
}

pub type Result<T, E = MiddlewareError> = std::result::Result<T, E>;
pub type MiddlewareResult<T> = std::result::Result<T, MiddlewareError>;
pub type HandlerResult = Result<Response>;

#[derive(Clone, Debug)]
pub enum MetricsQueryRequest {
    Range(PrometheusRangeQueryRequest),
    Instant(PrometheusInstantQueryRequest),
    RemoteRead(RemoteReadQueryRequest),
}

#[derive(Clone, Debug, Default)]
pub struct RemoteReadQueryRequest {
    pub path: String,
    pub headers: Vec<PrometheusHeader>,
    pub start: i64,
    pub end: i64,
    pub query: String,
    pub matchers: Vec<(i32, String, String)>,
}

impl MetricsQueryRequest {
    pub fn get_id(&self) -> i64 {
        match self {
            Self::Range(r) => r.id,
            Self::Instant(r) => r.id,
            Self::RemoteRead(_) => 0,
        }
    }

    pub fn get_path(&self) -> String {
        match self {
            Self::Range(r) => r.path.clone(),
            Self::Instant(r) => r.path.clone(),
            Self::RemoteRead(r) => r.path.clone(),
        }
    }

    pub fn get_headers(&self) -> Vec<PrometheusHeader> {
        match self {
            Self::Range(r) => r.headers.clone(),
            Self::Instant(r) => r.headers.clone(),
            Self::RemoteRead(r) => r.headers.clone(),
        }
    }

    pub fn get_start(&self) -> i64 {
        match self {
            Self::Range(r) => r.start,
            Self::Instant(r) => r.time,
            Self::RemoteRead(r) => r.start,
        }
    }

    pub fn get_end(&self) -> i64 {
        match self {
            Self::Range(r) => r.end,
            Self::Instant(r) => r.time,
            Self::RemoteRead(r) => r.end,
        }
    }

    pub fn get_step(&self) -> i64 {
        match self {
            Self::Range(r) => r.step,
            _ => 0,
        }
    }

    pub fn get_query(&self) -> String {
        match self {
            Self::Range(r) => r.get_query(),
            Self::Instant(r) => r.get_query(),
            Self::RemoteRead(r) => r.query.clone(),
        }
    }

    pub fn get_cloned_parsed_query(&self) -> Result<Expr, MiddlewareError> {
        match self {
            Self::Range(r) => r.get_cloned_parsed_query().map_err(MiddlewareError::from),
            Self::Instant(r) => r.get_cloned_parsed_query().map_err(MiddlewareError::from),
            Self::RemoteRead(_) => Err(MiddlewareError::bad_data(
                "remote read requests have no PromQL expression",
            )),
        }
    }

    pub fn get_min_t(&self) -> i64 {
        match self {
            Self::Range(r) => {
                if r.min_t == 0 {
                    let mut clone = r.clone();
                    clone.update_min_max_t();
                    clone.min_t
                } else {
                    r.min_t
                }
            }
            Self::Instant(r) => {
                if r.min_t == 0 {
                    let mut clone = r.clone();
                    clone.update_min_max_t();
                    clone.min_t
                } else {
                    r.min_t
                }
            }
            Self::RemoteRead(r) => r.start,
        }
    }

    pub fn get_max_t(&self) -> i64 {
        match self {
            Self::Range(r) => {
                if r.max_t == 0 {
                    let mut clone = r.clone();
                    clone.update_min_max_t();
                    clone.max_t
                } else {
                    r.max_t
                }
            }
            Self::Instant(r) => {
                if r.max_t == 0 {
                    let mut clone = r.clone();
                    clone.update_min_max_t();
                    clone.max_t
                } else {
                    r.max_t
                }
            }
            Self::RemoteRead(r) => r.end,
        }
    }

    pub fn get_options(&self) -> RequestOptions {
        match self {
            Self::Range(r) => r.options.clone(),
            Self::Instant(r) => r.options.clone(),
            Self::RemoteRead(_) => RequestOptions::default(),
        }
    }

    pub fn get_hints(&self) -> Option<super::model_extra::Hints> {
        match self {
            Self::Range(r) => r.hints.clone(),
            Self::Instant(r) => r.hints.clone(),
            Self::RemoteRead(_) => None,
        }
    }

    pub fn get_lookback_delta(&self) -> Duration {
        match self {
            Self::Range(r) => r.lookback_delta,
            Self::Instant(r) => r.lookback_delta,
            Self::RemoteRead(_) => Duration::ZERO,
        }
    }

    pub fn get_explain(&self) -> Vec<String> {
        match self {
            Self::Range(r) => r.explain.clone(),
            Self::Instant(r) => r.explain.clone(),
            Self::RemoteRead(_) => Vec::new(),
        }
    }

    pub fn with_start_end(&self, start: i64, end: i64) -> Result<Self, MiddlewareError> {
        Ok(match self {
            Self::Range(r) => Self::Range(r.with_start_end(start, end)),
            Self::Instant(r) => Self::Instant(r.with_start_end(start, end)),
            Self::RemoteRead(r) => {
                let mut clone = r.clone();
                clone.start = start;
                clone.end = end;
                Self::RemoteRead(clone)
            }
        })
    }

    pub fn with_query(&self, query: &str) -> Result<Self, MiddlewareError> {
        Ok(match self {
            Self::Range(r) => Self::Range(r.with_query(query).map_err(MiddlewareError::from)?),
            Self::Instant(r) => Self::Instant(r.with_query(query).map_err(MiddlewareError::from)?),
            Self::RemoteRead(r) => {
                let mut clone = r.clone();
                clone.query = query.to_string();
                Self::RemoteRead(clone)
            }
        })
    }

    pub fn with_headers(&self, headers: Vec<PrometheusHeader>) -> Result<Self, MiddlewareError> {
        Ok(match self {
            Self::Range(r) => Self::Range(r.with_headers(headers)),
            Self::Instant(r) => Self::Instant(r.with_headers(headers)),
            Self::RemoteRead(r) => {
                let mut clone = r.clone();
                clone.headers = headers;
                Self::RemoteRead(clone)
            }
        })
    }

    pub fn with_expr(&self, expr: Expr) -> Result<Self, MiddlewareError> {
        Ok(match self {
            Self::Range(r) => Self::Range(r.with_expr(expr)),
            Self::Instant(r) => Self::Instant(r.with_expr(expr)),
            Self::RemoteRead(_) => {
                return Err(MiddlewareError::internal(
                    "remote read doesn't support query expressions",
                ))
            }
        })
    }

    pub fn with_total_queries_hint(&self, total: i32) -> Result<Self, MiddlewareError> {
        Ok(match self {
            Self::Range(r) => Self::Range(r.with_total_queries_hint(total)),
            Self::Instant(r) => Self::Instant(r.with_total_queries_hint(total)),
            Self::RemoteRead(_) => self.clone(),
        })
    }

    pub fn with_estimated_series_count_hint(&self, count: u64) -> Result<Self, MiddlewareError> {
        Ok(match self {
            Self::Range(r) => Self::Range(r.with_estimated_series_count_hint(count)),
            Self::Instant(r) => Self::Instant(r.with_estimated_series_count_hint(count)),
            Self::RemoteRead(_) => self.clone(),
        })
    }
}

impl From<PrometheusRangeQueryRequest> for MetricsQueryRequest {
    fn from(value: PrometheusRangeQueryRequest) -> Self {
        Self::Range(value)
    }
}

impl From<PrometheusInstantQueryRequest> for MetricsQueryRequest {
    fn from(value: PrometheusInstantQueryRequest) -> Self {
        Self::Instant(value)
    }
}

pub trait MetricsQueryHandler: Send + Sync {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult;
}

impl<F> MetricsQueryHandler for F
where
    F: Fn(&Context, &MetricsQueryRequest) -> HandlerResult + Send + Sync,
{
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        self(ctx, req)
    }
}

pub trait MetricsQueryMiddleware: Send + Sync {
    fn wrap(&self, next: Arc<dyn MetricsQueryHandler>) -> Arc<dyn MetricsQueryHandler>;
}

pub type MetricsQueryMiddlewareFn =
    Arc<dyn Fn(Arc<dyn MetricsQueryHandler>) -> Arc<dyn MetricsQueryHandler> + Send + Sync>;

pub struct MetricsQueryMiddlewareFunc(pub MetricsQueryMiddlewareFn);

impl MetricsQueryMiddleware for MetricsQueryMiddlewareFunc {
    fn wrap(&self, next: Arc<dyn MetricsQueryHandler>) -> Arc<dyn MetricsQueryHandler> {
        (self.0)(next)
    }
}

pub fn merge_metrics_query_middlewares(
    middlewares: &[Arc<dyn MetricsQueryMiddleware>],
) -> Arc<dyn MetricsQueryMiddleware> {
    let middlewares = middlewares.to_vec();
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |mut next| {
        for middleware in middlewares.iter().rev() {
            next = middleware.wrap(next);
        }
        next
    })))
}

pub fn new_empty_prometheus_response() -> Response {
    Response::Prometheus(mimir_proto::queryrangepb::new_empty_prometheus_response())
}

#[derive(Clone, Debug)]
pub enum Response {
    Prometheus(PrometheusResponse),
    Labels(PrometheusLabelsResponse),
    Series(PrometheusSeriesResponse),
}

impl Response {
    pub fn get_prometheus_response(&self) -> Option<&PrometheusResponse> {
        match self {
            Self::Prometheus(response) => Some(response),
            _ => None,
        }
    }

    pub fn get_headers(&self) -> Vec<PrometheusHeader> {
        match self {
            Self::Prometheus(response) => response.headers.clone(),
            Self::Labels(response) => response.headers.clone(),
            Self::Series(response) => response.headers.clone(),
        }
    }

    pub fn close(&self) {}
}

#[derive(Clone, Debug, Default)]
pub struct PrometheusLabelsResponse {
    pub status: String,
    pub data: Vec<String>,
    pub error_type: String,
    pub error: String,
    pub headers: Vec<PrometheusHeader>,
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct PrometheusSeriesResponse {
    pub status: String,
    pub data: Vec<HashMap<String, String>>,
    pub error_type: String,
    pub error: String,
    pub headers: Vec<PrometheusHeader>,
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
}

pub fn is_range_query(path: &str) -> bool {
    path.ends_with(QUERY_RANGE_PATH_SUFFIX)
}

pub fn is_instant_query(path: &str) -> bool {
    path.ends_with(INSTANT_QUERY_PATH_SUFFIX)
}

pub fn is_cardinality_query(path: &str) -> bool {
    path.ends_with(CARDINALITY_LABEL_NAMES_PATH_SUFFIX)
        || path.ends_with(CARDINALITY_LABEL_VALUES_PATH_SUFFIX)
}

pub fn is_label_names_query(path: &str) -> bool {
    path.ends_with(LABEL_NAMES_PATH_SUFFIX)
}

pub fn is_label_values_query(path: &str) -> bool {
    label_values_path_parts(path).is_some()
}

pub(super) fn label_values_path_parts(path: &str) -> Option<(&str, &str)> {
    let (prefix, label) = path
        .strip_suffix("/values")?
        .rsplit_once("/api/v1/label/")?;
    (!label.is_empty() && !label.contains('/')).then_some((prefix, label))
}

pub fn is_labels_query(path: &str) -> bool {
    is_label_names_query(path) || is_label_values_query(path)
}

pub fn is_series_query(path: &str) -> bool {
    path.ends_with(SERIES_PATH_SUFFIX)
}

pub fn is_active_series_query(path: &str) -> bool {
    path.ends_with(CARDINALITY_ACTIVE_SERIES_PATH_SUFFIX)
}

pub fn is_active_native_histogram_metrics_query(path: &str) -> bool {
    path.ends_with(CARDINALITY_ACTIVE_NATIVE_HISTOGRAM_METRICS_PATH_SUFFIX)
}

pub fn is_remote_read_query(path: &str) -> bool {
    path.ends_with(REMOTE_READ_PATH_SUFFIX)
}

pub fn query_type_for_path(path: &str) -> &'static str {
    if is_range_query(path) {
        QUERY_TYPE_RANGE
    } else if is_instant_query(path) {
        QUERY_TYPE_INSTANT
    } else if is_remote_read_query(path) {
        QUERY_TYPE_REMOTE_READ
    } else if is_cardinality_query(path) {
        QUERY_TYPE_CARDINALITY
    } else if is_active_series_query(path) {
        QUERY_TYPE_ACTIVE_SERIES
    } else if is_active_native_histogram_metrics_query(path) {
        QUERY_TYPE_ACTIVE_NATIVE_HISTOGRAM_METRICS
    } else if is_labels_query(path) {
        QUERY_TYPE_LABELS
    } else {
        QUERY_TYPE_OTHER
    }
}

/// The `-querier.*` PromQL engine options (`NewPromQLEngineOptions` in pkg/querier/engine/config.go)
/// of the engine evaluating sharded and spun-off queries in the query-frontend.
#[derive(Clone, Debug)]
pub struct EngineOptions {
    /// `-query-frontend.query-engine=mimir`.
    pub mimir_query_engine: bool,
    pub max_samples: usize,
    pub timeout: Duration,
    pub default_evaluation_interval: Duration,
    pub enable_delayed_name_removal: bool,
}

impl Default for EngineOptions {
    fn default() -> Self {
        Self {
            mimir_query_engine: true,
            max_samples: 50_000_000,
            timeout: Duration::from_secs(120),
            default_evaluation_interval: Duration::from_secs(60),
            enable_delayed_name_removal: false,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Config {
    pub engine: EngineOptions,
    pub split_queries_by_interval: Duration,
    pub results_cache: ResultsCacheConfig,
    pub cardinality_estimation_cache: CardinalityEstimationCacheConfig,
    pub cache_results: bool,
    pub use_mqe_for_splitting_and_caching_results: bool,
    pub cache_errors: bool,
    pub max_retries: usize,
    pub not_running_timeout: Duration,
    pub sharded_queries: bool,
    pub enable_remote_execution: bool,
    pub use_mqe_for_sharding: bool,
    pub rewrite_queries_histogram: bool,
    pub target_series_per_shard: u64,
    pub active_series_max_shard_concurrency: usize,
    pub active_series_framed_responses: bool,
    pub subquery_spin_off_simple_subqueries: bool,
    pub subquery_spin_off_with_excess_downstream_queries: bool,
    pub internal_function_names: Vec<String>,
    pub extra_propagate_headers: Vec<String>,
    pub query_result_response_format: String,
}

impl Config {
    pub fn with_defaults() -> Self {
        Self {
            split_queries_by_interval: Duration::from_secs(24 * 60 * 60),
            max_retries: 5,
            not_running_timeout: Duration::from_secs(2),
            sharded_queries: true,
            enable_remote_execution: true,
            use_mqe_for_sharding: true,
            use_mqe_for_splitting_and_caching_results: true,
            query_result_response_format: FORMAT_PROTOBUF.to_string(),
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.cache_results && self.split_queries_by_interval == Duration::ZERO {
            return Err("-query-frontend.cache-results may only be enabled in conjunction with -query-frontend.split-queries-by-interval. Please set the latter".to_string());
        }
        if self.cache_results || self.cache_errors || self.target_series_per_shard > 0 {
            self.results_cache.validate()?;
        }
        self.cardinality_estimation_cache.validate()?;
        if ![FORMAT_JSON, FORMAT_PROTOBUF].contains(&self.query_result_response_format.as_str()) {
            return Err(format!(
                "unknown query result response format '{}'. Supported values: json, protobuf",
                self.query_result_response_format
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct ResultsCacheConfig {
    pub backend: String,
    pub memcached_addresses: Vec<String>,
    pub compression: String,
}

impl ResultsCacheConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.backend.is_empty() && !["memcached", "redis"].contains(&self.backend.as_str()) {
            return Err(format!(
                "unsupported cache backend: {:?}, supported values: [\"memcached\", \"redis\"]",
                self.backend
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct CardinalityEstimationCacheConfig {
    pub backend: String,
    pub memcached_addresses: Vec<String>,
}

impl CardinalityEstimationCacheConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.backend.is_empty() && self.backend != "memcached" {
            return Err(format!(
                "unsupported cache backend: {:?}, supported values: [\"memcached\"]",
                self.backend
            ));
        }
        if self.backend == "memcached" && self.memcached_addresses.is_empty() {
            return Err("query-frontend cardinality estimation cache: at least one memcached address is required: no memcached addresses provided".to_string());
        }
        Ok(())
    }
}

pub trait RoundTripper: Send + Sync {
    fn round_trip(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> std::result::Result<http::Response<Vec<u8>>, MiddlewareError>;
}

impl<F> RoundTripper for F
where
    F: Fn(&http::Request<Vec<u8>>) -> std::result::Result<http::Response<Vec<u8>>, MiddlewareError>
        + Send
        + Sync,
{
    fn round_trip(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> std::result::Result<http::Response<Vec<u8>>, MiddlewareError> {
        self(req)
    }
}

pub type RoundTripFunc = Arc<dyn RoundTripper>;

pub fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

pub fn as_metrics_handler<F>(f: F) -> Arc<dyn MetricsQueryHandler>
where
    F: Fn(&Context, &MetricsQueryRequest) -> HandlerResult + Send + Sync + 'static,
{
    Arc::new(f)
}

pub fn parse_query(query: &str) -> std::result::Result<Expr, MiddlewareError> {
    match parse_expr(query) {
        (_, Ok(())) => parse_expr(query)
            .0
            .ok_or_else(|| MiddlewareError::bad_data("missing parsed expression")),
        (_, Err(err)) => Err(MiddlewareError::bad_data(err.to_string())),
    }
}

pub fn parse_query_unchecked(query: &str) -> Option<Expr> {
    parse_expr(query).0
}

pub fn decode_query_min_max_time(
    expr: &Expr,
    start: i64,
    end: i64,
    step: i64,
    lookback: Duration,
) -> (i64, i64) {
    super::model_extra::decode_query_min_max_time(expr, start, end, step, lookback)
}

pub type QueryMiddlewareConfig = Config;
pub const QUERY_FRONTEND_ENABLE_REMOTE_EXECUTION_FLAG: &str =
    "query-frontend.enable-remote-execution";
