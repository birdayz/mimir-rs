//! Ported from github.com/grafana/mimir/pkg/frontend/transport/handler.go.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime};

use http::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE};
use http::{Request, Response, StatusCode};
use mimir_common::logging::{drop_unsafe_chars, go_format_float_v, LogLevel, Logger};
use mimir_common::tenant::join_tenant_ids;
use mimir_proto::httpgrpcpb;
use mimir_proto::statspb::SafeStats;
use prometheus::core::{Collector, Desc};
use prometheus::{CounterVec, Opts, Registry};

use crate::inflight::MaxInflightCollector;
use crate::querymiddleware::querydetails::{
    context_with_empty_details, details_read, query_details_from_extension, QueryDetails,
    SharedQueryDetails,
};
use crate::querymiddleware::roundtrip::Cancellation;

pub const STATUS_CLIENT_CLOSED_REQUEST: u16 = 499;
pub const SERVICE_TIMING_HEADER_NAME: &str = "Server-Timing";
pub const RESPONSE_QUERY_STATS_HEADER_NAME: &str = "X-Mimir-Response-Query-Stats";
pub const CACHE_CONTROL_HEADER: &str = "Cache-Control";
pub const QUERY_SECONDS_METRIC: &str = "cortex_query_seconds_total";
pub const QUERY_SERIES_METRIC: &str = "cortex_query_fetched_series_total";
pub const QUERY_CHUNK_BYTES_METRIC: &str = "cortex_query_fetched_chunk_bytes_total";
pub const QUERY_CHUNKS_METRIC: &str = "cortex_query_fetched_chunks_total";
pub const QUERY_INDEX_BYTES_METRIC: &str = "cortex_query_fetched_index_bytes_total";
pub const QUERY_SAMPLES_PROCESSED_METRIC: &str = "cortex_query_samples_processed_total";
pub const QUERY_PHYSICAL_SAMPLES_READ_METRIC: &str = "cortex_query_physical_samples_read_total";
pub const QUERY_EQUIVALENT_SAMPLES_READ_METRIC: &str = "cortex_query_equivalent_samples_read_total";

pub const ENCODE_TIME_SECONDS: &str = "encode_time_seconds";
pub const ESTIMATED_SERIES_COUNT: &str = "estimated_series_count";
pub const FETCHED_CHUNK_BYTES: &str = "fetched_chunk_bytes";
pub const FETCHED_CHUNKS_COUNT: &str = "fetched_chunks_count";
pub const FETCHED_INDEX_BYTES: &str = "fetched_index_bytes";
pub const FETCHED_SERIES_COUNT: &str = "fetched_series_count";
pub const QUERY_WALL_TIME_SECONDS: &str = "query_wall_time_seconds";
pub const QUEUE_TIME_SECONDS: &str = "queue_time_seconds";
pub const RESPONSE_SIZE_BYTES: &str = "response_size_bytes";
pub const RESPONSE_TIME: &str = "response_time";
pub const RESULTS_CACHE_HIT_BYTES: &str = "results_cache_hit_bytes";
pub const RESULTS_CACHE_MISS_BYTES: &str = "results_cache_miss_bytes";
pub const SHARDED_QUERIES: &str = "sharded_queries";
pub const SPLIT_QUERIES: &str = "split_queries";
pub const REMOTE_EXECUTION_REQUEST_COUNT: &str = "remote_execution_request_count";

const ERR_CANCELED: &str = "context canceled";
const ERR_DEADLINE_EXCEEDED: &str = "context deadline exceeded";
const ERR_REQUEST_ENTITY_TOO_LARGE: &str = "http: request body too large";

/// Go HandlerConfig.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HandlerConfig {
    pub deprecated_log_queries_longer_than: Duration,
    pub log_query_request_headers: Vec<String>,
    pub max_body_size: i64,
    pub query_stats_enabled: bool,
    pub active_series_write_timeout: Duration,
    pub max_inflight_metrics_enabled: bool,
}

impl HandlerConfig {
    pub fn default_with_flag_values() -> Self {
        Self {
            deprecated_log_queries_longer_than: Duration::ZERO,
            log_query_request_headers: Vec::new(),
            max_body_size: 10 * 1024 * 1024,
            query_stats_enabled: true,
            active_series_write_timeout: Duration::from_secs(5 * 60),
            max_inflight_metrics_enabled: false,
        }
    }

    /// Go HandlerConfig.Validate.
    pub fn validate(&self) -> Result<(), String> {
        let rejected: Vec<&str> = self
            .log_query_request_headers
            .iter()
            .map(String::as_str)
            .filter(|name| is_sensitive_header_name(name))
            .collect();
        if rejected.is_empty() {
            return Ok(());
        }
        Err(format!(
            "-query-frontend.log-query-request-headers must not contain headers that carry credentials or session material: {}",
            rejected.join(", ")
        ))
    }
}

/// Errors produced by the downstream round tripper.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContextError {
    Canceled,
    DeadlineExceeded,
}

impl fmt::Display for ContextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Canceled => f.write_str(ERR_CANCELED),
            Self::DeadlineExceeded => f.write_str(ERR_DEADLINE_EXCEEDED),
        }
    }
}

impl std::error::Error for ContextError {}

/// Error matching apierror.APIError from pkg/api/error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApiError {
    pub error_type: ApiErrorType,
    pub message: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApiErrorType {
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

impl ApiErrorType {
    pub fn status_code(self) -> u16 {
        match self {
            Self::BadData => 400,
            Self::Exec | Self::CostLimit => 422,
            Self::Canceled => STATUS_CLIENT_CLOSED_REQUEST,
            Self::Timeout => 503,
            Self::Internal => 500,
            Self::NotFound => 404,
            Self::TooManyRequests => 429,
            Self::TooLargeEntry => 413,
            Self::NotAcceptable => 406,
            Self::Unavailable => 503,
            Self::None => 500,
        }
    }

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
}

impl ApiError {
    pub fn new(error_type: ApiErrorType, message: impl Into<String>) -> Self {
        Self {
            error_type,
            message: message.into(),
        }
    }

    /// Go APIError.EncodeJSON + HTTPResponseFromError.
    pub fn to_http_response(&self) -> httpgrpcpb::HttpResponse {
        let body = format!(
            "{{\"status\":\"error\",\"errorType\":\"{}\",\"error\":{}}}",
            self.error_type.as_str(),
            serde_json::Value::String(self.message.clone())
        );
        httpgrpcpb::HttpResponse {
            code: self.error_type.status_code() as i32,
            headers: vec![httpgrpcpb::Header {
                key: "Content-Type".to_string(),
                values: vec!["application/json".to_string()],
            }],
            body: body.into(),
        }
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

/// Marker extension attached to an `http::Response` whose Go counterpart
/// streams the body with `ContentLength == -1` (e.g. `querymiddleware.Codec`).
#[derive(Clone, Copy, Debug)]
pub struct StreamingResponse;

/// HTTP response returned by a round tripper.
#[derive(Clone, Debug)]
pub struct HandlerResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
    pub content_length: i64,
}

impl HandlerResponse {
    pub fn new(status: StatusCode, body: impl Into<Vec<u8>>) -> Self {
        let body = body.into();
        Self {
            status,
            headers: HeaderMap::new(),
            content_length: body.len() as i64,
            body,
        }
    }
}

/// Converts an HTTP response produced by query middleware into a `HandlerResponse`,
/// preserving Go's `ContentLength = -1` streaming semantics when `StreamingResponse` is set.
pub fn handler_response_from_http(response: http::Response<Vec<u8>>) -> HandlerResponse {
    let (parts, body) = response.into_parts();
    let is_streaming = parts.extensions.get::<StreamingResponse>().is_some();
    let mut out = HandlerResponse::new(parts.status, body);
    if is_streaming {
        out.content_length = -1;
    }
    out.headers = parts.headers;
    out
}

/// Go http.RoundTripper.
pub trait RoundTripper: Send + Sync {
    fn round_trip(&self, request: Request<Vec<u8>>) -> Result<HandlerResponse, BoxError>;
}

/// Registers the max-inflight collector as a Prometheus collector so each scrape refreshes it.
struct HandlerMaxInflightCollector {
    inner: MaxInflightCollector,
}

impl Collector for HandlerMaxInflightCollector {
    fn desc(&self) -> Vec<&Desc> {
        let mut desc = self.inner.count().desc();
        desc.extend(self.inner.age().desc());
        desc
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        Collector::collect(&self.inner)
    }
}

/// Go http.ResponseWriter.
pub trait ResponseWriter {
    fn header(&mut self) -> &mut HeaderMap;
    fn write_header(&mut self, status: u16);
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize>;
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<W: ResponseWriter + ?Sized> ResponseWriter for &mut W {
    fn header(&mut self) -> &mut HeaderMap {
        (**self).header()
    }

    fn write_header(&mut self, status: u16) {
        (**self).write_header(status);
    }

    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        (**self).write(data)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        (**self).flush()
    }
}

impl<F> RoundTripper for F
where
    F: Fn(Request<Vec<u8>>) -> Result<HandlerResponse, BoxError> + Send + Sync,
{
    fn round_trip(&self, request: Request<Vec<u8>>) -> Result<HandlerResponse, BoxError> {
        self(request)
    }
}

/// Go http.Handler.
pub trait HttpHandler {
    fn serve_http(&self, request: Request<Vec<u8>>) -> Response<Vec<u8>>;
}

pub struct Handler {
    cfg: HandlerConfig,
    safe_headers_to_log: Vec<SafeHeader>,
    logger: Arc<dyn Logger>,
    round_tripper: Arc<dyn RoundTripper>,
    max_inflight: Option<MaxInflightCollector>,

    query_seconds: Option<CounterVec>,
    query_series: Option<CounterVec>,
    query_chunk_bytes: Option<CounterVec>,
    query_chunks: Option<CounterVec>,
    query_index_bytes: Option<CounterVec>,
    query_samples_processed: Option<CounterVec>,
    query_physical_samples_read: Option<CounterVec>,
    query_equivalent_samples_read: Option<CounterVec>,
    active_users: Option<UserCounterCleanup>,

    state: Mutex<HandlerState>,
    cond: Condvar,
}

struct UserCounterCleanup {
    service: Arc<parking_lot::RwLock<mimir_common::active_user::ActiveUsersCleanupService>>,
    _shutdown: std::sync::mpsc::Sender<()>,
}

impl UserCounterCleanup {
    fn start(
        service: mimir_common::active_user::ActiveUsersCleanupService,
        logger: &dyn Logger,
    ) -> Self {
        let service = Arc::new(parking_lot::RwLock::new(service));
        let cleaner = service.clone();
        let (shutdown, receiver) = std::sync::mpsc::channel();
        if let Err(err) = std::thread::Builder::new()
            .name("frontend-user-cleanup".into())
            .spawn(move || {
                while receiver.recv_timeout(Duration::from_secs(180))
                    == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                {
                    cleaner.write().iteration(SystemTime::now());
                }
            })
        {
            logger.log(
                LogLevel::Warn,
                &[
                    ("msg", "failed to start active user cleanup"),
                    ("err", &err.to_string()),
                ],
            );
        }
        Self {
            service,
            _shutdown: shutdown,
        }
    }
}

#[derive(Default)]
struct HandlerState {
    inflight_requests: usize,
    stopped: bool,
    next_cancellation_id: u64,
    inflight_cancellations: HashMap<u64, Cancellation>,
}

impl Handler {
    /// Go NewHandler.
    pub fn new(
        cfg: HandlerConfig,
        round_tripper: Arc<dyn RoundTripper>,
        logger: Arc<dyn Logger>,
        registry: Option<&Registry>,
    ) -> Self {
        let safe_headers_to_log = safe_headers_to_log(&cfg.log_query_request_headers);
        let max_inflight = if cfg.max_inflight_metrics_enabled {
            let collector = MaxInflightCollector::new("http");
            if let Some(registry) = registry {
                let registration = HandlerMaxInflightCollector {
                    inner: collector.clone(),
                };
                let _ = registry.register(Box::new(registration));
            }
            Some(collector)
        } else {
            None
        };

        let mut h = Self {
            cfg,
            safe_headers_to_log,
            logger,
            round_tripper,
            max_inflight,
            query_seconds: None,
            query_series: None,
            query_chunk_bytes: None,
            query_chunks: None,
            query_index_bytes: None,
            query_samples_processed: None,
            query_physical_samples_read: None,
            query_equivalent_samples_read: None,
            active_users: None,
            state: Mutex::new(HandlerState::default()),
            cond: Condvar::new(),
        };

        if h.cfg.query_stats_enabled {
            h.query_seconds = register_counter(
                registry,
                QUERY_SECONDS_METRIC,
                "Total amount of wall clock time spend processing queries.",
                &["user", "sharded"],
            );
            h.query_series = register_counter(
                registry,
                QUERY_SERIES_METRIC,
                "Number of series fetched to execute a query.",
                &["user"],
            );
            h.query_chunk_bytes = register_counter(
                registry,
                QUERY_CHUNK_BYTES_METRIC,
                "Number of chunk bytes fetched to execute a query.",
                &["user"],
            );
            h.query_chunks = register_counter(
                registry,
                QUERY_CHUNKS_METRIC,
                "Number of chunks fetched to execute a query.",
                &["user"],
            );
            h.query_index_bytes = register_counter(
                registry,
                QUERY_INDEX_BYTES_METRIC,
                "Number of TSDB index bytes fetched from store-gateway to execute a query.",
                &["user"],
            );
            h.query_samples_processed = register_counter(
                registry,
                QUERY_SAMPLES_PROCESSED_METRIC,
                "Number of samples processed to execute a query.",
                &["user"],
            );
            h.query_physical_samples_read = register_counter(
                registry,
                QUERY_PHYSICAL_SAMPLES_READ_METRIC,
                "Number of samples read from storage to execute a query. This excludes any samples that were read from a cache or otherwise not read due to query optimizations.",
                &["user"],
            );
            h.query_equivalent_samples_read = register_counter(
                registry,
                QUERY_EQUIVALENT_SAMPLES_READ_METRIC,
                "Equivalent number of samples that would have been read from storage to execute a query, if no caching or other optimizations were applied to the query.",
                &["user"],
            );
            let seconds = h.query_seconds.clone();
            let counters = [
                h.query_series.clone(),
                h.query_chunk_bytes.clone(),
                h.query_chunks.clone(),
                h.query_index_bytes.clone(),
                h.query_samples_processed.clone(),
                h.query_physical_samples_read.clone(),
                h.query_equivalent_samples_read.clone(),
            ];
            let service = mimir_common::active_user::ActiveUsersCleanupService::with_default_values(
                Box::new(move |user| {
                    if let Some(seconds) = &seconds {
                        for sharded in ["true", "false"] {
                            let _ = seconds.remove_label_values(&[user, sharded]);
                        }
                    }
                    for counter in counters.iter().flatten() {
                        let _ = counter.remove_label_values(&[user]);
                    }
                }),
            );
            h.active_users = Some(UserCounterCleanup::start(service, &*h.logger));
        }
        h
    }

    /// Go Handler.Stop.
    pub fn stop(&self) {
        let mut state = lock(&self.state);
        state.stopped = true;
        self.logger.log(
            LogLevel::Info,
            &[
                ("msg", "waiting on in-flight requests"),
                ("requests", &state.inflight_requests.to_string()),
            ],
        );
        while state.inflight_requests > 0 {
            state = match self.cond.wait(state) {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
        }
        drop(state);
        self.logger.log(
            LogLevel::Info,
            &[("msg", "done waiting on in-flight requests")],
        );
    }

    /// [`Handler::stop`] bounded by `timeout`: once it elapses, every in-flight request that
    /// carries a [`Cancellation`] is cancelled so wedged queries unwind. A zero timeout waits
    /// indefinitely like [`Handler::stop`].
    pub fn stop_with_timeout(&self, timeout: Duration) {
        if timeout.is_zero() {
            self.stop();
            return;
        }
        let deadline = Instant::now() + timeout;
        let mut state = lock(&self.state);
        state.stopped = true;
        self.logger.log(
            LogLevel::Info,
            &[
                ("msg", "waiting on in-flight requests"),
                ("requests", &state.inflight_requests.to_string()),
            ],
        );
        while state.inflight_requests > 0 {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            state = match self.cond.wait_timeout(state, deadline - now) {
                Ok((guard, _)) => guard,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        if state.inflight_requests > 0 {
            let pending: Vec<Cancellation> =
                state.inflight_cancellations.values().cloned().collect();
            self.logger.log(
                LogLevel::Warn,
                &[
                    (
                        "msg",
                        "timed out waiting on in-flight requests, cancelling them",
                    ),
                    ("requests", &state.inflight_requests.to_string()),
                    ("cancellable", &pending.len().to_string()),
                ],
            );
            for cancellation in &pending {
                cancellation.cancel("frontend shutting down");
            }
            let unwind_deadline = Instant::now() + Duration::from_millis(500);
            while state.inflight_requests > 0 {
                let now = Instant::now();
                if now >= unwind_deadline {
                    break;
                }
                state = match self.cond.wait_timeout(state, unwind_deadline - now) {
                    Ok((guard, _)) => guard,
                    Err(poisoned) => poisoned.into_inner().0,
                };
            }
        }
        drop(state);
        self.logger.log(
            LogLevel::Info,
            &[("msg", "done waiting on in-flight requests")],
        );
    }

    pub async fn stop_async_with_timeout(self: Arc<Self>, timeout: Duration) {
        let _ = tokio::task::spawn_blocking(move || self.stop_with_timeout(timeout)).await;
    }

    /// [`Handler::stop`] off the async runtime: the wait lasts as long as the slowest in-flight
    /// request, and blocking a runtime worker that long starves the tasks those requests need.
    pub async fn stop_async(self: Arc<Self>) {
        let _ = tokio::task::spawn_blocking(move || self.stop()).await;
    }
}

impl Handler {
    /// Go Handler.ServeHTTP.
    pub fn serve_http(&self, request: Request<Vec<u8>>) -> Response<Vec<u8>> {
        self.serve_and_deliver(request, |response| response)
    }

    fn serve_and_deliver<R>(
        &self,
        request: Request<Vec<u8>>,
        deliver: impl FnOnce(Response<Vec<u8>>) -> R,
    ) -> R {
        let cancellation = request.extensions().get::<Cancellation>().cloned();
        let cancellation_id = {
            let mut state = lock(&self.state);
            if state.stopped {
                drop(state);
                return deliver(http_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "frontend stopped\n",
                ));
            }
            state.inflight_requests += 1;
            cancellation.map(|c| {
                let id = state.next_cancellation_id;
                state.next_cancellation_id += 1;
                state.inflight_cancellations.insert(id, c);
                id
            })
        };

        struct InflightGuard<'a> {
            handler: &'a Handler,
            id: u64,
            cancellation_id: Option<u64>,
        }
        impl Drop for InflightGuard<'_> {
            fn drop(&mut self) {
                if let Some(collector) = &self.handler.max_inflight {
                    collector.remove(self.id);
                }
                let mut state = lock(&self.handler.state);
                if let Some(id) = self.cancellation_id {
                    state.inflight_cancellations.remove(&id);
                }
                state.inflight_requests -= 1;
                if state.stopped && state.inflight_requests == 0 {
                    self.handler.cond.notify_all();
                }
            }
        }
        let mut guard = InflightGuard {
            handler: self,
            id: 0,
            cancellation_id,
        };
        if let Some(collector) = &self.max_inflight {
            if let Some(ids) = tenant_ids_from_request(&request) {
                let tenant = join_tenant_ids(&ids);
                if !tenant.is_empty() {
                    guard.id = collector.add(&tenant);
                }
            }
        }
        deliver(self.serve_request(request))
    }

    fn serve_request(&self, mut request: Request<Vec<u8>>) -> Response<Vec<u8>> {
        let root_query_id = root_query_id_from_request(&request);
        request
            .extensions_mut()
            .insert(RootQueryId(root_query_id.clone()));
        if let Some(error) = request.extensions().get::<LbacError>() {
            let mut body = error.0.clone();
            if !body.ends_with('\n') {
                body.push('\n');
            }
            let mut resp = write_error_response(&httpgrpcpb::HttpResponse {
                code: 400,
                headers: Vec::new(),
                body: body.into_bytes().into(),
            });
            resp.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            );
            resp.headers_mut().insert(
                HeaderName::from_static("x-content-type-options"),
                HeaderValue::from_static("nosniff"),
            );
            return resp;
        }

        let response_query_stats = request
            .headers()
            .get(RESPONSE_QUERY_STATS_HEADER_NAME)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| matches!(v, "1" | "t" | "T" | "TRUE" | "true" | "True"));
        let details = if self.cfg.query_stats_enabled || response_query_stats {
            Some(context_with_empty_details(&mut request))
        } else {
            query_details_from_extension(&request)
        };

        let params = match parse_request_form_without_consuming_body(&mut request) {
            Ok(params) => params,
            Err(err) => {
                return write_error_from_httpgrpc(
                    &ApiError::new(ApiErrorType::BadData, err).to_http_response(),
                );
            }
        };

        if is_active_series_endpoint(request.uri().path())
            && !self.cfg.active_series_write_timeout.is_zero()
        {
            request.extensions_mut().insert(ActiveSeriesWriteDeadline {
                deadline: Instant::now() + self.cfg.active_series_write_timeout,
                timeout: self.cfg.active_series_write_timeout,
            });
        }

        let start_wall_time = SystemTime::now();
        let start_time = Instant::now();
        // Move the body into the round-trip request without cloning it. The
        // handler only needs request metadata (headers, URI, extensions) for
        // its post-processing and logging.
        let body = std::mem::take(request.body_mut());
        let mut round_trip_request = request.clone();
        *round_trip_request.body_mut() = body;
        let result = self.round_tripper.round_trip(round_trip_request);
        let query_response_time = start_time.elapsed();

        let mut response = match result {
            Ok(response) => response,
            Err(err) => {
                let status = error_status_code(err.as_ref());
                let response = write_error_from_error(err.as_ref());
                self.report_query_stats(
                    &request,
                    &params,
                    start_wall_time,
                    query_response_time,
                    0,
                    details.as_ref(),
                    status,
                    Some(err.as_ref()),
                );
                return response;
            }
        };

        let mut headers = response.headers.clone();
        let mut parts = Vec::new();
        if self.cfg.query_stats_enabled {
            parts.extend(get_query_stats(query_response_time, details.as_ref()));
        }
        if response_query_stats {
            parts.extend(get_response_query_stats(
                query_response_time,
                response.content_length,
                &root_query_id,
                details.as_ref(),
            ));
        }
        if !parts.is_empty() {
            if let Ok(value) = HeaderValue::from_str(&parts.join(", ")) {
                headers.insert(SERVICE_TIMING_HEADER_NAME, value);
            }
        }

        let body = std::mem::take(&mut response.body);
        let query_response_size = body.len() as i64;
        let mut response_out = Response::new(body);
        *response_out.status_mut() = response.status;
        *response_out.headers_mut() = headers;

        if self.cfg.deprecated_log_queries_longer_than > Duration::ZERO
            && query_response_time > self.cfg.deprecated_log_queries_longer_than
        {
            self.report_slow_query(&request, &params, query_response_time, details.as_ref());
        }
        if self.cfg.query_stats_enabled {
            self.report_query_stats(
                &request,
                &params,
                start_wall_time,
                query_response_time,
                query_response_size,
                details.as_ref(),
                response.status.as_u16(),
                None,
            );
        }
        response_out
    }
}

impl HttpHandler for Handler {
    fn serve_http(&self, request: Request<Vec<u8>>) -> Response<Vec<u8>> {
        Handler::serve_http(self, request)
    }
}

impl Handler {
    pub fn serve_http_to_writer<W: ResponseWriter + ?Sized>(
        &self,
        request: Request<Vec<u8>>,
        writer: &mut W,
    ) -> std::io::Result<usize> {
        self.serve_and_deliver(request, |response| write_response(writer, response))
    }
}

fn write_response<W: ResponseWriter + ?Sized>(
    writer: &mut W,
    response: Response<Vec<u8>>,
) -> std::io::Result<usize> {
    let status = response.status().as_u16();
    *writer.header() = response.headers().clone();
    writer.write_header(status);
    let mut written = 0;
    for chunk in response.body().chunks(8192) {
        let count = match writer.write(chunk) {
            Ok(n) if n != chunk.len() => {
                return Err(response_write_aborted(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write whole response",
                )));
            }
            Ok(count) => count,
            Err(err) => return Err(response_write_aborted(err)),
        };
        written += count;
    }
    writer.flush().map_err(response_write_aborted)?;
    Ok(written)
}

fn response_write_aborted(err: std::io::Error) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::UnexpectedEof, err)
}

fn http_error(status: StatusCode, body: &str) -> Response<Vec<u8>> {
    let mut response = Response::new(body.as_bytes().to_vec());
    *response.status_mut() = status;
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response.headers_mut().insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    response
}

/// Writes an error to a response and returns the HTTP status code, matching Go writeError.
pub fn write_error_response(response: &httpgrpcpb::HttpResponse) -> Response<Vec<u8>> {
    let mut out = Response::new(response.body.to_vec());
    *out.status_mut() =
        StatusCode::from_u16(response.code as u16).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    for header in &response.headers {
        let Ok(name) = HeaderName::from_bytes(header.key.as_bytes()) else {
            continue;
        };
        out.headers_mut().remove(&name);
        for value in &header.values {
            if let Ok(value) = HeaderValue::from_str(value) {
                out.headers_mut().append(name.clone(), value);
            }
        }
    }
    out
}

fn write_error_from_httpgrpc(response: &httpgrpcpb::HttpResponse) -> Response<Vec<u8>> {
    write_error_response(response)
}

fn context_error_from_error(err: &(dyn std::error::Error + 'static)) -> Option<ContextError> {
    let mut current = Some(err);
    while let Some(err) = current {
        if let Some(context_error) = err.downcast_ref::<ContextError>() {
            return Some(*context_error);
        }
        if let Some(context_error) = err.downcast_ref::<mimir_common::errors::ContextError>() {
            return match context_error {
                mimir_common::errors::ContextError::Canceled => Some(ContextError::Canceled),
                mimir_common::errors::ContextError::DeadlineExceeded => {
                    Some(ContextError::DeadlineExceeded)
                }
            };
        }
        match err.to_string().as_str() {
            ERR_CANCELED => return Some(ContextError::Canceled),
            ERR_DEADLINE_EXCEEDED => return Some(ContextError::DeadlineExceeded),
            _ => {}
        }
        current = err.source();
    }
    None
}

fn api_error_from_error<'a>(err: &'a (dyn std::error::Error + 'static)) -> Option<&'a ApiError> {
    let mut current = Some(err);
    while let Some(err) = current {
        if let Some(api_error) = err.downcast_ref::<ApiError>() {
            return Some(api_error);
        }
        current = err.source();
    }
    None
}

/// Converts middleware errors into the transport API error type so they are
/// encoded as the same JSON error body as Go's apierror.HTTPResponseFromError.
fn middleware_api_error(err: &(dyn std::error::Error + 'static)) -> Option<ApiError> {
    let mut current = Some(err);
    while let Some(err) = current {
        if let Some(middleware) = err.downcast_ref::<crate::querymiddleware::MiddlewareError>() {
            let api = middleware.api_error.as_ref()?;
            let error_type = match api.error_type {
                crate::querymiddleware::APIErrorType::None => ApiErrorType::None,
                crate::querymiddleware::APIErrorType::Timeout => ApiErrorType::Timeout,
                crate::querymiddleware::APIErrorType::Canceled => ApiErrorType::Canceled,
                crate::querymiddleware::APIErrorType::Exec => ApiErrorType::Exec,
                crate::querymiddleware::APIErrorType::BadData => ApiErrorType::BadData,
                crate::querymiddleware::APIErrorType::Internal => ApiErrorType::Internal,
                crate::querymiddleware::APIErrorType::Unavailable => ApiErrorType::Unavailable,
                crate::querymiddleware::APIErrorType::NotFound => ApiErrorType::NotFound,
                crate::querymiddleware::APIErrorType::TooManyRequests => {
                    ApiErrorType::TooManyRequests
                }
                crate::querymiddleware::APIErrorType::TooLargeEntry => ApiErrorType::TooLargeEntry,
                crate::querymiddleware::APIErrorType::NotAcceptable => ApiErrorType::NotAcceptable,
                crate::querymiddleware::APIErrorType::CostLimit => ApiErrorType::CostLimit,
            };
            return Some(ApiError::new(error_type, api.message.clone()));
        }
        current = err.source();
    }
    None
}

fn error_status_code(err: &(dyn std::error::Error + 'static)) -> u16 {
    if let Some(context_error) = context_error_from_error(err) {
        return match context_error {
            ContextError::Canceled => STATUS_CLIENT_CLOSED_REQUEST,
            ContextError::DeadlineExceeded => 504,
        };
    }
    if is_request_body_too_large(err) {
        return 413;
    }
    if let Some(api_error) = api_error_from_error(err) {
        return api_error.error_type.status_code();
    }
    if let Some(api_error) = middleware_api_error(err) {
        return api_error.error_type.status_code();
    }
    if let Some(response) =
        mimir_common::httpgrpcutil::grpc_roundtripper::http_response_from_error(err)
    {
        return response.code as u16;
    }
    500
}

fn is_request_body_too_large(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(err);
    while let Some(err) = current {
        if err.to_string().contains(ERR_REQUEST_ENTITY_TOO_LARGE) {
            return true;
        }
        current = err.source();
    }
    false
}

fn write_error_from_error(err: &(dyn std::error::Error + 'static)) -> Response<Vec<u8>> {
    if let Some(context_error) = context_error_from_error(err) {
        let code = match context_error {
            ContextError::Canceled => STATUS_CLIENT_CLOSED_REQUEST,
            ContextError::DeadlineExceeded => 504,
        };
        return write_error_response(&httpgrpcpb::HttpResponse {
            code: code as i32,
            headers: Vec::new(),
            body: context_error.to_string().into(),
        });
    }
    if is_request_body_too_large(err) {
        return write_error_response(&httpgrpcpb::HttpResponse {
            code: 413,
            headers: Vec::new(),
            body: ERR_REQUEST_ENTITY_TOO_LARGE.as_bytes().to_vec().into(),
        });
    }
    if let Some(api_error) = api_error_from_error(err) {
        return write_error_response(&api_error.to_http_response());
    }
    if let Some(api_error) = middleware_api_error(err) {
        return write_error_response(&api_error.to_http_response());
    }
    if let Some(response) =
        mimir_common::httpgrpcutil::grpc_roundtripper::http_response_from_error(err)
    {
        return write_error_response(&response);
    }
    let mut response = Response::new(format!("{}\n", err).into_bytes());
    *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response.headers_mut().insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    response
}

/// Go writeError.
pub fn write_error(err: &(dyn std::error::Error + 'static)) -> Response<Vec<u8>> {
    write_error_from_error(err)
}

#[derive(Clone, Debug)]
pub struct TenantIds(pub Vec<String>);

#[derive(Clone, Debug)]
pub struct RootQueryId(pub String);

#[derive(Clone, Debug)]
pub struct RouteName(pub String);

/// LBAC parsing error attached by the HTTP edge before the handler runs.
#[derive(Clone, Debug)]
pub struct LbacError(pub String);

#[derive(Clone, Debug, Default)]
pub struct ReadConsistencyContext {
    pub level: Option<String>,
    pub max_delay: Option<Duration>,
}

#[derive(Clone, Debug)]
pub struct ActiveSeriesWriteDeadline {
    pub deadline: Instant,
    pub timeout: Duration,
}

impl ActiveSeriesWriteDeadline {
    pub fn is_expired(&self) -> bool {
        Instant::now() >= self.deadline
    }

    pub fn cause(&self) -> String {
        format!(
            "context canceled: write deadline exceeded (timeout: {})",
            format_go_duration(self.timeout)
        )
    }
}

pub fn with_tenant_ids<B>(request: &mut Request<B>, tenant_ids: Vec<String>) {
    request.extensions_mut().insert(TenantIds(tenant_ids));
}

pub fn with_read_consistency_level<B>(request: &mut Request<B>, level: impl Into<String>) {
    let entry = request
        .extensions_mut()
        .get_or_insert_with(ReadConsistencyContext::default);
    entry.level = Some(level.into());
}

pub fn with_read_consistency_max_delay<B>(request: &mut Request<B>, delay: Duration) {
    let entry = request
        .extensions_mut()
        .get_or_insert_with(ReadConsistencyContext::default);
    entry.max_delay = Some(delay);
}

fn tenant_ids_from_request<B>(request: &Request<B>) -> Option<Vec<String>> {
    if let Some(tenant_ids) = request.extensions().get::<TenantIds>() {
        if !tenant_ids.0.is_empty() {
            return Some(tenant_ids.0.clone());
        }
    }
    mimir_common::tenant::extract_tenant_ids_from_http_headers(request.headers()).ok()
}

fn root_query_id_from_request<B>(_request: &Request<B>) -> String {
    mimir_common::rootqueryid::new()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn register_counter(
    registry: Option<&Registry>,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Option<CounterVec> {
    let counter = CounterVec::new(Opts::new(name, help), labels).ok()?;
    if let Some(registry) = registry {
        let _ = registry.register(Box::new(counter.clone()));
    }
    Some(counter)
}

fn parse_request_form_without_consuming_body(
    request: &mut Request<Vec<u8>>,
) -> Result<BTreeMap<String, Vec<String>>, String> {
    if let Some(form) = request.extensions().get::<FormForTest>() {
        let mut params = BTreeMap::new();
        if !form.0.is_empty() {
            parse_query_into(form.0.as_bytes(), &mut params)?;
        }
        return Ok(params);
    }

    if request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        == Some("application/x-protobuf")
        && is_remote_read_query(request.uri().path())
    {
        return parse_remote_read_request_values(request);
    }

    let mut params = BTreeMap::new();
    let method = request.method().as_str();
    let is_form_method = matches!(method, "POST" | "PUT" | "PATCH");
    if is_form_method {
        let content_type = request
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let media_type = content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if media_type == "application/x-www-form-urlencoded" && !request.body().is_empty() {
            parse_query_into(request.body(), &mut params)?;
        }
    }
    if let Some(query) = request.uri().query() {
        parse_query_into(query.as_bytes(), &mut params)?;
    }
    Ok(params)
}

fn parse_query_into(input: &[u8], out: &mut BTreeMap<String, Vec<String>>) -> Result<(), String> {
    let input = String::from_utf8_lossy(input);
    for pair in input.split('&') {
        if pair.is_empty() {
            continue;
        }
        if pair.contains(';') {
            return Err("invalid semicolon separator in query".to_string());
        }
        let (key, value) = match pair.split_once('=') {
            Some((key, value)) => (key, value),
            None => (pair, ""),
        };
        let key = query_unescape(key)?;
        let value = query_unescape(value)?;
        out.entry(key).or_default().push(value);
    }
    Ok(())
}

fn query_unescape(input: &str) -> Result<String, String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(format!("invalid URL escape {:?}", &input[i..]));
                }
                let hi = hex_value(bytes[i + 1]);
                let lo = hex_value(bytes[i + 2]);
                match (hi, lo) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi << 4) | lo);
                        i += 3;
                    }
                    _ => {
                        return Err(format!("invalid URL escape {:?}", &input[i..i + 3]));
                    }
                }
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn parse_remote_read_request_values(
    request: &Request<Vec<u8>>,
) -> Result<BTreeMap<String, Vec<String>>, String> {
    if request.body().is_empty() {
        return Ok(BTreeMap::new());
    }
    let decoded = remote_read_snappy_decode(request.body())?;
    let request: RemoteReadRequest = prost::Message::decode(decoded.as_slice())
        .map_err(|err| format!("failed to unmarshal remote read request: {err}"))?;
    let mut params = BTreeMap::new();
    for (index, query) in request.queries.iter().enumerate() {
        params.insert(
            format!("start_{index}"),
            vec![query.start_timestamp_ms.to_string()],
        );
        params.insert(
            format!("end_{index}"),
            vec![query.end_timestamp_ms.to_string()],
        );
        let mut matcher_text = String::from("{");
        for (matcher_index, matcher) in query.matchers.iter().enumerate() {
            if matcher_index > 0 {
                matcher_text.push(',');
            }
            let match_type = match matcher.r#type {
                0 => mimir_tsdb::matcher::MatchType::Equal,
                1 => mimir_tsdb::matcher::MatchType::NotEqual,
                2 => mimir_tsdb::matcher::MatchType::RegexMatch,
                3 => mimir_tsdb::matcher::MatchType::RegexNotMatch,
                _ => return Err("invalid matcher type".to_string()),
            };
            let matcher = mimir_tsdb::matcher::LabelMatcher::new(
                match_type,
                matcher.name.clone(),
                matcher.value.clone(),
            )
            .map_err(|err| err.to_string())?;
            matcher_text.push_str(&matcher.to_string());
        }
        matcher_text.push('}');
        params.insert(format!("matchers_{index}"), vec![matcher_text]);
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
            .map_err(|err| err.to_string())?;
            params.insert(format!("hints_{index}"), vec![hints_json]);
        }
    }
    Ok(params)
}

/// Go `querier.MaxRemoteReadQuerySize`.
const MAX_REMOTE_READ_QUERY_SIZE: usize = 1024 * 1024;

/// Go `util.decompressSnappyFromBuffer`: first check the decoded length and
/// report `getting snappy decoded length: ...`, then decode with
/// `decompress snappy: ...` on failure.
fn remote_read_snappy_decode(body: &[u8]) -> Result<Vec<u8>, String> {
    let size = match snap::raw::decompress_len(body) {
        Ok(size) => size,
        Err(err) => {
            return Err(format!(
                "getting snappy decoded length: {}",
                go_snappy_error(&err)
            ))
        }
    };
    if size > MAX_REMOTE_READ_QUERY_SIZE {
        return Err(format!(
            "the request has been rejected because its size of {size} bytes (uncompressed) exceeds the limit of {MAX_REMOTE_READ_QUERY_SIZE} bytes"
        ));
    }
    snap::raw::Decoder::new()
        .decompress_vec(body)
        .map_err(|err| format!("decompress snappy: {}", go_snappy_error(&err)))
}

fn go_snappy_error(err: &snap::Error) -> String {
    match err {
        snap::Error::Empty => "snappy: corrupt input".to_string(),
        _ => err.to_string(),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct RemoteReadRequest {
    #[prost(message, repeated, tag = "1")]
    queries: Vec<RemoteReadQuery>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RemoteReadQuery {
    #[prost(int64, tag = "1")]
    start_timestamp_ms: i64,
    #[prost(int64, tag = "2")]
    end_timestamp_ms: i64,
    #[prost(message, repeated, tag = "3")]
    matchers: Vec<RemoteReadLabelMatcher>,
    #[prost(message, optional, tag = "4")]
    hints: Option<RemoteReadHints>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RemoteReadLabelMatcher {
    #[prost(int32, tag = "1")]
    r#type: i32,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(string, tag = "3")]
    value: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RemoteReadHints {
    #[prost(int64, tag = "1")]
    step_ms: i64,
    #[prost(string, tag = "2")]
    func: String,
    #[prost(int64, tag = "3")]
    start_ms: i64,
    #[prost(int64, tag = "4")]
    end_ms: i64,
    #[prost(string, repeated, tag = "5")]
    grouping: Vec<String>,
    #[prost(bool, tag = "6")]
    by: bool,
    #[prost(int64, tag = "7")]
    range_ms: i64,
}

#[derive(serde::Serialize)]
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

fn is_range_query(path: &str) -> bool {
    path.ends_with("/api/v1/query_range")
}
fn is_instant_query(path: &str) -> bool {
    path.ends_with("/api/v1/query")
}
fn is_cardinality_query(path: &str) -> bool {
    path.ends_with("/api/v1/cardinality/label_names")
        || path.ends_with("/api/v1/cardinality/label_values")
}
fn is_labels_query(path: &str) -> bool {
    path.ends_with("/api/v1/labels") || is_label_values_query(path)
}
fn is_label_values_query(path: &str) -> bool {
    let Some(prefix) = path.strip_suffix("/values") else {
        return false;
    };
    let Some((_, label_part)) = prefix.rsplit_once("/api/v1/label/") else {
        return false;
    };
    !label_part.is_empty() && !label_part.contains('/')
}
fn is_series_query(path: &str) -> bool {
    path.ends_with("/api/v1/series")
}
fn is_active_series_query(path: &str) -> bool {
    path.ends_with("/api/v1/cardinality/active_series")
}
fn is_active_native_histogram_metrics_query(path: &str) -> bool {
    path.ends_with("/api/v1/cardinality/active_native_histogram_metrics")
}
fn is_remote_read_query(path: &str) -> bool {
    path.ends_with("/api/v1/read")
}
fn is_active_series_endpoint(path: &str) -> bool {
    path.ends_with("api/v1/cardinality/active_series")
}

#[derive(Clone, Copy, Debug, Default)]
pub struct QueryStatsFields {
    fetched_series: bool,
    fetched_index: bool,
    fetched_chunks: bool,
    samples_read: bool,
    sharded_queries: bool,
    results_cache_bytes: bool,
    metrics_query: bool,
}

fn all_query_stats_fields() -> QueryStatsFields {
    QueryStatsFields {
        fetched_series: true,
        fetched_index: true,
        fetched_chunks: true,
        samples_read: true,
        sharded_queries: true,
        results_cache_bytes: true,
        metrics_query: true,
    }
}

/// Go queryStatsFieldsForPath.
pub fn query_stats_fields_for_path(path: &str) -> QueryStatsFields {
    if is_range_query(path) || is_instant_query(path) {
        return all_query_stats_fields();
    }
    if is_remote_read_query(path) {
        return QueryStatsFields {
            fetched_series: true,
            fetched_index: true,
            fetched_chunks: true,
            samples_read: true,
            ..QueryStatsFields::default()
        };
    }
    if is_series_query(path) {
        return QueryStatsFields {
            fetched_series: true,
            fetched_index: true,
            ..QueryStatsFields::default()
        };
    }
    if is_active_series_query(path) || is_active_native_histogram_metrics_query(path) {
        return QueryStatsFields {
            fetched_series: true,
            sharded_queries: true,
            ..QueryStatsFields::default()
        };
    }
    if is_cardinality_query(path) || is_labels_query(path) {
        return QueryStatsFields {
            results_cache_bytes: true,
            ..QueryStatsFields::default()
        };
    }
    all_query_stats_fields()
}

impl Handler {
    /// Go Handler.reportSlowQuery.
    pub fn report_slow_query(
        &self,
        request: &Request<Vec<u8>>,
        query_string: &BTreeMap<String, Vec<String>>,
        query_response_time: Duration,
        details: Option<&SharedQueryDetails>,
    ) {
        let mut fields = vec![
            ("msg".to_string(), "slow query detected".to_string()),
            (
                "method".to_string(),
                drop_unsafe_chars(request.method().as_str()).into_owned(),
            ),
            ("host".to_string(), String::new()),
            (
                "path".to_string(),
                drop_unsafe_chars(request.uri().path()).into_owned(),
            ),
            (
                "time_taken".to_string(),
                format_go_duration(query_response_time),
            ),
        ];
        if let Some(root_query_id) = request.extensions().get::<RootQueryId>() {
            fields.push(("root_query_id".to_string(), root_query_id.0.clone()));
        }
        self.append_request_headers(&mut fields, request.headers());
        fields.extend(format_query_string(details, query_string));
        self.log_info(request, fields);
    }

    /// Go Handler.reportQueryStats.
    #[allow(clippy::too_many_arguments)]
    pub fn report_query_stats(
        &self,
        request: &Request<Vec<u8>>,
        query_string: &BTreeMap<String, Vec<String>>,
        query_start_time: SystemTime,
        query_response_time: Duration,
        query_response_size_bytes: i64,
        details: Option<&SharedQueryDetails>,
        query_response_status_code: u16,
        query_err: Option<&(dyn std::error::Error + 'static)>,
    ) {
        let Some(tenant_ids) = tenant_ids_from_request(request) else {
            return;
        };
        let user_id = join_tenant_ids(&tenant_ids);

        let stats = details.and_then(|details| details_read(details).ok());
        let stats_ref = stats.as_deref();
        let wall_time = stats_ref
            .map(|details| details.querier_stats.load_wall_time())
            .unwrap_or(0);
        let num_series = stats_ref
            .map(|details| details.querier_stats.load_fetched_series())
            .unwrap_or(0);
        let num_bytes = stats_ref
            .map(|details| details.querier_stats.load_fetched_chunk_bytes())
            .unwrap_or(0);
        let num_chunks = stats_ref
            .map(|details| details.querier_stats.load_fetched_chunks())
            .unwrap_or(0);
        let num_index_bytes = stats_ref
            .map(|details| details.querier_stats.load_fetched_index_bytes())
            .unwrap_or(0);
        let sharded = stats_ref
            .map(|details| details.querier_stats.load_sharded_queries() > 0)
            .unwrap_or(false);
        let samples_processed = stats_ref
            .map(|details| details.querier_stats.load_samples_processed())
            .unwrap_or(0);
        let equivalent_samples_read = stats_ref
            .map(|details| details.querier_stats.load_equivalent_samples_read())
            .unwrap_or(0);
        let physical_samples_read = stats_ref
            .map(|details| details.querier_stats.load_physical_samples_read())
            .unwrap_or(0);

        if let Some(active_users) = self.active_users.as_ref().filter(|_| stats_ref.is_some()) {
            let service = active_users.service.read();
            service.update_user_timestamp(&user_id, SystemTime::now());
            let sharded_label = if sharded { "true" } else { "false" };
            if let Some(counter) = &self.query_seconds {
                counter
                    .with_label_values(&[&user_id, sharded_label])
                    .inc_by(wall_time as f64 / 1e9);
            }
            if let Some(counter) = &self.query_series {
                counter
                    .with_label_values(&[&user_id])
                    .inc_by(num_series as f64);
            }
            if let Some(counter) = &self.query_chunk_bytes {
                counter
                    .with_label_values(&[&user_id])
                    .inc_by(num_bytes as f64);
            }
            if let Some(counter) = &self.query_chunks {
                counter
                    .with_label_values(&[&user_id])
                    .inc_by(num_chunks as f64);
            }
            if let Some(counter) = &self.query_index_bytes {
                counter
                    .with_label_values(&[&user_id])
                    .inc_by(num_index_bytes as f64);
            }
            if let Some(counter) = &self.query_samples_processed {
                counter
                    .with_label_values(&[&user_id])
                    .inc_by(samples_processed as f64);
            }
            if let Some(counter) = &self.query_physical_samples_read {
                counter
                    .with_label_values(&[&user_id])
                    .inc_by(physical_samples_read as f64);
            }
            if let Some(counter) = &self.query_equivalent_samples_read {
                counter
                    .with_label_values(&[&user_id])
                    .inc_by(equivalent_samples_read as f64);
            }
            drop(service);
        }

        let fields = query_stats_fields_for_path(request.uri().path());
        let mut log_fields = vec![
            ("msg".to_string(), "query stats".to_string()),
            ("component".to_string(), "query-frontend".to_string()),
            (
                "method".to_string(),
                drop_unsafe_chars(request.method().as_str()).into_owned(),
            ),
            (
                "path".to_string(),
                drop_unsafe_chars(request.uri().path()).into_owned(),
            ),
            (
                "route_name".to_string(),
                request
                    .extensions()
                    .get::<RouteName>()
                    .map(|name| name.0.clone())
                    .unwrap_or_default(),
            ),
            (
                "user_agent".to_string(),
                drop_unsafe_chars(
                    request
                        .headers()
                        .get(http::header::USER_AGENT)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or(""),
                )
                .into_owned(),
            ),
            (
                "status_code".to_string(),
                query_response_status_code.to_string(),
            ),
            (
                RESPONSE_TIME.to_string(),
                format_duration_go(query_response_time),
            ),
            (
                RESPONSE_SIZE_BYTES.to_string(),
                query_response_size_bytes.to_string(),
            ),
            (
                QUERY_WALL_TIME_SECONDS.to_string(),
                go_format_float_v(wall_time as f64 / 1e9),
            ),
            (
                QUEUE_TIME_SECONDS.to_string(),
                go_format_float_v(
                    stats_ref
                        .map(|details| details.querier_stats.load_queue_time())
                        .unwrap_or(0) as f64
                        / 1e9,
                ),
            ),
            (
                "retries".to_string(),
                stats_ref
                    .map(|details| details.querier_stats.load_retries())
                    .unwrap_or(0)
                    .to_string(),
            ),
        ];
        if fields.fetched_series {
            log_fields.push((FETCHED_SERIES_COUNT.to_string(), num_series.to_string()));
        }
        if fields.fetched_chunks {
            log_fields.push((FETCHED_CHUNK_BYTES.to_string(), num_bytes.to_string()));
            log_fields.push((FETCHED_CHUNKS_COUNT.to_string(), num_chunks.to_string()));
        }
        if fields.fetched_index {
            log_fields.push((FETCHED_INDEX_BYTES.to_string(), num_index_bytes.to_string()));
        }
        if fields.sharded_queries {
            log_fields.push((
                SHARDED_QUERIES.to_string(),
                stats_ref
                    .map(|details| details.querier_stats.load_sharded_queries())
                    .unwrap_or(0)
                    .to_string(),
            ));
        }
        if fields.metrics_query {
            log_fields.push((
                SPLIT_QUERIES.to_string(),
                stats_ref
                    .map(|details| details.querier_stats.load_split_queries())
                    .unwrap_or(0)
                    .to_string(),
            ));
            log_fields.push((
                "spun_off_subqueries".to_string(),
                stats_ref
                    .map(|details| details.querier_stats.load_spun_off_subqueries())
                    .unwrap_or(0)
                    .to_string(),
            ));
            log_fields.push((
                "split_range_vectors".to_string(),
                stats_ref
                    .map(|details| details.querier_stats.load_split_range_vectors())
                    .unwrap_or(0)
                    .to_string(),
            ));
            log_fields.push((
                ESTIMATED_SERIES_COUNT.to_string(),
                stats_ref
                    .map(|details| details.querier_stats.load_estimated_series_count())
                    .unwrap_or(0)
                    .to_string(),
            ));
            log_fields.push((
                ENCODE_TIME_SECONDS.to_string(),
                go_format_float_v(
                    stats_ref
                        .map(|details| details.querier_stats.load_encode_time())
                        .unwrap_or(0) as f64
                        / 1e9,
                ),
            ));
            log_fields.push((
                REMOTE_EXECUTION_REQUEST_COUNT.to_string(),
                stats_ref
                    .map(|details| details.querier_stats.load_remote_execution_request_count())
                    .unwrap_or(0)
                    .to_string(),
            ));
            log_fields.push((
                "samples_processed".to_string(),
                samples_processed.to_string(),
            ));
        }
        if fields.samples_read {
            log_fields.push((
                "equivalent_samples_read".to_string(),
                equivalent_samples_read.to_string(),
            ));
            log_fields.push((
                "physical_samples_read".to_string(),
                physical_samples_read.to_string(),
            ));
        }
        if let Some(root_query_id) = request.extensions().get::<RootQueryId>() {
            log_fields.push(("root_query_id".to_string(), root_query_id.0.clone()));
        }
        if let Some(details) = stats_ref {
            if let (Some(min_t), Some(max_t)) = (details.min_t, details.max_t) {
                log_fields.push(("length".to_string(), format_signed_time_diff(max_t, min_t)));
            }
            if let Some(min_t) = details.min_t {
                log_fields.push((
                    "time_since_min_time".to_string(),
                    format_signed_time_diff(query_start_time, min_t),
                ));
            }
            if let Some(max_t) = details.max_t {
                log_fields.push((
                    "time_since_max_time".to_string(),
                    format_signed_time_diff(query_start_time, max_t),
                ));
            }
            if fields.results_cache_bytes {
                log_fields.push((
                    RESULTS_CACHE_HIT_BYTES.to_string(),
                    details.results_cache_hit_bytes.to_string(),
                ));
                log_fields.push((
                    RESULTS_CACHE_MISS_BYTES.to_string(),
                    details.results_cache_miss_bytes.to_string(),
                ));
            }
            if fields.metrics_query {
                log_fields.push((
                    "results_cache_hit_count".to_string(),
                    details.results_cache_hit_count.to_string(),
                ));
                log_fields.push((
                    "results_cache_miss_count".to_string(),
                    details.results_cache_miss_count.to_string(),
                ));
                log_fields.push((
                    "results_cache_set_count".to_string(),
                    details.results_cache_set_count.to_string(),
                ));
                log_fields.push((
                    "response_series_count".to_string(),
                    details.response_series_count.to_string(),
                ));
                log_fields.push((
                    "response_samples_count".to_string(),
                    details.response_samples_count.to_string(),
                ));
            }
        }
        if let Some(consistency) = request.extensions().get::<ReadConsistencyContext>() {
            if let Some(level) = &consistency.level {
                if matches!(level.as_str(), "strong" | "eventual") {
                    log_fields.push(("read_consistency".to_string(), level.clone()));
                }
            }
            if let Some(delay) = consistency.max_delay {
                if !delay.is_zero() {
                    log_fields.push((
                        "read_consistency_max_delay".to_string(),
                        format_go_duration(delay),
                    ));
                }
            }
        }
        self.append_request_headers(&mut log_fields, request.headers());

        let mut status = "success";
        let mut error_text = None;
        let mut effective_error = query_err;
        let mut non_2xx = None;
        if query_err.is_none() && query_response_status_code / 100 != 2 {
            non_2xx = Some(
                StatusCode::from_u16(query_response_status_code)
                    .ok()
                    .and_then(|status| status.canonical_reason())
                    .unwrap_or("")
                    .to_string(),
            );
        }
        if let Some(message) = non_2xx.as_deref() {
            error_text = Some(format!("downstream replied with {message}"));
            status = "failed";
        } else if let Some(err) = effective_error.take() {
            error_text = Some(err.to_string());
            status = match context_error_from_error(err) {
                Some(ContextError::Canceled) => "canceled",
                Some(ContextError::DeadlineExceeded) => "timeout",
                None => "failed",
            };
        } else if let Some(message) = error_text.take() {
            let _ = message;
        }
        log_fields.push(("status".to_string(), status.to_string()));
        if let Some(error_text) = error_text {
            log_fields.push(("err".to_string(), error_text));
        }
        log_fields.extend(format_query_string(details, query_string));
        self.log_info(request, log_fields);
    }

    fn append_request_headers(&self, fields: &mut Vec<(String, String)>, headers: &HeaderMap) {
        fields.extend(self.format_request_headers(headers));
    }

    /// Go Handler.formatRequestHeaders.
    pub fn format_request_headers(&self, headers: &HeaderMap) -> Vec<(String, String)> {
        let mut fields = Vec::new();
        if let Some(value) = sanitize_header_value(headers, &cache_control_safe_header(), true) {
            fields.push((cache_control_safe_header().log(), value));
        }
        for header in &self.safe_headers_to_log {
            if let Some(value) = sanitize_header_value(headers, header, false) {
                fields.push((header.log(), value));
            }
        }
        fields
    }

    fn log_info(&self, request: &Request<Vec<u8>>, mut fields: Vec<(String, String)>) {
        if let Some(tenant_ids) = tenant_ids_from_request(request) {
            fields.insert(0, ("user".to_string(), join_tenant_ids(&tenant_ids)));
        }
        let refs: Vec<(&str, &str)> = fields
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        self.logger.log(LogLevel::Info, &refs);
    }
}

/// Go safeHeader.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct SafeHeader(String);

impl SafeHeader {
    pub fn from_name(name: &str) -> Option<Self> {
        new_safe_header(name)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn log(&self) -> String {
        format!("header_{}", self.0.to_ascii_lowercase().replace('-', "_"))
    }
}

impl fmt::Display for SafeHeader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

pub const SENSITIVE_HEADER_NAMES: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-auth-token",
    "x-amz-security-token",
    "authentication-info",
    "www-authenticate",
    "proxy-authenticate",
    "x-csrf-token",
    "x-xsrf-token",
    "x-access-token",
    "x-session-token",
    "x-forwarded-authorization",
    "x-auth-request-access-token",
    "x-id-token",
];

/// Go isSensitiveHeaderName.
pub fn is_sensitive_header_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    SENSITIVE_HEADER_NAMES.iter().any(|header| *header == lower)
}

/// Go newSafeHeader.
pub fn new_safe_header(name: &str) -> Option<SafeHeader> {
    if is_sensitive_header_name(name) {
        return None;
    }
    Some(SafeHeader(name.to_string()))
}

/// Go safeHeadersToLog.
pub fn safe_headers_to_log(headers_to_log: &[String]) -> Vec<SafeHeader> {
    let mut safe_headers = Vec::new();
    for header in headers_to_log {
        if header.eq_ignore_ascii_case(CACHE_CONTROL_HEADER) {
            continue;
        }
        if let Some(safe) = new_safe_header(header) {
            safe_headers.push(safe);
        }
    }
    safe_headers
}

fn cache_control_safe_header() -> SafeHeader {
    SafeHeader(CACHE_CONTROL_HEADER.to_string())
}

/// Go sanitizeHeaderValue.
pub fn sanitize_header_value(
    headers: &HeaderMap,
    header_name: &SafeHeader,
    accept_empty: bool,
) -> Option<String> {
    let value = headers
        .get(header_name.as_str())
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .trim();
    let value = if value.is_empty() {
        String::new()
    } else {
        drop_unsafe_chars(value).into_owned()
    };
    if accept_empty || !value.is_empty() {
        Some(value)
    } else {
        None
    }
}

/// Go formatQueryString.
pub fn format_query_string(
    details: Option<&SharedQueryDetails>,
    query_string: &BTreeMap<String, Vec<String>>,
) -> Vec<(String, String)> {
    let details = details.and_then(|details| details_read(details).ok());
    let mut fields = Vec::new();
    for (key, values) in query_string {
        let mut formatted_value = details
            .as_deref()
            .and_then(|details| param_value_from_details(details, key))
            .unwrap_or_default();
        if formatted_value.is_empty() {
            formatted_value = values.join(",");
        }
        let key = format!("param_{}", drop_unsafe_chars(key));
        let value = drop_unsafe_chars(&line_breaks_to_spaces(&formatted_value)).into_owned();
        fields.push((key, value));
    }
    fields
}

fn param_value_from_details(details: &QueryDetails, param_name: &str) -> Option<String> {
    match param_name {
        "start" | "time" => details
            .start
            .map(mimir_common::logging::format_rfc3339_nano_utc),
        "end" => details
            .end
            .map(mimir_common::logging::format_rfc3339_nano_utc),
        "step" => {
            if details.step.is_zero() {
                None
            } else {
                Some(details.step.as_millis().to_string())
            }
        }
        "lookback_delta" => {
            if details.lookback_delta.is_zero() {
                None
            } else {
                Some(format_go_duration(details.lookback_delta))
            }
        }
        _ => None,
    }
}

fn line_breaks_to_spaces(value: &str) -> String {
    value.replace(['\r', '\n'], " ")
}

/// Go getQueryStats.
pub fn get_query_stats(
    query_response_time: Duration,
    details: Option<&SharedQueryDetails>,
) -> Vec<String> {
    let Some(details) = details else {
        return Vec::new();
    };
    let Ok(details) = details_read(details) else {
        return Vec::new();
    };
    let stats = &details.querier_stats;
    vec![
        stats_value(
            "querier_wall_time",
            StatsValue::Duration(stats.load_wall_time()),
        ),
        stats_value(
            "response_time",
            StatsValue::Duration(duration_nanos(query_response_time)),
        ),
        stats_value(
            "bytes_processed",
            StatsValue::Uint(stats.load_fetched_chunk_bytes() + stats.load_fetched_index_bytes()),
        ),
        stats_value(
            "samples_processed",
            StatsValue::Uint(stats.load_samples_processed()),
        ),
        stats_value(
            "equivalent_samples_read",
            StatsValue::Uint(stats.load_equivalent_samples_read()),
        ),
    ]
}

/// Go getResponseQueryStats.
pub fn get_response_query_stats(
    query_response_time: Duration,
    content_length_bytes: i64,
    root_query_id: &str,
    details: Option<&SharedQueryDetails>,
) -> Vec<String> {
    let Some(details) = details else {
        return Vec::new();
    };
    let Ok(details) = details_read(details) else {
        return Vec::new();
    };
    let stats = &details.querier_stats;
    let mut stats_response = vec![
        stats_value(
            ESTIMATED_SERIES_COUNT,
            StatsValue::Uint(stats.load_estimated_series_count()),
        ),
        stats_value(
            FETCHED_CHUNK_BYTES,
            StatsValue::Uint(stats.load_fetched_chunk_bytes()),
        ),
        stats_value(
            FETCHED_CHUNKS_COUNT,
            StatsValue::Uint(stats.load_fetched_chunks()),
        ),
        stats_value(
            FETCHED_INDEX_BYTES,
            StatsValue::Uint(stats.load_fetched_index_bytes()),
        ),
        stats_value(
            FETCHED_SERIES_COUNT,
            StatsValue::Uint(stats.load_fetched_series()),
        ),
        stats_value(
            QUERY_WALL_TIME_SECONDS,
            StatsValue::Seconds(stats.load_wall_time() as f64 / 1e9),
        ),
        stats_value(
            QUEUE_TIME_SECONDS,
            StatsValue::Seconds(stats.load_queue_time() as f64 / 1e9),
        ),
        stats_value(RESPONSE_SIZE_BYTES, StatsValue::Int(content_length_bytes)),
        stats_value(
            RESPONSE_TIME,
            StatsValue::Duration(duration_nanos(query_response_time)),
        ),
        stats_value(
            RESULTS_CACHE_HIT_BYTES,
            StatsValue::Int(details.results_cache_hit_bytes),
        ),
        stats_value(
            RESULTS_CACHE_MISS_BYTES,
            StatsValue::Int(details.results_cache_miss_bytes),
        ),
        stats_value(
            SHARDED_QUERIES,
            StatsValue::Uint(stats.load_sharded_queries() as u64),
        ),
        stats_value(
            SPLIT_QUERIES,
            StatsValue::Uint(stats.load_split_queries() as u64),
        ),
        stats_value(
            REMOTE_EXECUTION_REQUEST_COUNT,
            StatsValue::Uint(stats.load_remote_execution_request_count() as u64),
        ),
        stats_value(
            "physical_samples_read",
            StatsValue::Uint(stats.load_physical_samples_read()),
        ),
    ];
    if content_length_bytes >= 0 {
        stats_response.push(stats_value(
            ENCODE_TIME_SECONDS,
            StatsValue::Seconds(stats.load_encode_time() as f64 / 1e9),
        ));
    }
    if !root_query_id.is_empty() {
        stats_response.push(stats_value(
            mimir_common::rootqueryid::FIELD_NAME,
            StatsValue::String(root_query_id.to_string()),
        ));
    }
    stats_response
}

enum StatsValue {
    Duration(i64),
    Seconds(f64),
    Int(i64),
    Uint(u64),
    String(String),
}

fn stats_value(name: &str, value: StatsValue) -> String {
    match value {
        StatsValue::Duration(nanos) => {
            format!("{name};dur={}", format_go_float(nanos as f64 / 1_000_000.0))
        }
        StatsValue::Seconds(seconds) => format!("{name};dur={}", format_go_float(seconds)),
        StatsValue::Int(value) => format!("{name};val={value}"),
        StatsValue::Uint(value) => format!("{name};val={value}"),
        StatsValue::String(value) => format!("{name};val={value}"),
    }
}

fn format_go_float(value: f64) -> String {
    go_format_float_v(value)
}

fn duration_nanos(duration: Duration) -> i64 {
    duration.as_nanos().min(i64::MAX as u128) as i64
}

fn format_go_duration(duration: Duration) -> String {
    format_go_duration_nanos(duration_nanos(duration))
}

fn format_go_duration_nanos(nanos: i64) -> String {
    if nanos == 0 {
        return "0s".to_string();
    }
    let negative = nanos < 0;
    let mut remaining = if negative {
        nanos.wrapping_neg() as u64
    } else {
        nanos as u64
    };
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if remaining < 1_000 {
        out.push_str(&format!("{remaining}ns"));
        return out;
    }
    if remaining < 1_000_000 {
        push_duration_fraction(&mut out, remaining, 1_000, 3, "µs");
        return out;
    }
    if remaining < 1_000_000_000 {
        push_duration_fraction(&mut out, remaining, 1_000_000, 6, "ms");
        return out;
    }
    let hours = remaining / 3_600_000_000_000;
    remaining %= 3_600_000_000_000;
    let minutes = remaining / 60_000_000_000;
    remaining %= 60_000_000_000;
    let seconds = remaining / 1_000_000_000;
    let fraction = remaining % 1_000_000_000;
    if hours > 0 {
        out.push_str(&format!("{hours}h{minutes}m"));
    } else if minutes > 0 {
        out.push_str(&format!("{minutes}m"));
    }
    out.push_str(&seconds.to_string());
    if fraction != 0 {
        let mut fraction_text = format!("{fraction:09}");
        while fraction_text.ends_with('0') {
            fraction_text.pop();
        }
        out.push('.');
        out.push_str(&fraction_text);
    }
    out.push('s');
    out
}

fn push_duration_fraction(
    out: &mut String,
    value: u64,
    divisor: u64,
    frac_digits: usize,
    unit: &str,
) {
    let whole = value / divisor;
    let fraction = value % divisor;
    out.push_str(&whole.to_string());
    if fraction != 0 {
        let mut fraction_text = format!("{fraction:0frac_digits$}");
        while fraction_text.ends_with('0') {
            fraction_text.pop();
        }
        out.push('.');
        out.push_str(&fraction_text);
    }
    out.push_str(unit);
}

fn format_duration_go(duration: Duration) -> String {
    format_go_duration(duration)
}

fn format_signed_time_diff(lhs: SystemTime, rhs: SystemTime) -> String {
    match lhs.duration_since(rhs) {
        Ok(d) => format_go_duration_nanos(duration_nanos(d)),
        Err(err) => {
            let neg_mag = err.duration().as_nanos();
            let nanos = if neg_mag > i64::MAX as u128 {
                i64::MIN
            } else {
                -(neg_mag as i64)
            };
            format_go_duration_nanos(nanos)
        }
    }
}

/// 1:1 Go-like formatting helpers used by tests.
pub mod test_support {
    use super::*;

    pub fn format_duration(duration: Duration) -> String {
        super::format_go_duration(duration)
    }

    pub fn sorted_header_names(headers: &HeaderMap) -> Vec<String> {
        let mut names: Vec<String> = headers
            .keys()
            .map(|name| name.as_str().to_string())
            .collect();
        names.sort();
        names
    }

    pub fn stats_fields_for_path(path: &str) -> (bool, bool, bool, bool, bool, bool, bool) {
        let fields = query_stats_fields_for_path(path);
        (
            fields.fetched_series,
            fields.fetched_index,
            fields.fetched_chunks,
            fields.samples_read,
            fields.sharded_queries,
            fields.results_cache_bytes,
            fields.metrics_query,
        )
    }

    pub fn safe_stats() -> SafeStats {
        SafeStats::default()
    }
}

/// Test-only form override, since the Go test mutates req.Form directly.
#[derive(Clone, Debug)]
pub struct FormForTest(pub String);

#[cfg(test)]
mod user_cleanup_tests {
    use super::*;

    #[test]
    fn inactivity_expires_all_stats_counters_but_keeps_active_tenant() {
        struct NullLogger;
        impl Logger for NullLogger {
            fn log(&self, _: LogLevel, _: &[(&str, &str)]) {}
        }
        let registry = Registry::new();
        let handler = Handler::new(
            HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            Arc::new(|_| Ok(HandlerResponse::new(StatusCode::OK, vec![]))),
            Arc::new(NullLogger),
            Some(&registry),
        );
        for user in ["inactive", "active"] {
            let mut request = Request::builder()
                .uri("/api/v1/query")
                .body(vec![])
                .unwrap();
            request
                .extensions_mut()
                .insert(TenantIds(vec![user.into()]));
            assert_eq!(handler.serve_http(request).status(), StatusCode::OK);
        }
        let before = registry.gather();
        assert_eq!(before.len(), 8);
        assert!(before.iter().all(|f| f.get_metric().len() == 2));
        let now = SystemTime::now() + Duration::from_secs(16 * 60);
        let cleaner = handler.active_users.as_ref().unwrap().service.write();
        cleaner.update_user_timestamp("active", now);
        cleaner.iteration(now);
        let after = registry.gather();
        assert_eq!(after.len(), 8);
        assert!(after.iter().all(|f| f.get_metric().len() == 1
            && f.get_metric()[0]
                .get_label()
                .iter()
                .any(|l| l.get_name() == "user" && l.get_value() == "active")));
    }
}

#[cfg(test)]
mod stop_timeout_tests {
    use super::*;

    struct NullLogger;
    impl Logger for NullLogger {
        fn log(&self, _: LogLevel, _: &[(&str, &str)]) {}
    }

    fn request_with(cancellation: &Cancellation) -> Request<Vec<u8>> {
        let mut request = Request::builder()
            .uri("/api/v1/query")
            .body(vec![])
            .unwrap();
        request.extensions_mut().insert(cancellation.clone());
        request
    }

    #[test]
    fn stop_with_timeout_cancels_wedged_inflight_requests() {
        let handler = Arc::new(Handler::new(
            HandlerConfig::default(),
            Arc::new(|request: Request<Vec<u8>>| {
                let cancellation = request.extensions().get::<Cancellation>().unwrap().clone();
                let deadline = Instant::now() + Duration::from_secs(10);
                while !cancellation.is_cancelled() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(HandlerResponse::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    vec![],
                ))
            }),
            Arc::new(NullLogger),
            None,
        ));
        let cancellation = Cancellation::new();
        let worker = {
            let handler = Arc::clone(&handler);
            let request = request_with(&cancellation);
            std::thread::spawn(move || handler.serve_http(request))
        };
        while lock(&handler.state).inflight_requests == 0 {
            std::thread::sleep(Duration::from_millis(2));
        }
        let start = Instant::now();
        handler.stop_with_timeout(Duration::from_millis(100));
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "took {:?}",
            start.elapsed()
        );
        assert!(cancellation.is_cancelled());
        worker.join().unwrap();
    }

    #[test]
    fn stop_with_timeout_returns_immediately_when_requests_finish() {
        let handler = Arc::new(Handler::new(
            HandlerConfig::default(),
            Arc::new(|_| {
                std::thread::sleep(Duration::from_millis(20));
                Ok(HandlerResponse::new(StatusCode::OK, vec![]))
            }),
            Arc::new(NullLogger),
            None,
        ));
        let cancellation = Cancellation::new();
        let worker = {
            let handler = Arc::clone(&handler);
            let request = request_with(&cancellation);
            std::thread::spawn(move || handler.serve_http(request))
        };
        while lock(&handler.state).inflight_requests == 0 {
            std::thread::sleep(Duration::from_millis(2));
        }
        let start = Instant::now();
        handler.stop_with_timeout(Duration::from_secs(5));
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(!cancellation.is_cancelled());
        assert_eq!(worker.join().unwrap().status(), StatusCode::OK);
    }
}

#[cfg(test)]
mod time_since_logging_tests {
    use super::*;
    use std::sync::Mutex;

    struct CaptureLogger {
        records: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
    }

    impl Logger for CaptureLogger {
        fn log(&self, _level: LogLevel, fields: &[(&str, &str)]) {
            let mut map = BTreeMap::new();
            for (k, v) in fields {
                map.insert((*k).to_string(), (*v).to_string());
            }
            self.records.lock().unwrap().push(map);
        }
    }

    #[test]
    fn report_query_stats_logs_signed_time_since_min_and_max_time() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let logger = Arc::new(CaptureLogger {
            records: Arc::clone(&records),
        });
        let handler = Handler::new(
            HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            Arc::new(|_req: Request<Vec<u8>>| {
                Ok(HandlerResponse::new(StatusCode::OK, b"{}".to_vec()))
            }),
            Arc::clone(&logger) as Arc<dyn Logger>,
            None,
        );

        let fixed_start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let cases = [
            (
                fixed_start - Duration::from_secs(24 * 3600),
                fixed_start - Duration::from_secs(12 * 3600),
                "24h0m0s",
                "12h0m0s",
                "12h0m0s",
            ),
            (
                fixed_start + Duration::from_secs(5 * 60),
                fixed_start + Duration::from_secs(10 * 60),
                "-5m0s",
                "-10m0s",
                "5m0s",
            ),
            (
                fixed_start - Duration::from_nanos(1_000_500),
                fixed_start + Duration::from_nanos(1_001_000),
                "1.0005ms",
                "-1.001ms",
                "2.0015ms",
            ),
        ];

        let mut params = BTreeMap::new();
        params.insert("query".to_string(), vec!["up".to_string()]);
        let mut req = Request::builder()
            .uri("/prometheus/api/v1/query_range?query=up")
            .body(Vec::new())
            .unwrap();
        req.extensions_mut()
            .insert(TenantIds(vec!["tenant-1".to_string()]));

        for (min_t, max_t, exp_since_min, exp_since_max, exp_len) in cases {
            records.lock().unwrap().clear();
            let details =
                crate::querymiddleware::querydetails::QueryDetailsContext::new_empty().details;
            {
                let mut guard = details.write().unwrap();
                guard.min_t = Some(min_t);
                guard.max_t = Some(max_t);
            }
            handler.report_query_stats(
                &req,
                &params,
                fixed_start,
                Duration::from_millis(10),
                2,
                Some(&details),
                200,
                None,
            );

            let logged = records.lock().unwrap();
            let stats_log = logged
                .iter()
                .find(|m| m.get("msg").map(String::as_str) == Some("query stats"))
                .expect("expected query stats log line");
            assert_eq!(
                stats_log.get("time_since_min_time").map(String::as_str),
                Some(exp_since_min)
            );
            assert_eq!(
                stats_log.get("time_since_max_time").map(String::as_str),
                Some(exp_since_max)
            );
            assert_eq!(stats_log.get("length").map(String::as_str), Some(exp_len));
        }
    }

    #[test]
    fn format_signed_time_diff_handles_exact_positive_and_negative_durations() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        assert_eq!(
            format_signed_time_diff(now, now - Duration::from_secs(24 * 3600)),
            "24h0m0s"
        );
        assert_eq!(
            format_signed_time_diff(now, now + Duration::from_secs(5 * 60)),
            "-5m0s"
        );
        assert_eq!(format_signed_time_diff(now, now), "0s");
        assert_eq!(format_go_duration_nanos(1_000_500), "1.0005ms");
        assert_eq!(format_go_duration_nanos(-1_000_500), "-1.0005ms");
        assert_eq!(format_go_duration_nanos(1_001_000), "1.001ms");
        assert_eq!(format_go_duration_nanos(-1_001_000), "-1.001ms");
        assert_eq!(format_go_duration_nanos(1_005), "1.005µs");
        assert_eq!(format_go_duration_nanos(-1_005), "-1.005µs");
    }

    #[test]
    fn lbac_400_error_emits_trailing_newline_and_nosniff() {
        struct UnreachableRt;
        impl RoundTripper for UnreachableRt {
            fn round_trip(&self, _request: Request<Vec<u8>>) -> Result<HandlerResponse, BoxError> {
                panic!("LBAC error must short-circuit before round_trip");
            }
        }
        struct LocalNullLogger;
        impl Logger for LocalNullLogger {
            fn log(&self, _: LogLevel, _: &[(&str, &str)]) {}
        }
        let handler = Handler::new(
            HandlerConfig::default(),
            Arc::new(UnreachableRt),
            Arc::new(LocalNullLogger),
            None,
        );
        let mut req = Request::builder()
            .method("GET")
            .uri("/prometheus/api/v1/query?query=up")
            .header(mimir_common::tenant::ORG_ID_HEADER_NAME, "tenant-a")
            .body(Vec::new())
            .unwrap();
        req.extensions_mut()
            .insert(LbacError("invalid label selector policy".to_string()));
        let resp = handler.serve_http(req);
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            resp.headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            resp.headers()
                .get("x-content-type-options")
                .and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
        assert_eq!(
            String::from_utf8(resp.into_body()).unwrap(),
            "invalid label selector policy\n"
        );
    }

    #[test]
    fn internal_query_timeout_frame_from_querier_renders_http_500_prometheus_json_through_frontend()
    {
        use crate::querymiddleware::codec::Codec;
        use crate::querymiddleware::engine::EngineQueryRequestRoundTripperHandler;
        use crate::querymiddleware::roundtrip::MetricsQueryHandler;
        use crate::querymiddleware::tripperware::context_from_request;
        use crate::v2::frontend::{
            Config as FrontendV2Config, Frontend, FrontendError, ProtobufResponseStream,
            RequestContext,
        };
        use crate::v2::remoteexec::{
            register_remote_execution_materializers, ProtobufFrontend, ResponseStream,
        };
        use mimir_proto::cortexpb::QueryErrorType;
        use mimir_proto::frontendv2pb::query_result_stream_request::Data;
        use mimir_proto::frontendv2pb::QueryResultStreamRequest;
        use mimir_proto::querierpb::{Error as QuerierError, EvaluateQueryRequest};

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let frontend = Frontend::new(
            FrontendV2Config::default(),
            Arc::new(|_: &str| Duration::ZERO),
            None,
        )
        .unwrap();

        struct TimeoutFrameFrontend {
            frontend: Arc<Frontend>,
            recv_handles:
                parking_lot::Mutex<Vec<tokio::task::JoinHandle<Result<(), FrontendError>>>>,
        }

        #[async_trait::async_trait]
        impl ProtobufFrontend for TimeoutFrameFrontend {
            async fn do_protobuf_request(
                &self,
                ctx: &RequestContext,
                _request: EvaluateQueryRequest,
                _min_t: std::time::SystemTime,
                _max_t: std::time::SystemTime,
            ) -> Result<Arc<dyn ResponseStream>, FrontendError> {
                let (request, stream_ctx, _) = self.frontend.create_new_request(ctx)?;
                let mut request = request.clone_request_shell();
                let pb_stream = Arc::new(ProtobufResponseStream::new(
                    ctx.clone(),
                    stream_ctx,
                    request.query_id,
                    "tenant-a".to_string(),
                    Arc::clone(&self.frontend),
                ));
                request.protobuf_response_stream = Some(Arc::clone(&pb_stream));
                let req_arc = Arc::new(request);
                let frame = QueryResultStreamRequest {
                    query_id: req_arc.query_id,
                    data: Some(Data::Error(QuerierError {
                        r#type: QueryErrorType::Internal as i32,
                        message: "context deadline exceeded: query timed out".to_string(),
                    })),
                };
                let frontend = Arc::clone(&self.frontend);
                let handle = tokio::spawn(async move {
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        frontend.receive_result_for_protobuf_request_async(
                            &req_arc,
                            frame,
                            futures::stream::empty(),
                        ),
                    )
                    .await
                    .expect("timed out delivering Internal timeout frame to ProtobufResponseStream")
                });
                self.recv_handles.lock().push(handle);
                Ok(pb_stream)
            }
        }

        let pb_frontend = Arc::new(TimeoutFrameFrontend {
            frontend: Arc::clone(&frontend),
            recv_handles: parking_lot::Mutex::new(Vec::new()),
        });
        let mut planner = mimir_streamingpromql::engine::QueryPlanner::try_new(
            mimir_streamingpromql::EngineOptions::default(),
        )
        .unwrap();
        planner.set_query_plan_version_provider(Arc::new(
            mimir_streamingpromql::planning::passes::maximum_supported_version_query_plan_version_provider(),
        ));
        planner.register_query_plan_optimization_pass(Arc::new(
            mimir_streamingpromql::optimize::plan::remoteexec::OptimizationPass::new(),
        ));
        let engine = mimir_streamingpromql::Engine::new_with_planner(
            mimir_streamingpromql::EngineOptions::default(),
            mimir_streamingpromql::QueryLimits::default(),
            planner,
        )
        .unwrap();
        register_remote_execution_materializers(
            &engine,
            Arc::clone(&pb_frontend) as Arc<dyn ProtobufFrontend>,
            crate::v2::Config::default(),
            rt.handle().clone(),
        )
        .unwrap();
        let codec = Codec::new(Duration::from_secs(300), "json".to_string(), &[]);
        let mqe_handler = Arc::new(EngineQueryRequestRoundTripperHandler::new(
            engine,
            codec.clone(),
            false,
            rt.handle().clone(),
        ));

        struct MqeRoundTripper {
            codec: Codec,
            mqe: Arc<EngineQueryRequestRoundTripperHandler>,
        }
        impl RoundTripper for MqeRoundTripper {
            fn round_trip(&self, request: Request<Vec<u8>>) -> Result<HandlerResponse, BoxError> {
                let ctx = context_from_request(&request);
                let decoded = self
                    .codec
                    .decode_metrics_query_request(&request)
                    .map_err(|e| Box::new(e) as BoxError)?;
                self.mqe
                    .do_req(&ctx, &decoded)
                    .map(|_| HandlerResponse::new(StatusCode::OK, Vec::new()))
                    .map_err(|e| Box::new(e) as BoxError)
            }
        }

        struct LocalNullLogger;
        impl Logger for LocalNullLogger {
            fn log(&self, _: LogLevel, _: &[(&str, &str)]) {}
        }
        let handler = Handler::new(
            HandlerConfig::default(),
            Arc::new(MqeRoundTripper {
                codec,
                mqe: mqe_handler,
            }),
            Arc::new(LocalNullLogger),
            None,
        );
        let req = Request::builder()
            .method("GET")
            .uri("/prometheus/api/v1/query?query=up&time=1000")
            .header(mimir_common::tenant::ORG_ID_HEADER_NAME, "tenant-a")
            .body(Vec::new())
            .unwrap();
        let resp = handler.serve_http(req);
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            resp.headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(
            String::from_utf8(resp.into_body()).unwrap(),
            r#"{"status":"error","errorType":"internal","error":"context deadline exceeded: query timed out"}"#
        );

        let handles: Vec<_> = pb_frontend.recv_handles.lock().drain(..).collect();
        assert_eq!(
            handles.len(),
            1,
            "expected MQE to execute one remote protobuf request"
        );
        rt.block_on(async {
            for h in handles {
                tokio::time::timeout(Duration::from_secs(5), h)
                    .await
                    .expect("timed out joining receiver task")
                    .expect("receiver task panicked")
                    .expect("receiver returned unexpected error");
            }
        });
    }
}
