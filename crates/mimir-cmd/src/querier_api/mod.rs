//! Querier HTTP API.
//!
//! Ported from github.com/grafana/mimir/pkg/api/handlers.go (NewQuerierHandler),
//! github.com/grafana/mimir/pkg/api/api.go (RegisterQueryAPI, RegisterQueryable) and
//! github.com/prometheus/prometheus/web/api/v1/api.go (respond, respondError).

mod cardinality;
#[cfg(test)]
mod conformance_tests;
mod form;
mod json;
mod labels;
mod metadata;
pub(crate) mod query;
mod remote_read;
mod search;
pub(crate) mod tenant;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Instant;

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::Response;
use axum::routing::{on, MethodFilter};
use axum::Router;
use mimir_proto::httpgrpcpb::{Header as HttpGrpcHeader, HttpRequest, HttpResponse};
use mimir_querier::block_streaming::StreamContext;
use mimir_querier::worker::context::WorkerContext;

use self::form::Form;
use crate::targets::extra_str;
use crate::targets_querier::QuerierModule;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Endpoint {
    Read,
    Query,
    QueryRange,
    QueryExemplars,
    Labels,
    LabelValues,
    Series,
    Metadata,
    CardinalityLabelNames,
    CardinalityLabelValues,
    CardinalityActiveSeries,
    CardinalityActiveNativeHistogramMetrics,
    FormatQuery,
    SearchMetricNames,
    SearchLabelNames,
    SearchLabelValues,
    BuildInfo,
    UserStats,
}

impl Endpoint {
    /// Routes handled by Prometheus's `v1.API` (`promRouter` in Go `pkg/api/handlers.go:327-340`),
    /// which wraps responses in `httputil.SetCORS` (setting `Vary: Origin`). Custom Mimir handlers
    /// (/read, /metadata, /cardinality/*, /search/*, /user_stats, /buildinfo) do NOT go through
    /// `promRouter` and must not emit `Vary: Origin`.
    fn is_prom_router_endpoint(self) -> bool {
        matches!(
            self,
            Self::Query
                | Self::QueryRange
                | Self::QueryExemplars
                | Self::Labels
                | Self::LabelValues
                | Self::Series
                | Self::FormatQuery
        )
    }
}

const GET: &[&str] = &["GET"];
const POST: &[&str] = &["POST"];
const GET_POST: &[&str] = &["GET", "POST"];
const GET_POST_DELETE: &[&str] = &["GET", "POST", "DELETE"];

const QUERIER_ROUTES: &[(Endpoint, &str, &[&str])] = &[
    (Endpoint::Read, "/read", POST),
    (Endpoint::Query, "/query", GET_POST),
    (Endpoint::QueryRange, "/query_range", GET_POST),
    (Endpoint::QueryExemplars, "/query_exemplars", GET_POST),
    (Endpoint::Labels, "/labels", GET_POST),
    (Endpoint::LabelValues, "/label/{name}/values", GET),
    (Endpoint::Series, "/series", GET_POST_DELETE),
    (Endpoint::Metadata, "/metadata", GET),
    (
        Endpoint::CardinalityLabelNames,
        "/cardinality/label_names",
        GET_POST,
    ),
    (
        Endpoint::CardinalityLabelValues,
        "/cardinality/label_values",
        GET_POST,
    ),
    (
        Endpoint::CardinalityActiveSeries,
        "/cardinality/active_series",
        GET_POST,
    ),
    (
        Endpoint::CardinalityActiveNativeHistogramMetrics,
        "/cardinality/active_native_histogram_metrics",
        GET_POST,
    ),
    (Endpoint::FormatQuery, "/format_query", GET_POST),
    (
        Endpoint::SearchMetricNames,
        "/search/metric_names",
        GET_POST,
    ),
    (Endpoint::SearchLabelNames, "/search/label_names", GET_POST),
    (
        Endpoint::SearchLabelValues,
        "/search/label_values",
        GET_POST,
    ),
];

#[derive(Clone, Debug)]
pub(crate) struct Route {
    pub(crate) endpoint: Endpoint,
    pub(crate) template: String,
    pub(crate) methods: &'static [&'static str],
    pub(crate) name: String,
    pub(crate) auth: bool,
    pub(crate) instrumented: bool,
}

impl Route {
    fn new(
        endpoint: Endpoint,
        template: String,
        methods: &'static [&'static str],
        auth: bool,
        instrumented: bool,
    ) -> Self {
        let name = crate::server::metrics::make_label_value(&template);
        Self {
            endpoint,
            template,
            methods,
            name,
            auth,
            instrumented,
        }
    }

    fn match_path(&self, path: &str) -> Option<String> {
        match self.template.split_once("{name}") {
            None => (self.template == path).then(String::new),
            Some((pre, post)) => {
                let name = path.strip_prefix(pre)?.strip_suffix(post)?;
                (!name.is_empty() && !name.contains('/')).then(|| name.to_string())
            }
        }
    }

    fn axum_path(&self) -> String {
        self.template.replace("{name}", ":name")
    }
}

/// Go path.Join.
pub(crate) fn path_join(parts: &[&str]) -> String {
    let joined = parts
        .iter()
        .filter(|p| !p.is_empty())
        .copied()
        .collect::<Vec<_>>()
        .join("/");
    if joined.is_empty() {
        return String::new();
    }
    let rooted = joined.starts_with('/');
    let mut stack: Vec<&str> = Vec::new();
    for segment in joined.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                if stack.last().is_some_and(|s| *s != "..") {
                    stack.pop();
                } else if !rooted {
                    stack.push("..");
                }
            }
            s => stack.push(s),
        }
    }
    let body = stack.join("/");
    match (rooted, body.is_empty()) {
        (true, _) => format!("/{body}"),
        (false, true) => ".".to_string(),
        (false, false) => body,
    }
}

fn prometheus_http_prefix(module: &QuerierModule) -> String {
    extra_str(
        &module.config,
        &["api", "prometheus_http_prefix"],
        "http.prometheus-http-prefix",
        "/prometheus",
    )
}

/// Routes of the internal querier router (handlers.go NewQuerierHandler), served to the
/// query-frontend through the querier worker.
pub(crate) fn internal_routes(module: &QuerierModule) -> Vec<Route> {
    let prefix = path_join(&[
        &module.config.server.http_path_prefix,
        &prometheus_http_prefix(module),
        "/api/v1",
    ]);
    QUERIER_ROUTES
        .iter()
        .map(|(endpoint, suffix, methods)| {
            Route::new(
                *endpoint,
                path_join(&[&prefix, suffix]),
                methods,
                true,
                true,
            )
        })
        .collect()
}

/// Routes registered on the external server (api.go RegisterQueryAPI and RegisterQueryable).
pub(crate) fn external_routes(module: &QuerierModule) -> Vec<Route> {
    let prefix = path_join(&[&prometheus_http_prefix(module), "/api/v1"]);
    let mut out: Vec<Route> = QUERIER_ROUTES
        .iter()
        .map(|(endpoint, suffix, methods)| {
            Route::new(
                *endpoint,
                path_join(&[&prefix, suffix]),
                methods,
                true,
                true,
            )
        })
        .collect();
    out.insert(
        8,
        Route::new(
            Endpoint::BuildInfo,
            path_join(&[&prefix, "/status/buildinfo"]),
            GET,
            false,
            false,
        ),
    );
    out
}

pub(crate) fn user_stats_route() -> Route {
    Route::new(
        Endpoint::UserStats,
        "/api/v1/user_stats".to_string(),
        GET,
        true,
        false,
    )
}

fn method_filter(methods: &[&str]) -> MethodFilter {
    let mut filter: Option<MethodFilter> = None;
    for method in methods {
        let next = match *method {
            "GET" => MethodFilter::GET,
            "POST" => MethodFilter::POST,
            "DELETE" => MethodFilter::DELETE,
            other => unreachable!("unsupported method {other}"),
        };
        filter = Some(match filter {
            Some(f) => f.or(next),
            None => next,
        });
    }
    filter.unwrap_or(MethodFilter::GET)
}

/// Registers the querier HTTP API on the external router.
pub(crate) fn register_routes(mut router: Router, module: Arc<QuerierModule>) -> Router {
    let mut routes = Vec::new();
    if module.register_query_api {
        routes.extend(external_routes(&module));
    }
    routes.push(user_stats_route());
    for route in routes {
        let path = route.axum_path();
        let filter = method_filter(route.methods);
        let module = Arc::clone(&module);
        router = router.route(
            &path,
            on(filter, move |request: Request| {
                let module = Arc::clone(&module);
                let route = route.clone();
                async move { serve_route(module, &route, request).await }
            }),
        );
    }
    router
}

pub(crate) struct ApiRequest {
    pub(crate) method: Method,
    pub(crate) headers: HeaderMap,
    pub(crate) form: Form,
    pub(crate) body: Bytes,
    pub(crate) label_name: String,
    pub(crate) propagation: mimir_common::propagation::Context,
}

fn decoded_path(raw: &str) -> String {
    form::path_unescape(raw).unwrap_or_else(|_| raw.to_string())
}

/// Serves a request through the internal querier router (worker dispatch).
#[cfg(test)]
pub(crate) async fn route_query_request(module: Arc<QuerierModule>, request: Request) -> Response {
    route_query_request_with_context(module, request, None).await
}

/// Like [`route_query_request`], additionally aborting the query once the worker's request
/// context is cancelled.
pub(crate) async fn route_query_request_with_context(
    module: Arc<QuerierModule>,
    request: Request,
    worker_ctx: Option<WorkerContext>,
) -> Response {
    let tenant = match tenant::resolve_query_tenant(&module, request.headers()) {
        Ok(tenant) => tenant,
        Err(response) => return response,
    };
    if let Err(response) = label_access_middleware(&module, &request) {
        return response;
    }
    let path = decoded_path(request.uri().path());
    let method = request.method().as_str().to_string();
    let mut path_matched = false;
    for route in internal_routes(&module) {
        let Some(name) = route.match_path(&path) else {
            continue;
        };
        if !route.methods.contains(&method.as_str()) {
            path_matched = true;
            continue;
        }
        return dispatch(module, &route, request, name, Some(tenant), worker_ctx).await;
    }
    if path_matched {
        return status_only(405);
    }
    crate::http::not_found_handler().await
}

async fn serve_route(module: Arc<QuerierModule>, route: &Route, request: Request) -> Response {
    let path = decoded_path(request.uri().path());
    let name = route.match_path(&path).unwrap_or_default();
    let tenant = if route.auth {
        match tenant::resolve_query_tenant(&module, request.headers()) {
            Ok(tenant) => Some(tenant),
            Err(response) => return response,
        }
    } else {
        None
    };
    if let Err(response) = label_access_middleware(&module, &request) {
        return response;
    }
    dispatch(module, route, request, name, tenant, None).await
}

/// querier_labelaccess.NewLabelAccessMiddleware around the internal querier router.
fn label_access_middleware(module: &QuerierModule, request: &Request) -> Result<(), Response> {
    if !module.label_access_control_enabled {
        return Ok(());
    }
    let values: Vec<String> = request
        .headers()
        .get_all(mimir_querier::labelaccess::HTTP_HEADER_KEY)
        .iter()
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
        .collect();
    mimir_querier::labelaccess::label_access_middleware(request.uri().path(), &values)
        .map(|_| ())
        .map_err(|err| http_error(400, &err))
}

async fn dispatch(
    module: Arc<QuerierModule>,
    route: &Route,
    request: Request,
    label_name: String,
    tenant: Option<String>,
    worker_ctx: Option<WorkerContext>,
) -> Response {
    let start = Instant::now();
    let stream_ctx = StreamContext::background();
    if let Some(deadline) = worker_ctx.as_ref().and_then(WorkerContext::deadline) {
        stream_ctx.set_deadline(deadline);
    }
    let cancel_on_drop = CancelStreamOnDrop(stream_ctx.clone());
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, usize::MAX)
        .await
        .unwrap_or_default();
    let method = parts.method.as_str().to_string();
    let metrics = Arc::clone(&module.request_metrics);
    let inflight = route
        .instrumented
        .then(|| {
            metrics
                .inflight_requests
                .as_ref()
                .map(|m| m.with_label_values(&[&method, &route.name]))
        })
        .flatten();
    if let Some(gauge) = &inflight {
        gauge.inc();
    }
    if route.instrumented {
        if let Some(metric) = &metrics.received_message_size {
            metric
                .with_label_values(&[&method, &route.name])
                .observe(body.len() as f64);
        }
    }
    let form = Form::parse(
        &parts.method,
        &parts.headers,
        crate::grpc::raw_query(&parts),
        &body,
    );
    let stats = worker_ctx.as_ref().and_then(WorkerContext::stats);
    let mut propagation = mimir_querier::query_context::with_query_cancellation(
        &crate::targets_querier::query_propagation_with(
            &parts.headers,
            module.label_access_control_enabled,
        ),
        stream_ctx.clone(),
    );
    if let Some(stats) = &stats {
        propagation =
            mimir_querier::query_context::with_query_stats(&propagation, Arc::clone(stats));
    }
    let api_request = Arc::new(ApiRequest {
        method: parts.method.clone(),
        propagation,
        headers: parts.headers.clone(),
        form,
        body,
        label_name,
    });
    let tenant = tenant.unwrap_or_default();
    let work = handle(&module, route.endpoint, &tenant, api_request, &stream_ctx);
    let response = match &worker_ctx {
        Some(worker_ctx) => tokio::select! {
            biased;
            _ = worker_ctx.canceled() => {
                stream_ctx.cancel_with(
                    worker_ctx.cause().unwrap_or_else(|| "context canceled".to_string()),
                );
                query::cancelled_error(&stream_ctx).response()
            }
            response = work => response,
        },
        None => work.await,
    };
    let status = response.status().as_u16().to_string();
    let (mut response_parts, response_body) = response.into_parts();
    if route.endpoint.is_prom_router_endpoint() {
        let has_vary_origin = response_parts
            .headers
            .get_all(axum::http::header::VARY)
            .iter()
            .any(|v| v.to_str().is_ok_and(|s| s.eq_ignore_ascii_case("Origin")));
        if !has_vary_origin {
            response_parts
                .headers
                .append(axum::http::header::VARY, HeaderValue::from_static("Origin"));
        }
    }
    let body = Body::new(InstrumentedBody {
        inner: response_body,
        sent_bytes: 0,
        start,
        method,
        route_name: route.name.clone(),
        status,
        metrics: route.instrumented.then_some(metrics),
        inflight,
        recorded: false,
        stats,
        _cancel_on_drop: cancel_on_drop,
    });
    Response::from_parts(response_parts, body)
}

/// Cancels the request's streams when the request ends, however it ends: completion, the HTTP
/// client going away, or the worker dropping the handler future. It travels with the response
/// body because lazy bodies (streamed remote read) keep reading backend streams while polled.
struct CancelStreamOnDrop(StreamContext);

impl Drop for CancelStreamOnDrop {
    fn drop(&mut self) {
        self.0.cancel_with("context canceled");
    }
}

struct InstrumentedBody {
    inner: Body,
    sent_bytes: usize,
    start: Instant,
    method: String,
    route_name: String,
    status: String,
    metrics: Option<Arc<mimir_querier::dispatcher::RequestMetrics>>,
    inflight: Option<prometheus::Gauge>,
    recorded: bool,
    stats: Option<Arc<mimir_querier::stats::SafeStats>>,
    _cancel_on_drop: CancelStreamOnDrop,
}

impl InstrumentedBody {
    fn finish(&mut self) {
        if self.recorded {
            return;
        }
        self.recorded = true;
        if let Some(stats) = &self.stats {
            stats.add_wall_time(self.start.elapsed());
        }
        if let Some(metrics) = &self.metrics {
            if let Some(metric) = &metrics.sent_message_size {
                metric
                    .with_label_values(&[&self.method, &self.route_name])
                    .observe(self.sent_bytes as f64);
            }
            if let Some(metric) = &metrics.request_duration {
                metric
                    .with_label_values(&[&self.method, &self.route_name, &self.status, "false"])
                    .observe(self.start.elapsed().as_secs_f64());
            }
        }
        if let Some(gauge) = self.inflight.take() {
            gauge.dec();
        }
    }
}

impl Drop for InstrumentedBody {
    fn drop(&mut self) {
        self.finish();
    }
}

impl http_body::Body for InstrumentedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let poll = std::pin::Pin::new(&mut self.inner).poll_frame(cx);
        match &poll {
            std::task::Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    self.sent_bytes += data.len();
                }
            }
            std::task::Poll::Ready(None) | std::task::Poll::Ready(Some(Err(_))) => {
                self.finish();
            }
            std::task::Poll::Pending => {}
        }
        poll
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// Runs a synchronous handler on the blocking pool so the request's disconnect, worker
/// cancellation and timeout stay observable while it evaluates.
async fn blocking<F>(f: F) -> Response
where
    F: FnOnce() -> Response + Send + 'static,
{
    let trace_ctx = mimir_common::tracing::current_propagation_context();
    match tokio::task::spawn_blocking(move || {
        mimir_common::tracing::with_sync_trace_context(trace_ctx.unwrap_or_default(), f)
    })
    .await
    {
        Ok(response) => response,
        Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
        Err(_) => {
            ApiError::new(ErrorType::Canceled, "query was canceled in query execution").response()
        }
    }
}

async fn handle(
    module: &Arc<QuerierModule>,
    endpoint: Endpoint,
    tenant: &str,
    request: Arc<ApiRequest>,
    cancel: &StreamContext,
) -> Response {
    let module_owned = Arc::clone(module);
    let tenant_owned = tenant.to_string();
    let request_owned = Arc::clone(&request);
    match endpoint {
        Endpoint::Query => query::handle_query(module, tenant, request, false, cancel).await,
        Endpoint::QueryRange => query::handle_query(module, tenant, request, true, cancel).await,
        Endpoint::QueryExemplars => query::handle_query_exemplars(module, tenant, &request).await,
        Endpoint::FormatQuery => query::handle_format_query(&request),
        Endpoint::Labels => {
            blocking(move || {
                labels::handle_label_names(&module_owned, &tenant_owned, &request_owned)
            })
            .await
        }
        Endpoint::LabelValues => {
            blocking(move || {
                labels::handle_label_values(&module_owned, &tenant_owned, &request_owned)
            })
            .await
        }
        Endpoint::Series => {
            blocking(move || labels::handle_series(&module_owned, &tenant_owned, &request_owned))
                .await
        }
        Endpoint::Metadata => {
            blocking(move || {
                metadata::handle_metadata(&module_owned, &tenant_owned, &request_owned)
            })
            .await
        }
        Endpoint::Read => {
            blocking(move || {
                remote_read::handle_remote_read(&module_owned, &tenant_owned, &request_owned)
            })
            .await
        }
        Endpoint::CardinalityLabelNames => {
            cardinality::handle_label_names(module, tenant, &request).await
        }
        Endpoint::CardinalityLabelValues => {
            cardinality::handle_label_values(module, tenant, &request).await
        }
        Endpoint::CardinalityActiveSeries => {
            cardinality::handle_active_series(module, tenant, &request).await
        }
        Endpoint::CardinalityActiveNativeHistogramMetrics => {
            cardinality::handle_active_native_histogram_metrics(module, tenant, &request).await
        }
        Endpoint::UserStats => cardinality::handle_user_stats(module, tenant, &request).await,
        Endpoint::SearchMetricNames => {
            blocking(move || {
                search::handle_search(
                    &module_owned,
                    &tenant_owned,
                    &request_owned,
                    search::Kind::MetricNames,
                )
            })
            .await
        }
        Endpoint::SearchLabelNames => {
            blocking(move || {
                search::handle_search(
                    &module_owned,
                    &tenant_owned,
                    &request_owned,
                    search::Kind::LabelNames,
                )
            })
            .await
        }
        Endpoint::SearchLabelValues => {
            blocking(move || {
                search::handle_search(
                    &module_owned,
                    &tenant_owned,
                    &request_owned,
                    search::Kind::LabelValues,
                )
            })
            .await
        }
        Endpoint::BuildInfo => crate::http::buildinfo_response(&module.config),
    }
}

/// Serves a request received over httpgrpc by the querier worker.
#[cfg(test)]
pub(crate) async fn serve_query_http(
    module: Arc<QuerierModule>,
    request: &HttpRequest,
) -> HttpResponse {
    serve_query_http_with_context(module, request, None).await
}

/// Like [`serve_query_http`], aborting the query once the worker's request context is cancelled.
pub(crate) async fn serve_query_http_with_context(
    module: Arc<QuerierModule>,
    request: &HttpRequest,
    worker_ctx: Option<WorkerContext>,
) -> HttpResponse {
    let method = if request.method.is_empty() {
        "GET"
    } else {
        &request.method
    };
    let mut headers = HeaderMap::new();
    for header in &request.headers {
        if let Ok(name) = axum::http::HeaderName::from_bytes(header.key.as_bytes()) {
            for value in &header.values {
                if let Ok(value) = HeaderValue::from_bytes(value.as_bytes()) {
                    headers.append(name.clone(), value);
                }
            }
        }
    }
    let (uri, long_query) = crate::grpc::split_long_url(&request.url);
    let req = match Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::from(request.body.to_vec()))
    {
        Ok(mut req) => {
            *req.headers_mut() = headers;
            if let Some(query) = long_query {
                req.extensions_mut().insert(query);
            }
            req
        }
        Err(err) => {
            return HttpResponse {
                code: 400,
                headers: vec![HttpGrpcHeader {
                    key: "Content-Type".to_string(),
                    values: vec!["text/plain; charset=utf-8".to_string()],
                }],
                body: format!("{err}\n").into_bytes().into(),
            }
        }
    };
    let max_body_bytes = httpgrpc_max_response_bytes(&module.config);
    let response = route_query_request_with_context(module, req, worker_ctx.clone()).await;
    into_httpgrpc_response(response, max_body_bytes, worker_ctx.as_ref()).await
}

/// Upper bound for a unary httpgrpc response body: the querier worker's query-frontend client send
/// limit (`schedulerProcessor.maxMessageSize`, `-querier.frontend-client.grpc-max-send-msg-size`).
/// The server's own `-server.grpc-max-send-msg-size-bytes` does not apply to worker responses.
fn httpgrpc_max_response_bytes(cfg: &mimir_config::MimirConfig) -> usize {
    let default = mimir_config::ingester::GRPCClientConfig::default().max_send_msg_size;
    let worker = crate::targets::extra_i64(
        cfg,
        &["frontend_worker", "grpc_client_config", "max_send_msg_size"],
        "querier.frontend-client.grpc-max-send-msg-size",
        default,
    );
    worker.max(1) as usize
}

fn worker_cancelled_api_error(worker_ctx: &WorkerContext) -> ApiError {
    if worker_ctx.is_deadline_exceeded()
        || worker_ctx
            .cause()
            .as_deref()
            .is_some_and(|c| c.to_ascii_lowercase().contains("deadline exceeded"))
    {
        ApiError::new(ErrorType::Timeout, "query timed out in query execution")
    } else {
        ApiError::new(ErrorType::Canceled, "query was canceled in query execution")
    }
}

/// Buffers `response` into a unary httpgrpc response. A body exceeding `max_body_bytes` becomes an
/// HTTP 413 and a body that fails mid-stream an HTTP 500, never a 200 with a truncated body. A body
/// that stalls is abandoned with the timeout/canceled-query response as soon as `worker_ctx` ends.
async fn into_httpgrpc_response(
    response: Response,
    max_body_bytes: usize,
    worker_ctx: Option<&WorkerContext>,
) -> HttpResponse {
    let mut out_headers: Vec<HttpGrpcHeader> = Vec::new();
    for (name, value) in response.headers() {
        if let Ok(value) = value.to_str() {
            let canonical = mimir_proto::httpgrpcpb::canonical_header_key(name.as_str());
            match out_headers.iter_mut().find(|h| h.key == canonical) {
                Some(existing) => existing.values.push(value.to_string()),
                None => out_headers.push(HttpGrpcHeader {
                    key: canonical,
                    values: vec![value.to_string()],
                }),
            }
        }
    }
    let status = response.status().as_u16() as i32;
    // Go `schedulerProcessor` builds these responses without headers; the query-frontend codec
    // rejects a text/plain Content-Type on a 413 instead of mapping it to `TooLargeEntry`.
    let text_response = |code: StatusCode, body: String| HttpResponse {
        code: code.as_u16() as i32,
        headers: Vec::new(),
        body: body.into_bytes().into(),
    };
    let mut body = response.into_body();
    let mut buf: Vec<u8> = Vec::new();
    loop {
        let frame = match worker_ctx {
            Some(worker_ctx) => tokio::select! {
                biased;
                _ = worker_ctx.canceled() => {
                    drop(body);
                    let err_resp = worker_cancelled_api_error(worker_ctx).response();
                    return Box::pin(into_httpgrpc_response(err_resp, max_body_bytes, None)).await;
                }
                frame = http_body_util::BodyExt::frame(&mut body) => frame,
            },
            None => http_body_util::BodyExt::frame(&mut body).await,
        };
        match frame {
            None => break,
            Some(Err(err)) => {
                return text_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("failed to read response body: {err}\n"),
                )
            }
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    let attempted = buf.len().saturating_add(data.len());
                    if attempted > max_body_bytes {
                        return text_response(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            format!("response larger than the max message size ({attempted} vs {max_body_bytes})\n"),
                        );
                    }
                    buf.extend_from_slice(&data);
                }
            }
        }
    }
    HttpResponse {
        code: status,
        headers: out_headers,
        body: buf.into(),
    }
}

pub(crate) fn response(status: u16, content_type: Option<&str>, body: impl Into<Body>) -> Response {
    let mut response = Response::new(body.into());
    *response.status_mut() =
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if let Some(content_type) = content_type {
        if let Ok(value) = HeaderValue::from_str(content_type) {
            response
                .headers_mut()
                .insert(axum::http::header::CONTENT_TYPE, value);
        }
    }
    response
}

fn status_only(status: u16) -> Response {
    response(status, None, Body::empty())
}

/// net/http http.Error.
pub(crate) fn http_error(status: u16, message: &str) -> Response {
    let mut resp = response(
        status,
        Some("text/plain; charset=utf-8"),
        format!("{message}\n"),
    );
    resp.headers_mut().insert(
        axum::http::header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

pub(crate) fn json_response(status: u16, body: String) -> Response {
    response(status, Some("application/json"), body)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ErrorType {
    Timeout,
    Canceled,
    Execution,
    BadData,
    Internal,
    CostLimit,
}

impl ErrorType {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Canceled => "canceled",
            Self::Execution => "execution",
            Self::BadData => "bad_data",
            Self::Internal => "internal",
            Self::CostLimit => "cost_limit",
        }
    }

    /// getDefaultErrorCode.
    pub(crate) fn status(self) -> u16 {
        match self {
            Self::BadData => 400,
            Self::Execution | Self::CostLimit => 422,
            Self::Canceled => 499,
            Self::Timeout => 503,
            Self::Internal => 500,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ApiError {
    pub(crate) typ: ErrorType,
    pub(crate) message: String,
}

impl ApiError {
    pub(crate) fn new(typ: ErrorType, message: impl Into<String>) -> Self {
        Self {
            typ,
            message: message.into(),
        }
    }

    pub(crate) fn bad_data(message: impl Into<String>) -> Self {
        Self::new(ErrorType::BadData, message)
    }

    /// invalidParamError.
    pub(crate) fn invalid_param(err: impl std::fmt::Display, parameter: &str) -> Self {
        Self::bad_data(format!(
            "invalid parameter {}: {err}",
            form::go_quote(parameter)
        ))
    }

    pub(crate) fn response(&self) -> Response {
        json_response(
            self.typ.status(),
            json::error_envelope(self.typ.as_str(), &self.message),
        )
    }
}

/// returnAPIError (Prometheus web/api/v1/api.go:1371-1399) for typed errors that crossed
/// ErrorTranslateQueryable.
pub(crate) fn typed_api_error(
    err: &(dyn std::error::Error + 'static),
    message: String,
) -> ApiError {
    use mimir_common::errors::{go_find, go_is_context, promql, ContextError};

    if go_find::<promql::ErrQueryCanceled>(err).is_some()
        || go_find::<mimir_promql::engine::EngineError>(err)
            .is_some_and(|e| matches!(e, mimir_promql::engine::EngineError::QueryCanceled))
    {
        return ApiError::new(ErrorType::Canceled, message);
    }
    if go_find::<promql::ErrQueryTimeout>(err).is_some()
        || go_find::<mimir_promql::engine::EngineError>(err)
            .is_some_and(|e| matches!(e, mimir_promql::engine::EngineError::QueryTimeout))
    {
        return ApiError::new(ErrorType::Timeout, message);
    }
    if go_find::<mimir_promql::engine::EngineError>(err).is_some_and(|e| {
        matches!(
            e,
            mimir_promql::engine::EngineError::TooManySeries
                | mimir_promql::engine::EngineError::TooManySamplesRead
        )
    }) {
        return ApiError::new(ErrorType::CostLimit, message);
    }
    if go_find::<promql::ErrStorage>(err).is_some()
        || go_find::<mimir_promql::engine::EngineError>(err)
            .is_some_and(|e| matches!(e, mimir_promql::engine::EngineError::Storage(_)))
    {
        return ApiError::new(ErrorType::Internal, message);
    }
    if go_is_context(err, ContextError::Canceled) {
        return ApiError::new(ErrorType::Canceled, message);
    }
    ApiError::new(ErrorType::Execution, message)
}

/// returnAPIError for a `StorageError`.
pub(crate) fn storage_api_error(err: mimir_storage::series::StorageError) -> ApiError {
    typed_api_error(err.inner(), err.to_string())
}

/// returnAPIError for errors only known by their message.
pub(crate) fn message_api_error(message: String) -> ApiError {
    if message.starts_with("query timed out") {
        ApiError::new(ErrorType::Timeout, message)
    } else if message.starts_with("query was canceled") || message.contains("context canceled") {
        ApiError::new(ErrorType::Canceled, message)
    } else {
        ApiError::new(ErrorType::Execution, message)
    }
}

/// respond: success envelope with warnings and infos.
pub(crate) fn api_success(data: &str, warnings: Vec<String>, infos: Vec<String>) -> Response {
    let warnings = json::cap_annotations(warnings, 10, "warning");
    let infos = json::cap_annotations(infos, 10, "info");
    json_response(200, json::success_envelope(data, &warnings, &infos))
}
