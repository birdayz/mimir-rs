//! Ported from github.com/grafana/mimir/tools/querytee/proxy.go and
//! github.com/grafana/mimir/pkg/util/instrumentation/instrumentation.go

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use bytes::Bytes;
use http_body_util::BodyExt;
use mimir_common::logging::{LogLevel, Logger};
use mimir_proto::httpgrpcpb::http_server::{Http, HttpServer};
use mimir_proto::httpgrpcpb::{Header as HttpGrpcHeader, HttpRequest, HttpResponse};
use reqwest::Url;
use tokio::net::TcpListener;
use tonic::transport::Server as TonicServer;
use tonic::{Request as TonicRequest, Response as TonicResponse, Status};

use crate::backend::{HttpProxyBackend, ProxyBackend, SharedBackend};
use crate::comparator::SamplesComparator;
use crate::config::{mimir_read_routes, ProxyConfig, ProxyMetrics, Route};
use crate::endpoint::{CodecQueryDecoder, ProxyEndpoint};
use crate::instrumentation::{gather_metrics, InstrumentationServer};
use crate::logging::log;

pub struct Proxy {
    pub cfg: ProxyConfig,
    pub backends: Vec<SharedBackend>,
    pub logger: Arc<dyn Logger>,
    pub metrics: Arc<ProxyMetrics>,
    pub routes: Vec<Route>,
    pub registry: Option<Arc<prometheus::Registry>>,
    http_addr: Option<SocketAddr>,
    grpc_addr: Option<SocketAddr>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    grpc_shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Proxy {
    pub fn new(
        mut cfg: ProxyConfig,
        logger: Arc<dyn Logger>,
        routes: Vec<Route>,
        registerer: Option<Arc<prometheus::Registry>>,
    ) -> Result<Self, String> {
        if cfg.compare_responses && cfg.preferred_backend.is_empty() {
            return Err("when enabling comparison of results -backend.preferred flag must be set to hostname of preferred backend".to_string());
        }
        if cfg.pass_through_non_registered_routes && cfg.preferred_backend.is_empty() {
            return Err("when enabling passthrough for non-registered routes -backend.preferred flag must be set to hostname of backend where those requests needs to be passed".to_string());
        }
        if cfg.secondary_backends_request_proportion < 0.0
            || cfg.secondary_backends_request_proportion > 1.0
        {
            return Err(
                "secondary request proportion must be between 0 and 1 (inclusive)".to_string(),
            );
        }
        if cfg.secondary_backends_request_proportion < 1.0 && cfg.preferred_backend.is_empty() {
            return Err(
                "preferred backend must be set when secondary backends request proportion is not 1"
                    .to_string(),
            );
        }
        if !cfg.backend_config_file.is_empty() {
            let bytes = std::fs::read(&cfg.backend_config_file).map_err(|e| {
                format!(
                    "failed to read backend config file ({}): {}",
                    cfg.backend_config_file, e
                )
            })?;
            cfg.parsed_backend_config = crate::config::parse_backend_config(&bytes)
                .map_err(|e| format!("failed to parse backend YAML config: {e}"))?;
        }

        let mut backends: Vec<SharedBackend> = Vec::new();
        let parts: Vec<String> = if cfg.backend_endpoints.is_empty() {
            Vec::new()
        } else {
            cfg.backend_endpoints
                .split(',')
                .map(|s| s.trim().to_string())
                .collect()
        };
        for (idx, part) in parts.iter().enumerate() {
            if part.is_empty() {
                continue;
            }
            let endpoint =
                Url::parse(part).map_err(|e| format!("invalid backend endpoint {part}: {e}"))?;
            let name = endpoint.host_str().unwrap_or("").to_string();
            let mut preferred = name == cfg.preferred_backend;
            if let Ok(preferred_idx) = cfg.preferred_backend.parse::<usize>() {
                preferred = preferred_idx == idx;
            }
            let mut backend_cfg = cfg
                .parsed_backend_config
                .get(&name)
                .cloned()
                .or_else(|| cfg.parsed_backend_config.get(&idx.to_string()).cloned())
                .unwrap_or_default();
            if backend_cfg.min_data_queried_age.is_empty() {
                backend_cfg.min_data_queried_age =
                    crate::config::BackendConfig::default().min_data_queried_age;
            }
            let cluster_label = cfg.cluster_validation.label.clone();
            let timeout = cfg.backend_read_timeout.as_std().unwrap_or_default();
            backends.push(Arc::new(HttpProxyBackend::new(
                name,
                endpoint,
                timeout,
                preferred,
                cfg.backend_skip_tls_verify,
                cluster_label,
                backend_cfg,
            )));
        }

        if backends.is_empty() {
            return Err("at least 1 backend is required".to_string());
        }
        validate_backend_config(&backends, &cfg.parsed_backend_config)?;
        if !cfg.preferred_backend.is_empty() && !backends.iter().any(|b| b.preferred()) {
            return Err(
                "the preferred backend (hostname) has not been found among the list of configured backends"
                    .to_string(),
            );
        }
        if cfg.compare_responses && backends.len() < 2 {
            return Err(
                "when enabling comparison of results at least 2 backends are required".to_string(),
            );
        }
        if backends.len() < 2 {
            log(
                logger.as_ref(),
                LogLevel::Warn,
                &[
                    (
                        "msg",
                        "The proxy is running with only 1 backend. At least 2 backends are required to fulfil the purpose of the proxy and compare results.",
                    ),
                ],
            );
        }

        let metrics = Arc::new(ProxyMetrics::new(registerer.as_deref()));
        let cfg = ProxyConfig {
            parsed_backend_config: cfg.parsed_backend_config.clone(),
            ..cfg
        };
        Ok(Self {
            cfg,
            backends,
            logger,
            metrics,
            routes,
            registry: registerer,
            http_addr: None,
            grpc_addr: None,
            shutdown: None,
            grpc_shutdown: None,
        })
    }

    pub async fn start(&mut self) -> Result<(), String> {
        let server_cfg = self.cfg.normalized_server();
        let routes = self.routes.clone();
        let backends = self.backends.clone();
        let metrics = self.metrics.clone();
        let logger = self.logger.clone();
        let compare_responses = self.cfg.compare_responses;
        let slow_threshold = self
            .cfg
            .log_slow_query_response_threshold
            .as_std()
            .unwrap_or_default();
        let proportion = self.cfg.secondary_backends_request_proportion;
        let skip_preferred = self.cfg.skip_preferred_backend_failures;
        let lookback = self
            .cfg
            .backends_lookback_delta
            .as_std()
            .unwrap_or_default();
        let decoder = Arc::new(CodecQueryDecoder {
            lookback_delta: lookback,
            ..CodecQueryDecoder::default()
        });

        let mut app: Router<()> = Router::new();
        app = app.route("/", get(|| async { StatusCode::OK }));
        app = app.route(
            "/ready",
            get(|| async { ([(header::CONTENT_TYPE, "text/plain")], "ready") }),
        );
        let pprof_message =
            "pprof endpoints are not accessible from the main port, use metrics port instead";
        app = app.route(
            "/debug/pprof",
            get(move || async move {
                (
                    StatusCode::NOT_FOUND,
                    [(header::CONTENT_TYPE, "text/plain")],
                    pprof_message,
                )
            }),
        );
        app = app.route(
            "/debug/pprof/*rest",
            get(move || async move {
                (
                    StatusCode::NOT_FOUND,
                    [(header::CONTENT_TYPE, "text/plain")],
                    pprof_message,
                )
            }),
        );

        let mut route_dispatch: Vec<(Route, Arc<ProxyEndpoint>)> = Vec::new();
        for route in routes {
            let comparator = if compare_responses {
                route.response_comparator.clone().map(|comparator_fn| {
                    let opts = crate::comparator::SampleComparisonOptions {
                        tolerance: self.cfg.value_comparison_tolerance,
                        use_relative_error: self.cfg.use_relative_error,
                        skip_recent_samples: self
                            .cfg
                            .skip_recent_samples
                            .as_std()
                            .unwrap_or_default(),
                        skip_samples_before: self
                            .cfg
                            .skip_samples_before
                            .0
                            .map(|t| crate::comparator::ModelTime(t.timestamp_millis()))
                            .unwrap_or_default(),
                        require_exact_error_match: self.cfg.require_exact_error_match,
                    };
                    let _ = comparator_fn;
                    Arc::new(SamplesComparator::new(opts))
                        as Arc<dyn crate::config::ResponsesComparator>
                })
            } else {
                None
            };
            let endpoint = ProxyEndpoint::new(
                backends.clone(),
                route.clone(),
                metrics.clone(),
                logger.clone(),
                comparator,
                slow_threshold,
                proportion,
                skip_preferred,
                decoder.clone(),
            );
            let state = Arc::new(endpoint);
            route_dispatch.push((route.clone(), state));
        }

        let dispatch = Arc::new(route_dispatch);
        let passthrough_endpoint = if self.cfg.pass_through_non_registered_routes {
            self.backends
                .iter()
                .find(|b| b.preferred())
                .map(|b| b.endpoint().clone())
        } else {
            None
        };
        app = app.fallback(move |req: Request<Body>| {
            let dispatch = dispatch.clone();
            let passthrough_endpoint = passthrough_endpoint.clone();
            async move {
                let (parts, body) = req.into_parts();
                let path = parts.uri.path().to_string();
                let endpoint = dispatch
                    .iter()
                    .find(|(route, _)| route_matches(&route.path, &path))
                    .map(|(_, endpoint)| endpoint.clone());
                let Some(endpoint) = endpoint else {
                    if let Some(endpoint) = passthrough_endpoint {
                        return passthrough(endpoint, Request::from_parts(parts, body)).await;
                    }
                    return Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(Body::from(
                            "404 page not found
",
                        ))
                        .unwrap_or_else(|_| Response::new(Body::empty()));
                };
                let bytes = body
                    .collect()
                    .await
                    .map(|b| b.to_bytes())
                    .unwrap_or_else(|_| Bytes::new());
                let request = Request::from_parts(parts, bytes);
                let response = endpoint.serve(request).await;
                let mut builder = Response::builder().status(response.status);
                for (name, value) in &response.headers {
                    builder = builder.header(name, value);
                }
                builder
                    .body(Body::from(response.body))
                    .unwrap_or_else(|_| Response::new(Body::empty()))
            }
        });

        let http_addr = SocketAddr::from((
            parse_ipv4_or_unspecified(&server_cfg.server.http_listen_address),
            server_cfg.server.http_listen_port as u16,
        ));
        let listener = TcpListener::bind(http_addr)
            .await
            .map_err(|e| format!("failed to bind HTTP server on {http_addr}: {e}"))?;
        self.http_addr = listener.local_addr().ok();

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        self.shutdown = Some(shutdown_tx);
        tokio::spawn(async move {
            let server = axum::serve(listener, app).with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            });
            let _ = server.await;
        });

        // HTTP-over-gRPC server (dskit httpgrpc) for query-tee clients.
        let grpc_addr = SocketAddr::from((
            parse_ipv4_or_unspecified(&server_cfg.server.grpc_listen_address),
            server_cfg.server.grpc_listen_port as u16,
        ));
        let grpc_listener = TcpListener::bind(grpc_addr)
            .await
            .map_err(|e| format!("failed to bind gRPC server on {grpc_addr}: {e}"))?;
        self.grpc_addr = grpc_listener.local_addr().ok();
        let (grpc_tx, grpc_rx) = tokio::sync::oneshot::channel();
        self.grpc_shutdown = Some(grpc_tx);
        let grpc_service = QueryTeeHttpGrpc {
            backends: self.backends.clone(),
            metrics: self.metrics.clone(),
            logger: self.logger.clone(),
            routes: self.routes.clone(),
            compare_responses,
            slow_threshold,
            proportion,
            skip_preferred,
            lookback,
            cfg: self.cfg.clone(),
        };
        tokio::spawn(async move {
            let _ = TonicServer::builder()
                .add_service(HttpServer::new(grpc_service))
                .serve_with_incoming_shutdown(
                    tokio_stream::wrappers::TcpListenerStream::new(grpc_listener),
                    async move {
                        let _ = grpc_rx.await;
                    },
                )
                .await;
        });

        log(
            self.logger.as_ref(),
            LogLevel::Info,
            &[
                ("msg", "The proxy is up and running."),
                (
                    "httpPort",
                    &self
                        .http_addr
                        .map(|a| a.port().to_string())
                        .unwrap_or_default(),
                ),
                (
                    "grpcPort",
                    &self
                        .grpc_addr
                        .map(|a| a.port().to_string())
                        .unwrap_or_default(),
                ),
            ],
        );
        Ok(())
    }

    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.http_addr
    }

    pub fn grpc_addr(&self) -> Option<SocketAddr> {
        self.grpc_addr
    }

    pub async fn stop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(tx) = self.grpc_shutdown.take() {
            let _ = tx.send(());
        }
    }

    pub async fn await_done(&self) {
        std::future::pending::<()>().await;
    }
}

fn parse_ipv4_or_unspecified(address: &str) -> [u8; 4] {
    if address.is_empty() || address == "0.0.0.0" {
        return [0, 0, 0, 0];
    }
    let mut octets = [0, 0, 0, 0];
    let parts: Vec<&str> = address.split('.').collect();
    if parts.len() == 4 {
        for (idx, part) in parts.iter().enumerate() {
            octets[idx] = part.parse().unwrap_or(0);
        }
    }
    octets
}

async fn passthrough(endpoint: Url, req: Request<Body>) -> Response {
    let mut url = endpoint.clone();
    url.set_path(req.uri().path());
    url.set_query(req.uri().query());
    let client = match reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
    {
        Ok(client) => client,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let mut builder = client.request(req.method().clone(), url);
    for (name, value) in req.headers() {
        builder = builder.header(name, value);
    }
    let body = match req.into_body().collect().await {
        Ok(body) => body.to_bytes(),
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    builder = builder.body(body);
    match builder.send().await {
        Ok(response) => {
            let status = response.status();
            let headers = response.headers().clone();
            let body = response.bytes().await.unwrap_or_default();
            let mut out = Response::builder().status(status);
            for (name, value) in &headers {
                out = out.header(name, value);
            }
            out.body(Body::from(body))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(_) => StatusCode::BAD_GATEWAY.into_response(),
    }
}

struct QueryTeeHttpGrpc {
    backends: Vec<SharedBackend>,
    metrics: Arc<ProxyMetrics>,
    logger: Arc<dyn Logger>,
    routes: Vec<Route>,
    compare_responses: bool,
    slow_threshold: Duration,
    proportion: f64,
    skip_preferred: bool,
    lookback: Duration,
    cfg: ProxyConfig,
}

#[tonic::async_trait]
impl Http for QueryTeeHttpGrpc {
    async fn handle(
        &self,
        request: TonicRequest<HttpRequest>,
    ) -> Result<TonicResponse<HttpResponse>, Status> {
        let request = request.into_inner();
        let builder =
            Request::builder()
                .method(request.method.as_str())
                .uri(if request.url.is_empty() {
                    "/"
                } else {
                    &request.url
                });
        let mut headers = HeaderMap::new();
        for header in &request.headers {
            let Ok(name) = http::HeaderName::from_bytes(header.key.as_bytes()) else {
                continue;
            };
            for value in &header.values {
                if let Ok(value) = http::HeaderValue::from_str(value) {
                    headers.append(name.clone(), value);
                }
            }
        }
        let mut req = match builder.body(request.body.clone()) {
            Ok(req) => req,
            Err(e) => {
                return Ok(TonicResponse::new(HttpResponse {
                    code: 500,
                    headers: Vec::new(),
                    body: Bytes::from(format!("{e}\n")),
                }))
            }
        };
        *req.headers_mut() = headers;
        let url_path = req.uri().path().to_string();
        let mut route = self
            .routes
            .iter()
            .find(|r| {
                route_matches(&r.path, &url_path)
                    && r.methods.iter().any(|m| m == req.method().as_str())
            })
            .cloned();
        if route.is_none() && self.cfg.pass_through_non_registered_routes {
            route = Some(Route {
                path: url_path.clone(),
                route_name: String::new(),
                methods: vec![req.method().as_str().to_string()],
                response_comparator: None,
                request_transformers: Vec::new(),
            });
        }
        let Some(route) = route else {
            return Ok(TonicResponse::new(HttpResponse {
                code: 404,
                headers: vec![grpc_header("content-type", "text/plain")],
                body: Bytes::from("404 page not found\n"),
            }));
        };
        let comparator = if self.compare_responses {
            let opts = crate::comparator::SampleComparisonOptions {
                tolerance: self.cfg.value_comparison_tolerance,
                use_relative_error: self.cfg.use_relative_error,
                skip_recent_samples: self.cfg.skip_recent_samples.as_std().unwrap_or_default(),
                skip_samples_before: self
                    .cfg
                    .skip_samples_before
                    .0
                    .map(|t| crate::comparator::ModelTime(t.timestamp_millis()))
                    .unwrap_or_default(),
                require_exact_error_match: self.cfg.require_exact_error_match,
            };
            Some(Arc::new(SamplesComparator::new(opts))
                as Arc<dyn crate::config::ResponsesComparator>)
        } else {
            None
        };
        let endpoint = ProxyEndpoint::new(
            self.backends.clone(),
            route,
            self.metrics.clone(),
            self.logger.clone(),
            comparator,
            self.slow_threshold,
            self.proportion,
            self.skip_preferred,
            Arc::new(CodecQueryDecoder {
                lookback_delta: self.lookback,
                ..CodecQueryDecoder::default()
            }),
        );
        let response = endpoint.serve(req).await;
        let headers = response
            .headers
            .iter()
            .map(|(name, value)| HttpGrpcHeader {
                key: name.as_str().to_string(),
                values: vec![value.to_str().unwrap_or("").to_string()],
            })
            .collect();
        Ok(TonicResponse::new(HttpResponse {
            code: i32::from(response.status.as_u16()),
            headers,
            body: response.body,
        }))
    }
}

fn route_matches(pattern: &str, path: &str) -> bool {
    let pattern_parts: Vec<&str> = pattern.trim_matches('/').split('/').collect();
    let path_parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    if pattern_parts.len() != path_parts.len() {
        return false;
    }
    pattern_parts
        .iter()
        .zip(path_parts.iter())
        .all(|(p, actual)| p.starts_with('{') || p == actual)
}

fn grpc_header(key: &str, value: &str) -> HttpGrpcHeader {
    HttpGrpcHeader {
        key: key.to_string(),
        values: vec![value.to_string()],
    }
}

pub fn validate_backend_config(
    backends: &[SharedBackend],
    config: &std::collections::BTreeMap<String, crate::config::BackendConfig>,
) -> Result<(), String> {
    let numeric = regex::Regex::new("^[0-9]+$").map_err(|e| e.to_string())?;
    for (configured_backend, backend_cfg) in config {
        let backend_exists = backends.iter().any(|b| b.name() == configured_backend);
        if !backend_exists && !numeric.is_match(configured_backend) {
            return Err(format!(
                "configured backend {configured_backend} does not exist in the list of actual backends"
            ));
        }
        if let Some(proportion) = backend_cfg.request_proportion {
            if !(0.0..=1.0).contains(&proportion) {
                return Err(format!(
                    "backend {configured_backend}: request_proportion must be between 0.0 and 1.0, got {proportion:.6}"
                ));
            }
        }
        if !backend_cfg.min_data_queried_age.is_empty()
            && mimir_config::parse_go_duration(&backend_cfg.min_data_queried_age).is_err()
        {
            return Err(format!(
                "backend {configured_backend}: invalid min_data_queried_age format {:?}",
                backend_cfg.min_data_queried_age
            ));
        }
        if !backend_cfg.exclude_tenants.is_empty() && !backend_cfg.include_tenants.is_empty() {
            return Err(format!(
                "backend {configured_backend}: exclude_tenants and include_tenants cannot both be set"
            ));
        }
        for (option, tenants) in [
            ("exclude_tenants", &backend_cfg.exclude_tenants),
            ("include_tenants", &backend_cfg.include_tenants),
        ] {
            if tenants.is_empty() {
                continue;
            }
            for backend in backends {
                if backend.name() == configured_backend && backend.preferred() {
                    return Err(format!(
                        "backend {configured_backend}: {option} cannot be set on the preferred backend"
                    ));
                }
            }
        }
    }
    Ok(())
}

pub fn read_routes_for_test(cfg: &ProxyConfig) -> Vec<Route> {
    mimir_read_routes(cfg)
}

pub fn metrics_text(registry: &prometheus::Registry) -> String {
    gather_metrics(registry)
}

pub fn make_instrumentation_server(
    port: i64,
    registry: Arc<prometheus::Registry>,
    logger: Arc<dyn Logger>,
) -> InstrumentationServer {
    InstrumentationServer::new(port, registry, logger)
}

#[allow(dead_code)]
fn unused_types(_: &dyn ProxyBackend) {}
