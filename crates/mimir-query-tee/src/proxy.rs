//! Ported from github.com/grafana/mimir/tools/querytee/proxy.go and
//! github.com/grafana/mimir/pkg/util/instrumentation/instrumentation.go

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use mimir_common::logging::{LogLevel, Logger};
use mimir_proto::httpgrpcpb::http_server::HttpServer;
use reqwest::Url;
use tokio_stream::StreamExt;
use tonic::transport::Server as TonicServer;

use crate::backend::{HttpProxyBackend, ProxyBackend, SharedBackend};
use crate::config::{mimir_read_routes, ProxyConfig, ProxyMetrics, Route};
use crate::endpoint::{CodecQueryDecoder, ProxyEndpoint};
use crate::instrumentation::{gather_metrics, InstrumentationServer};
use crate::logging::log;
use crate::router::ServerRouter;
use crate::server::{
    bind_tcp, run_http, validate_server_config, CountedIo, GrpcService, GrpcStatsService,
    HttpLoopOptions, PassthroughTarget, ServerState,
};
use crate::server_metrics::ServerMetrics;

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
                    cfg.backend_config_file,
                    mimir_config::error::go_path_error(
                        if e.raw_os_error() == Some(21) { "read" } else { "open" },
                        &cfg.backend_config_file,
                        &e
                    )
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
            let name = crate::backend::go_hostname(part);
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
        validate_backend_config(&backends, &cfg.parsed_backend_config)
            .map_err(|e| format!("validating external backend configs: {e}"))?;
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
        validate_server_config(&server_cfg)?;
        let s = &server_cfg.server;
        let compare_responses = self.cfg.compare_responses;
        let slow_threshold = self
            .cfg
            .log_slow_query_response_threshold
            .as_std()
            .unwrap_or_default();
        let lookback = self
            .cfg
            .backends_lookback_delta
            .as_std()
            .unwrap_or_default();
        let decoder = Arc::new(CodecQueryDecoder {
            lookback_delta: lookback,
            ..CodecQueryDecoder::default()
        });

        let router = ServerRouter::new(
            &s.http_path_prefix,
            &self.routes,
            self.cfg.pass_through_non_registered_routes,
        )?;
        let mut endpoints: Vec<Arc<ProxyEndpoint>> = Vec::new();
        for route in &self.routes {
            let comparator = if compare_responses {
                route.response_comparator.clone()
            } else {
                None
            };
            endpoints.push(Arc::new(ProxyEndpoint::new(
                self.backends.clone(),
                route.clone(),
                self.metrics.clone(),
                self.logger.clone(),
                comparator,
                slow_threshold,
                self.cfg.secondary_backends_request_proportion,
                self.cfg.skip_preferred_backend_failures,
                decoder.clone(),
            )));
        }
        let passthrough = if self.cfg.pass_through_non_registered_routes {
            let client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(30))
                .pool_idle_timeout(Duration::from_secs(90))
                .build()
                .map_err(|e| format!("failed to build passthrough client: {e}"))?;
            self.backends
                .iter()
                .find(|b| b.preferred())
                .map(|b| PassthroughTarget {
                    endpoint: b.endpoint().clone(),
                    client,
                })
        } else {
            None
        };
        let state = Arc::new(ServerState {
            router,
            endpoints,
            passthrough,
        });

        let server_metrics = Arc::new(ServerMetrics::new_with_grpc_stats(
            self.registry.as_deref(),
            &s.throughput_unit,
            s.throughput_latency_cutoff
                .as_std()
                .unwrap_or_default()
                .as_millis() as i64,
            s.grpc_server_stats_tracking_enabled,
            s.grpc_collect_max_streams_by_conn,
        ));
        server_metrics
            .tcp_connections_limit
            .with_label_values(&["http"])
            .set(0.0);
        server_metrics
            .tcp_connections_limit
            .with_label_values(&["grpc"])
            .set(0.0);
        server_metrics
            .grpc_concurrent_streams_limit
            .with_label_values(&[])
            .set(s.grpc_server_max_concurrent_streams as f64);

        let http_port = u16::try_from(s.http_listen_port)
            .map_err(|_| format!("invalid HTTP listen port {}", s.http_listen_port))?;
        let grpc_port = u16::try_from(s.grpc_listen_port)
            .map_err(|_| format!("invalid gRPC listen port {}", s.grpc_listen_port))?;
        let listener = bind_tcp(&s.http_listen_address, http_port)
            .await
            .map_err(|e| {
                format!(
                    "failed to bind HTTP server on {}:{http_port}: {e}",
                    s.http_listen_address
                )
            })?;
        self.http_addr = listener.local_addr().ok();
        let grpc_listener = bind_tcp(&s.grpc_listen_address, grpc_port)
            .await
            .map_err(|e| {
                format!(
                    "failed to bind gRPC server on {}:{grpc_port}: {e}",
                    s.grpc_listen_address
                )
            })?;
        self.grpc_addr = grpc_listener.local_addr().ok();

        let positive = |d: mimir_config::GoDuration| d.as_std().filter(|d| !d.is_zero());
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        self.shutdown = Some(shutdown_tx);
        tokio::spawn(run_http(
            listener,
            state.clone(),
            server_metrics.clone(),
            HttpLoopOptions {
                read_timeout: positive(s.http_server_read_timeout),
                write_timeout: positive(s.http_server_write_timeout),
                read_header_timeout: positive(s.http_server_read_header_timeout),
                graceful_shutdown_timeout: s.graceful_shutdown_timeout.as_std().unwrap_or_default(),
                trace: crate::trace::TraceOptions::new(
                    s.create_new_traces,
                    s.trace_request_headers,
                    &s.trace_request_exclude_headers_list,
                ),
                conn_limit: usize::try_from(s.http_listen_conn_limit).unwrap_or(0),
            },
            shutdown_rx,
        ));

        let (grpc_tx, grpc_rx) = tokio::sync::oneshot::channel();
        self.grpc_shutdown = Some(grpc_tx);
        let max_recv = usize::try_from(s.grpc_server_max_recv_msg_size).unwrap_or(usize::MAX);
        let max_send = usize::try_from(s.grpc_server_max_send_msg_size).unwrap_or(usize::MAX);
        let grpc_service = GrpcStatsService::new(
            HttpServer::new(GrpcService {
                state,
                metrics: server_metrics.clone(),
                stats_tracking: s.grpc_server_stats_tracking_enabled,
            })
            .max_decoding_message_size(max_recv)
            .max_encoding_message_size(max_send),
            server_metrics.clone(),
            s.grpc_server_stats_tracking_enabled,
        );
        let mut grpc_server = TonicServer::builder();
        if s.grpc_server_max_concurrent_streams > 0 {
            grpc_server = grpc_server.max_concurrent_streams(Some(
                u32::try_from(s.grpc_server_max_concurrent_streams).unwrap_or(u32::MAX),
            ));
        }
        grpc_server = grpc_server
            .http2_keepalive_interval(positive(s.grpc_server_keepalive_time))
            .http2_keepalive_timeout(positive(s.grpc_server_keepalive_timeout));
        let grpc_gauge = server_metrics.tcp_connections.with_label_values(&["grpc"]);
        tokio::spawn(async move {
            let incoming = tokio_stream::wrappers::TcpListenerStream::new(grpc_listener)
                .map(move |stream| stream.map(|s| CountedIo::new(s, grpc_gauge.clone())));
            let _ = grpc_server
                .add_service(grpc_service)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = grpc_rx.await;
                })
                .await;
        });

        log(
            self.logger.as_ref(),
            LogLevel::Info,
            &[
                ("msg", "The proxy is up and running."),
                ("httpPort", &s.http_listen_port.to_string()),
                ("grpcPort", &s.grpc_listen_port.to_string()),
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
        use tokio::signal::unix::{signal, SignalKind};
        let (Ok(mut term), Ok(mut int)) = (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        ) else {
            std::future::pending::<()>().await;
            return;
        };
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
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
        if !backend_cfg.min_data_queried_age.is_empty() {
            if let Err(err) = mimir_config::parse_go_duration(&backend_cfg.min_data_queried_age) {
                let reason = match err {
                    mimir_config::ConfigError::Duration { reason, .. } => reason,
                    other => other.to_string(),
                };
                return Err(format!(
                    "backend {configured_backend}: invalid min_data_queried_age format {:?}: {reason}",
                    backend_cfg.min_data_queried_age
                ));
            }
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
