//! Ported from github.com/grafana/mimir/tools/querytee/proxy.go and
//! github.com/grafana/mimir/cmd/query-tee/main.go

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use mimir_common::logging::{LogLevel, Logger};
use mimir_config::{ConfigError, FlagSet, FlagTime, GoDuration, ServerConfig};
use prometheus::{CounterVec, HistogramOpts, HistogramVec, Opts, Registry};
use serde::{Deserialize, Serialize};

pub const QUERYTEE_METRICS_NAMESPACE: &str = "cortex_querytee";
pub const DEFAULT_REQUEST_PROPORTION: f64 = 1.0;
pub const DEFAULT_MIN_DATA_QUERIED_AGE: Duration = Duration::ZERO;
pub const CLUSTER_VALIDATION_LABEL_HEADER: &str = "X-Cluster";
pub const REQUEST_HEADER_X_SCOPE_ORGID_USERNAME: &str = "__REQUEST_HEADER_X_SCOPE_ORGID__";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComparisonResult {
    Success,
    Failed,
    Skipped,
}

impl ComparisonResult {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failed => "fail",
            Self::Skipped => "skip",
        }
    }
}

impl fmt::Display for ComparisonResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BackendConfig {
    pub request_headers: BTreeMap<String, Vec<String>>,
    pub request_proportion: Option<f64>,
    pub min_data_queried_age: String,
    pub exclude_tenants: Vec<String>,
    pub include_tenants: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct ClusterValidationConfig {
    pub label: String,
}

#[derive(Clone, Debug)]
pub struct QueryTeeServerConfig {
    pub server: ServerConfig,
    pub metrics_port: i64,
}

impl Default for QueryTeeServerConfig {
    fn default() -> Self {
        let server = ServerConfig {
            http_listen_port: 80,
            grpc_listen_port: 9095,
            report_grpc_codes_in_instrumentation_label_enabled: true,
            http_server_read_timeout: GoDuration::from_secs(60),
            http_server_write_timeout: GoDuration::from_secs(120),
            grpc_server_max_recv_msg_size: 100 * 1024 * 1024,
            grpc_server_max_send_msg_size: 100 * 1024 * 1024,
            grpc_server_max_concurrent_streams: 10000,
            grpc_server_min_time_between_pings: GoDuration::from_secs(10),
            grpc_server_ping_without_stream_allowed: true,
            ..ServerConfig::default()
        };
        Self {
            server,
            metrics_port: 9900,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ProxyConfig {
    pub deprecated_server_http_service_address: String,
    pub deprecated_server_http_service_port: i64,
    pub deprecated_server_graceful_shutdown_timeout: GoDuration,
    pub deprecated_server_grpc_service_address: String,
    pub deprecated_server_grpc_service_port: i64,

    pub server: QueryTeeServerConfig,

    pub backend_endpoints: String,
    pub preferred_backend: String,
    pub backend_read_timeout: GoDuration,
    pub backend_config_file: String,
    pub parsed_backend_config: BTreeMap<String, BackendConfig>,
    pub compare_responses: bool,
    pub log_slow_query_response_threshold: GoDuration,
    pub value_comparison_tolerance: f64,
    pub use_relative_error: bool,
    pub pass_through_non_registered_routes: bool,
    pub skip_recent_samples: GoDuration,
    pub skip_samples_before: FlagTime,
    pub require_exact_error_match: bool,
    pub backend_skip_tls_verify: bool,
    pub add_missing_time_param_to_instant_queries: bool,
    pub secondary_backends_request_proportion: f64,
    pub skip_preferred_backend_failures: bool,
    pub backends_lookback_delta: GoDuration,
    pub cluster_validation: ClusterValidationConfig,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            deprecated_server_http_service_address: String::new(),
            deprecated_server_http_service_port: 80,
            deprecated_server_graceful_shutdown_timeout: GoDuration::from_secs(30),
            deprecated_server_grpc_service_address: String::new(),
            deprecated_server_grpc_service_port: 9095,
            server: QueryTeeServerConfig::default(),
            backend_endpoints: String::new(),
            preferred_backend: String::new(),
            backend_read_timeout: GoDuration::from_secs(150),
            backend_config_file: String::new(),
            parsed_backend_config: BTreeMap::new(),
            compare_responses: false,
            log_slow_query_response_threshold: GoDuration::from_secs(10),
            value_comparison_tolerance: 0.000001,
            use_relative_error: false,
            pass_through_non_registered_routes: false,
            skip_recent_samples: GoDuration::from_secs(120),
            skip_samples_before: FlagTime::default(),
            require_exact_error_match: false,
            backend_skip_tls_verify: false,
            add_missing_time_param_to_instant_queries: true,
            secondary_backends_request_proportion: DEFAULT_REQUEST_PROPORTION,
            skip_preferred_backend_failures: false,
            backends_lookback_delta: GoDuration::from_secs(300),
            cluster_validation: ClusterValidationConfig::default(),
        }
    }
}

impl ProxyConfig {
    pub fn register_flags(&self, f: &mut FlagSet<Self>) {
        f.string_var(
            "server.http-service-address",
            &self.deprecated_server_http_service_address,
            "Bind address for server where query-tee service listens for HTTP requests.",
            |t| &t.deprecated_server_http_service_address,
            |t| &mut t.deprecated_server_http_service_address,
        );
        f.i64_var(
            "server.http-service-port",
            self.deprecated_server_http_service_port,
            "The HTTP port where the query-tee service listens for HTTP requests.",
            |t| &t.deprecated_server_http_service_port,
            |t| &mut t.deprecated_server_http_service_port,
        );
        f.string_var(
            "server.grpc-service-address",
            &self.deprecated_server_grpc_service_address,
            "Bind address for server where query-tee service listens for HTTP over gRPC requests.",
            |t| &t.deprecated_server_grpc_service_address,
            |t| &mut t.deprecated_server_grpc_service_address,
        );
        f.i64_var(
            "server.grpc-service-port",
            self.deprecated_server_grpc_service_port,
            "The GRPC port where the query-tee service listens for HTTP over gRPC messages.",
            |t| &t.deprecated_server_grpc_service_port,
            |t| &mut t.deprecated_server_grpc_service_port,
        );
        f.i64_var(
            "server.metrics-port",
            self.server.metrics_port,
            "The port where metrics and profiles are exposed.",
            |t| &t.server.metrics_port,
            |t| &mut t.server.metrics_port,
        );

        f.string_var("backend.endpoints", &self.backend_endpoints,
            "Comma-separated list of backend endpoints to query. If the client request contains basic auth, it will be forwarded to the backend. Basic auth is also accepted as part of the endpoint URL and takes precedence over the basic auth in the client request. If the endpoint URL doesn't contain basic auth password, then the basic auth password from the client request is used. If the endpoint basic auth username is __REQUEST_HEADER_X_SCOPE_ORGID__, then the value of the X-Scope-OrgID header will be used as the username.",
            |t| &t.backend_endpoints, |t| &mut t.backend_endpoints);
        f.bool_var(
            "backend.skip-tls-verify",
            self.backend_skip_tls_verify,
            "Skip TLS verification on backend targets.",
            |t| &t.backend_skip_tls_verify,
            |t| &mut t.backend_skip_tls_verify,
        );
        f.string_var("backend.preferred", &self.preferred_backend,
            "The hostname of the preferred backend when selecting the response to send back to the client. If no preferred backend is configured then the query-tee will send back to the client the first successful response received without waiting for other backends.",
            |t| &t.preferred_backend, |t| &mut t.preferred_backend);
        f.go_duration_var(
            "backend.read-timeout",
            self.backend_read_timeout,
            "The timeout when reading the response from a backend.",
            |t| &t.backend_read_timeout,
            |t| &mut t.backend_read_timeout,
        );
        f.string_var(
            "backend.config-file",
            &self.backend_config_file,
            "Path to a file with YAML or JSON configuration for each backend.",
            |t| &t.backend_config_file,
            |t| &mut t.backend_config_file,
        );

        f.bool_var(
            "proxy.compare-responses",
            self.compare_responses,
            "Compare responses between preferred and secondary endpoints for supported routes.",
            |t| &t.compare_responses,
            |t| &mut t.compare_responses,
        );
        f.go_duration_var("proxy.log-slow-query-response-threshold", self.log_slow_query_response_threshold,
            "The minimum difference in response time between slowest and fastest back-end over which to log the query. 0 to disable.",
            |t| &t.log_slow_query_response_threshold, |t| &mut t.log_slow_query_response_threshold);
        f.f64_var("proxy.value-comparison-tolerance", self.value_comparison_tolerance,
            "The tolerance to apply when comparing floating point values in the responses. 0 to disable tolerance and require exact match (not recommended).",
            |t| &t.value_comparison_tolerance, |t| &mut t.value_comparison_tolerance);
        f.bool_var(
            "proxy.compare-use-relative-error",
            self.use_relative_error,
            "Use relative error tolerance when comparing floating point values.",
            |t| &t.use_relative_error,
            |t| &mut t.use_relative_error,
        );
        f.go_duration_var(
            "proxy.compare-skip-recent-samples",
            self.skip_recent_samples,
            "The window from now to skip comparing samples. 0 to disable.",
            |t| &t.skip_recent_samples,
            |t| &mut t.skip_recent_samples,
        );
        f.register_raw("proxy.compare-skip-samples-before", false, "value", "0",
            "Skip the samples before the given time for comparison. The time can be in RFC3339 format (or) RFC3339 without the timezone and seconds (or) date only.",
            |t, value| {
                let mut ft = FlagTime::default();
                ft.set(value)?;
                t.skip_samples_before = ft;
                Ok(())
            },
            |t| t.skip_samples_before.to_string());
        f.bool_var("proxy.compare-exact-error-matching", self.require_exact_error_match,
            "If true, errors will be considered the same only if they are exactly the same. If false, errors will be considered the same if they are considered equivalent.",
            |t| &t.require_exact_error_match, |t| &mut t.require_exact_error_match);
        f.bool_var("proxy.compare-skip-preferred-backend-failures", self.skip_preferred_backend_failures,
            "If true, the proxy will 'skip' result comparisons where the preferred backend returned a 5xx status code. This is useful in the case where the secondary backend is more reliable.",
            |t| &t.skip_preferred_backend_failures, |t| &mut t.skip_preferred_backend_failures);
        f.bool_var(
            "proxy.passthrough-non-registered-routes",
            self.pass_through_non_registered_routes,
            "Passthrough requests for non-registered routes to preferred backend.",
            |t| &t.pass_through_non_registered_routes,
            |t| &mut t.pass_through_non_registered_routes,
        );
        f.bool_var(
            "proxy.add-missing-time-parameter-to-instant-queries",
            self.add_missing_time_param_to_instant_queries,
            "Add a 'time' parameter to proxied instant query requests if they do not have one.",
            |t| &t.add_missing_time_param_to_instant_queries,
            |t| &mut t.add_missing_time_param_to_instant_queries,
        );
        f.f64_var("proxy.secondary-backends-request-proportion", self.secondary_backends_request_proportion,
            "Proportion of requests to send to secondary backends. Must be between 0 and 1 (inclusive), and if not 1, then -backend.preferred must be set. Optionally this global setting can be overrided on a per-backend basis via the backend config file.",
            |t| &t.secondary_backends_request_proportion, |t| &mut t.secondary_backends_request_proportion);
        f.go_duration_var("proxy.backends-lookback-delta", self.backends_lookback_delta,
            "The lookback configured in the backends query engines. Used to accurately extract min time from queries for backends that require it.",
            |t| &t.backends_lookback_delta, |t| &mut t.backends_lookback_delta);
        f.string_var(
            "query-tee.client-cluster-validation.label",
            &self.cluster_validation.label,
            "Primary cluster validation label.",
            |t| &t.cluster_validation.label,
            |t| &mut t.cluster_validation.label,
        );
        self.register_server_flags_with_changed_defaults(f);
    }

    fn register_server_flags_with_changed_defaults(&self, f: &mut FlagSet<Self>) {
        self.server
            .server
            .register_flags_into(f, |t| &t.server.server, |t| &mut t.server.server);
    }

    pub fn normalized_server(&self) -> QueryTeeServerConfig {
        let mut server = self.server.clone();
        if !self.deprecated_server_http_service_address.is_empty() {
            server.server.http_listen_address = self.deprecated_server_http_service_address.clone();
        }
        if self.deprecated_server_http_service_port != 80 {
            server.server.http_listen_port = self.deprecated_server_http_service_port;
        }
        if self.deprecated_server_graceful_shutdown_timeout != GoDuration::from_secs(30) {
            server.server.graceful_shutdown_timeout =
                self.deprecated_server_graceful_shutdown_timeout;
        }
        if !self.deprecated_server_grpc_service_address.is_empty() {
            server.server.grpc_listen_address = self.deprecated_server_grpc_service_address.clone();
        }
        if self.deprecated_server_grpc_service_port != 9095 {
            server.server.grpc_listen_port = self.deprecated_server_grpc_service_port;
        }
        server
    }
}

pub struct ProxyMetrics {
    pub request_duration: HistogramVec,
    pub responses_total: CounterVec,
    pub responses_compared_total: CounterVec,
    pub relative_duration: HistogramVec,
    pub proportional_duration: HistogramVec,
}

fn histogram(name: &str, help: &str, buckets: Vec<f64>, labels: &[&str]) -> Option<HistogramVec> {
    HistogramVec::new(
        HistogramOpts::new(name, help)
            .namespace(QUERYTEE_METRICS_NAMESPACE)
            .buckets(buckets),
        labels,
    )
    .ok()
}

fn counter(name: &str, help: &str, labels: &[&str]) -> Option<CounterVec> {
    CounterVec::new(
        Opts::new(name, help).namespace(QUERYTEE_METRICS_NAMESPACE),
        labels,
    )
    .ok()
}

impl ProxyMetrics {
    pub fn new(registerer: Option<&Registry>) -> Self {
        let request_duration = histogram(
            "backend_request_duration_seconds",
            "Time (in seconds) spent serving HTTP requests.",
            vec![
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 10.0,
                25.0, 50.0, 100.0,
            ],
            &["backend", "method", "route", "status_code"],
        );
        let responses_total = counter(
            "responses_total",
            "Total number of responses sent back to the client by the selected backend.",
            &["backend", "method", "route"],
        );
        let responses_compared_total = counter(
            "responses_compared_total",
            "Total number of responses compared per route name by result.",
            &["route", "secondary_backend", "result"],
        );
        let relative_duration = histogram(
            "backend_response_relative_duration_seconds",
            "Time (in seconds) of secondary backend less preferred backend.",
            prometheus::DEFAULT_BUCKETS.to_vec(),
            &["route", "secondary_backend"],
        );
        let proportional_duration = histogram(
            "backend_response_relative_duration_proportional",
            "Response time of secondary backend less preferred backend, as a proportion of preferred backend response time.",
            prometheus::DEFAULT_BUCKETS.to_vec(),
            &["route", "secondary_backend"],
        );
        if let Some(reg) = registerer {
            if let Some(m) = &request_duration {
                let _ = reg.register(Box::new(m.clone()));
            }
            if let Some(m) = &responses_total {
                let _ = reg.register(Box::new(m.clone()));
            }
            if let Some(m) = &responses_compared_total {
                let _ = reg.register(Box::new(m.clone()));
            }
            if let Some(m) = &relative_duration {
                let _ = reg.register(Box::new(m.clone()));
            }
            if let Some(m) = &proportional_duration {
                let _ = reg.register(Box::new(m.clone()));
            }
        }
        Self {
            request_duration: request_duration.unwrap_or_else(empty_histogram),
            responses_total: responses_total.unwrap_or_else(empty_counter),
            responses_compared_total: responses_compared_total.unwrap_or_else(empty_counter),
            relative_duration: relative_duration.unwrap_or_else(empty_histogram),
            proportional_duration: proportional_duration.unwrap_or_else(empty_histogram),
        }
    }
}

fn empty_histogram() -> HistogramVec {
    match HistogramVec::new(HistogramOpts::new("querytee_empty", "unused"), &[]) {
        Ok(v) => v,
        Err(_) => unreachable_histogram_fallback(),
    }
}

fn empty_counter() -> CounterVec {
    match CounterVec::new(Opts::new("querytee_empty", "unused"), &[]) {
        Ok(v) => v,
        Err(_) => unreachable_counter_fallback(),
    }
}

fn unreachable_histogram_fallback() -> HistogramVec {
    std::process::abort()
}

fn unreachable_counter_fallback() -> CounterVec {
    std::process::abort()
}

pub type RequestTransformer = Arc<
    dyn Fn(
            http::Request<bytes::Bytes>,
            Vec<u8>,
            &dyn Logger,
        ) -> Result<(http::Request<bytes::Bytes>, Vec<u8>), String>
        + Send
        + Sync,
>;

pub type ResponseComparatorRef = Arc<dyn ResponsesComparator>;

pub trait ResponsesComparator: Send + Sync {
    fn compare(
        &self,
        expected: &[u8],
        actual: &[u8],
        query_evaluation_time: DateTime<Utc>,
    ) -> (ComparisonResult, Result<(), String>);
}

impl ResponsesComparator for crate::comparator::SamplesComparator {
    fn compare(
        &self,
        expected: &[u8],
        actual: &[u8],
        query_evaluation_time: DateTime<Utc>,
    ) -> (ComparisonResult, Result<(), String>) {
        crate::comparator::SamplesComparator::compare(self, expected, actual, query_evaluation_time)
    }
}

#[derive(Clone, Default)]
pub struct Route {
    pub path: String,
    pub route_name: String,
    pub methods: Vec<String>,
    pub response_comparator: Option<ResponseComparatorRef>,
    pub request_transformers: Vec<RequestTransformer>,
}

pub fn mimir_read_routes(cfg: &ProxyConfig) -> Vec<Route> {
    let comparator: ResponseComparatorRef = Arc::new(crate::comparator::SamplesComparator::new(
        crate::comparator::SampleComparisonOptions {
            tolerance: cfg.value_comparison_tolerance,
            use_relative_error: cfg.use_relative_error,
            skip_recent_samples: cfg.skip_recent_samples.as_std().unwrap_or_default(),
            skip_samples_before: cfg
                .skip_samples_before
                .0
                .map(|t| crate::comparator::ModelTime(t.timestamp_millis()))
                .unwrap_or_default(),
            require_exact_error_match: cfg.require_exact_error_match,
        },
    ));

    let mut instant_transformers = Vec::new();
    if cfg.add_missing_time_param_to_instant_queries {
        instant_transformers.push(Arc::new(
            |req: http::Request<bytes::Bytes>, body: Vec<u8>, logger: &dyn Logger| {
                crate::transform::add_missing_time_param(
                    req,
                    body,
                    logger,
                    crate::transform::now_utc,
                )
            },
        ) as RequestTransformer);
    }

    let route = |path: &str,
                 name: &str,
                 methods: &[&str],
                 comparator: Option<ResponseComparatorRef>,
                 request_transformers: Vec<RequestTransformer>| Route {
        path: path.to_string(),
        route_name: name.to_string(),
        methods: methods.iter().map(|s| s.to_string()).collect(),
        response_comparator: comparator,
        request_transformers,
    };

    vec![
        route(
            "/api/v1/query",
            "api_v1_query",
            &["GET", "POST"],
            Some(comparator.clone()),
            instant_transformers,
        ),
        route(
            "/api/v1/query_range",
            "api_v1_query_range",
            &["GET", "POST"],
            Some(comparator),
            Vec::new(),
        ),
        route(
            "/api/v1/query_exemplars",
            "api_v1_query_exemplars",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
        route(
            "/api/v1/labels",
            "api_v1_labels",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
        route(
            "/api/v1/label/{name}/values",
            "api_v1_label_name_values",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
        route(
            "/api/v1/series",
            "api_v1_series",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
        route(
            "/api/v1/metadata",
            "api_v1_metadata",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
        route(
            "/prometheus/config/v1/rules",
            "prometheus_config_v1_rules",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
        route(
            "/api/v1/alerts",
            "api_v1_alerts",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
        route("/api/v1/read", "api_v1_read", &["POST"], None, Vec::new()),
        route(
            "/api/v1/format_query",
            "api_v1_format_query",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
        route(
            "/api/v1/search/metric_names",
            "api_v1_search_metric_names",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
        route(
            "/api/v1/search/label_names",
            "api_v1_search_label_names",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
        route(
            "/api/v1/search/label_values",
            "api_v1_search_label_values",
            &["GET", "POST"],
            None,
            Vec::new(),
        ),
    ]
}

pub fn parse_backend_config(bytes: &[u8]) -> Result<BTreeMap<String, BackendConfig>, String> {
    if bytes.is_empty() {
        return Ok(BTreeMap::new());
    }
    serde_yaml::from_slice(bytes).map_err(|e| e.to_string())
}

pub fn example_json_backend_config() -> String {
    let mut headers = BTreeMap::new();
    headers.insert("Cache-Control".to_string(), vec!["no-store".to_string()]);
    let cfg = BackendConfig {
        request_headers: headers,
        request_proportion: Some(0.5),
        min_data_queried_age: "24h".to_string(),
        exclude_tenants: vec!["tenant-a".to_string(), "tenant-b".to_string()],
        include_tenants: Vec::new(),
    };
    serde_json::to_string(&cfg).unwrap_or_default()
}

pub fn validate_log_level(value: &str) -> Result<(), ConfigError> {
    LogLevel::parse(value)
        .map(|_| ())
        .map_err(ConfigError::Flag)
}

pub fn go_duration_to_std(d: GoDuration) -> Duration {
    d.as_std().unwrap_or_default()
}
