//! Per-tenant limit overrides exporter.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/util/validation/exporter/exporter.go
//! - github.com/grafana/mimir/pkg/util/validation/exporter/ring.go
//!
//! The exporter exposes per-tenant resource limit overrides and defaults as
//! Prometheus gauges. It can optionally use a single-token ring to elect a
//! leader replica, so that only one instance exports per-tenant series.

pub mod ring;

mod limits_fields;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::Request;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::services::{
    basic_service, BoxFuture, Listener, ListenerHandle, ManagedBasicService, Service,
    ServiceContext, ServiceError, State,
};
use mimir_config::duration::GoDuration;
use mimir_config::ingester::default_hostname;
use mimir_config::types::{StringSliceCSV, StringSliceCSVMulti};
use mimir_config::LimitsConfig;
use prometheus::core::{Collector, Desc};
use prometheus::proto::{Gauge, LabelPair, Metric, MetricFamily, MetricType};

pub use limits_fields::limits_field_registry;

/// Metric name constants from exporter.go.
pub const INGESTION_RATE: &str = "ingestion_rate";
pub const INGESTION_BURST_SIZE: &str = "ingestion_burst_size";
pub const INGESTION_ARTIFICIAL_DELAY: &str = "ingestion_artificial_delay";
pub const MAX_GLOBAL_SERIES_PER_USER: &str = "max_global_series_per_user";
pub const MAX_GLOBAL_SERIES_PER_METRIC: &str = "max_global_series_per_metric";
pub const MAX_GLOBAL_EXEMPLARS_PER_USER: &str = "max_global_exemplars_per_user";
pub const MAX_CHUNKS_PER_QUERY: &str = "max_fetched_chunks_per_query";
pub const MAX_FETCHED_SERIES_PER_QUERY: &str = "max_fetched_series_per_query";
pub const MAX_FETCHED_CHUNK_BYTES_PER_QUERY: &str = "max_fetched_chunk_bytes_per_query";
pub const MAX_ESTIMATED_CHUNKS_PER_QUERY_MULTIPLIER: &str =
    "max_estimated_fetched_chunks_per_query_multiplier";
pub const RULER_MAX_RULES_PER_RULE_GROUP: &str = "ruler_max_rules_per_rule_group";
pub const RULER_MAX_RULE_GROUPS_PER_TENANT: &str = "ruler_max_rule_groups_per_tenant";
pub const MAX_GLOBAL_METRICS_WITH_METADATA_PER_USER: &str = "max_global_metadata_per_user";
pub const MAX_GLOBAL_METADATA_PER_METRIC: &str = "max_global_metadata_per_metric";
pub const REQUEST_RATE: &str = "request_rate";
pub const REQUEST_BURST_SIZE: &str = "request_burst_size";
pub const NOTIFICATION_RATE_LIMIT: &str = "alertmanager_notification_rate_limit";
pub const ALERTMANAGER_MAX_DISPATCHER_AGGREGATION_GROUPS: &str =
    "alertmanager_max_dispatcher_aggregation_groups";
pub const ALERTMANAGER_MAX_ALERTS_COUNT: &str = "alertmanager_max_alerts_count";
pub const ALERTMANAGER_MAX_ALERTS_SIZE_BYTES: &str = "alertmanager_max_alerts_size_bytes";
pub const FLOAT_CHUNK_ENCODING: &str = "float_chunk_encoding";
pub const HISTOGRAM_CHUNK_ENCODING: &str = "histogram_chunk_encoding";

/// Mimir wire chunk encoding constants from pkg/storage/chunk/factory.go.
/// These values are hardcoded for backward compatibility and form the metric
/// contract with dashboards.
pub const PROMETHEUS_XOR_CHUNK: i64 = 4;
pub const PROMETHEUS_HISTOGRAM_CHUNK: i64 = 5;
pub const PROMETHEUS_XOR2_CHUNK: i64 = 7;
pub const PROMETHEUS_HISTOGRAM_ST_CHUNK: i64 = 8;

/// exporter.defaultEnabledMetricNames, sorted so the default CLI flag value
/// matches the explicit setting in jsonnet.
pub fn default_enabled_metric_names() -> Vec<String> {
    let mut names: Vec<String> = [
        INGESTION_RATE,
        INGESTION_BURST_SIZE,
        MAX_GLOBAL_SERIES_PER_USER,
        MAX_GLOBAL_SERIES_PER_METRIC,
        MAX_GLOBAL_EXEMPLARS_PER_USER,
        MAX_CHUNKS_PER_QUERY,
        MAX_FETCHED_SERIES_PER_QUERY,
        MAX_FETCHED_CHUNK_BYTES_PER_QUERY,
        RULER_MAX_RULES_PER_RULE_GROUP,
        RULER_MAX_RULE_GROUPS_PER_TENANT,
    ]
    .iter()
    .map(|s| (*s).to_string())
    .collect();
    names.sort();
    names
}

/// Getter returning a stable numeric value for limits stored as strings.
pub type LimitMetricGetter = Arc<dyn Fn(&LimitsConfig) -> f64 + Send + Sync>;

/// exporter.stringLimitMetricGetters.
pub fn string_limit_metric_getters() -> HashMap<&'static str, LimitMetricGetter> {
    let mut m: HashMap<&'static str, LimitMetricGetter> = HashMap::new();
    m.insert(
        FLOAT_CHUNK_ENCODING,
        Arc::new(float_chunk_encoding_metric_value),
    );
    m.insert(
        HISTOGRAM_CHUNK_ENCODING,
        Arc::new(histogram_chunk_encoding_metric_value),
    );
    m
}

/// exporter.floatChunkEncodingMetricValue.
pub fn float_chunk_encoding_metric_value(limits: &LimitsConfig) -> f64 {
    match mimir_config::parse_float_chunk_encoding(&limits.float_chunk_encoding) {
        mimir_config::FloatChunkEncoding::Xor2 => PROMETHEUS_XOR2_CHUNK as f64,
        mimir_config::FloatChunkEncoding::Xor => PROMETHEUS_XOR_CHUNK as f64,
    }
}

/// exporter.histogramChunkEncodingMetricValue.
pub fn histogram_chunk_encoding_metric_value(limits: &LimitsConfig) -> f64 {
    if mimir_config::parse_histogram_st_encoding_enabled(&limits.histogram_chunk_encoding) {
        PROMETHEUS_HISTOGRAM_ST_CHUNK as f64
    } else {
        PROMETHEUS_HISTOGRAM_CHUNK as f64
    }
}

/// An extra metric exposed by downstream projects (exporter.ExportedMetric).
#[derive(Clone)]
pub struct ExportedMetric {
    pub name: String,
    pub get: Arc<dyn Fn(&LimitsConfig) -> f64 + Send + Sync>,
}

impl std::fmt::Debug for ExportedMetric {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExportedMetric")
            .field("name", &self.name)
            .finish()
    }
}

impl PartialEq for ExportedMetric {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && Arc::ptr_eq(&self.get, &other.get)
    }
}

impl ExportedMetric {
    pub fn new(
        name: impl Into<String>,
        get: impl Fn(&LimitsConfig) -> f64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            name: name.into(),
            get: Arc::new(get),
        }
    }
}

pub(crate) fn require_desc(
    fq_name: String,
    help: String,
    variable_labels: Vec<String>,
) -> Result<Desc, prometheus::Error> {
    Desc::new(fq_name, help, variable_labels, HashMap::new())
}

/// validation.TenantLimits.
pub trait TenantLimits: Send + Sync {
    fn by_user_id(&self, user_id: &str) -> Option<Arc<LimitsConfig>>;
    fn all_by_user_id(&self) -> HashMap<String, Arc<LimitsConfig>>;
}

impl<T: TenantLimits + ?Sized> TenantLimits for Arc<T> {
    fn by_user_id(&self, user_id: &str) -> Option<Arc<LimitsConfig>> {
        (**self).by_user_id(user_id)
    }

    fn all_by_user_id(&self) -> HashMap<String, Arc<LimitsConfig>> {
        (**self).all_by_user_id()
    }
}

/// validation.NewMockTenantLimits.
#[derive(Clone, Debug, Default)]
pub struct MockTenantLimits {
    limits: Arc<parking_lot::RwLock<HashMap<String, Arc<LimitsConfig>>>>,
}

impl MockTenantLimits {
    pub fn new(limits: HashMap<String, Arc<LimitsConfig>>) -> Self {
        Self {
            limits: Arc::new(parking_lot::RwLock::new(limits)),
        }
    }

    pub fn from_pairs(pairs: impl IntoIterator<Item = (String, LimitsConfig)>) -> Self {
        Self::new(pairs.into_iter().map(|(k, v)| (k, Arc::new(v))).collect())
    }
}

impl TenantLimits for MockTenantLimits {
    fn by_user_id(&self, user_id: &str) -> Option<Arc<LimitsConfig>> {
        self.limits.read().get(user_id).cloned()
    }

    fn all_by_user_id(&self) -> HashMap<String, Arc<LimitsConfig>> {
        self.limits.read().clone()
    }
}

/// Config holds the configuration for an overrides-exporter.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub ring: RingConfig,
    pub enabled_metrics: StringSliceCSV,
    #[serde(skip)]
    pub extra_metrics: Vec<ExportedMetric>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            ring: RingConfig::default(),
            enabled_metrics: StringSliceCSV(default_enabled_metric_names()),
            extra_metrics: Vec::new(),
        }
    }
}

impl Config {
    /// Go Config.RegisterFlags.
    pub fn register_flags<T: 'static>(
        &self,
        f: &mut mimir_config::flags::FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        self.ring
            .register_flags(f, move |t| &get(t).ring, move |t| &mut get_mut(t).ring);
        f.string_slice_csv_var(
            "overrides-exporter.enabled-metrics",
            &self.enabled_metrics,
            "Comma-separated list of metrics to include in the exporter. Metric names must match yaml tags from the limits section of the configuration.",
            move |t| &get(t).enabled_metrics,
            move |t| &mut get_mut(t).enabled_metrics,
        );
    }

    /// Go Config.Validate.
    pub fn validate(&self) -> Result<(), String> {
        self.ring
            .validate()
            .map_err(|e| format!("invalid overrides-exporter.ring config: {e}"))?;
        let registry = limits_field_registry();
        for metric_name in &self.enabled_metrics.0 {
            registry.validate_metric_name(metric_name)?;
        }
        Ok(())
    }
}

/// Ring configuration for overrides-exporters (exporter.RingConfig).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RingConfig {
    pub enabled: bool,
    #[serde(flatten)]
    pub common: CommonRingConfig,
    pub wait_stability_min_duration: GoDuration,
    pub wait_stability_max_duration: GoDuration,
    pub auto_forget_unhealthy_periods: i64,
}

impl Default for RingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            common: CommonRingConfig::default(),
            wait_stability_min_duration: GoDuration::ZERO,
            wait_stability_max_duration: GoDuration::from_secs(5 * 60),
            auto_forget_unhealthy_periods: 4,
        }
    }
}

/// Common ring config shared with other components' ring config
/// (util.CommonRingConfig).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CommonRingConfig {
    pub kvstore: mimir_config::ingester::KVStoreConfig,
    pub heartbeat_period: GoDuration,
    pub heartbeat_timeout: GoDuration,
    pub instance_id: String,
    pub instance_interface_names: Vec<String>,
    pub instance_port: i64,
    pub instance_addr: String,
    pub instance_enable_ipv6: bool,
    #[serde(skip)]
    pub listen_port: i64,
    /// Test-only KV client override, mirroring dskit kv.Config.Mock.
    #[serde(skip)]
    pub kv_mock: Option<KvMock>,
}

/// Test-only KV client wrapper providing Clone/PartialEq/Debug for ring tests.
#[derive(Clone)]
pub struct KvMock(pub Arc<dyn mimir_ring::kv::KvClient>);

impl std::fmt::Debug for KvMock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KvMock")
    }
}

impl PartialEq for KvMock {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Default for CommonRingConfig {
    fn default() -> Self {
        Self {
            kvstore: mimir_config::ingester::KVStoreConfig::default(),
            heartbeat_period: GoDuration::from_secs(15),
            heartbeat_timeout: GoDuration::from_secs(60),
            instance_id: default_hostname(),
            instance_interface_names: mimir_common::netutil::default_instance_interface_names(),
            instance_port: 0,
            instance_addr: String::new(),
            instance_enable_ipv6: false,
            listen_port: 0,
            kv_mock: None,
        }
    }
}

impl CommonRingConfig {
    pub fn register_flags<T: 'static>(
        &self,
        prefix: &str,
        kv_store_prefix: &str,
        component_plural: &str,
        f: &mut mimir_config::flags::FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        self.kvstore.register_flags_into(
            prefix,
            kv_store_prefix,
            f,
            move |t| &get(t).kvstore,
            move |t| &mut get_mut(t).kvstore,
        );
        f.go_duration_var(
            &format!("{prefix}heartbeat-period"),
            self.heartbeat_period,
            "Period at which to heartbeat to the ring.",
            move |t| &get(t).heartbeat_period,
            move |t| &mut get_mut(t).heartbeat_period,
        );
        f.go_duration_var(
            &format!("{prefix}heartbeat-timeout"),
            self.heartbeat_timeout,
            &format!(
                "Heartbeat timeout after which Mimir marks {component_plural} as unhealthy in the ring."
            ),
            move |t| &get(t).heartbeat_timeout,
            move |t| &mut get_mut(t).heartbeat_timeout,
        );
        f.string_slice_var(
            &format!("{prefix}instance-interface-names"),
            &self.instance_interface_names,
            "List of network interface names to look up when finding the instance IP address.",
            move |t| &get(t).instance_interface_names,
            move |t| &mut get_mut(t).instance_interface_names,
        );
        f.string_var(
            &format!("{prefix}instance-addr"),
            &self.instance_addr,
            "IP address to advertise in the ring. Default is auto-detected.",
            move |t| &get(t).instance_addr,
            move |t| &mut get_mut(t).instance_addr,
        );
        f.i64_var(
            &format!("{prefix}instance-port"),
            self.instance_port,
            "Port to advertise in the ring (defaults to -server.grpc-listen-port).",
            move |t| &get(t).instance_port,
            move |t| &mut get_mut(t).instance_port,
        );
        f.string_var(
            &format!("{prefix}instance-id"),
            &self.instance_id,
            "Instance ID to register in the ring.",
            move |t| &get(t).instance_id,
            move |t| &mut get_mut(t).instance_id,
        );
        f.bool_var(
            &format!("{prefix}instance-enable-ipv6"),
            self.instance_enable_ipv6,
            "Enable using an IPv6 instance address.",
            move |t| &get(t).instance_enable_ipv6,
            move |t| &mut get_mut(t).instance_enable_ipv6,
        );
    }

    /// Go CommonRingConfig.ToRingConfig: starts from dskit defaults, copies
    /// the KV store and heartbeat timeout, then the caller overrides
    /// replication factor and the subring cache.
    pub fn to_ring_config(&self) -> mimir_config::ingester::RingConfig {
        mimir_config::ingester::RingConfig {
            kvstore: self.kvstore.clone(),
            heartbeat_timeout: self.heartbeat_timeout,
            ..mimir_config::ingester::RingConfig::default()
        }
    }
}

impl RingConfig {
    pub fn register_flags<T: 'static>(
        &self,
        f: &mut mimir_config::flags::FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        let prefix = "overrides-exporter.ring.";
        let kv_store_prefix = "collectors/";
        let component_plural = "overrides-exporters";

        f.bool_var(
            &format!("{prefix}enabled"),
            false,
            "Enable the ring used by override-exporters to deduplicate exported limit metrics.",
            move |t| &get(t).enabled,
            move |t| &mut get_mut(t).enabled,
        );
        self.common.register_flags(
            prefix,
            kv_store_prefix,
            component_plural,
            f,
            move |t| &get(t).common,
            move |t| &mut get_mut(t).common,
        );
        f.go_duration_var(
            &format!("{prefix}wait-stability-min-duration"),
            self.wait_stability_min_duration,
            "Minimum time to wait for ring stability at startup, if set to positive value. Set to 0 to disable.",
            move |t| &get(t).wait_stability_min_duration,
            move |t| &mut get_mut(t).wait_stability_min_duration,
        );
        f.go_duration_var(
            &format!("{prefix}wait-stability-max-duration"),
            self.wait_stability_max_duration,
            "Maximum time to wait for ring stability at startup. If the overrides-exporter ring keeps changing after this period of time, it will start anyway.",
            move |t| &get(t).wait_stability_max_duration,
            move |t| &mut get_mut(t).wait_stability_max_duration,
        );
        f.i64_var(
            &format!("{prefix}auto-forget-unhealthy-periods"),
            self.auto_forget_unhealthy_periods,
            "Number of consecutive timeout periods after which Mimir automatically removes an unhealthy instance in the ring. Set to 0 to disable auto-forget.",
            move |t| &get(t).auto_forget_unhealthy_periods,
            move |t| &mut get_mut(t).auto_forget_unhealthy_periods,
        );
    }

    /// Go RingConfig.toBasicLifecyclerConfig.
    pub fn to_basic_lifecycler_config(
        &self,
        logger: Arc<dyn Logger>,
    ) -> Result<mimir_ring::lifecycler::BasicLifecyclerConfig, RingError> {
        let instance_addr = mimir_ring::ring::util::get_instance_addr(
            &self.common.instance_addr,
            &self.common.instance_interface_names,
            self.common.instance_enable_ipv6,
        )
        .map_err(|e| RingError::Other(e.to_string()))?;
        let _ = logger;
        let instance_port = mimir_ring::ring::util::get_instance_port(
            self.common.instance_port,
            self.common.listen_port,
        );
        let heartbeat_period = self
            .common
            .heartbeat_period
            .as_std()
            .unwrap_or(Duration::ZERO);
        let heartbeat_timeout = self
            .common
            .heartbeat_timeout
            .as_std()
            .unwrap_or(Duration::ZERO);
        Ok(mimir_ring::lifecycler::BasicLifecyclerConfig {
            id: self.common.instance_id.clone(),
            addr: mimir_ring::ring::util::join_host_port(
                &instance_addr,
                &instance_port.to_string(),
            ),
            zone: String::new(),
            heartbeat_period,
            heartbeat_timeout,
            tokens_observe_period: Duration::ZERO,
            num_tokens: 1,
            keep_instance_in_the_ring_on_shutdown: true,
            token_generator: None,
            versions: HashMap::new(),
        })
    }

    /// Go RingConfig.toRingConfig.
    pub fn to_ring_config(&self) -> mimir_config::ingester::RingConfig {
        mimir_config::ingester::RingConfig {
            replication_factor: 1,
            ..self.common.to_ring_config()
        }
    }

    /// Go RingConfig.Validate.
    pub fn validate(&self) -> Result<(), String> {
        if self.wait_stability_min_duration.0 > 0
            && self.wait_stability_min_duration.0 > self.wait_stability_max_duration.0
        {
            return Err(
                "-overrides-exporter.ring.wait-stability-max-duration must be greater or equal to -overrides-exporter.ring.wait-stability-min-duration"
                    .to_string(),
            );
        }
        Ok(())
    }
}

pub use ring::{OverridesExporterRing, RingError};

/// exporter.OverridesExporter.
#[derive(Clone)]
pub struct OverridesExporter {
    inner: Arc<ExporterInner>,
}

struct ExporterInner {
    default_limits: Arc<LimitsConfig>,
    tenant_limits: Option<Arc<dyn TenantLimits>>,
    exported_metrics: Vec<ExportedMetric>,
    override_description: Desc,
    defaults_description: Desc,
    blocked_query_rule_expires_at: Desc,
    limited_query_rule_expires_at: Desc,
    blocked_label_names: Desc,
    logger: Arc<dyn Logger>,
    ring: Option<OverridesExporterRing>,
    service: std::sync::OnceLock<Arc<ManagedBasicService>>,
}

impl OverridesExporter {
    /// Go NewOverridesExporter.
    pub fn new(
        config: Config,
        default_limits: Arc<LimitsConfig>,
        tenant_limits: Option<Arc<dyn TenantLimits>>,
        logger: Arc<dyn Logger>,
        registerer: Option<&prometheus::Registry>,
    ) -> Result<Self, ExporterError> {
        let enabled = StringSliceCSVMulti(config.enabled_metrics.0.clone());
        let exported_metrics = setup_exported_metrics(&enabled, &config.extra_metrics);

        let ring = if config.ring.enabled {
            Some(
                OverridesExporterRing::new(config.ring.clone(), logger.clone(), registerer)
                    .map_err(|e| {
                        ExporterError::Ring(format!("failed to create ring/lifecycler: {e}"))
                    })?,
            )
        } else {
            None
        };

        let inner = Arc::new(ExporterInner {
            default_limits,
            tenant_limits,
            exported_metrics,
            override_description: require_desc(
                "cortex_limits_overrides".to_string(),
                "Resource limit overrides applied to tenants".to_string(),
                vec!["limit_name".to_string(), "user".to_string()],
            )
            .map_err(ExporterError::Desc)?,
            defaults_description: require_desc(
                "cortex_limits_defaults".to_string(),
                "Resource limit defaults for tenants without overrides".to_string(),
                vec!["limit_name".to_string()],
            )
            .map_err(ExporterError::Desc)?,
            blocked_query_rule_expires_at: require_desc(
                "cortex_blocked_query_rule_expires_at".to_string(),
                "Unix timestamp of the earliest expires_at among a tenant's blocked-query rules sharing the same id (rules without an id are grouped under an empty id). Informational only — does not affect enforcement.".to_string(),
                vec!["user".to_string(), "id".to_string()],
            )
            .map_err(ExporterError::Desc)?,
            limited_query_rule_expires_at: require_desc(
                "cortex_limited_query_rule_expires_at".to_string(),
                "Unix timestamp of the earliest expires_at among a tenant's limited-query (rate-limit) rules sharing the same id (rules without an id are grouped under an empty id). Informational only — does not affect enforcement.".to_string(),
                vec!["user".to_string(), "id".to_string()],
            )
            .map_err(ExporterError::Desc)?,
            blocked_label_names: require_desc(
                "cortex_limits_blocked_label_names_for_label_value_bytes".to_string(),
                "Set to 1 for each label name blocked for a tenant by blocked_label_names_for_label_value_bytes.".to_string(),
                vec!["user".to_string(), "label_name".to_string()],
            )
            .map_err(ExporterError::Desc)?,
            logger,
            ring,
            service: std::sync::OnceLock::new(),
        });
        let exporter = Self {
            inner: inner.clone(),
        };
        let service = build_service(exporter.clone());
        inner
            .service
            .set(service)
            .map_err(|_| ExporterError::Ring("service initialized twice".to_string()))?;
        Ok(exporter)
    }

    pub fn ring(&self) -> Option<&OverridesExporterRing> {
        self.inner.ring.as_ref()
    }

    pub fn exported_metrics(&self) -> &[ExportedMetric] {
        &self.inner.exported_metrics
    }

    /// Go OverridesExporter.RingHandler.
    pub async fn ring_handler(&self, headers: &HeaderMap, raw_query: Option<&str>) -> Response {
        match &self.inner.ring {
            Some(ring) => ring.handle_http_async(headers, raw_query).await,
            None => (
                [(axum::http::header::CONTENT_TYPE, "text/html")],
                RING_DISABLED_PAGE,
            )
                .into_response(),
        }
    }

    /// Go OverridesExporter.RingHandler for POST.
    pub async fn ring_handler_post(&self, req: Request) -> Response {
        match &self.inner.ring {
            Some(ring) => ring.handle_http_post_async(req).await,
            None => (
                [(axum::http::header::CONTENT_TYPE, "text/html")],
                RING_DISABLED_PAGE,
            )
                .into_response(),
        }
    }

    /// Go OverridesExporter.isLeader.
    fn is_leader(&self) -> bool {
        let Some(ring) = &self.inner.ring else {
            return true;
        };
        let Some(service) = self.inner.service.get() else {
            return false;
        };
        if service.state() != State::Running {
            return false;
        }
        match ring.is_leader() {
            Ok(v) => v,
            Err(err) => {
                self.inner.logger.log(
                    LogLevel::Warn,
                    &[
                        ("msg", "overrides-exporter failed to determine ring leader"),
                        ("err", &err.to_string()),
                    ],
                );
                false
            }
        }
    }

    /// Go OverridesExporter.starting.
    pub async fn starting_async(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        match &self.inner.ring {
            None => Ok(()),
            Some(ring) => ring.starting(ctx).await,
        }
    }

    /// Go OverridesExporter.running.
    pub async fn running_async(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        match &self.inner.ring {
            None => {
                ctx.canceled().await;
                Ok(())
            }
            Some(ring) => ring.running(ctx).await,
        }
    }

    /// Go OverridesExporter.stopping.
    pub async fn stopping_async(&self) -> Result<(), ServiceError> {
        match &self.inner.ring {
            None => Ok(()),
            Some(ring) => ring.stopping().await,
        }
    }
}

fn build_service(exporter: OverridesExporter) -> Arc<ManagedBasicService> {
    let starting = {
        let exporter = exporter.clone();
        Box::new(move |ctx: ServiceContext| {
            let exporter = exporter.clone();
            Box::pin(async move { exporter.starting_async(ctx).await })
                as BoxFuture<'static, Result<(), ServiceError>>
        })
    };
    let running = {
        let exporter = exporter.clone();
        Box::new(move |ctx: ServiceContext| {
            let exporter = exporter.clone();
            Box::pin(async move { exporter.running_async(ctx).await })
                as BoxFuture<'static, Result<(), ServiceError>>
        })
    };
    let stopping = {
        let exporter = exporter;
        Box::new(move |_err: Option<ServiceError>| {
            let exporter = exporter.clone();
            Box::pin(async move { exporter.stopping_async().await })
                as BoxFuture<'static, Result<(), ServiceError>>
        })
    };
    basic_service(Some(starting), Some(running), Some(stopping))
}

impl OverridesExporter {
    fn service(&self) -> Option<&Arc<ManagedBasicService>> {
        self.inner.service.get()
    }
}

impl Service for OverridesExporter {
    fn service_name(&self) -> String {
        self.service().map(|s| s.service_name()).unwrap_or_default()
    }

    fn start_async(&self, parent_ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        match self.service() {
            Some(s) => s.start_async(parent_ctx),
            None => {
                Box::pin(async { Err(ServiceError::failure("overrides exporter not initialized")) })
            }
        }
    }

    fn await_running(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        match self.service() {
            Some(s) => s.await_running(),
            None => {
                Box::pin(async { Err(ServiceError::failure("overrides exporter not initialized")) })
            }
        }
    }

    fn await_running_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        match self.service() {
            Some(s) => s.await_running_ctx(ctx),
            None => {
                Box::pin(async { Err(ServiceError::failure("overrides exporter not initialized")) })
            }
        }
    }

    fn stop_async(&self) {
        if let Some(s) = self.service() {
            s.stop_async();
        }
    }

    fn await_terminated(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        match self.service() {
            Some(s) => s.await_terminated(),
            None => Box::pin(async { Ok(()) }),
        }
    }

    fn await_terminated_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        match self.service() {
            Some(s) => s.await_terminated_ctx(ctx),
            None => Box::pin(async { Ok(()) }),
        }
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.service().and_then(|s| s.failure_case())
    }

    fn state(&self) -> State {
        self.service().map(|s| s.state()).unwrap_or(State::New)
    }

    fn add_listener(&self, listener: Arc<dyn Listener>) -> ListenerHandle {
        match self.service() {
            Some(s) => s.add_listener(listener),
            None => ListenerHandle::noop(),
        }
    }
}

const RING_DISABLED_PAGE: &str = r#"
		<!DOCTYPE html>
		<html>
			<head>
				<meta charset="UTF-8">
				<title>Overrides-exporter Status</title>
			</head>
			<body>
				<h1>Overrides-exporter Status</h1>
				<p>Overrides-exporter hash ring is disabled.</p>
			</body>
		</html>"#;

impl Collector for OverridesExporter {
    fn desc(&self) -> Vec<&Desc> {
        vec![
            &self.inner.defaults_description,
            &self.inner.override_description,
            &self.inner.blocked_query_rule_expires_at,
            &self.inner.limited_query_rule_expires_at,
            &self.inner.blocked_label_names,
        ]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut families: Vec<MetricFamily> = Vec::new();
        if !self.is_leader() {
            return families;
        }

        let mut default_samples = Vec::with_capacity(self.inner.exported_metrics.len());
        for em in &self.inner.exported_metrics {
            let labels = vec![("limit_name".to_string(), em.name.clone())];
            default_samples.push((labels, (em.get)(&self.inner.default_limits)));
        }
        families.push(metric_family(
            &self.inner.defaults_description,
            default_samples,
        ));

        let Some(tenant_limits) = &self.inner.tenant_limits else {
            return families;
        };
        let all_limits = tenant_limits.all_by_user_id();

        let mut overrides: Vec<(Vec<(String, String)>, f64)> = Vec::new();
        for (tenant, limits) in &all_limits {
            for em in &self.inner.exported_metrics {
                let value = (em.get)(limits);
                if value == (em.get)(&self.inner.default_limits) {
                    continue;
                }
                overrides.push((
                    vec![
                        ("limit_name".to_string(), em.name.clone()),
                        ("user".to_string(), tenant.clone()),
                    ],
                    value,
                ));
            }
        }
        families.push(metric_family(&self.inner.override_description, overrides));

        let mut blocked_expiry: HashMap<(String, String), i64> = HashMap::new();
        let mut limited_expiry: HashMap<(String, String), i64> = HashMap::new();
        for (tenant, limits) in &all_limits {
            for rule in &limits.blocked_queries {
                if let Some(ts) = expires_at_unix(&rule.expires_at) {
                    let key = (tenant.clone(), rule.id.clone());
                    blocked_expiry
                        .entry(key)
                        .and_modify(|existing| *existing = (*existing).min(ts))
                        .or_insert(ts);
                }
            }
            for rule in &limits.limited_queries {
                if let Some(ts) = expires_at_unix(&rule.expires_at) {
                    let key = (tenant.clone(), rule.id.clone());
                    limited_expiry
                        .entry(key)
                        .and_modify(|existing| *existing = (*existing).min(ts))
                        .or_insert(ts);
                }
            }
        }
        families.push(metric_family(
            &self.inner.blocked_query_rule_expires_at,
            blocked_expiry
                .into_iter()
                .map(|((tenant, id), ts)| {
                    (
                        vec![("user".to_string(), tenant), ("id".to_string(), id)],
                        ts as f64,
                    )
                })
                .collect(),
        ));
        families.push(metric_family(
            &self.inner.limited_query_rule_expires_at,
            limited_expiry
                .into_iter()
                .map(|((tenant, id), ts)| {
                    (
                        vec![("user".to_string(), tenant), ("id".to_string(), id)],
                        ts as f64,
                    )
                })
                .collect(),
        ));

        let mut blocked_labels: Vec<(Vec<(String, String)>, f64)> = Vec::new();
        for (tenant, limits) in &all_limits {
            for name in &limits.blocked_label_names_for_label_value_bytes.0 {
                blocked_labels.push((
                    vec![
                        ("user".to_string(), tenant.clone()),
                        ("label_name".to_string(), name.clone()),
                    ],
                    1.0,
                ));
            }
        }
        families.push(metric_family(
            &self.inner.blocked_label_names,
            blocked_labels,
        ));
        families
    }
}

fn expires_at_unix(expires_at: &Option<String>) -> Option<i64> {
    let raw = expires_at.as_deref()?;
    if raw.trim().is_empty() {
        return None;
    }
    let dt = mimir_config::types::parse_go_yaml_timestamp_dt(raw).ok()?;
    use chrono::Datelike;
    if dt.year() <= 1 && dt.timestamp() <= -62_135_596_800 {
        return None;
    }
    Some(dt.timestamp())
}

fn metric_family(desc: &Desc, samples: Vec<(Vec<(String, String)>, f64)>) -> MetricFamily {
    let mut metrics = Vec::with_capacity(samples.len());
    for (labels, value) in samples {
        let mut pairs: Vec<LabelPair> = labels
            .into_iter()
            .map(|(name, value)| {
                let mut lp = LabelPair::default();
                lp.set_name(name);
                lp.set_value(value);
                lp
            })
            .collect();
        pairs.sort_by(|a, b| a.get_name().cmp(b.get_name()));
        let mut gauge = Gauge::default();
        gauge.set_value(value);
        let mut metric = Metric::default();
        metric.set_label(pairs.into());
        metric.set_gauge(gauge);
        metrics.push(metric);
    }
    let mut mf = MetricFamily::default();
    mf.set_name(desc.fq_name.clone());
    mf.set_help(desc.help.clone());
    mf.set_field_type(MetricType::GAUGE);
    mf.set_metric(metrics.into());
    mf
}

/// Go setupExportedMetrics.
pub fn setup_exported_metrics(
    enabled_metrics: &StringSliceCSVMulti,
    extra_metrics: &[ExportedMetric],
) -> Vec<ExportedMetric> {
    let registry = limits_field_registry();
    let string_getters = string_limit_metric_getters();
    let mut exported = Vec::new();

    // Go: for each metric name in fieldRegistry.GetAllowedMetricNames() (struct order).
    for field in registry.all_fields() {
        if !allow_list_contains(enabled_metrics, field.yaml_tag) {
            continue;
        }
        if let Some(get) = string_getters.get(field.yaml_tag) {
            exported.push(ExportedMetric {
                name: field.yaml_tag.to_string(),
                get: get.clone(),
            });
            continue;
        }
        let rust_field = field.rust_field;
        exported.push(ExportedMetric {
            name: field.yaml_tag.to_string(),
            get: Arc::new(move |limits: &LimitsConfig| {
                // Go returns 0.0 when reflection conversion fails (unsupported
                // types are rejected by Config.Validate, but a caller can bypass it).
                limits_fields::reflected_value(rust_field, limits).unwrap_or(0.0)
            }),
        });
    }

    exported.extend(extra_metrics.iter().cloned());
    exported
}

fn allow_list_contains(enabled: &StringSliceCSVMulti, name: &str) -> bool {
    // Go util.NewAllowList(enabled, nil): empty enabled list means all allowed.
    enabled.0.is_empty() || enabled.0.iter().any(|n| n == name)
}

#[derive(Debug, thiserror::Error)]
pub enum ExporterError {
    #[error("{0}")]
    Desc(prometheus::Error),
    #[error("{0}")]
    Ring(String),
}

// Re-exported enum paths used by the generated limits field registry.
pub use mimir_config::types::{LabelValueLengthOverLimitStrategy, NameValidationScheme};
