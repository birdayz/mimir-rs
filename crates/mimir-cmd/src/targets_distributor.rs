//! Distributor + cost-attribution modules (pkg/mimir/modules.go
//! initDistributorService/initDistributor/initCostAttributionService,
//! pkg/api/api.go RegisterDistributor/RegisterCostAttribution).
//!
//! Also ported from github.com/grafana/mimir/pkg/distributor/distributor.go (New,
//! newRingAndLifecycler, starting, running), distributor_ring.go, http_admin.go,
//! ingester_stats.gohtml, ha_tracker.go (service loop), ha_tracker_http.go,
//! ha_tracker_status.gohtml and ha_tracker_nop.go.

#![allow(clippy::field_reassign_with_default, clippy::type_complexity)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use axum::body::Body;
use axum::extract::Request;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{on, MethodFilter};
use axum::Router;
use futures::future::BoxFuture;
use futures::StreamExt;
use mimir_common::limiter::RateLimiter;
use mimir_common::logging::Logger;
use mimir_common::services::{
    basic_service, BoxFuture as ServiceBoxFuture, ManagedBasicService, Service, ServiceContext,
    ServiceError,
};
use mimir_config::ingester::KVStoreConfig;
use mimir_config::{DistributorInstanceLimits, MimirConfig, Overrides};
use mimir_distributor::costattribution::Manager as CostAttributionManager;
use mimir_distributor::distributor::{
    Config, Distributor, IngestPartitionRings, IngesterPushClient, IngesterPushPool,
    PartitionWriter, ServiceState as DistributorServiceState, StaticPartitionRing,
    INSTANCE_INGESTION_RATE_TICK_INTERVAL,
};
use mimir_distributor::ha_tracker::{DefaultHaTracker, HaTracker};
use mimir_distributor::instance_count::HealthyInstanceDelegate;
use mimir_distributor::push::RetryConfig;
use mimir_distributor::query::{MimirQueryRing, QueryContext, UserIDStats};
use mimir_distributor::rate_strategy::{
    new_global_rate_strategy, new_global_rate_strategy_with_burst_factor,
    new_infinite_rate_strategy, new_request_rate_strategy, ReadLifecycler,
};
use mimir_proto::cortexpb::{WriteRequest, WriteResponse};
use mimir_proto::ingesterpb::ingester_client::IngesterClient;
use mimir_proto::ringpb::InstanceState;
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::kv::multi::runtime_config_provider;
use mimir_ring::kv::{
    build_kv_client_with_multi_config_provider, registerer_with_kv_name, Registerer,
};
use mimir_ring::lifecycler::{
    AutoForgetDelegate, BasicLifecycler, BasicLifecyclerConfig, BasicLifecyclerDelegate,
    InstanceRegisterDelegate, LeaveOnStoppingDelegate,
};
use mimir_ring::partition_ring::{
    PartitionInstanceLifecycler, PartitionRingWatcher, PartitionRingWatchers,
};
use mimir_ring::ring::http::{go_http_error, RingPageHandler, StatusPageConfig};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_ring::ring::replication_set_tracker::{BoxDynError, RingContext};
use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
use mimir_ring::ring::util::{
    get_instance_addr, get_instance_port, join_host_port, wait_instance_state,
};
use mimir_ring::ring::{Ring, RingSettings};
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    add_module, effective_value, extra_bool, extra_duration, extra_i64, extra_str, kv_store_config,
    module_failure_listener, start_service, timer_service,
};
use crate::targets_usage_tracker::UsageTrackerModule;

const DISTRIBUTOR_RING_KEY: &str = "distributor";
const DISTRIBUTOR_RING_NUM_TOKENS: usize = 1;
const HA_TRACKER_CLEANUP_CYCLE_PERIOD: Duration = Duration::from_secs(30 * 60);
const HA_TRACKER_CLEANUP_CYCLE_JITTER_VARIANCE: f64 = 0.2;
const HA_TRACKER_DELETION_TIMEOUT: Duration = Duration::from_secs(30 * 60);

pub(crate) struct DistributorModule {
    pub distributor: Arc<Distributor>,
    pub service: Arc<ManagedBasicService>,
    pub cost_attribution_registry: Option<Registry>,
    pub cost_attribution_service: Option<Arc<ManagedBasicService>>,
    /// False when the ingester's cost-attribution service is the process module.
    pub register_cost_attribution_module: bool,
    /// Go `canJoinDistributorsRing`: only a real distributor joins the distributors ring and
    /// serves the write path; queriers and rulers embed it for the read/local-write path.
    pub can_join_ring: bool,
    pub distributor_ring: Option<Arc<Ring>>,
    pub distributor_ring_service: Option<Arc<ManagedBasicService>>,
    pub distributor_lifecycler_service: Option<Arc<ManagedBasicService>>,
    pub ring_heartbeat_timeout: Duration,
    pub ha_tracker: Option<Arc<DefaultHaTracker>>,
    pub ha_tracker_service: Option<Arc<ManagedBasicService>>,
    /// Ingest-storage Kafka writer service, started as a distributor subservice (Go:
    /// ingestStorageWriter is appended to subservices in distributor.New).
    pub ingest_storage_writer: Option<Arc<dyn Service>>,
    /// Go `d.usageTrackerClient`, appended to the distributor subservices in distributor.New.
    pub usage_tracker_client: Option<Arc<dyn Service>>,
    pub http: DistributorHttpConfig,
}

#[derive(Clone)]
pub(crate) struct DistributorHttpConfig {
    pub multitenancy_enabled: bool,
    pub tenant_federation_enabled: bool,
    pub tenant_federation_max_tenants: i64,
    pub otlp_translation_headers: bool,
    pub influx_endpoint_enabled: bool,
    pub skip_label_name_validation_header: bool,
    pub skip_label_count_validation_header: bool,
}

/// Effective `distributor.usage_tracker_client` config (`-distributor.usage-tracker-client.*`).
pub(crate) fn usage_tracker_client_config(
    cfg: &MimirConfig,
) -> Result<mimir_usagetracker::usagetrackerclient::Config> {
    let section = cfg
        .effective_section_value_unmasked("distributor")
        .map_err(|e| anyhow!("{e}"))?;
    let client_cfg: mimir_usagetracker::usagetrackerclient::Config = match section
        .get("usage_tracker_client")
    {
        Some(value) => serde_yaml::from_value(value.clone())
            .map_err(|e| anyhow!("can't unmarshal distributor.usage_tracker_client config: {e}"))?,
        None => mimir_usagetracker::usagetrackerclient::Config::default(),
    };
    client_cfg.validate().map_err(|e| anyhow!(e))?;
    Ok(client_cfg)
}

struct DistributorRejectionObserver {
    counter: Option<prometheus::CounterVec>,
}

impl mimir_usagetracker::usagetrackerclient::UsageTrackerRejectionObserver
    for DistributorRejectionObserver
{
    fn observe_async_usage_tracker_rejection(&self, user_id: &str) {
        if let Some(counter) = &self.counter {
            mimir_distributor::distributor_middleware::observe_async_usage_tracker_rejection(
                counter, user_id,
            );
        }
    }
}

/// Bridges the async `UsageTrackerClient` to the sync `distributor_middleware::UsageTracker`.
/// The distributor calls it from `spawn_blocking`, where `Handle::block_on` is safe on both
/// multi-thread and current-thread runtimes.
pub(crate) struct UsageTrackerClientAdapter {
    client: Arc<mimir_usagetracker::usagetrackerclient::UsageTrackerClient>,
    handle: Option<tokio::runtime::Handle>,
    cancel: mimir_distributor::distributor_middleware::PushCancellation,
}

impl UsageTrackerClientAdapter {
    pub(crate) fn new(
        client: Arc<mimir_usagetracker::usagetrackerclient::UsageTrackerClient>,
    ) -> Self {
        Self {
            client,
            handle: tokio::runtime::Handle::try_current().ok(),
            cancel: Default::default(),
        }
    }

    fn block_on<T>(
        &self,
        fut: impl std::future::Future<Output = Result<T, String>>,
    ) -> Result<T, String> {
        let handle = match &self.handle {
            Some(h) => h.clone(),
            None => tokio::runtime::Handle::try_current()
                .map_err(|e| format!("usage-tracker client has no tokio runtime: {e}"))?,
        };
        let cancel = self.cancel.clone();
        handle.block_on(async move {
            tokio::select! {
                result = fut => result,
                _ = cancel.cancelled() => Err("context canceled".to_string()),
            }
        })
    }
}

impl mimir_distributor::distributor_middleware::UsageTracker for UsageTrackerClientAdapter {
    fn can_track_async(&self, user_id: &str) -> bool {
        self.client.can_track_async(user_id)
    }

    fn with_cancellation(
        &self,
        cancel: mimir_distributor::distributor_middleware::PushCancellation,
    ) -> Option<Arc<dyn mimir_distributor::distributor_middleware::UsageTracker>> {
        Some(Arc::new(Self {
            client: Arc::clone(&self.client),
            handle: self.handle.clone(),
            cancel,
        }))
    }

    fn track_series(&self, user_id: &str, series: &[u64]) -> Result<Vec<u64>, String> {
        self.block_on(self.client.track_series(user_id, series))
    }

    fn track_series_multi(
        &self,
        users: &[mimir_distributor::compartments::UserSeries],
    ) -> Result<Vec<Vec<u64>>, String> {
        let converted: Vec<mimir_usagetracker::usagetrackerclient::UserSeries> = users
            .iter()
            .map(|u| mimir_usagetracker::usagetrackerclient::UserSeries {
                user_id: u.user_id.clone(),
                series: u.series.clone(),
            })
            .collect();
        self.block_on(self.client.track_series_multi(&converted))
    }

    fn track_series_async(&self, user_id: &str, series: &[u64]) -> Result<(), String> {
        self.block_on(self.client.track_series_async_batch(user_id, series))
    }
}

pub(crate) struct IngesterRingAccess {
    pub ring: Arc<Ring>,
    pub _partition_ring: Option<Arc<PartitionRingWatcher>>,
    pub _partition_lifecycler: Option<PartitionInstanceLifecycler>,
    pub _partition_ring_watchers: Option<Arc<PartitionRingWatchers>>,
}

/// pkg/mimir/modules.go initDistributorService: the Kafka writer is only needed by the
/// distributor and by rulers writing locally.
fn ingest_storage_writer_enabled(cfg: &MimirConfig) -> bool {
    cfg.is_distributor_enabled() || (cfg.is_ruler_enabled() && ruler_local_writes_enabled(cfg))
}

/// pkg/mimir/mimir.go `rulerLocalWritesEnabled`.
fn ruler_local_writes_enabled(cfg: &MimirConfig) -> bool {
    extra_bool(
        cfg,
        &["ruler", "rule_evaluation_write_enabled"],
        "ruler.rule-evaluation-write-enabled",
        true,
    ) && extra_str(
        cfg,
        &["ruler", "distributor", "address"],
        "ruler.distributor.address",
        "",
    )
    .is_empty()
}

pub(crate) fn build_distributor_config(cfg: &MimirConfig) -> Result<Config> {
    let mut c = Config::default();
    c.max_recv_msg_size = extra_i64(
        cfg,
        &["distributor", "max_recv_msg_size"],
        "distributor.max-recv-msg-size",
        100 << 20,
    )
    .max(0) as usize;
    c.max_otlp_request_size = extra_i64(
        cfg,
        &["distributor", "max_otlp_request_size"],
        "distributor.max-otlp-request-size",
        100 << 20,
    )
    .max(0) as usize;
    c.max_influx_request_size = extra_i64(
        cfg,
        &["distributor", "max_influx_request_size"],
        "distributor.max-influx-request-size",
        100 << 20,
    )
    .max(0) as usize;
    c.max_request_pool_buffer_size = extra_i64(
        cfg,
        &["distributor", "max_request_pool_buffer_size"],
        "distributor.max-request-pool-buffer-size",
        0,
    )
    .max(0) as usize;
    c.remote_timeout = extra_duration(
        cfg,
        &["distributor", "remote_timeout"],
        "distributor.remote-timeout",
        Duration::from_secs(2),
    );
    c.shuffle_sharding_enabled = extra_bool(
        cfg,
        &["querier", "shuffle_sharding_ingesters_enabled"],
        "querier.shuffle-sharding-ingesters-enabled",
        true,
    );
    c.ingesters_lookback_period = cfg
        .blocks_storage
        .tsdb
        .retention_period
        .as_std()
        .unwrap_or(Duration::ZERO);
    c.streaming_chunks_per_ingester_series_buffer_size = extra_i64(
        cfg,
        &[
            "querier",
            "streaming_chunks_per_ingester_series_buffer_size",
        ],
        "querier.streaming-chunks-per-ingester-buffer-size",
        256,
    )
    .max(0) as u64;
    c.minimize_ingester_requests = extra_bool(
        cfg,
        &["querier", "minimize_ingester_requests"],
        "querier.minimize-ingester-requests",
        true,
    );
    c.minimise_ingester_requests_hedging_delay = extra_duration(
        cfg,
        &["querier", "minimize_ingester_requests_hedging_delay"],
        "querier.minimize-ingester-requests-hedging-delay",
        Duration::ZERO,
    );
    c.prefer_availability_zones = extra_str(
        cfg,
        &["querier", "prefer_availability_zones"],
        "querier.prefer-availability-zones",
        "",
    )
    .split(',')
    .filter(|s| !s.is_empty())
    .map(str::to_string)
    .collect();
    c.write_requests_buffer_pooling_enabled = extra_bool(
        cfg,
        &["distributor", "write_requests_buffer_pooling_enabled"],
        "distributor.write-requests-buffer-pooling-enabled",
        true,
    );
    c.reusable_ingester_push_workers = extra_i64(
        cfg,
        &["distributor", "reusable_ingester_push_workers"],
        "distributor.reusable-ingester-push-workers",
        2000,
    )
    .max(0) as usize;
    c.ingest_storage_enabled = cfg.ingest_storage.enabled;
    c.compartments_enabled = cfg.compartments.enabled;
    c.write_compartment_id = extra_i64(
        cfg,
        &["distributor", "write_compartment_id"],
        "distributor.write-compartment-id",
        0,
    )
    .max(0) as usize;
    c.read_compartments = cfg.compartments.read.num_compartments.max(1) as usize;
    c.ingest_storage_send_to_ingesters = cfg
        .ingest_storage
        .migration
        .distributor_send_to_ingesters_enabled;
    c.ingest_storage_ignore_errors = cfg.ingest_storage.migration.ignore_ingest_storage_errors;
    c.ingest_storage_max_wait_time = cfg
        .ingest_storage
        .migration
        .ingest_storage_max_wait_time
        .as_std()
        .unwrap_or(Duration::ZERO);
    c.default_limits = cfg.distributor_instance_limits().unwrap_or_default();
    c.retry = RetryConfig {
        enabled: extra_bool(
            cfg,
            &["distributor", "retry_after_header", "enabled"],
            "distributor.retry-after-header.enabled",
            true,
        ),
        min_backoff: extra_duration(
            cfg,
            &["distributor", "retry_after_header", "min_backoff"],
            "distributor.retry-after-header.min-backoff",
            Duration::from_secs(6),
        ),
        max_backoff: extra_duration(
            cfg,
            &["distributor", "retry_after_header", "max_backoff"],
            "distributor.retry-after-header.max-backoff",
            Duration::from_secs(96),
        ),
    };
    c.reactive_limiter = reactive_limiter_config(cfg);
    c.timeseries_unmarshal_caching_optimization_enabled =
        Some(cfg.timeseries_unmarshal_caching_optimization_enabled);
    c.validate(
        &cfg.limits,
        cfg.compartments.enabled,
        cfg.compartments.write.num_compartments.max(0) as usize,
    )
    .map_err(|e| anyhow!(e))?;
    Ok(c)
}

/// `distributor.reactive-limiter.*` (RegisterFlagsWithPrefixAndRejectionFactors with 1.0 / 2.0).
pub(crate) fn reactive_limiter_config(cfg: &MimirConfig) -> mimir_config::ReactiveLimiterConfig {
    let section = ["distributor", "reactive_limiter"];
    let key = |k: &'static str| [section[0], section[1], k];
    let flag = |f: &str| format!("distributor.reactive-limiter.{f}");
    let uint = |k: &'static str, f: &str, d: u64| {
        extra_i64(cfg, &key(k), &flag(f), d as i64).max(0) as u64
    };
    let float =
        |k: &'static str, f: &str, d: f64| crate::targets::extra_f64(cfg, &key(k), &flag(f), d);
    let dur = |k: &'static str, f: &str, d: Duration| {
        mimir_config::GoDuration::from_nanos(
            extra_duration(cfg, &key(k), &flag(f), d)
                .as_nanos()
                .min(i64::MAX as u128) as i64,
        )
    };
    mimir_config::ReactiveLimiterConfig {
        enabled: extra_bool(cfg, &key("enabled"), &flag("enabled"), false),
        min_limit: uint("min_limit", "min-limit", 2),
        max_limit: uint("max_limit", "max-limit", 200),
        initial_limit: uint("initial_limit", "initial-limit", 20),
        max_limit_factor: float("max_limit_factor", "max-limit-factor", 5.0),
        max_limit_factor_decay: float("max_limit_factor_decay", "max-limit-factor-decay", 1.0),
        min_limit_factor: float("min_limit_factor", "min-limit-factor", 1.2),
        recent_window_min_duration: dur(
            "recent_window_min_duration",
            "recent-window-min-duration",
            Duration::from_secs(1),
        ),
        recent_window_max_duration: dur(
            "recent_window_max_duration",
            "recent-window-max-duration",
            Duration::from_secs(30),
        ),
        recent_window_min_samples: uint(
            "recent_window_min_samples",
            "recent-window-min-samples",
            50,
        ),
        recent_quantile: float("recent_quantile", "recent-quantile", 0.9),
        baseline_window_age: uint("baseline_window_age", "baseline-window-age", 10),
        correlation_window: uint("correlation_window", "correlation-window", 50),
        initial_rejection_factor: float(
            "initial_rejection_factor",
            "initial-rejection-factor",
            1.0,
        ),
        max_rejection_factor: float("max_rejection_factor", "max-rejection-factor", 2.0),
    }
}

/// `distributor.RingConfig` (`util.CommonRingConfig` registered with prefix `distributor.ring.`
/// and key prefix `collectors/`, plus the zone and auto-forget settings).
#[derive(Clone, Debug)]
pub(crate) struct DistributorRingConfig {
    pub kvstore: KVStoreConfig,
    pub heartbeat_period: Duration,
    pub heartbeat_timeout: Duration,
    pub instance_id: String,
    pub instance_interface_names: Vec<String>,
    pub instance_port: i64,
    pub instance_addr: String,
    pub instance_enable_ipv6: bool,
    pub instance_zone: String,
    pub auto_forget_unhealthy_periods: i64,
}

pub(crate) fn distributor_ring_config(cfg: &MimirConfig) -> Result<DistributorRingConfig> {
    let ring = effective_value(cfg, "distributor", &["ring"])?;
    let string = |key: &str| {
        ring.get(key)
            .and_then(serde_yaml::Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let duration = |key: &str, default: Duration| match ring.get(key) {
        Some(serde_yaml::Value::String(s)) => mimir_config::parse_go_duration(s)
            .map(|ns| Duration::from_nanos(ns.max(0) as u64))
            .unwrap_or(default),
        // GoDuration accepts a bare YAML number only as 0.
        Some(serde_yaml::Value::Number(n))
            if n.as_i64() == Some(0) || n.as_u64() == Some(0) || n.as_f64() == Some(0.0) =>
        {
            Duration::ZERO
        }
        _ => default,
    };
    let int = |key: &str, default: i64| {
        ring.get(key)
            .and_then(serde_yaml::Value::as_i64)
            .unwrap_or(default)
    };
    let mut instance_id = string("instance_id");
    if instance_id.is_empty() || instance_id == "<hostname>" {
        instance_id = mimir_config::ingester::default_hostname();
    }
    let mut instance_interface_names: Vec<String> = ring
        .get("instance_interface_names")
        .and_then(serde_yaml::Value::as_sequence)
        .map(|s| {
            s.iter()
                .filter_map(serde_yaml::Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    if instance_interface_names.is_empty() {
        instance_interface_names =
            mimir_common::netutil::private_network_interfaces_with_fallback(&[
                "eth0".to_string(),
                "en0".to_string(),
            ]);
    }
    Ok(DistributorRingConfig {
        kvstore: kv_store_config(cfg, "distributor", &["ring"])?,
        heartbeat_period: duration("heartbeat_period", Duration::from_secs(15)),
        heartbeat_timeout: duration("heartbeat_timeout", Duration::from_secs(60)),
        instance_id,
        instance_interface_names,
        instance_port: int("instance_port", 0),
        instance_addr: string("instance_addr"),
        instance_enable_ipv6: ring
            .get("instance_enable_ipv6")
            .and_then(serde_yaml::Value::as_bool)
            .unwrap_or(false),
        instance_zone: string("instance_availability_zone"),
        auto_forget_unhealthy_periods: int("auto_forget_unhealthy_periods", 10),
    })
}

/// Healthy distributor counts kept by `healthyInstanceDelegate`, read by the global rate
/// strategies (Go passes the `*Distributor` itself as `ReadLifecycler`).
struct DistributorHealthCounts {
    healthy: Arc<AtomicU32>,
    healthy_in_zone: Arc<AtomicU32>,
    zones: Arc<AtomicU32>,
}

impl ReadLifecycler for DistributorHealthCounts {
    fn healthy_instances_count(&self) -> usize {
        self.healthy.load(Ordering::Relaxed) as usize
    }
    fn healthy_instances_in_zone_count(&self) -> usize {
        self.healthy_in_zone.load(Ordering::Relaxed) as usize
    }
    fn zones_count(&self) -> usize {
        self.zones.load(Ordering::Relaxed) as usize
    }
}

/// Go `newRingAndLifecycler`.
fn new_ring_and_lifecycler(
    rc: &DistributorRingConfig,
    counts: &DistributorHealthCounts,
    memberlist: Option<Arc<MemberlistKv>>,
    registry: &Registry,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    grpc_port: u16,
) -> Result<(Arc<Ring>, Arc<BasicLifecycler>)> {
    let reg = Registerer::new(registry).wrap_with_prefix("cortex_");
    let lifecycler_kv = build_kv_client_with_multi_config_provider(
        &rc.kvstore,
        ring_desc_codec(),
        memberlist.clone(),
        registerer_with_kv_name(Some(&reg), "distributor-lifecycler").as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("failed to initialize distributors' KV store")?;

    let host = get_instance_addr(
        &rc.instance_addr,
        &rc.instance_interface_names,
        rc.instance_enable_ipv6,
    )
    .map_err(|e| anyhow!("failed to build distributors' lifecycler config: {e}"))?;
    let port = get_instance_port(rc.instance_port, i64::from(grpc_port));
    let lifecycler_cfg = BasicLifecyclerConfig {
        id: rc.instance_id.clone(),
        addr: join_host_port(&host, &port.to_string()),
        zone: rc.instance_zone.clone(),
        heartbeat_period: rc.heartbeat_period,
        heartbeat_timeout: rc.heartbeat_timeout,
        tokens_observe_period: Duration::ZERO,
        num_tokens: DISTRIBUTOR_RING_NUM_TOKENS,
        keep_instance_in_the_ring_on_shutdown: false,
        token_generator: None,
        versions: HashMap::new(),
    };

    let mut delegate: Arc<dyn BasicLifecyclerDelegate> = Arc::new(InstanceRegisterDelegate::new(
        InstanceState::Active,
        lifecycler_cfg.num_tokens,
    ));
    delegate = Arc::new(HealthyInstanceDelegate::new(
        Arc::clone(&counts.healthy),
        Arc::clone(&counts.healthy_in_zone),
        Arc::clone(&counts.zones),
        rc.heartbeat_timeout,
        delegate,
    ));
    delegate = Arc::new(LeaveOnStoppingDelegate::new(delegate));
    if rc.auto_forget_unhealthy_periods > 0 {
        delegate = Arc::new(AutoForgetDelegate::new(
            rc.heartbeat_timeout * rc.auto_forget_unhealthy_periods as u32,
            delegate,
        ));
    }
    let lifecycler = BasicLifecycler::new(
        lifecycler_cfg,
        "distributor",
        DISTRIBUTOR_RING_KEY,
        lifecycler_kv,
        delegate,
        Some(&reg),
    );

    let ring_kv = build_kv_client_with_multi_config_provider(
        &rc.kvstore,
        ring_desc_codec(),
        memberlist,
        registerer_with_kv_name(Some(&reg), "distributor-ring").as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("failed to initialize distributors' ring client")?;
    let settings = RingSettings {
        heartbeat_timeout: rc.heartbeat_timeout,
        replication_factor: 1,
        zone_awareness_enabled: false,
        excluded_zones: Vec::new(),
        subring_cache_disabled: false,
    };
    let ring = Ring::with_store_and_strategy(
        settings,
        "distributor",
        DISTRIBUTOR_RING_KEY,
        ring_kv,
        Arc::new(DefaultReplicationStrategy),
        Some(&reg),
    )
    .context("failed to initialize distributors' ring client")?;
    Ok((ring, lifecycler))
}

/// `distributor.HATrackerConfig` (`-distributor.ha-tracker.*`; KV prefix `ha-tracker/`, default
/// store `memberlist`).
pub(crate) fn ha_tracker_config(
    cfg: &MimirConfig,
) -> Result<mimir_distributor::ha_tracker::HATrackerConfig> {
    Ok(mimir_distributor::ha_tracker::HATrackerConfig {
        enable_ha_tracker: extra_bool(
            cfg,
            &["distributor", "ha_tracker", "enable_ha_tracker"],
            "distributor.ha-tracker.enable",
            false,
        ),
        enable_elected_replica_metric: extra_bool(
            cfg,
            &["distributor", "ha_tracker", "enable_elected_replica_metric"],
            "distributor.ha-tracker.enable-elected-replica-metric",
            false,
        ),
        kvstore: kv_store_config(cfg, "distributor", &["ha_tracker"])?,
    })
}

fn ha_tracker_service(
    tracker: Arc<DefaultHaTracker>,
    update_timeout: Duration,
) -> Arc<ManagedBasicService> {
    let start_tracker = Arc::clone(&tracker);
    let watcher: Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>> = Arc::default();
    let start_watcher = Arc::clone(&watcher);
    basic_service(
        Some(Box::new(move |ctx: ServiceContext| {
            let tracker = Arc::clone(&start_tracker);
            let watcher = Arc::clone(&start_watcher);
            Box::pin(async move {
                let handle = tracker.start_watching(ctx.clone());
                *watcher.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
                tracker
                    .wait_initial_sync(&ctx)
                    .await
                    .map_err(|e| ServiceError::failure(e.to_string()))
            }) as ServiceBoxFuture<'static, Result<(), ServiceError>>
        })),
        Some(Box::new(move |ctx: ServiceContext| {
            let tracker = Arc::clone(&tracker);
            let watcher = Arc::clone(&watcher);
            Box::pin(async move {
                let mut cleanup = tokio::time::interval(mimir_common::time::duration_with_jitter(
                    HA_TRACKER_CLEANUP_CYCLE_PERIOD,
                    HA_TRACKER_CLEANUP_CYCLE_JITTER_VARIANCE,
                ));
                cleanup.tick().await;
                let mut update =
                    tokio::time::interval(update_timeout.max(Duration::from_millis(1)));
                update.tick().await;
                loop {
                    tokio::select! {
                        _ = ctx.canceled() => break,
                        _ = update.tick() => tokio::select! {
                            _ = ctx.canceled() => break,
                            () = tracker.update_kv_store_all(now_ms()) => {}
                        },
                        _ = cleanup.tick() => {
                            tracker.cleanup_runs.inc();
                            let deadline = SystemTime::now()
                                .checked_sub(HA_TRACKER_DELETION_TIMEOUT)
                                .unwrap_or(UNIX_EPOCH);
                            tokio::select! {
                                _ = ctx.canceled() => break,
                                () = tracker.cleanup_old_replicas(system_time_ms(deadline)) => {}
                            }
                        }
                    }
                }
                let handle = watcher.lock().unwrap_or_else(|e| e.into_inner()).take();
                if let Some(handle) = handle {
                    let _ = handle.await;
                }
                Ok(())
            }) as ServiceBoxFuture<'static, Result<(), ServiceError>>
        })),
        None,
    )
    .with_name("ha-tracker")
}

fn system_time_ms(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn now_ms() -> i64 {
    system_time_ms(SystemTime::now())
}

pub(crate) struct GrpcIngesterPushClient {
    client: IngesterClient<crate::ingester_query_client::InstrumentedIngesterChannel>,
    cluster_label: String,
    addr: String,
    #[cfg(test)]
    tracing_override: Option<Arc<mimir_common::tracing::TracingRuntime>>,
}

struct PushClientSpan {
    service_name: String,
    span_ctx: mimir_common::tracing::TraceContext,
    parent_span_id: Option<[u8; 8]>,
    server_addr: String,
    start_ns: u64,
    #[cfg(test)]
    runtime_override: Option<Arc<mimir_common::tracing::TracingRuntime>>,
}

impl PushClientSpan {
    fn finish(self, code: i32) {
        let mut exported = mimir_common::tracing::ExportedSpan {
            service_name: self.service_name,
            trace_id: self.span_ctx.trace_id,
            span_id: self.span_ctx.span_id,
            parent_span_id: self.parent_span_id,
            name: "cortex.Ingester/Push".to_string(),
            kind: 3, // OTLP SPAN_KIND_CLIENT
            start_time_unix_nano: self.start_ns,
            end_time_unix_nano: mimir_common::tracing::now_unix_nanos(),
            attributes: mimir_common::tracing::grpc_span_attributes(
                "/cortex.Ingester/Push",
                code,
                (!self.server_addr.is_empty()).then_some(self.server_addr.as_str()),
            ),
            status_error: code != 0,
        };
        if let Some(ref ts) = self.span_ctx.tracestate {
            exported.set_trace_state(ts.clone());
        }
        #[cfg(test)]
        if let Some(rt) = self.runtime_override {
            mimir_common::tracing::export_span_with_runtime(&rt, exported);
            return;
        }
        if let Some(rt) = mimir_common::tracing::global_tracing() {
            mimir_common::tracing::export_span_with_runtime(rt, exported);
        }
    }
}

fn build_ingester_push_request_with_tracing<T>(
    user_id: &str,
    payload: T,
    metadata: &tonic::metadata::MetadataMap,
    cluster_label: &str,
    server_addr: &str,
    runtime: Option<&mimir_common::tracing::TracingRuntime>,
    #[cfg(test)] runtime_override: Option<Arc<mimir_common::tracing::TracingRuntime>>,
) -> Result<(tonic::Request<T>, Option<PushClientSpan>), BoxDynError> {
    let mut req = tonic::Request::new(payload);
    if !user_id.is_empty() {
        req.metadata_mut().insert(
            mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME,
            user_id
                .parse()
                .map_err(|e| Arc::new(std::io::Error::other(e)) as BoxDynError)?,
        );
    }
    if !cluster_label.is_empty() {
        req.metadata_mut().insert(
            crate::ingester_query_client::CLUSTER_VALIDATION_LABEL_MD_KEY,
            cluster_label
                .parse()
                .map_err(|e| Arc::new(std::io::Error::other(e)) as BoxDynError)?,
        );
    }
    for key in [
        "content-type",
        "content-encoding",
        mimir_proto::grpcutil::METADATA_MESSAGE_SIZE,
    ] {
        if let Some(v) = metadata.get(key) {
            if let Ok(v) = v.to_str() {
                req.metadata_mut().insert(
                    key,
                    v.parse().map_err(|e| {
                        Arc::new(std::io::Error::other(format!("metadata: {e}"))) as BoxDynError
                    })?,
                );
            }
        }
    }
    let span = if let Some(rt) = runtime.filter(|t| t.enabled) {
        let parent = mimir_common::tracing::current_propagation_context().unwrap_or_default();
        let (span_ctx, parent_span_id) =
            mimir_common::tracing::start_client_span_context_with_runtime(rt, &parent);
        for (key, value) in span_ctx.inject_headers(&rt.propagators) {
            if let Ok(val) = tonic::metadata::MetadataValue::try_from(value.as_str()) {
                req.metadata_mut().insert(key, val);
            }
        }
        (span_ctx.is_sampled() && rt.exporter.is_some()).then(|| PushClientSpan {
            service_name: rt.service_name.clone(),
            span_ctx,
            parent_span_id,
            server_addr: server_addr.to_string(),
            start_ns: mimir_common::tracing::now_unix_nanos(),
            #[cfg(test)]
            runtime_override,
        })
    } else {
        None
    };
    Ok((req, span))
}

#[cfg(test)]
fn build_ingester_push_request(
    user_id: &str,
    req: &WriteRequest,
    metadata: &tonic::metadata::MetadataMap,
    cluster_label: &str,
) -> Result<tonic::Request<WriteRequest>, BoxDynError> {
    build_ingester_push_request_with_tracing(
        user_id,
        req.clone(),
        metadata,
        cluster_label,
        "",
        mimir_common::tracing::global_tracing(),
        None,
    )
    .map(|(req, _)| req)
}

fn map_ring_ctx_err(err: mimir_ring::ring::replication_set_tracker::ContextError) -> BoxDynError {
    match err {
        mimir_ring::ring::replication_set_tracker::ContextError::DeadlineExceeded => {
            Arc::new(mimir_common::errors::ContextError::DeadlineExceeded) as BoxDynError
        }
        mimir_ring::ring::replication_set_tracker::ContextError::Canceled => {
            Arc::new(mimir_common::errors::ContextError::Canceled) as BoxDynError
        }
    }
}

impl GrpcIngesterPushClient {
    async fn execute_push<T, F, Fut>(
        &self,
        ctx: &mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &str,
        payload: T,
        metadata: &tonic::metadata::MetadataMap,
        send: F,
    ) -> Result<WriteResponse, BoxDynError>
    where
        F: FnOnce(
            IngesterClient<crate::ingester_query_client::InstrumentedIngesterChannel>,
            tonic::Request<T>,
        ) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<WriteResponse>, tonic::Status>>,
    {
        if let Some(err) = ctx.err() {
            return Err(map_ring_ctx_err(err));
        }
        #[cfg(test)]
        let rt_ref = self
            .tracing_override
            .as_deref()
            .or_else(|| mimir_common::tracing::global_tracing());
        #[cfg(not(test))]
        let rt_ref = mimir_common::tracing::global_tracing();
        let (mut req, span) = build_ingester_push_request_with_tracing(
            user_id,
            payload,
            metadata,
            &self.cluster_label,
            &self.addr,
            rt_ref,
            #[cfg(test)]
            self.tracing_override.clone(),
        )?;
        if let Some(deadline) = ctx.value::<
            mimir_distributor::distributor::PushDeadline,
            mimir_distributor::distributor::PushDeadline,
        >() {
            let now = tokio::time::Instant::now();
            if deadline.0 <= now {
                return Err(Arc::new(
                    mimir_common::errors::ContextError::DeadlineExceeded,
                ) as BoxDynError);
            }
            req.set_timeout(deadline.0.saturating_duration_since(now));
        }
        let client = self.client.clone();
        let outcome = tokio::select! {
            _ = ctx.done() => {
                let err = ctx.err().unwrap_or(
                    mimir_ring::ring::replication_set_tracker::ContextError::DeadlineExceeded,
                );
                let code = match err {
                    mimir_ring::ring::replication_set_tracker::ContextError::DeadlineExceeded => 4,
                    mimir_ring::ring::replication_set_tracker::ContextError::Canceled => 1,
                };
                (Err(map_ring_ctx_err(err)), code)
            }
            res = send(client, req) => match res {
                Ok(r) => (Ok(r.into_inner()), 0),
                Err(status)
                    if status.code() == tonic::Code::DeadlineExceeded
                        || (status.code() == tonic::Code::Cancelled
                            && status.message().contains("Timeout expired")) =>
                {
                    (Err(Arc::new(mimir_common::errors::ContextError::DeadlineExceeded) as BoxDynError), 4)
                }
                Err(status) => {
                    let code = status.code() as i32;
                    if let Some(ctx_err) = ctx.err() {
                        (Err(map_ring_ctx_err(ctx_err)), code)
                    } else {
                        (Err(Arc::new(status) as BoxDynError), code)
                    }
                }
            },
        };
        if let Some(span) = span {
            span.finish(outcome.1);
        }
        outcome.0
    }
}

impl IngesterPushClient for GrpcIngesterPushClient {
    fn push<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a WriteRequest,
        metadata: &'a tonic::metadata::MetadataMap,
    ) -> BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
        Box::pin(async move {
            self.execute_push(
                ctx,
                user_id,
                req.clone(),
                metadata,
                |mut client, req| async move { client.push(req).await },
            )
            .await
        })
    }

    fn push_shared<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: mimir_distributor::distributor::SharedPushRequest,
        metadata: &'a tonic::metadata::MetadataMap,
    ) -> BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
        Box::pin(async move {
            // Encode this replica's series straight out of the shared request: same wire bytes as
            // `materialize_prealloc`/`materialize`, but no per-series clone (whose atomic `Bytes`
            // refcount traffic, contended across the replicas' concurrent tasks, dominated CPU).
            let slice = req.wire_slice();
            self.execute_push(
                ctx,
                user_id,
                slice,
                metadata,
                |mut client, req| async move { client.push_shared_slice(req).await },
            )
            .await
        })
    }

    fn push_encoded<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        body: bytes::Bytes,
        metadata: &'a tonic::metadata::MetadataMap,
    ) -> BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
        Box::pin(async move {
            self.execute_push(
                ctx,
                user_id,
                mimir_proto::cortexpb::PreEncodedWriteRequest(body),
                metadata,
                |mut client, req| async move { client.push_pre_encoded(req).await },
            )
            .await
        })
    }
}

struct PooledPushClient {
    generation: u64,
    client: Arc<dyn IngesterPushClient>,
    channel: crate::ingester_query_client::InstrumentedIngesterChannel,
    first_failed_health_check: Option<std::time::Instant>,
}

pub struct GrpcIngesterPushPool {
    pub user_id: String,
    client_config: mimir_common::grpc::GrpcClientSettings,
    cluster_label: String,
    next_generation: std::sync::atomic::AtomicU64,
    metrics: parking_lot::Mutex<Option<mimir_distributor::distributor::IngesterClientMetrics>>,
    clients: Arc<parking_lot::Mutex<HashMap<String, PooledPushClient>>>,
}

impl GrpcIngesterPushPool {
    pub fn new(ingester_client_cfg: mimir_config::IngesterClientConfig, user_id: String) -> Self {
        let cluster_label = ingester_client_cfg
            .grpc_client_config
            .cluster_validation
            .label
            .clone();
        Self {
            user_id,
            client_config: grpc_client_settings(&ingester_client_cfg),
            cluster_label,
            next_generation: std::sync::atomic::AtomicU64::new(1),
            metrics: parking_lot::Mutex::new(None),
            clients: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.clients.lock().len()
    }

    pub async fn run_cleanup_iteration(
        &self,
        discovery: &(dyn Fn() -> Result<Vec<String>, String> + Send + Sync),
        cfg: &crate::ingester_query_client::IngesterPoolHealthConfig,
        logger: &dyn Logger,
    ) {
        if let Ok(active_addrs) = discovery() {
            let mut removed_stale = Vec::new();
            {
                let mut guard = self.clients.lock();
                guard.retain(|addr, _| {
                    if active_addrs.iter().any(|a| a == addr) {
                        true
                    } else {
                        removed_stale.push(addr.clone());
                        false
                    }
                });
            }
            for addr in &removed_stale {
                if let Some(metrics) = self.metrics.lock().as_ref() {
                    metrics.tracker().unregister(addr);
                }
                logger.log(
                    mimir_common::logging::LogLevel::Info,
                    &[("msg", "removing stale client"), ("addr", addr.as_str())],
                );
            }
        }
        if !cfg.health_check_enabled {
            return;
        }
        let snapshot: Vec<(
            String,
            u64,
            crate::ingester_query_client::InstrumentedIngesterChannel,
        )> = self
            .clients
            .lock()
            .iter()
            .map(|(addr, entry)| (addr.clone(), entry.generation, entry.channel.clone()))
            .collect();
        if snapshot.is_empty() {
            return;
        }
        let sem = Arc::new(tokio::sync::Semaphore::new(16));
        let mut futs = futures::stream::FuturesUnordered::new();
        for (addr, generation, channel) in snapshot {
            let sem = Arc::clone(&sem);
            let timeout = cfg.health_check_timeout;
            let label = self.cluster_label.clone();
            futs.push(async move {
                let _permit = sem.acquire_owned().await.ok();
                let res = crate::ingester_query_client::grpc_health_check(
                    channel, timeout, &label, &addr,
                )
                .await;
                (addr, generation, res)
            });
        }
        while let Some((addr, generation, res)) = futs.next().await {
            let evicted_reason = {
                let mut guard = self.clients.lock();
                let Some(entry) = guard.get_mut(&addr) else {
                    continue;
                };
                if entry.generation != generation {
                    continue;
                }
                match res {
                    Ok(()) => {
                        entry.first_failed_health_check = None;
                        None
                    }
                    Err(err) => {
                        let first_failed = *entry
                            .first_failed_health_check
                            .get_or_insert_with(std::time::Instant::now);
                        if first_failed.elapsed() >= cfg.health_check_grace_period {
                            guard.remove(&addr);
                            if let Some(metrics) = self.metrics.lock().as_ref() {
                                metrics.tracker().unregister(&addr);
                            }
                            Some(err)
                        } else {
                            None
                        }
                    }
                }
            };
            if let Some(reason) = evicted_reason {
                logger.log(
                    mimir_common::logging::LogLevel::Warn,
                    &[
                        ("msg", "removing ingester failing healthcheck"),
                        ("addr", addr.as_str()),
                        ("reason", reason.as_str()),
                    ],
                );
            }
        }
    }
}

fn grpc_client_settings(
    cfg: &mimir_config::IngesterClientConfig,
) -> mimir_common::grpc::GrpcClientSettings {
    let g = &cfg.grpc_client_config;
    mimir_common::grpc::GrpcClientSettings {
        max_recv_msg_size: g.max_recv_msg_size.max(0) as usize,
        max_send_msg_size: g.max_send_msg_size.max(0) as usize,
        grpc_compression: g.grpc_compression.clone(),
        initial_stream_window_size: g.initial_stream_window_size.0 as u32,
        initial_connection_window_size: g.initial_connection_window_size.0 as u32,
        tls_enabled: g.tls_enabled,
        tls_cert_path: g.tls_cert_path.clone(),
        tls_key_path: g.tls_key_path.clone(),
        tls_ca_path: g.tls_ca_path.clone(),
        tls_server_name: g.tls_server_name.clone(),
        tls_insecure_skip_verify: g.tls_insecure_skip_verify,
        tls_cipher_suites: g.tls_cipher_suites.clone(),
        tls_min_version: g.tls_min_version.clone(),
        connect_timeout: g.connect_timeout.as_std().unwrap_or(Duration::from_secs(5)),
        keepalive_time: g.keepalive_time.as_std().unwrap_or(Duration::from_secs(20)),
        keepalive_timeout: g
            .keepalive_timeout
            .as_std()
            .unwrap_or(Duration::from_secs(10)),
    }
}

impl IngesterPushPool for GrpcIngesterPushPool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a mimir_proto::ringpb::InstanceDesc,
    ) -> BoxFuture<'a, Result<Arc<dyn IngesterPushClient>, BoxDynError>> {
        let addr = instance.addr.clone();
        let zone = instance.zone.clone();
        let instance_id = instance.id.clone();
        let user_id = self.user_id.clone();
        let client_config = self.client_config.clone();
        let cluster_label = self.cluster_label.clone();
        let existing = self
            .clients
            .lock()
            .get(&addr)
            .map(|e| Arc::clone(&e.client));
        Box::pin(async move {
            if let Some(c) = existing {
                return Ok(c);
            }
            let metrics = self.metrics.lock().clone();
            let channel = crate::ingester_query_client::connect_instrumented_ingester_channel(
                &client_config,
                &addr,
                &zone,
                metrics.as_ref(),
            )
            .await
            .map_err(|e| {
                Arc::new(std::io::Error::other(format!(
                    "failed pushing to ingester {instance_id}: {e}"
                ))) as BoxDynError
            })?;
            let client = IngesterClient::new(channel.clone())
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX);
            let client: Arc<dyn IngesterPushClient> = Arc::new(GrpcIngesterPushClient {
                client,
                cluster_label,
                addr: addr.clone(),
                #[cfg(test)]
                tracing_override: None,
            });
            let mut guard = self.clients.lock();
            if let Some(existing) = guard.get(&addr) {
                return Ok(Arc::clone(&existing.client));
            }
            let generation = self
                .next_generation
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            guard.insert(
                addr.clone(),
                PooledPushClient {
                    generation,
                    client: Arc::clone(&client),
                    channel,
                    first_failed_health_check: None,
                },
            );
            drop(guard);
            if let Some(metrics) = self.metrics.lock().as_ref() {
                metrics.tracker().register(&addr);
            }
            let _ = user_id;
            Ok(client)
        })
    }

    fn attach_client_metrics(
        &self,
        metrics: mimir_distributor::distributor::IngesterClientMetrics,
    ) -> bool {
        let previous = self.metrics.lock().replace(metrics);
        if let Some(previous) = previous {
            for addr in self.clients.lock().keys() {
                previous.tracker().unregister(addr);
            }
        }
        self.clients.lock().clear();
        true
    }
}

pub(crate) fn build_cost_attribution(
    cfg: &MimirConfig,
    overrides: Overrides,
    registry: Option<&Registry>,
) -> Result<
    Option<(
        Arc<CostAttributionManager>,
        Registry,
        Arc<ManagedBasicService>,
    )>,
> {
    if cfg.cost_attribution_registry_path.is_empty() {
        return Ok(None);
    }
    let ca_reg = Registry::new();
    let mgr = CostAttributionManager::new(
        cfg.cost_attribution_eviction_interval
            .as_std()
            .unwrap_or(Duration::ZERO),
        overrides,
        registry,
        &ca_reg,
    )
    .map_err(|e| anyhow!("creating cost attribution manager: {e}"))?;
    let cleanup = timer_service(
        "cost-attribution-service",
        cfg.cost_attribution_cleanup_interval
            .as_std()
            .unwrap_or(Duration::from_secs(180)),
        {
            let mgr = Arc::clone(&mgr);
            move || mgr.purge_inactive_attributions_until(SystemTime::now())
        },
    );
    Ok(Some((mgr, ca_reg, cleanup)))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn init(
    cfg: &MimirConfig,
    overrides: Overrides,
    ring_access: IngesterRingAccess,
    usage_tracker: Option<&UsageTrackerModule>,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    cost_attribution_metrics_registered_elsewhere: bool,
    logger: Arc<dyn Logger>,
    registry: &Registry,
    grpc_port: u16,
) -> Result<DistributorModule> {
    let _ = &logger;
    let can_join_ring = cfg.is_distributor_enabled();
    let mut dcfg = build_distributor_config(cfg)?;
    let default_limits = dcfg.default_limits.clone();
    let instance_limits_fn = {
        let rt = runtime_config.clone();
        Arc::new(move || {
            rt.as_ref()
                .and_then(|m| m.get_config().distributor_limits.clone())
                .unwrap_or_else(|| default_limits.clone())
        }) as Arc<dyn Fn() -> DistributorInstanceLimits + Send + Sync>
    };
    dcfg.instance_limits_fn = Some(instance_limits_fn);

    let ha_cfg = ha_tracker_config(cfg)?;
    let ha_tracker = if can_join_ring && ha_cfg.enable_ha_tracker {
        let kv = build_kv_client_with_multi_config_provider(
            &ha_cfg.kvstore,
            mimir_distributor::ha_tracker::replica_codec(),
            memberlist.clone(),
            registerer_with_kv_name(
                Some(&Registerer::new(registry).wrap_with_prefix("cortex_")),
                "distributor-hatracker",
            )
            .as_ref(),
            runtime_config.as_ref().map(runtime_config_provider),
        )
        .context("creating HA tracker")?;
        let limits: Arc<dyn mimir_distributor::ha_tracker::HaTrackerLimits> =
            Arc::new(overrides.clone());
        Some(Arc::new(DefaultHaTracker::new(
            ha_cfg,
            limits,
            kv,
            Some(registry),
        )))
    } else {
        None
    };

    let push_pool = Arc::new(GrpcIngesterPushPool::new(
        cfg.ingester_client.clone(),
        String::new(),
    ));
    let ingester_pool: Arc<dyn IngesterPushPool> =
        Arc::clone(&push_pool) as Arc<dyn IngesterPushPool>;

    let (cost_attribution, cost_attribution_registry, cost_attribution_service) =
        match build_cost_attribution(
            cfg,
            overrides.clone(),
            (!cost_attribution_metrics_registered_elsewhere).then_some(registry),
        )? {
            Some((m, r, s)) => (Some(m), Some(r), Some(s)),
            None => (None, None, None),
        };

    let ingest_storage_writer = build_ingest_storage_writer(cfg, &dcfg, registry)?;
    let partition_rings = build_ingest_partition_rings(cfg, &ring_access)?;
    let compartment_router = cfg.compartments.enabled.then(|| {
        mimir_common::compartments::TopicRouter::new(
            cfg.compartments.read.num_compartments.max(1) as usize,
            &cfg.ingest_storage.kafka.topic,
        )
    });
    let limits = Arc::new(overrides.clone());
    let mut builder = Distributor::builder(
        dcfg,
        Arc::clone(&limits),
        ring_access.ring.clone(),
        ingester_pool,
    );
    builder.reg = Some(registry.clone());
    builder.ingester_clients = crate::metrics::ingester_clients_gauge();
    builder.partition_writer = ingest_storage_writer.writer.clone();
    builder.ingest_partition_rings = Some(partition_rings);
    builder.query_partition_rings = build_query_partition_rings(cfg, &ring_access)?;
    builder.compartment_router = compartment_router;
    builder.query_ring = Some(Arc::new(MimirQueryRing::new(Arc::clone(&ring_access.ring))));
    let query_pool = Arc::new(
        crate::ingester_query_client::GrpcIngesterQueryPool::new(&cfg.ingester_client)
            .map_err(|e| anyhow!("invalid ingester client config: {e}"))?,
    );
    builder.query_client_pool =
        Some(Arc::clone(&query_pool) as Arc<dyn mimir_distributor::query::IngesterClientPool>);
    if let Some(ha) = &ha_tracker {
        builder.ha_tracker = Some(Arc::clone(ha) as Arc<dyn HaTracker>);
    }
    if let Some(ca) = &cost_attribution {
        builder.cost_attribution = Some(Arc::clone(ca));
    }
    let mut distributor = builder.try_build().map_err(|e| anyhow!(e))?;

    let usage_tracker_client = if extra_bool(
        cfg,
        &["usage_tracker", "enabled"],
        "usage-tracker.enabled",
        false,
    ) {
        let ut =
            usage_tracker.ok_or_else(|| anyhow!("usage-tracker partition ring is required"))?;
        let client = mimir_usagetracker::usagetrackerclient::UsageTrackerClient::new(
            "distributor",
            usage_tracker_client_config(cfg)?,
            Arc::clone(&ut.partition_ring),
            Arc::clone(&ut.instance_ring)
                as Arc<dyn mimir_ring::partition_ring::InstanceRingReader>,
            Arc::clone(&limits)
                as Arc<dyn mimir_usagetracker::usagetrackerclient::client::LimitsProvider>,
            Some(registry),
            Arc::new(DistributorRejectionObserver {
                counter: distributor
                    .metrics
                    .async_usage_tracker_calls_with_rejected_series
                    .clone(),
            }),
        );
        distributor.usage_tracker = Some(Arc::new(UsageTrackerClientAdapter::new(Arc::clone(
            &client,
        ))));
        Some(Arc::clone(client.service()))
    } else {
        None
    };

    let ring_cfg = distributor_ring_config(cfg)?;
    let (distributor_ring, distributor_lifecycler) = if can_join_ring {
        let counts = DistributorHealthCounts {
            healthy: Arc::clone(&distributor.healthy_instances_count),
            healthy_in_zone: Arc::clone(&distributor.healthy_instances_in_zone_count),
            zones: Arc::clone(&distributor.ring_zones_count),
        };
        let (ring, lifecycler) = new_ring_and_lifecycler(
            &ring_cfg,
            &counts,
            memberlist,
            registry,
            runtime_config.clone(),
            grpc_port,
        )?;
        let read: Arc<dyn ReadLifecycler> = Arc::new(counts);
        distributor.request_rate_limiter = Arc::new(RateLimiter::new(
            new_global_rate_strategy(
                new_request_rate_strategy(Arc::clone(&limits)),
                Arc::clone(&read),
            ),
            Duration::from_secs(10),
        ));
        distributor.ingestion_rate_limiter = Arc::new(RateLimiter::new(
            new_global_rate_strategy_with_burst_factor(
                Arc::clone(&limits),
                Arc::clone(&read),
                !ring_cfg.instance_zone.is_empty(),
            ),
            Duration::from_secs(10),
        ));
        distributor.distributors_ring = Some(read);
        (Some(ring), Some(lifecycler))
    } else {
        distributor.request_rate_limiter = Arc::new(RateLimiter::new(
            new_infinite_rate_strategy(),
            Duration::from_secs(10),
        ));
        distributor.ingestion_rate_limiter = Arc::new(RateLimiter::new(
            new_infinite_rate_strategy(),
            Duration::from_secs(10),
        ));
        (None, None)
    };
    let distributor = Arc::new(distributor);
    distributor.set_state(DistributorServiceState::New);
    init_instance_limit_metrics(&distributor);

    let ring_wait = distributor_ring.clone().zip(
        distributor_lifecycler
            .as_ref()
            .map(|l| l.instance_id().to_string()),
    );
    let service = basic_service(
        {
            let d = Arc::clone(&distributor);
            Some(Box::new(move |ctx: ServiceContext| {
                let d = Arc::clone(&d);
                let ring_wait = ring_wait.clone();
                Box::pin(async move {
                    d.set_state(DistributorServiceState::Starting);
                    if let Some((ring, instance_id)) = ring_wait {
                        let (ring_ctx, cancel) = RingContext::background().with_cancel();
                        let wait = wait_instance_state(
                            &ring_ctx,
                            ring.as_ref(),
                            &instance_id,
                            InstanceState::Active,
                        );
                        tokio::select! {
                            res = wait => res.map_err(|e| ServiceError::failure(e.to_string()))?,
                            _ = ctx.canceled() => {
                                cancel.cancel(None);
                                return Err(ServiceError::Canceled);
                            }
                        }
                    }
                    d.set_state(DistributorServiceState::Running);
                    Ok(())
                }) as ServiceBoxFuture<'static, Result<(), ServiceError>>
            }))
        },
        {
            let d = Arc::clone(&distributor);
            let pool_cfg = crate::ingester_query_client::IngesterPoolHealthConfig {
                check_interval: extra_duration(
                    cfg,
                    &["distributor", "pool", "client_cleanup_period"],
                    "distributor.client-cleanup-period",
                    Duration::from_secs(15),
                ),
                health_check_enabled: extra_bool(
                    cfg,
                    &["distributor", "pool", "health_check_ingesters"],
                    "distributor.health-check-ingesters",
                    true,
                ),
                health_check_timeout: d.cfg.remote_timeout,
                health_check_grace_period: extra_duration(
                    cfg,
                    &["distributor", "pool", "ingester_health_check_grace_period"],
                    "distributor.ingester-health-check-grace-period",
                    Duration::ZERO,
                ),
            };
            let push_pool = Arc::clone(&push_pool);
            let query_pool = Arc::clone(&query_pool);
            let ingester_ring = Arc::clone(&ring_access.ring);
            let pool_logger = Arc::clone(&logger);
            Some(Box::new(move |ctx: ServiceContext| {
                let d = Arc::clone(&d);
                let pool_cfg = pool_cfg.clone();
                let push_pool = Arc::clone(&push_pool);
                let query_pool = Arc::clone(&query_pool);
                let discovery_ring = Arc::clone(&ingester_ring);
                let pool_logger = Arc::clone(&pool_logger);
                Box::pin(async move {
                    // Give push_pool and query_pool independent cancellable timer tasks
                    // (matching Go dskit/ring/client/pool.go) so a stalled push sweep never
                    // delays query probes/eviction or vice versa, and neither blocks shutdown.
                    let cleanup_period = pool_cfg.check_interval.max(Duration::from_millis(50));
                    let make_disc = |ring_ref: Arc<mimir_ring::ring::Ring>| {
                        move || -> Result<Vec<String>, String> {
                            match ring_ref
                                .get_all_healthy(mimir_ring::ring::replication_strategy::REPORTING)
                            {
                                Ok(set) => Ok(set.instances.into_iter().map(|i| i.addr).collect()),
                                Err(mimir_ring::ring::RingError::EmptyRing) => Ok(Vec::new()),
                                Err(err) => Err(err.to_string()),
                            }
                        }
                    };
                    let push_ctx = ctx.clone();
                    let push_cfg = pool_cfg.clone();
                    let push_disc = make_disc(Arc::clone(&discovery_ring));
                    let push_logger = Arc::clone(&pool_logger);
                    let push_cleanup_task = tokio::spawn(async move {
                        let mut pool_ticker = tokio::time::interval(cleanup_period);
                        pool_ticker.tick().await;
                        loop {
                            tokio::select! {
                                biased;
                                _ = push_ctx.canceled() => break,
                                _ = pool_ticker.tick() => {
                                    let sweep = push_pool.run_cleanup_iteration(
                                        &push_disc,
                                        &push_cfg,
                                        push_logger.as_ref(),
                                    );
                                    tokio::select! {
                                        biased;
                                        _ = push_ctx.canceled() => break,
                                        _ = sweep => {}
                                    }
                                }
                            }
                        }
                    });
                    let query_ctx = ctx.clone();
                    let query_cfg = pool_cfg.clone();
                    let query_disc = make_disc(Arc::clone(&discovery_ring));
                    let query_logger = Arc::clone(&pool_logger);
                    let query_cleanup_task = tokio::spawn(async move {
                        let mut pool_ticker = tokio::time::interval(cleanup_period);
                        pool_ticker.tick().await;
                        loop {
                            tokio::select! {
                                biased;
                                _ = query_ctx.canceled() => break,
                                _ = pool_ticker.tick() => {
                                    let sweep = query_pool.run_cleanup_once(
                                        &query_disc,
                                        &query_cfg,
                                        query_logger.as_ref(),
                                    );
                                    tokio::select! {
                                        biased;
                                        _ = query_ctx.canceled() => break,
                                        _ = sweep => {}
                                    }
                                }
                            }
                        }
                    });
                    struct AbortCleanups(Vec<tokio::task::JoinHandle<()>>);
                    impl Drop for AbortCleanups {
                        fn drop(&mut self) {
                            for h in self.0.drain(..) {
                                h.abort();
                            }
                        }
                    }
                    let mut cleanup_guard =
                        AbortCleanups(vec![push_cleanup_task, query_cleanup_task]);
                    let mut ticker = tokio::time::interval(INSTANCE_INGESTION_RATE_TICK_INTERVAL);
                    ticker.tick().await;
                    loop {
                        tokio::select! {
                            biased;
                            _ = ctx.canceled() => {
                                for h in cleanup_guard.0.drain(..) {
                                    h.abort();
                                    let _ = h.await;
                                }
                                return Ok(());
                            }
                            _ = ticker.tick() => {
                                d.ingestion_rate.tick();
                                set_instance_limit_gauges(&d);
                            }
                        }
                    }
                }) as ServiceBoxFuture<'static, Result<(), ServiceError>>
            }))
        },
        {
            let d = Arc::clone(&distributor);
            Some(Box::new(move |_err| {
                let d = Arc::clone(&d);
                Box::pin(async move {
                    d.set_state(DistributorServiceState::Stopping);
                    d.set_state(DistributorServiceState::Terminated);
                    Ok(())
                }) as ServiceBoxFuture<'static, Result<(), ServiceError>>
            }))
        },
    )
    .with_name("distributor-service");

    let ha_tracker_service = ha_tracker.as_ref().map(|t| {
        ha_tracker_service(
            Arc::clone(t),
            overrides
                .defaults()
                .ha_tracker_update_timeout
                .as_std()
                .unwrap_or(Duration::from_secs(15)),
        )
    });
    let (tenant_federation_enabled, tenant_federation_max_tenants) = cfg.tenant_federation_config();
    Ok(DistributorModule {
        distributor,
        service,
        cost_attribution_registry,
        cost_attribution_service,
        register_cost_attribution_module: !cost_attribution_metrics_registered_elsewhere,
        can_join_ring,
        distributor_ring_service: distributor_ring
            .as_ref()
            .map(|r| Arc::clone(r).into_service()),
        distributor_ring,
        distributor_lifecycler_service: distributor_lifecycler.map(BasicLifecycler::into_service),
        ring_heartbeat_timeout: ring_cfg.heartbeat_timeout,
        ha_tracker,
        ha_tracker_service,
        ingest_storage_writer: ingest_storage_writer.service,
        usage_tracker_client,
        http: DistributorHttpConfig {
            multitenancy_enabled: cfg.multitenancy_enabled,
            tenant_federation_enabled,
            tenant_federation_max_tenants,
            otlp_translation_headers: extra_bool(
                cfg,
                &["api", "otlp_translation_headers_enabled"],
                "api.otlp-translation-headers-enabled",
                false,
            ),
            influx_endpoint_enabled: extra_bool(
                cfg,
                &["distributor", "influx_endpoint_enabled"],
                "distributor.influx-endpoint-enabled",
                false,
            ),
            skip_label_name_validation_header: extra_bool(
                cfg,
                &["api", "skip_label_name_validation_header_enabled"],
                "api.skip-label-name-validation-header-enabled",
                false,
            ),
            skip_label_count_validation_header: extra_bool(
                cfg,
                &["api", "skip_label_count_validation_header_enabled"],
                "api.skip-label-count-validation-header-enabled",
                false,
            ),
        },
    })
}

const REJECTED_REQUEST_REASONS: [&str; 3] = [
    "distributor_max_ingestion_rate",
    "distributor_max_inflight_push_requests",
    "distributor_max_inflight_push_requests_bytes",
];

/// Go `distributor.New`: the expected `cortex_distributor_instance_rejected_requests_total`
/// reasons are initialised at zero and `cortex_distributor_instance_limits` reports the
/// effective limits.
fn init_instance_limit_metrics(d: &Distributor) {
    if let Some(rejected) = &d.metrics.rejected_requests {
        for reason in REJECTED_REQUEST_REASONS {
            rejected.with_label_values(&[reason]);
        }
    }
    set_instance_limit_gauges(d);
}

fn set_instance_limit_gauges(d: &Distributor) {
    let Some(gauge) = &d.metrics.instance_limits else {
        return;
    };
    let il = d.get_instance_limits();
    gauge
        .with_label_values(&["max_inflight_push_requests"])
        .set(il.max_inflight_push_requests as f64);
    gauge
        .with_label_values(&["max_inflight_push_requests_bytes"])
        .set(il.max_inflight_push_requests_bytes as f64);
    gauge
        .with_label_values(&["max_ingestion_rate"])
        .set(il.max_ingestion_rate);
}

struct IngestStorageWriterHandle {
    writer: Option<Arc<dyn PartitionWriter>>,
    service: Option<Arc<dyn Service>>,
}

/// Builds the ingest-storage Kafka writer (Go: distributor.New with writerEnabled) and
/// wraps it in a BasicService that starts/stops it as a distributor subservice.
fn build_ingest_storage_writer(
    cfg: &MimirConfig,
    dcfg: &Config,
    registry: &Registry,
) -> Result<IngestStorageWriterHandle> {
    if !dcfg.ingest_storage_enabled || !ingest_storage_writer_enabled(cfg) {
        return Ok(IngestStorageWriterHandle {
            writer: None,
            service: None,
        });
    }
    let writer_kafka_cfg = if cfg.compartments.enabled {
        cfg.ingest_storage
            .kafka
            .write_compartment_config(cfg_write_compartment_id(dcfg))
    } else {
        cfg.ingest_storage.kafka.clone()
    };
    let auto_create_topics = cfg.compartments.enabled.then(|| {
        mimir_common::compartments::TopicRouter::new(
            cfg.compartments.read.num_compartments.max(1) as usize,
            &cfg.ingest_storage.kafka.topic,
        )
        .topics()
    });
    let writer = Arc::new(
        mimir_storage::ingest::Writer::new(
            writer_kafka_cfg,
            Some(registry),
            mimir_storage::ingest::WriterOptions {
                auto_create_topics,
                ..Default::default()
            },
        )
        .map_err(|e| anyhow!("creating ingest storage Kafka writer: {e}"))?,
    );
    let writer_for_service = Arc::clone(&writer);
    let writer_for_stop = Arc::clone(&writer);
    let service = basic_service(
        Some(Box::new(move |_ctx: ServiceContext| {
            let writer = Arc::clone(&writer_for_service);
            Box::pin(async move {
                writer
                    .start()
                    .await
                    .map_err(|e| ServiceError::failure(e.to_string()))?;
                Ok(())
            }) as ServiceBoxFuture<'static, Result<(), ServiceError>>
        })),
        Some(Box::new(move |ctx: ServiceContext| {
            Box::pin(async move {
                ctx.canceled().await;
                Ok(())
            }) as ServiceBoxFuture<'static, Result<(), ServiceError>>
        })),
        Some(Box::new(move |_err| {
            let writer = Arc::clone(&writer_for_stop);
            Box::pin(async move {
                writer.stop();
                Ok(())
            }) as ServiceBoxFuture<'static, Result<(), ServiceError>>
        })),
    )
    .with_name("ingest-storage-writer");
    Ok(IngestStorageWriterHandle {
        writer: Some(Arc::new(
            mimir_distributor::partition_writer::KafkaPartitionWriter::new(writer),
        )),
        service: Some(service),
    })
}

fn cfg_write_compartment_id(dcfg: &Config) -> usize {
    dcfg.write_compartment_id
}

/// pkg/mimir/modules.go: `IngesterPartitionInstanceRings = ring.NewPartitionInstanceRings(
/// IngesterPartitionRingWatchers, IngesterRing, Ingester.IngesterRing.HeartbeatTimeout)`, the
/// partition rings the distributor's read path queries ingesters through.
fn build_query_partition_rings(
    cfg: &MimirConfig,
    ring_access: &IngesterRingAccess,
) -> Result<Option<Arc<dyn mimir_distributor::query::QueryPartitionRingSet>>> {
    if !cfg.ingest_storage.enabled {
        return Ok(None);
    }
    let watchers = match &ring_access._partition_ring_watchers {
        Some(watchers) if watchers.count() > 0 => Arc::clone(watchers),
        _ => PartitionRingWatchers::new(vec![Arc::clone(
            ring_access
                ._partition_ring
                .as_ref()
                .ok_or_else(|| anyhow!("ingest storage requires the ingester partition ring"))?,
        )])
        .map_err(|e| anyhow!("ingester partition ring watchers: {e}"))?,
    };
    let heartbeat_timeout = cfg
        .ingester
        .ring
        .heartbeat_timeout
        .as_std()
        .unwrap_or_default();
    let rings = mimir_ring::partition_ring::PartitionInstanceRings::new(
        &watchers,
        Arc::clone(&ring_access.ring) as Arc<dyn mimir_ring::partition_ring::InstanceRingReader>,
        heartbeat_timeout,
    );
    Ok(Some(Arc::new(
        mimir_distributor::query::MimirPartitionRingSet::new(Arc::new(rings), heartbeat_timeout),
    )))
}

/// Builds the per-read-compartment partition rings. The distributor reads the same
/// partition ring KV the ingesters write (Go: IngesterPartitionRingWatchers).
fn build_ingest_partition_rings(
    cfg: &MimirConfig,
    ring_access: &IngesterRingAccess,
) -> Result<IngestPartitionRings> {
    if !cfg.ingest_storage.enabled {
        return Ok(Arc::new(Vec::new));
    }
    let topic = cfg.ingest_storage.kafka.topic.clone();
    let watchers: Vec<Arc<PartitionRingWatcher>> = match &ring_access._partition_ring_watchers {
        Some(watchers) if watchers.count() > 0 => watchers.all().to_vec(),
        _ => vec![Arc::clone(
            ring_access
                ._partition_ring
                .as_ref()
                .ok_or_else(|| anyhow!("ingest storage requires the ingester partition ring"))?,
        )],
    };
    Ok(Arc::new(move || {
        watchers
            .iter()
            .map(|watcher| {
                Arc::new(StaticPartitionRing {
                    ring: watcher.partition_ring(),
                    topic: topic.clone(),
                    instance_ring: None,
                    heartbeat_timeout: Duration::ZERO,
                }) as Arc<dyn mimir_distributor::distributor::PartitionRing>
            })
            .collect()
    }))
}

pub(crate) async fn start(
    module: &DistributorModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    if let Some(ca) = &module.cost_attribution_service {
        if module.register_cost_attribution_module {
            add_module(modules, "cost-attribution-service", ca);
        }
        let svc: Arc<dyn Service> = ca.clone();
        start_service(logger, "cost-attribution-service", &svc).await?;
    }
    let subservices: [(&str, Option<Arc<dyn Service>>); 5] = [
        ("usage-tracker-client", module.usage_tracker_client.clone()),
        (
            "distributor-lifecycler",
            module
                .distributor_lifecycler_service
                .clone()
                .map(|s| s as Arc<dyn Service>),
        ),
        (
            "distributor-ring",
            module
                .distributor_ring_service
                .clone()
                .map(|s| s as Arc<dyn Service>),
        ),
        (
            "ha-tracker",
            module
                .ha_tracker_service
                .clone()
                .map(|s| s as Arc<dyn Service>),
        ),
        (
            "ingest-storage-writer",
            module.ingest_storage_writer.clone(),
        ),
    ];
    for (name, svc) in subservices {
        if let Some(svc) = svc {
            start_service(logger, name, &svc).await?;
            module_failure_listener(&svc, name.to_string(), module_failed_tx.clone());
        }
    }
    add_module(modules, "distributor-service", &module.service);
    start_service(
        logger,
        "distributor-service",
        &(module.service.clone() as Arc<dyn Service>),
    )
    .await?;
    module_failure_listener(
        &(module.service.clone() as Arc<dyn Service>),
        "distributor-service".to_string(),
        module_failed_tx,
    );
    Ok(())
}

pub(crate) async fn stop(module: &DistributorModule, logger: &dyn Logger) {
    crate::targets::stop_service(
        logger,
        "distributor-service",
        &(module.service.clone() as Arc<dyn Service>),
    )
    .await;
    let subservices: [(&str, Option<Arc<dyn Service>>); 6] = [
        (
            "ingest-storage-writer",
            module.ingest_storage_writer.clone(),
        ),
        (
            "ha-tracker",
            module
                .ha_tracker_service
                .clone()
                .map(|s| s as Arc<dyn Service>),
        ),
        (
            "distributor-ring",
            module
                .distributor_ring_service
                .clone()
                .map(|s| s as Arc<dyn Service>),
        ),
        (
            "distributor-lifecycler",
            module
                .distributor_lifecycler_service
                .clone()
                .map(|s| s as Arc<dyn Service>),
        ),
        ("usage-tracker-client", module.usage_tracker_client.clone()),
        (
            "cost-attribution-service",
            module
                .cost_attribution_service
                .clone()
                .map(|s| s as Arc<dyn Service>),
        ),
    ];
    for (name, svc) in subservices {
        if let Some(svc) = svc {
            crate::targets::stop_service(logger, name, &svc).await;
        }
    }
}

pub(crate) fn index_links(module: &DistributorModule) -> Vec<crate::http::IndexPageLink> {
    let _ = module;
    vec![
        crate::http::IndexPageLink {
            desc: "Ring status".to_string(),
            path: "/distributor/ring".to_string(),
            dangerous: false,
        },
        crate::http::IndexPageLink {
            desc: "Usage statistics".to_string(),
            path: "/distributor/all_user_stats".to_string(),
            dangerous: false,
        },
        crate::http::IndexPageLink {
            desc: "HA tracker status".to_string(),
            path: "/distributor/ha_tracker".to_string(),
            dangerous: false,
        },
    ]
}

fn get_only<H, T>(handler: H) -> axum::routing::MethodRouter
where
    H: axum::handler::Handler<T, ()>,
    T: 'static,
{
    on(MethodFilter::GET, handler)
}

fn post_only<H, T>(handler: H) -> axum::routing::MethodRouter
where
    H: axum::handler::Handler<T, ()>,
    T: 'static,
{
    on(MethodFilter::POST, handler)
}

/// pkg/api/api.go `RegisterDistributor`. Only the `distributor` module registers these routes;
/// queriers and rulers only depend on `DistributorService`.
pub(crate) fn router(module: &DistributorModule) -> Router {
    let d = Arc::clone(&module.distributor);
    let push_handler = mimir_distributor::http_server::HttpPushHandler {
        distributor: Arc::clone(&d),
        metrics: Arc::new(d.push_metrics.clone()),
        retry: d.cfg.retry.clone(),
        max_request_size: d.cfg.max_recv_msg_size,
        allow_skip_label_name_validation: module.http.skip_label_name_validation_header,
        allow_skip_label_count_validation: module.http.skip_label_count_validation_header,
    };
    let http = module.http.clone();

    let push_http = http.clone();
    let push_route = move |req: Request| {
        let handler = push_handler.clone();
        let http = push_http.clone();
        async move {
            if let Some(resp) = authenticate(&http, req.headers()) {
                return resp;
            }
            let max = handler.distributor.cfg.max_recv_msg_size;
            handle_push(handler, max, req).await
        }
    };
    let otlp_d = Arc::clone(&d);
    let otlp_http = http.clone();
    let otlp_route = move |req: Request| {
        let d = Arc::clone(&otlp_d);
        let http = otlp_http.clone();
        async move {
            if let Some(resp) = authenticate(&http, req.headers()) {
                return resp;
            }
            handle_otlp(d, &http, req).await
        }
    };
    let influx_d = Arc::clone(&d);
    let influx_http = http.clone();
    let influx_route = move |req: Request| {
        let d = Arc::clone(&influx_d);
        let http = influx_http.clone();
        async move {
            if let Some(resp) = authenticate(&http, req.headers()) {
                return resp;
            }
            handle_influx(d, req).await
        }
    };

    let stats_d = Arc::clone(&d);
    let ha = module.ha_tracker.clone();

    let mut router = Router::new()
        .route("/api/v1/push", post_only(push_route))
        .route("/otlp/v1/metrics", post_only(otlp_route))
        .merge(ring_routes(
            module.distributor_ring.clone(),
            module.ring_heartbeat_timeout,
        ))
        .route(
            "/distributor/all_user_stats",
            get_only(move |req: Request| {
                let d = Arc::clone(&stats_d);
                async move { all_user_stats(d, req).await }
            }),
        )
        .route(
            "/distributor/ha_tracker",
            get_only(move |req: Request| {
                let ha = ha.clone();
                async move {
                    match ha {
                        Some(tracker) => ha_tracker_page(&tracker, req.headers()).await,
                        None => crate::http::not_found_handler().await,
                    }
                }
            }),
        );
    if module.http.influx_endpoint_enabled {
        router = router.route("/api/v1/push/influx/write", post_only(influx_route));
    }
    router
}

/// dskit `middleware.AuthenticateUser` followed by Mimir's `newTenantValidationMiddleware`
/// (`auth=true` routes). Without multi-tenancy the no-auth tenant header is injected upstream.
/// Returns the rejection response, if any.
fn authenticate(http: &DistributorHttpConfig, headers: &HeaderMap) -> Option<Response> {
    if !http.multitenancy_enabled {
        return None;
    }
    let org_id = match mimir_common::tenant::extract_org_id_from_http_headers(headers) {
        Ok(id) => id,
        Err(e) => return Some(go_http_error(StatusCode::UNAUTHORIZED, &e.to_string())),
    };
    let ids = match mimir_common::tenant::parse_tenant_ids(&org_id) {
        Ok(ids) => ids,
        Err(e) => return Some(go_http_error(StatusCode::UNAUTHORIZED, &e.to_string())),
    };
    let max = if http.tenant_federation_enabled {
        http.tenant_federation_max_tenants
    } else {
        1
    };
    if max > 0 && ids.len() as i64 > max {
        return Some(go_http_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            &format!(
                "too many tenant IDs present in the request. max: {max} actual: {}",
                ids.len()
            ),
        ));
    }
    None
}

/// Reads at most `limit + 1` bytes of `body` (Go `io.LimitReader(reader, maxSize+1)`); the
/// flag reports whether the body exceeded `limit`.
async fn read_body_limited(body: Body, limit: usize) -> Result<(Vec<u8>, bool), axum::Error> {
    let mut stream = body.into_data_stream();
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        let room = limit.saturating_add(1) - out.len();
        out.extend_from_slice(&chunk[..chunk.len().min(room)]);
        if out.len() > limit {
            return Ok((out, true));
        }
    }
    Ok((out, false))
}

/// Like [`read_body_limited`], but a body arriving as a single chunk is returned without copying
/// and multi-chunk bodies are assembled into one pre-sized buffer.
async fn read_body_bytes_limited(
    body: Body,
    limit: usize,
    size_hint: Option<usize>,
) -> Result<(bytes::Bytes, bool), axum::Error> {
    let cap = limit.saturating_add(1);
    let mut stream = body.into_data_stream();
    let mut first: Option<bytes::Bytes> = None;
    let mut buf: Option<bytes::BytesMut> = None;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if chunk.is_empty() {
            continue;
        }
        if let Some(out) = buf.as_mut() {
            let room = cap - out.len();
            out.extend_from_slice(&chunk[..chunk.len().min(room)]);
            if out.len() > limit {
                return Ok((buf.take().unwrap_or_default().freeze(), true));
            }
        } else if let Some(head) = first.take() {
            let want = size_hint
                .unwrap_or(head.len() + chunk.len())
                .min(cap)
                .max(head.len());
            let mut out = bytes::BytesMut::with_capacity(want);
            out.extend_from_slice(&head);
            let room = cap - out.len();
            out.extend_from_slice(&chunk[..chunk.len().min(room)]);
            if out.len() > limit {
                return Ok((out.freeze(), true));
            }
            buf = Some(out);
        } else if chunk.len() > limit {
            return Ok((chunk.slice(..cap), true));
        } else {
            first = Some(chunk);
        }
    }
    Ok(match buf {
        Some(out) => (out.freeze(), false),
        None => (first.unwrap_or_default(), false),
    })
}

fn content_length(headers: &HeaderMap) -> Option<usize> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok())
}

fn max_write_message_size_response(compressed: usize, actual: usize, limit: usize) -> Response {
    let err = mimir_distributor::errors::DistributorMaxWriteMessageSizeError {
        compressed,
        actual,
        limit,
    };
    go_http_error(StatusCode::BAD_REQUEST, &err.to_string())
}

/// `util.ParseProtoReader(..., maxRecvMsgSize, ..., util.RawSnappy)` size checks of the
/// remote-write handler: the declared length, the bounded body read and the snappy decoded
/// length are all checked against `-distributor.max-recv-msg-size` before decoding.
#[allow(clippy::result_large_err)]
fn extract_single_write_tenant(headers: &HeaderMap) -> Result<String, Response> {
    match mimir_common::tenant::extract_org_id_from_http_headers(headers) {
        Ok(org_id) => mimir_common::tenant::parse_single_tenant_id(&org_id)
            .map_err(|e| go_http_error(StatusCode::BAD_REQUEST, &e.to_string())),
        Err(mimir_common::tenant::TenantError::NoOrgID) => Ok(String::new()),
        Err(e) => Err(go_http_error(StatusCode::BAD_REQUEST, &e.to_string())),
    }
}

async fn handle_push(
    handler: mimir_distributor::http_server::HttpPushHandler,
    max: usize,
    req: Request,
) -> Response {
    let (mut parts, body) = req.into_parts();
    // Match Go pkg/distributor/distributor.go:2305,2378 + pkg/distributor/push.go:253-268:
    // tenant validation middleware allows federated org IDs when tenant_federation.enabled=true,
    // and distributor push fails tenant.TenantID(ctx) with plain user.ErrTooManyOrgIDs ->
    // HTTP 500 + Retry-After header + "multiple org IDs present\n".
    match mimir_common::tenant::extract_org_id_from_http_headers(&parts.headers) {
        Ok(org_id) => match mimir_common::tenant::parse_single_tenant_id(&org_id) {
            Ok(tenant) if !tenant.is_empty() => {
                if let Ok(val) = axum::http::HeaderValue::from_str(&tenant) {
                    parts
                        .headers
                        .insert(mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME, val);
                }
            }
            Ok(_) => {}
            Err(e) => {
                // Match Go pkg/distributor/push.go:168-171,224-235,267-268: negotiate Content-Type
                // first (400 precedence on malformed Content-Type) and always attach all three RW2
                // written-count headers when the request is Remote Write 2.
                let (is_rw2, content_type_error) =
                    match mimir_distributor::push::is_remote_write_2(&parts.headers) {
                        Ok(is_rw2) => (is_rw2, None),
                        Err(err) => (false, Some(err)),
                    };
                let mut resp = go_http_error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string());
                if is_rw2 {
                    for name in [
                        mimir_distributor::push::RW20_WRITTEN_SAMPLES_HEADER,
                        mimir_distributor::push::RW20_WRITTEN_HISTOGRAMS_HEADER,
                        mimir_distributor::push::RW20_WRITTEN_EXEMPLARS_HEADER,
                    ] {
                        resp.headers_mut().insert(
                            axum::http::HeaderName::from_static(name),
                            axum::http::HeaderValue::from_static("0"),
                        );
                    }
                }
                let retry_attempt = parts
                    .headers
                    .get("retry-attempt")
                    .and_then(|v| v.to_str().ok());
                mimir_distributor::push::add_error_headers(
                    resp.headers_mut(),
                    &e,
                    retry_attempt,
                    StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                    &handler.retry,
                );
                if let Some(ct_err) = content_type_error {
                    let later_body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                        .await
                        .unwrap_or_default();
                    let mut first = mimir_distributor::push::go_http_error(400, &ct_err);
                    first.body_mut().extend_from_slice(&later_body);
                    return first.map(Body::from);
                }
                return resp;
            }
        },
        Err(mimir_common::tenant::TenantError::NoOrgID) => {}
        Err(e) => return go_http_error(StatusCode::BAD_REQUEST, &e.to_string()),
    }
    if let Some(len) = content_length(&parts.headers).filter(|len| *len > max) {
        return max_write_message_size_response(len, 0, max);
    }
    let size_hint = content_length(&parts.headers);
    let (body, truncated) = match read_body_bytes_limited(body, max, size_hint).await {
        Ok(v) => v,
        Err(e) => return go_http_error(StatusCode::BAD_REQUEST, &format!("read body: {e}")),
    };
    match snappy_decoded_len(&body) {
        Some(decoded) if decoded > max => return max_write_message_size_response(0, decoded, max),
        _ if truncated => return max_write_message_size_response(0, 0, max),
        _ => {}
    }
    let shared = parts
        .extensions
        .get::<mimir_distributor::distributor::SharedRequestState>()
        .cloned();
    handler
        .push_body_with_state(&parts.headers, body, shared)
        .await
}

/// `snappy.DecodedLen`: the uvarint length header of a raw snappy block.
fn snappy_decoded_len(block: &[u8]) -> Option<usize> {
    let mut value: u64 = 0;
    for (i, b) in block.iter().take(10).enumerate() {
        value |= u64::from(b & 0x7f) << (7 * i);
        if b & 0x80 == 0 {
            return (value <= u64::from(u32::MAX)).then_some(value as usize);
        }
    }
    None
}

fn otlp_limits(overrides: &Overrides, tenant: &str) -> mimir_distributor::otel::OtlpLimits {
    use mimir_distributor::otel::{NameValidationScheme, OtlpLimits, TranslationStrategy};
    let l = overrides.for_tenant(tenant);
    OtlpLimits {
        suffixes_enabled: overrides.otel_metric_suffixes_enabled(tenant),
        created_timestamp_zero_ingestion_enabled: l.otel_created_timestamp_zero_ingestion_enabled,
        promote_resource_attributes: l.promote_otel_resource_attributes.0.clone(),
        keep_identifying_resource_attributes: l.otel_keep_identifying_resource_attributes,
        convert_histograms_to_nhcb: l.otel_convert_histograms_to_nhcb,
        promote_scope_metadata: l.otel_promote_scope_metadata,
        native_delta_ingestion: l.otel_native_delta_ingestion,
        translation_strategy: TranslationStrategy::parse(
            &overrides.otel_translation_strategy(tenant).0,
        )
        .unwrap_or(TranslationStrategy::UnderscoreEscapingWithSuffixes),
        name_validation_scheme: match overrides.name_validation_scheme(tenant) {
            mimir_config::NameValidationScheme::Utf8 => NameValidationScheme::Utf8,
            _ => NameValidationScheme::Legacy,
        },
        label_name_underscore_sanitization: l.otel_label_name_underscore_sanitization,
        label_name_preserve_multiple_underscores: l.otel_label_name_preserve_multiple_underscores,
    }
}

fn otel_retry_config(retry: &RetryConfig) -> mimir_distributor::otel::RetryConfig {
    mimir_distributor::otel::RetryConfig {
        enabled: retry.enabled,
        min_backoff_ms: retry.min_backoff.as_millis() as i64,
        max_backoff_ms: retry.max_backoff.as_millis() as i64,
    }
}

/// Runs a synchronous OTLP/Influx handler on the blocking pool; its push callback drives the
/// async distributor push there, never on a runtime worker thread.
async fn run_blocking_handler<H>(
    handler: H,
    parts: axum::http::request::Parts,
    body: Vec<u8>,
) -> Response
where
    H: Fn(axum::http::Request<Vec<u8>>) -> axum::http::Response<Vec<u8>> + Send + 'static,
{
    let mut http_req = axum::http::Request::builder()
        .method(parts.method)
        .uri(parts.uri)
        .version(parts.version);
    for (k, v) in &parts.headers {
        http_req = http_req.header(k, v);
    }
    let http_req = match http_req.body(body) {
        Ok(r) => r,
        Err(e) => return go_http_error(StatusCode::BAD_REQUEST, &e.to_string()),
    };
    let trace_ctx = mimir_common::tracing::current_propagation_context();
    match tokio::task::spawn_blocking(move || match trace_ctx {
        Some(tc) => mimir_common::tracing::with_sync_trace_context(tc, || handler(http_req)),
        None => handler(http_req),
    })
    .await
    {
        Ok(resp) => {
            let (parts, body) = resp.into_parts();
            Response::from_parts(parts, Body::from(body))
        }
        Err(e) => go_http_error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

fn blocking_push(
    d: Arc<Distributor>,
    tenant: String,
    rt: tokio::runtime::Handle,
    shared: Option<mimir_distributor::distributor::SharedRequestState>,
    cleanup_guard: Option<mimir_distributor::distributor::InflightCleanupGuard>,
) -> impl Fn(
    &mut mimir_distributor::otel::OtlpPushRequest,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
       + Send
       + Sync
       + 'static {
    // The guard was created in the async handler before its first body-read
    // await and is moved into the blocking callback here.
    let cleanup_guard = parking_lot::Mutex::new(cleanup_guard);
    move |req: &mut mimir_distributor::otel::OtlpPushRequest| {
        // OTLP/Influx handlers run synchronously on the blocking pool. The
        // async handler already claimed cleanup before it started reading the
        // body; this guard keeps ownership until the blocking push completes.
        let cleanup_guard = cleanup_guard.lock().take();
        let write_request = req.write_request();
        let fut = async {
            if let Some(shared) = &shared {
                d.push_with_state_shared(&tenant, write_request, shared.clone())
                    .await
            } else {
                let state = mimir_distributor::distributor::RequestState {
                    uncompressed_body_size: req.uncompressed_body_size,
                    ..Default::default()
                };
                d.push_request_with_initial_state(&tenant, write_request, state)
                    .await
                    .0
            }
        };
        let res = match mimir_common::tracing::current_propagation_context() {
            Some(tc) => rt.block_on(mimir_common::tracing::with_trace_context(tc, fut)),
            None => rt.block_on(fut),
        };
        drop(cleanup_guard);
        res.map(|_| ())
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
    }
}

fn claim_inflight_cleanup(
    d: &Arc<Distributor>,
    shared: Option<&mimir_distributor::distributor::SharedRequestState>,
) -> Option<mimir_distributor::distributor::InflightCleanupGuard> {
    let shared = shared?;
    shared.claim_cleanup();
    let state = shared.lock();
    Some(d.inflight_cleanup_guard(&state))
}

async fn handle_otlp(d: Arc<Distributor>, http: &DistributorHttpConfig, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let max = d.cfg.max_otlp_request_size;
    let shared = parts
        .extensions
        .get::<mimir_distributor::distributor::SharedRequestState>()
        .cloned();
    // Claim before the body read's first await: if the gRPC limiter finishes
    // while this handler is blocked, ownership must already be here.
    let cleanup_guard = claim_inflight_cleanup(&d, shared.as_ref());
    let (body, _) = match read_body_limited(body, max).await {
        Ok(v) => v,
        Err(e) => return go_http_error(StatusCode::BAD_REQUEST, &format!("read body: {e}")),
    };
    let tenant = match extract_single_write_tenant(&parts.headers) {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    let cfg = mimir_distributor::otel::OtlpHandlerConfig {
        max_recv_msg_size: max,
        allow_translation_headers: http.otlp_translation_headers,
        retry: otel_retry_config(&d.cfg.retry),
        tenant_id: tenant.clone(),
        limits: otlp_limits(&d.limits, &tenant),
        resource_attribute_promotion: Default::default(),
        keep_identifying_resource_attributes: false,
        push_metrics: Some(d.push_metrics.clone()),
    };
    let push = blocking_push(
        Arc::clone(&d),
        tenant,
        tokio::runtime::Handle::current(),
        shared,
        cleanup_guard,
    );
    let handler = mimir_distributor::otel::otlp_handler(cfg, push);
    run_blocking_handler(handler, parts, body).await
}

async fn handle_influx(d: Arc<Distributor>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let max = d.cfg.max_influx_request_size;
    let shared = parts
        .extensions
        .get::<mimir_distributor::distributor::SharedRequestState>()
        .cloned();
    let cleanup_guard = claim_inflight_cleanup(&d, shared.as_ref());
    let (body, _) = match read_body_limited(body, max).await {
        Ok(v) => v,
        Err(e) => return go_http_error(StatusCode::BAD_REQUEST, &format!("read body: {e}")),
    };
    let tenant = match extract_single_write_tenant(&parts.headers) {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    let cfg = mimir_distributor::otel::InfluxHandlerConfig {
        max_recv_msg_size: max,
        retry: otel_retry_config(&d.cfg.retry),
        tenant_id: tenant.clone(),
        push_metrics: Some(d.push_metrics.clone()),
    };
    let push = blocking_push(
        Arc::clone(&d),
        tenant,
        tokio::runtime::Handle::current(),
        shared,
        cleanup_guard,
    );
    let handler = mimir_distributor::otel::influx_handler(cfg, push);
    run_blocking_handler(handler, parts, body).await
}

/// `/distributor/ring`: the distributors ring page, or the Go "not running with global limits"
/// page when this distributor does not join the ring.
fn ring_routes(ring: Option<Arc<Ring>>, heartbeat_timeout: Duration) -> Router {
    let get_ring = ring.clone();
    Router::new().route(
        "/distributor/ring",
        on(
            MethodFilter::GET,
            move |headers: HeaderMap, raw: axum::extract::RawQuery| {
                let ring = get_ring.clone();
                async move {
                    match ring {
                        Some(ring) => {
                            RingPageHandler::new(
                                ring,
                                heartbeat_timeout,
                                StatusPageConfig::default(),
                            )
                            .handle_get(&headers, raw.0.as_deref())
                            .await
                        }
                        None => html_response(RING_DISABLED_PAGE.to_string()),
                    }
                }
            },
        )
        .on(MethodFilter::POST, move |req: Request| {
            let ring = ring.clone();
            async move {
                match ring {
                    Some(ring) => {
                        RingPageHandler::new(ring, heartbeat_timeout, StatusPageConfig::default())
                            .handle_post(req)
                            .await
                    }
                    None => html_response(RING_DISABLED_PAGE.to_string()),
                }
            }
        }),
    )
}

const RING_DISABLED_PAGE: &str = r#"
			<!DOCTYPE html>
			<html>
				<head>
					<meta charset="UTF-8">
					<title>Distributor Status</title>
				</head>
				<body>
					<h1>Distributor Status</h1>
					<p>Distributor is not running with global limits enabled</p>
				</body>
			</html>"#;

fn html_response(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        body,
    )
        .into_response()
}

/// Go `html/template` text escaping (`htmlEscaper`).
fn go_html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\0' => out.push('\u{FFFD}'),
            '"' => out.push_str("&#34;"),
            '&' => out.push_str("&amp;"),
            '\'' => out.push_str("&#39;"),
            '+' => out.push_str("&#43;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(c),
        }
    }
    out
}

/// Go `encoding/json` float64 encoding (`strconv.AppendFloat(..., 'f' or 'e', -1, 64)`).
fn go_json_float(f: f64) -> String {
    if !f.is_finite() {
        return "null".to_string();
    }
    let abs = f.abs();
    if abs != 0.0 && !(1e-6..1e21).contains(&abs) {
        let s = format!("{f:e}");
        let (mantissa, exp) = s.split_once('e').unwrap_or((&s, "0"));
        let exp: i32 = exp.parse().unwrap_or(0);
        let sign = if exp < 0 { '-' } else { '+' };
        return format!("{mantissa}e{sign}{:02}", exp.abs());
    }
    format!("{f}")
}

/// Go `time.Time.String()` of a local wall clock (without the monotonic reading).
fn go_time_string(t: SystemTime) -> String {
    let utc: chrono::DateTime<chrono::Utc> = t.into();
    let local = utc.with_timezone(&chrono::Local);
    mimir_ring::kv::memberlist::gofmt::format_go_time_string(&local.fixed_offset())
}

fn go_rfc3339_nano(t: SystemTime) -> String {
    let utc: chrono::DateTime<chrono::Utc> = t.into();
    let local = utc.with_timezone(&chrono::Local).fixed_offset();
    let mut s = local.format("%Y-%m-%dT%H:%M:%S").to_string();
    let nanos = local.timestamp_subsec_nanos();
    if nanos > 0 {
        let frac = format!("{nanos:09}");
        s.push('.');
        s.push_str(frac.trim_end_matches('0'));
    }
    if local.offset().local_minus_utc() == 0 {
        s.push('Z');
    } else {
        s.push_str(&local.format("%:z").to_string());
    }
    s
}

fn sort_user_stats(stats: &mut [UserIDStats]) {
    stats.sort_by(|a, b| {
        b.stats
            .num_series
            .cmp(&a.stats.num_series)
            .then_with(|| a.user_id.cmp(&b.user_id))
    });
}

fn user_stats_json(stats: &[UserIDStats]) -> String {
    let rows: Vec<String> = stats
        .iter()
        .map(|s| {
            format!(
                "{{\"userID\":{},\"ingestionRate\":{},\"numSeries\":{},\"APIIngestionRate\":{},\"RuleIngestionRate\":{}}}",
                serde_json::Value::String(s.user_id.clone()),
                go_json_float(s.stats.ingestion_rate),
                s.stats.num_series,
                go_json_float(s.stats.api_ingestion_rate),
                go_json_float(s.stats.rule_ingestion_rate),
            )
        })
        .collect();
    format!("[{}]", rows.join(","))
}

/// `ingester_stats.gohtml` rendered with `ingesterStatsPageContents`.
fn ingester_stats_html(
    now: SystemTime,
    stats: &[UserIDStats],
    replication_factor: usize,
) -> String {
    let mut out = String::from(
        "<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Ingester Stats</title>\n</head>\n<body>\n<h1>Ingester Stats</h1>\n<p>Current time: ",
    );
    out.push_str(&go_html_escape(&go_time_string(now)));
    out.push_str(&format!(
        "</p>\n<p><b>NB stats do not account for replication factor, which is currently set to {replication_factor}</b></p>\n<form action=\"\" method=\"POST\">\n    <input type=\"hidden\" name=\"csrf_token\" value=\"$__CSRF_TOKEN_PLACEHOLDER__\">\n    <table border=\"1\">\n        <thead>\n        <tr>\n            <th>User</th>\n            <th># Series</th>\n            <th>Total Ingest Rate</th>\n            <th>API Ingest Rate</th>\n            <th>Rule Ingest Rate</th>\n        </tr>\n        </thead>\n        <tbody>\n        "
    ));
    for s in stats {
        out.push_str(&format!(
            "\n            <tr>\n                <td>{}</td>\n                <td align='right'>{}</td>\n                <td align='right'>{:.2}</td>\n                <td align='right'>{:.2}</td>\n                <td align='right'>{:.2}</td>\n            </tr>\n        ",
            go_html_escape(&s.user_id),
            s.stats.num_series,
            s.stats.ingestion_rate,
            s.stats.api_ingestion_rate,
            s.stats.rule_ingestion_rate,
        ));
    }
    out.push_str("\n        </tbody>\n    </table>\n</form>\n</body>\n</html>");
    out
}

/// `Distributor.AllUserStatsHandler` (pkg/distributor/http_admin.go).
async fn all_user_stats(d: Arc<Distributor>, req: Request) -> Response {
    let ctx = QueryContext::new("");
    let mut stats = match d.all_user_stats(&ctx).await {
        Ok(stats) => stats,
        Err(e) => return go_http_error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    };
    sort_user_stats(&mut stats);
    let first_accept = req
        .headers()
        .get(header::ACCEPT)
        .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned());
    if first_accept.is_some_and(|a| a.contains("json")) {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            format!("{}\n", user_stats_json(&stats)),
        )
            .into_response();
    }
    html_response(ingester_stats_html(
        SystemTime::now(),
        &stats,
        d.ingesters_ring.replication_factor(),
    ))
}

fn json_response(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

struct HaTrackerReplica {
    user_id: String,
    cluster: String,
    replica: String,
    last_election_time: SystemTime,
    elected_last_seen_time: SystemTime,
    update_time: i64,
    failover_time: i64,
}

fn ms_to_system_time(ms: i64) -> SystemTime {
    if ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(ms as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(ms.unsigned_abs())
    }
}

fn until_nanos(deadline: SystemTime, now: SystemTime) -> i64 {
    match deadline.duration_since(now) {
        Ok(d) => d.as_nanos().min(i64::MAX as u128) as i64,
        Err(e) => -(e.duration().as_nanos().min(i64::MAX as u128) as i64),
    }
}

async fn ha_tracker_replicas(tracker: &DefaultHaTracker, now: SystemTime) -> Vec<HaTrackerReplica> {
    let keys = tracker.client().list("").await.unwrap_or_default();
    let mut out = Vec::new();
    for key in keys {
        let Some((user, cluster)) = key.split_once('/') else {
            continue;
        };
        let Some(entry) = tracker.debug_cluster(user, cluster) else {
            continue;
        };
        let (update_timeout, _, failover_timeout, _) = tracker.user_timeouts_for_test(user);
        let received_at = ms_to_system_time(entry.elected.received_at);
        out.push(HaTrackerReplica {
            user_id: user.to_string(),
            cluster: cluster.to_string(),
            replica: entry.elected.replica.clone(),
            last_election_time: ms_to_system_time(entry.elected.elected_at),
            elected_last_seen_time: received_at,
            update_time: until_nanos(received_at + update_timeout, now),
            failover_time: until_nanos(received_at + failover_timeout, now),
        });
    }
    out.sort_by(|a, b| {
        a.user_id
            .cmp(&b.user_id)
            .then_with(|| a.cluster.cmp(&b.cluster))
    });
    out
}

/// `defaultHaTracker.ServeHTTP` (ha_tracker_http.go + ha_tracker_status.gohtml).
async fn ha_tracker_page(tracker: &DefaultHaTracker, headers: &HeaderMap) -> Response {
    let now = SystemTime::now();
    let replicas = ha_tracker_replicas(tracker, now).await;
    let accept = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if accept.contains("application/json") {
        let elected = if replicas.is_empty() {
            "null".to_string()
        } else {
            let rows: Vec<String> = replicas
                .iter()
                .map(|r| {
                    format!(
                        "{{\"userID\":{},\"cluster\":{},\"replica\":{},\"lastElectionTime\":\"{}\",\"electedLastSeenTime\":\"{}\",\"updateDuration\":{},\"failoverDuration\":{}}}",
                        serde_json::Value::String(r.user_id.clone()),
                        serde_json::Value::String(r.cluster.clone()),
                        serde_json::Value::String(r.replica.clone()),
                        go_rfc3339_nano(r.last_election_time),
                        go_rfc3339_nano(r.elected_last_seen_time),
                        r.update_time,
                        r.failover_time,
                    )
                })
                .collect();
            format!("[{}]", rows.join(","))
        };
        return json_response(format!(
            "{{\"elected\":{elected},\"now\":\"{}\"}}",
            go_rfc3339_nano(now)
        ));
    }
    let mut out = String::from(
        "<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>HA Tracker Status</title>\n</head>\n<body>\n<h1>HA Tracker Status</h1>\n<p>Current time: ",
    );
    out.push_str(&go_html_escape(&go_time_string(now)));
    out.push_str("</p>\n<table width=\"100%\" border=\"1\">\n    <thead>\n    <tr>\n        <th>User ID</th>\n        <th>Cluster</th>\n        <th>Replica</th>\n        <th>Last Election</th>\n        <th>Elected Last Seen Time</th>\n        <th>Time Until Update</th>\n        <th>Time Until Failover</th>\n    </tr>\n    </thead>\n    <tbody>\n    ");
    for r in &replicas {
        out.push_str(&format!(
            "\n        <tr>\n            <td>{}</td>\n            <td>{}</td>\n            <td>{}</td>\n            <td>{}</td>\n            <td>{}</td>\n            <td>{}</td>\n            <td>{}</td>\n        </tr>\n    ",
            go_html_escape(&r.user_id),
            go_html_escape(&r.cluster),
            go_html_escape(&r.replica),
            go_html_escape(&go_time_string(r.last_election_time)),
            go_html_escape(&go_time_string(r.elected_last_seen_time)),
            go_html_escape(&mimir_config::duration::format_go_duration(r.update_time)),
            go_html_escape(&mimir_config::duration::format_go_duration(r.failover_time)),
        ));
    }
    out.push_str("\n    </tbody>\n</table>\n</body>\n</html>");
    html_response(out)
}

pub(crate) fn grpc_service(module: &DistributorModule) -> Option<DistributorGrpc> {
    module.can_join_ring.then(|| DistributorGrpc {
        distributor: Arc::clone(&module.distributor),
    })
}

pub(crate) struct DistributorGrpc {
    distributor: Arc<Distributor>,
}

#[async_trait::async_trait]
impl mimir_distributor::distributorpb::Distributor for DistributorGrpc {
    async fn push(
        &self,
        request: tonic::Request<WriteRequest>,
    ) -> Result<tonic::Response<WriteResponse>, tonic::Status> {
        let org_id = mimir_common::tenant::extract_org_id_from_grpc_metadata(request.metadata())
            .map_err(|e| tonic::Status::unknown(e.to_string()))?;
        let tenant = mimir_common::tenant::parse_single_tenant_id(&org_id)
            .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
        self.distributor
            .push_request(&tenant, request.into_inner())
            .await
            .map(tonic::Response::new)
            .map_err(|e| e.to_tonic_status())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mimir_distributor::query::UserStats;

    pub(super) fn cfg(args: &[&str], yaml: &str) -> MimirConfig {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mimir.yaml");
        std::fs::write(&path, yaml).unwrap();
        let mut all: Vec<String> = Vec::new();
        if !yaml.is_empty() {
            all.push(format!("-config.file={}", path.display()));
        }
        all.extend(args.iter().map(|a| a.to_string()));
        let outcome = crate::cli::parse_cli_for_run("mimir", &all);
        outcome
            .config
            .unwrap_or_else(|| panic!("parse failed: {}", outcome.stderr))
    }

    #[test]
    fn push_request_forwards_message_size_metadata() {
        let mut md = tonic::metadata::MetadataMap::new();
        md.insert(
            mimir_proto::grpcutil::METADATA_MESSAGE_SIZE,
            "1234".parse().unwrap(),
        );
        let req = build_ingester_push_request("u", &WriteRequest::default(), &md, "").unwrap();
        assert_eq!(
            req.metadata()
                .get(mimir_proto::grpcutil::METADATA_MESSAGE_SIZE)
                .and_then(|v| v.to_str().ok()),
            Some("1234")
        );
    }

    #[test]
    fn distributor_config_parses_ingest_storage_max_wait_time() {
        let c = build_distributor_config(&cfg(
            &[
                "-target=distributor",
                "-ingest-storage.migration.ingest-storage-max-wait-time=7s",
            ],
            "",
        ))
        .unwrap();
        assert_eq!(c.ingest_storage_max_wait_time, Duration::from_secs(7));
    }

    #[derive(Clone)]
    enum FakeReply {
        Status(tonic::Code, &'static str),
        Hang,
    }

    async fn spawn_fake_ingester(
        reply: FakeReply,
    ) -> (
        std::net::SocketAddr,
        Arc<parking_lot::Mutex<Vec<http::HeaderMap>>>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen_by_server = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let seen = Arc::clone(&seen_by_server);
                let reply = reply.clone();
                tokio::spawn(async move {
                    let svc = hyper::service::service_fn(
                        move |req: http::Request<hyper::body::Incoming>| {
                            let seen = Arc::clone(&seen);
                            let reply = reply.clone();
                            async move {
                                seen.lock().push(req.headers().clone());
                                match reply {
                                    FakeReply::Hang => {
                                        std::future::pending::<
                                            Result<
                                                http::Response<http_body_util::Empty<bytes::Bytes>>,
                                                std::convert::Infallible,
                                            >,
                                        >()
                                        .await
                                    }
                                    FakeReply::Status(code, message) => {
                                        Ok(http::Response::builder()
                                            .status(200)
                                            .header("content-type", "application/grpc")
                                            .header("grpc-status", (code as i32).to_string())
                                            .header("grpc-message", message)
                                            .body(http_body_util::Empty::<bytes::Bytes>::new())
                                            .unwrap())
                                    }
                                }
                            }
                        },
                    );
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), svc)
                    .await;
                });
            }
        });
        (addr, seen)
    }

    fn grpc_client_for(addr: std::net::SocketAddr) -> GrpcIngesterPushClient {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        let settings = mimir_common::grpc::GrpcClientSettings {
            max_recv_msg_size: usize::MAX,
            max_send_msg_size: usize::MAX,
            grpc_compression: String::new(),
            ..Default::default()
        };
        GrpcIngesterPushClient {
            client: IngesterClient::new(
                crate::ingester_query_client::uninstrumented_ingester_channel(channel, &settings),
            ),
            cluster_label: String::new(),
            addr: addr.to_string(),
            tracing_override: None,
        }
    }

    fn parse_grpc_timeout(value: &http::HeaderValue) -> Duration {
        let raw = value.to_str().unwrap();
        let (digits, unit) = raw.split_at(raw.len() - 1);
        let n: u64 = digits.parse().unwrap();
        match unit {
            "H" => Duration::from_secs(n * 3600),
            "M" => Duration::from_secs(n * 60),
            "S" => Duration::from_secs(n),
            "m" => Duration::from_millis(n),
            "u" => Duration::from_micros(n),
            "n" => Duration::from_nanos(n),
            other => panic!("unknown grpc-timeout unit {other}"),
        }
    }

    async fn push_with(
        client: &GrpcIngesterPushClient,
        ctx: &mimir_ring::ring::replication_set_tracker::RingContext,
    ) -> BoxDynError {
        tokio::time::timeout(
            Duration::from_secs(20),
            client.push(
                ctx,
                "u",
                &WriteRequest::default(),
                &tonic::metadata::MetadataMap::new(),
            ),
        )
        .await
        .expect("push must return on its own")
        .unwrap_err()
    }

    #[tokio::test]
    async fn grpc_push_client_sends_grpc_timeout_derived_from_push_deadline() {
        use mimir_distributor::distributor::PushDeadline;
        use mimir_ring::ring::replication_set_tracker::RingContext;
        let (addr, seen) =
            spawn_fake_ingester(FakeReply::Status(tonic::Code::Unavailable, "down")).await;
        let client = grpc_client_for(addr);
        let ctx = RingContext::background().with_value::<PushDeadline, _>(PushDeadline(
            tokio::time::Instant::now() + Duration::from_secs(30),
        ));
        let err = push_with(&client, &ctx).await;
        let status = err
            .downcast_ref::<tonic::Status>()
            .expect("peer status propagates");
        assert_eq!(status.code(), tonic::Code::Unavailable);
        let headers = seen.lock();
        assert_eq!(headers.len(), 1);
        let timeout = parse_grpc_timeout(
            headers[0]
                .get("grpc-timeout")
                .expect("grpc-timeout header must be set"),
        );
        assert!(
            timeout > Duration::from_secs(20) && timeout <= Duration::from_secs(30),
            "grpc-timeout {timeout:?} must reflect the remaining push deadline"
        );
    }

    #[tokio::test]
    async fn grpc_push_client_maps_peer_deadline_statuses() {
        use mimir_distributor::distributor::PushDeadline;
        use mimir_ring::ring::replication_set_tracker::RingContext;
        for (code, message) in [
            (tonic::Code::DeadlineExceeded, "deadline"),
            (tonic::Code::Cancelled, "Timeout expired"),
        ] {
            let (addr, _seen) = spawn_fake_ingester(FakeReply::Status(code, message)).await;
            let client = grpc_client_for(addr);
            let ctx = RingContext::background().with_value::<PushDeadline, _>(PushDeadline(
                tokio::time::Instant::now() + Duration::from_secs(30),
            ));
            let err = push_with(&client, &ctx).await;
            assert!(
                mimir_common::errors::error_has_context_error(
                    err.as_ref(),
                    mimir_common::errors::ContextError::DeadlineExceeded
                ),
                "{code:?}/{message}: expected DeadlineExceeded, got: {err:?}"
            );
        }

        let (addr, _seen) =
            spawn_fake_ingester(FakeReply::Status(tonic::Code::Cancelled, "other")).await;
        let client = grpc_client_for(addr);
        let ctx = RingContext::background().with_value::<PushDeadline, _>(PushDeadline(
            tokio::time::Instant::now() + Duration::from_secs(30),
        ));
        let err = push_with(&client, &ctx).await;
        let status = err
            .downcast_ref::<tonic::Status>()
            .expect("plain cancelled status");
        assert_eq!(status.code(), tonic::Code::Cancelled);
    }

    #[tokio::test]
    async fn grpc_push_client_expired_deadline_never_reaches_the_peer() {
        use mimir_distributor::distributor::PushDeadline;
        use mimir_ring::ring::replication_set_tracker::RingContext;
        let (addr, seen) =
            spawn_fake_ingester(FakeReply::Status(tonic::Code::Unavailable, "down")).await;
        let client = grpc_client_for(addr);
        let expired = RingContext::background().with_value::<PushDeadline, _>(PushDeadline(
            tokio::time::Instant::now() - Duration::from_millis(1),
        ));
        let err = push_with(&client, &expired).await;
        assert!(mimir_common::errors::error_has_context_error(
            err.as_ref(),
            mimir_common::errors::ContextError::DeadlineExceeded
        ));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            seen.lock().is_empty(),
            "expired deadline must not send a request"
        );
    }

    #[tokio::test]
    async fn grpc_push_client_cancels_an_in_flight_call_on_context_expiry() {
        use mimir_distributor::distributor::PushDeadline;
        use mimir_ring::ring::replication_set_tracker::RingContext;
        let (addr, _seen) = spawn_fake_ingester(FakeReply::Hang).await;
        let client = grpc_client_for(addr);
        let (ctx, _cancel) = RingContext::background().with_timeout(Duration::from_millis(100));
        let ctx = ctx.with_value::<PushDeadline, _>(PushDeadline(
            tokio::time::Instant::now() + Duration::from_secs(30),
        ));
        let err = push_with(&client, &ctx).await;
        assert!(
            mimir_common::errors::error_has_context_error(
                err.as_ref(),
                mimir_common::errors::ContextError::DeadlineExceeded
            ),
            "expected DeadlineExceeded, got: {err:?}"
        );
    }

    // cmdapp P1-2 / dist-am P1-3: distributor ring kv.Config defaults (collectors/ prefix,
    // memberlist) and full consul/etcd sub-config decoding.
    #[test]
    fn distributor_ring_kvstore_uses_go_defaults_and_backend_sub_config() {
        let rc = distributor_ring_config(&cfg(&["-target=distributor"], "")).unwrap();
        assert_eq!(rc.kvstore.store, "memberlist");
        assert_eq!(rc.kvstore.prefix, "collectors/");
        assert_eq!(rc.heartbeat_period, Duration::from_secs(15));
        assert_eq!(rc.heartbeat_timeout, Duration::from_secs(60));
        assert_eq!(rc.auto_forget_unhealthy_periods, 10);
        assert!(!rc.instance_id.is_empty() && rc.instance_id != "<hostname>");

        let rc = distributor_ring_config(&cfg(
            &["-target=distributor", "-distributor.ring.consul.hostname=consul:8500"],
            "distributor:\n  ring:\n    instance_availability_zone: zone-a\n    kvstore:\n      store: etcd\n      etcd:\n        endpoints: [etcd-0:2379]\n",
        ))
        .unwrap();
        assert_eq!(rc.kvstore.store, "etcd");
        assert_eq!(rc.kvstore.prefix, "collectors/");
        assert_eq!(rc.kvstore.consul.host, "consul:8500");
        assert_eq!(rc.kvstore.etcd.endpoints, vec!["etcd-0:2379".to_string()]);
        assert_eq!(rc.instance_zone, "zone-a");
    }

    // cmdapp P0-4 / P1-1 / dist-am P0-3: HA tracker KV defaults (memberlist, ha-tracker/), the
    // -distributor.ha-tracker.enable flag and consul sub-config.
    #[test]
    fn ha_tracker_config_matches_go_flags_and_defaults() {
        let ha = ha_tracker_config(&cfg(&["-target=distributor"], "")).unwrap();
        assert!(!ha.enable_ha_tracker);
        assert_eq!(ha.kvstore.store, "memberlist");
        assert_eq!(ha.kvstore.prefix, "ha-tracker/");

        let ha = ha_tracker_config(&cfg(
            &[
                "-target=distributor",
                "-distributor.ha-tracker.enable=true",
                "-distributor.ha-tracker.store=consul",
                "-distributor.ha-tracker.consul.hostname=consul.svc:8500",
            ],
            "",
        ))
        .unwrap();
        assert!(ha.enable_ha_tracker);
        assert_eq!(ha.kvstore.store, "consul");
        assert_eq!(ha.kvstore.prefix, "ha-tracker/");
        assert_eq!(ha.kvstore.consul.host, "consul.svc:8500");

        let ha = ha_tracker_config(&cfg(
            &["-target=distributor"],
            "distributor:\n  ha_tracker:\n    enable_ha_tracker: true\n",
        ))
        .unwrap();
        assert!(ha.enable_ha_tracker);
    }

    // Go passes the service context to the KV calls of the HA tracker loop, so shutdown ends them.
    #[tokio::test]
    async fn ha_tracker_service_stops_while_the_kv_store_does_not_answer() {
        use mimir_distributor::ha_tracker::{HATrackerConfig, HaTrackerLimitsConfig};
        use mimir_ring::kv::{ha_replica::ReplicaDesc, CasFn, KvClient, KvError};
        use mimir_ring::kv::{WatchKeyFn, WatchPrefixFn};
        use std::any::Any;

        #[derive(Default)]
        struct SilentCas(tokio::sync::Notify);
        impl KvClient for SilentCas {
            fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<String>, KvError>> {
                Box::pin(async { Ok(vec![]) })
            }
            fn get<'a>(
                &'a self,
                _: &'a str,
            ) -> BoxFuture<'a, Result<Option<Box<dyn Any + Send + Sync>>, KvError>> {
                Box::pin(async { Ok(None) })
            }
            fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<(), KvError>> {
                Box::pin(async { Ok(()) })
            }
            fn cas<'a>(&'a self, _: &'a str, _: CasFn) -> BoxFuture<'a, Result<(), KvError>> {
                self.0.notify_one();
                Box::pin(std::future::pending())
            }
            fn watch_key<'a>(
                &'a self,
                _: &'a str,
                _: ServiceContext,
                _: WatchKeyFn,
            ) -> BoxFuture<'a, ()> {
                Box::pin(std::future::pending())
            }
            fn watch_prefix<'a>(
                &'a self,
                _: &'a str,
                _: ServiceContext,
                _: WatchPrefixFn,
            ) -> BoxFuture<'a, ()> {
                Box::pin(std::future::pending())
            }
        }

        let kv = Arc::new(SilentCas::default());
        let tracker = Arc::new(DefaultHaTracker::new(
            HATrackerConfig::default(),
            Arc::new(HaTrackerLimitsConfig::default()),
            Arc::clone(&kv) as Arc<dyn KvClient>,
            None,
        ));
        let svc = ha_tracker_service(Arc::clone(&tracker), Duration::from_millis(10));
        let limit = Duration::from_secs(10);
        svc.start_async(ServiceContext::background()).await.unwrap();
        tokio::time::timeout(limit, svc.await_running())
            .await
            .unwrap()
            .unwrap();
        let elected = ReplicaDesc {
            replica: "r".into(),
            ..Default::default()
        };
        tracker.update_cache("u", "c", &elected);
        let now = now_ms();
        tracker
            .check_replica("u", "c", "r", now, now)
            .await
            .unwrap();
        tokio::time::timeout(limit, kv.0.notified())
            .await
            .expect("no CAS was started");
        svc.stop_async();
        tokio::time::timeout(limit, svc.await_terminated())
            .await
            .expect("shutdown waits for the KV store")
            .unwrap();
    }

    // cmdapp P1-9 / cmdapp P1-4: streaming chunks buffer flag + default, and the Kafka writer for
    // rulers with local writes.
    #[test]
    fn distributor_config_streaming_buffer_and_writer_predicate() {
        let c = build_distributor_config(&cfg(&["-target=querier"], "")).unwrap();
        assert_eq!(c.streaming_chunks_per_ingester_series_buffer_size, 256);
        assert!(!ingest_storage_writer_enabled(&cfg(
            &["-target=querier"],
            ""
        )));
        let c = build_distributor_config(&cfg(
            &[
                "-target=querier",
                "-querier.streaming-chunks-per-ingester-buffer-size=64",
            ],
            "",
        ))
        .unwrap();
        assert_eq!(c.streaming_chunks_per_ingester_series_buffer_size, 64);

        assert!(ingest_storage_writer_enabled(&cfg(&["-target=ruler"], "")));
        assert!(!ingest_storage_writer_enabled(&cfg(
            &[
                "-target=ruler",
                "-ruler.rule-evaluation-write-enabled=false"
            ],
            "",
        )));
        assert!(!ingest_storage_writer_enabled(&cfg(
            &[
                "-target=ruler",
                "-ruler.distributor.address=dns:///distributor:9095"
            ],
            "",
        )));
        assert!(ingest_storage_writer_enabled(&cfg(
            &["-target=distributor"],
            ""
        )));
    }

    fn stats(user: &str, series: u64, rate: f64) -> UserIDStats {
        UserIDStats {
            user_id: user.to_string(),
            stats: UserStats {
                ingestion_rate: rate,
                num_series: series,
                api_ingestion_rate: rate,
                rule_ingestion_rate: 0.0,
            },
        }
    }

    // A6 / dist-am P1-9: userStatsByTimeseries ordering and the encoding/json row shape.
    #[test]
    fn all_user_stats_sorted_and_encoded_like_go() {
        let mut s = vec![
            stats("query-demo", 1, 0.8666666666666667),
            stats("b", 13, 0.0),
            stats("write-demo", 13, 0.0),
        ];
        sort_user_stats(&mut s);
        assert_eq!(
            user_stats_json(&s),
            r#"[{"userID":"b","ingestionRate":0,"numSeries":13,"APIIngestionRate":0,"RuleIngestionRate":0},{"userID":"write-demo","ingestionRate":0,"numSeries":13,"APIIngestionRate":0,"RuleIngestionRate":0},{"userID":"query-demo","ingestionRate":0.8666666666666667,"numSeries":1,"APIIngestionRate":0.8666666666666667,"RuleIngestionRate":0}]"#
        );
        let html = ingester_stats_html(UNIX_EPOCH, &s[2..], 3);
        assert!(html.contains("<td>query-demo</td>\n                <td align='right'>1</td>\n                <td align='right'>0.87</td>"), "{html}");
        assert!(html.contains("which is currently set to 3</b></p>"));
        assert!(html.ends_with("    </table>\n</form>\n</body>\n</html>"));
    }

    #[test]
    fn go_json_float_and_html_escape() {
        assert_eq!(go_json_float(0.0), "0");
        assert_eq!(go_json_float(1.5), "1.5");
        assert_eq!(go_json_float(1e21), "1e+21");
        assert_eq!(go_json_float(1e-7), "1e-07");
        assert_eq!(
            go_html_escape("a+b <c> & 'd' \"e\""),
            "a&#43;b &lt;c&gt; &amp; &#39;d&#39; &#34;e&#34;"
        );
    }

    // dist-am P1-2: auth=true distributor routes reject a missing tenant (401 no org id) and too
    // many tenants (422) when multi-tenancy is enabled.
    #[test]
    fn push_routes_authenticate_like_dskit() {
        let http = DistributorHttpConfig {
            multitenancy_enabled: true,
            tenant_federation_enabled: false,
            tenant_federation_max_tenants: 0,
            otlp_translation_headers: false,
            influx_endpoint_enabled: false,
            skip_label_name_validation_header: false,
            skip_label_count_validation_header: false,
        };
        let resp = authenticate(&http, &HeaderMap::new()).expect("must reject");
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let mut h = HeaderMap::new();
        h.insert("X-Scope-OrgID", "a|b".parse().unwrap());
        assert_eq!(
            authenticate(&http, &h).unwrap().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        h.insert("X-Scope-OrgID", "a".parse().unwrap());
        assert!(authenticate(&http, &h).is_none());
        let off = DistributorHttpConfig {
            multitenancy_enabled: false,
            ..http
        };
        assert!(authenticate(&off, &HeaderMap::new()).is_none());
    }

    // dist-am P0-5: the snappy length header is read without decompressing.
    #[test]
    fn snappy_decoded_len_reads_uvarint_header() {
        assert_eq!(snappy_decoded_len(&[0x80, 0x80, 0x80, 0x40]), Some(1 << 27));
        assert_eq!(snappy_decoded_len(&[0x05, 0, 0]), Some(5));
        assert_eq!(snappy_decoded_len(&[0xff; 12]), None);
    }

    // cmdapp P0-2: the healthy-instance delegate counts feed the global rate strategies.
    #[test]
    fn health_counts_back_the_read_lifecycler() {
        let counts = DistributorHealthCounts {
            healthy: Arc::new(AtomicU32::new(3)),
            healthy_in_zone: Arc::new(AtomicU32::new(2)),
            zones: Arc::new(AtomicU32::new(2)),
        };
        assert_eq!(counts.healthy_instances_count(), 3);
        assert_eq!(counts.healthy_instances_in_zone_count(), 2);
        assert_eq!(counts.zones_count(), 2);
    }

    #[tokio::test]
    async fn push_client_sends_configured_x_cluster_metadata() {
        let md = tonic::metadata::MetadataMap::new();
        let req =
            build_ingester_push_request("tenant-a", &WriteRequest::default(), &md, "prod-cluster")
                .expect("build push request");
        assert_eq!(req.metadata().get("x-cluster").unwrap(), "prod-cluster");
        assert_eq!(req.metadata().get("x-scope-orgid").unwrap(), "tenant-a");

        let bare = build_ingester_push_request("tenant-a", &WriteRequest::default(), &md, "")
            .expect("build push request without cluster label");
        assert!(bare.metadata().get("x-cluster").is_none());

        #[derive(Clone, Default)]
        struct CaptureIngester {
            seen: Arc<parking_lot::Mutex<Vec<(Option<String>, Option<String>)>>>,
        }

        #[tonic::async_trait]
        impl mimir_proto::ingesterpb::ingester_server::Ingester for CaptureIngester {
            async fn push(
                &self,
                request: tonic::Request<WriteRequest>,
            ) -> std::result::Result<tonic::Response<WriteResponse>, tonic::Status> {
                let cluster = request
                    .metadata()
                    .get("x-cluster")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let org = request
                    .metadata()
                    .get("x-scope-orgid")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                self.seen.lock().push((cluster, org));
                Ok(tonic::Response::new(WriteResponse {}))
            }
            type QueryStreamStream = tokio_stream::wrappers::ReceiverStream<
                std::result::Result<mimir_proto::ingesterpb::QueryStreamResponse, tonic::Status>,
            >;
            async fn query_stream(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::QueryRequest>,
            ) -> std::result::Result<tonic::Response<Self::QueryStreamStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn query_exemplars(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::ExemplarQueryRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_proto::ingesterpb::ExemplarQueryResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn label_values(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelValuesRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_proto::ingesterpb::LabelValuesResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn label_names(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelNamesRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_proto::ingesterpb::LabelNamesResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn user_stats(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::UserStatsRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_proto::ingesterpb::UserStatsResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn all_user_stats(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::UserStatsRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_proto::ingesterpb::UsersStatsResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn metrics_for_label_matchers(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::MetricsForLabelMatchersRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_proto::ingesterpb::MetricsForLabelMatchersResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn metrics_metadata(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::MetricsMetadataRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_proto::ingesterpb::MetricsMetadataResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("unused"))
            }
            type LabelNamesAndValuesStream = tokio_stream::wrappers::ReceiverStream<
                std::result::Result<
                    mimir_proto::ingesterpb::LabelNamesAndValuesResponse,
                    tonic::Status,
                >,
            >;
            async fn label_names_and_values(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelNamesAndValuesRequest>,
            ) -> std::result::Result<tonic::Response<Self::LabelNamesAndValuesStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }
            type LabelValuesCardinalityStream = tokio_stream::wrappers::ReceiverStream<
                std::result::Result<
                    mimir_proto::ingesterpb::LabelValuesCardinalityResponse,
                    tonic::Status,
                >,
            >;
            async fn label_values_cardinality(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelValuesCardinalityRequest>,
            ) -> std::result::Result<
                tonic::Response<Self::LabelValuesCardinalityStream>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("unused"))
            }
            type ActiveSeriesStream = tokio_stream::wrappers::ReceiverStream<
                std::result::Result<mimir_proto::ingesterpb::ActiveSeriesResponse, tonic::Status>,
            >;
            async fn active_series(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::ActiveSeriesRequest>,
            ) -> std::result::Result<tonic::Response<Self::ActiveSeriesStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }
            type SearchLabelNamesStream = tokio_stream::wrappers::ReceiverStream<
                std::result::Result<mimir_proto::ingesterpb::SearchResultBatch, tonic::Status>,
            >;
            async fn search_label_names(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::SearchLabelNamesRequest>,
            ) -> std::result::Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }
            type SearchLabelValuesStream = tokio_stream::wrappers::ReceiverStream<
                std::result::Result<mimir_proto::ingesterpb::SearchResultBatch, tonic::Status>,
            >;
            async fn search_label_values(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::SearchLabelValuesRequest>,
            ) -> std::result::Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let svc = CaptureIngester::default();
        let seen = Arc::clone(&svc.seen);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(mimir_proto::ingesterpb::ingester_server::IngesterServer::new(svc))
                .serve_with_incoming(incoming)
                .await;
        });

        let mut client_cfg = mimir_config::IngesterClientConfig::default();
        client_cfg.grpc_client_config.cluster_validation.label = "prod-cluster".to_string();
        let pool = GrpcIngesterPushPool::new(client_cfg, String::new());
        let inst = mimir_proto::ringpb::InstanceDesc {
            addr: addr.to_string(),
            ..Default::default()
        };
        let client = pool.get_client_for_instance(&inst).await.unwrap();
        let ctx = RingContext::background();
        client
            .push(
                &ctx,
                "tenant-a",
                &WriteRequest::default(),
                &tonic::metadata::MetadataMap::new(),
            )
            .await
            .unwrap();
        srv.abort();

        let captured = seen.lock().clone();
        assert_eq!(
            captured,
            vec![(
                Some("prod-cluster".to_string()),
                Some("tenant-a".to_string())
            )]
        );
    }

    pub(super) fn test_inmemory_ingester_ring() -> IngesterRingAccess {
        let kv = mimir_ring::kv::build_kv_client::<Registry>(
            &KVStoreConfig {
                store: "inmemory".to_string(),
                prefix: "collectors/".to_string(),
                ..Default::default()
            },
            ring_desc_codec(),
            None,
            None,
        )
        .unwrap();
        let ring = Ring::with_store_and_strategy(
            RingSettings {
                heartbeat_timeout: Duration::from_secs(60),
                replication_factor: 1,
                zone_awareness_enabled: false,
                excluded_zones: Vec::new(),
                subring_cache_disabled: false,
            },
            "ingester",
            "ring",
            kv,
            Arc::new(DefaultReplicationStrategy),
            None,
        )
        .unwrap();
        IngesterRingAccess {
            ring,
            _partition_ring: None,
            _partition_lifecycler: None,
            _partition_ring_watchers: None,
        }
    }

    #[test]
    fn static_distributor_limits_apply_without_runtime_override() {
        let c = cfg(
            &[
                "-target=distributor",
                "-distributor.instance-limits.max-inflight-push-requests=77",
            ],
            "ingester:
  ring:
    kvstore:
      store: inmemory
distributor:
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
  instance_limits:
    max_ingestion_rate: 42000
    max_inflight_push_requests_bytes: 123456
",
        );
        let logger: Arc<dyn Logger> = Arc::new(mimir_common::logging::LogSink::new(
            mimir_common::logging::LogFormat::Logfmt,
            mimir_common::logging::LogLevel::Error,
            Box::new(std::io::sink()),
        ));
        let module = init(
            &c,
            Overrides::new(c.limits.clone()),
            test_inmemory_ingester_ring(),
            None,
            None,
            None,
            false,
            Arc::clone(&logger),
            &Registry::new(),
            9095,
        )
        .expect("distributor init");
        let limits = (module
            .distributor
            .cfg
            .instance_limits_fn
            .as_ref()
            .expect("instance_limits_fn"))();
        assert_eq!(limits.max_ingestion_rate, 42000.0);
        assert_eq!(limits.max_inflight_push_requests, 77);
        assert_eq!(limits.max_inflight_push_requests_bytes, 123456);

        // Also verify when a RuntimeConfigManager exists but has no distributor_limits override.
        let rt_dir = tempfile::tempdir().unwrap();
        let rt_path = rt_dir.path().join("runtime.yaml");
        std::fs::write(
            &rt_path,
            "overrides: {}
",
        )
        .unwrap();
        let rt_mgr = mimir_config::RuntimeConfigManager::new_with_options(
            mimir_config::RuntimeConfigManagerOptions {
                cfg: mimir_config::RuntimeConfigConfig {
                    file: mimir_config::StringSliceCSV(vec![rt_path
                        .to_string_lossy()
                        .into_owned()]),
                    ..Default::default()
                },
                default_limits: c.limits.clone(),
                default_ingester_limits: c.ingester.instance_limits.clone(),
                default_distributor_limits: c.distributor_instance_limits().unwrap(),
                querier_query_store_after: mimir_config::GoDuration::ZERO,
                observer: None,
                http_observer: None,
            },
        )
        .unwrap();
        let module_rt = init(
            &c,
            Overrides::new(c.limits.clone()),
            test_inmemory_ingester_ring(),
            None,
            None,
            Some(rt_mgr),
            false,
            logger,
            &Registry::new(),
            9095,
        )
        .expect("distributor init with runtime config");
        let limits_rt = (module_rt
            .distributor
            .cfg
            .instance_limits_fn
            .as_ref()
            .expect("instance_limits_fn"))();
        assert_eq!(limits_rt.max_ingestion_rate, 42000.0);
        assert_eq!(limits_rt.max_inflight_push_requests, 77);
        assert_eq!(limits_rt.max_inflight_push_requests_bytes, 123456);
    }

    #[tokio::test]
    async fn write_endpoints_reject_federated_org_id_even_with_federation_enabled() {
        use mimir_distributor::distributorpb::Distributor as _;
        use tower::ServiceExt as _;

        let c = cfg(
            &["-target=distributor"],
            "multitenancy_enabled: true
tenant_federation:
  enabled: true
  max_tenants: 10
ingester:
  ring:
    kvstore:
      store: inmemory
distributor:
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
  influx_endpoint_enabled: true
",
        );
        let logger: Arc<dyn Logger> = Arc::new(mimir_common::logging::LogSink::new(
            mimir_common::logging::LogFormat::Logfmt,
            mimir_common::logging::LogLevel::Error,
            Box::new(std::io::sink()),
        ));
        let module = init(
            &c,
            Overrides::new(c.limits.clone()),
            test_inmemory_ingester_ring(),
            None,
            None,
            None,
            false,
            logger,
            &Registry::new(),
            9095,
        )
        .expect("distributor init");
        assert!(module.http.tenant_federation_enabled);

        let app = router(&module);
        let push_req = Request::builder()
            .method("POST")
            .uri("/api/v1/push")
            .header("X-Scope-OrgID", "tenant-a|tenant-b")
            .body(Body::empty())
            .unwrap();
        let push_resp = app.clone().oneshot(push_req).await.unwrap();
        assert_eq!(
            push_resp.status(),
            StatusCode::INTERNAL_SERVER_ERROR,
            "expected 500 on /api/v1/push for federated org ID (matching Go distributor.go:2305,2378)"
        );
        assert!(
            push_resp.headers().get("retry-after").is_some(),
            "expected Retry-After header on 500 federated push error"
        );
        let push_body = axum::body::to_bytes(push_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(push_body.as_ref(), b"multiple org IDs present\n");

        // Federated Remote Write 2 push MUST include all three zero written-count headers + Retry-After + 500.
        let rw2_req = Request::builder()
            .method("POST")
            .uri("/api/v1/push")
            .header("X-Scope-OrgID", "tenant-a|tenant-b")
            .header(
                "Content-Type",
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
            )
            .body(Body::empty())
            .unwrap();
        let rw2_resp = app.clone().oneshot(rw2_req).await.unwrap();
        assert_eq!(rw2_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(rw2_resp.headers().get("retry-after").is_some());
        for hdr in [
            mimir_distributor::push::RW20_WRITTEN_SAMPLES_HEADER,
            mimir_distributor::push::RW20_WRITTEN_HISTOGRAMS_HEADER,
            mimir_distributor::push::RW20_WRITTEN_EXEMPLARS_HEADER,
        ] {
            assert_eq!(
                rw2_resp.headers().get(hdr).and_then(|v| v.to_str().ok()),
                Some("0"),
                "federated RW2 push error must carry {hdr}: 0"
            );
        }
        let rw2_body = axum::body::to_bytes(rw2_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(rw2_body.as_ref(), b"multiple org IDs present\n");

        // Malformed Content-Type MUST retain HTTP 400 precedence even with federated org ID.
        let bad_ct_req = Request::builder()
            .method("POST")
            .uri("/api/v1/push")
            .header("X-Scope-OrgID", "tenant-a|tenant-b")
            .header(
                "Content-Type",
                "application/x-protobuf;proto=\"unterminated",
            )
            .body(Body::empty())
            .unwrap();
        let bad_ct_resp = app.clone().oneshot(bad_ct_req).await.unwrap();
        assert_eq!(
            bad_ct_resp.status(),
            StatusCode::BAD_REQUEST,
            "malformed Content-Type must take HTTP 400 precedence over federated tenant 500"
        );
        assert!(
            bad_ct_resp.headers().get("retry-after").is_none(),
            "400 malformed Content-Type response must not leak Retry-After"
        );
        for name in [
            mimir_distributor::push::RW20_WRITTEN_SAMPLES_HEADER,
            mimir_distributor::push::RW20_WRITTEN_HISTOGRAMS_HEADER,
            mimir_distributor::push::RW20_WRITTEN_EXEMPLARS_HEADER,
        ] {
            assert!(
                bad_ct_resp.headers().get(name).is_none(),
                "RW1/malformed Content-Type response must not emit RW2 header {name}"
            );
        }
        let bad_ct_body = axum::body::to_bytes(bad_ct_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let bad_ct_text = String::from_utf8_lossy(&bad_ct_body);
        let lines: Vec<&str> = bad_ct_text.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "expected two ordered error lines (Content-Type diagnostic then tenant error), got: {bad_ct_text:?}"
        );
        assert_eq!(
            lines[0],
            "got application/x-protobuf;proto=\"unterminated content type; expected prometheus.WriteRequest or io.prometheus.write.v2.Request",
            "first line must be the exact Content-Type parser diagnostic"
        );
        assert_eq!(
            lines[1], "multiple org IDs present",
            "second line must be the tenant error"
        );

        for path in ["/otlp/v1/metrics", "/api/v1/push/influx/write"] {
            let req = Request::builder()
                .method("POST")
                .uri(path)
                .header("X-Scope-OrgID", "tenant-a|tenant-b")
                .body(Body::empty())
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "expected 400 on {path} for federated org ID"
            );
        }

        let grpc = grpc_service(&module).expect("distributor grpc service");
        let mut req = tonic::Request::new(WriteRequest::default());
        req.metadata_mut()
            .insert("x-scope-orgid", "tenant-a|tenant-b".parse().unwrap());
        let err = grpc.push(req).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(
            err.message().contains("multiple org IDs present"),
            "unexpected gRPC error: {}",
            err.message()
        );
    }

    const UT_YAML: &str = "ingester:
  ring:
    kvstore:
      store: inmemory
distributor:
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
usage_tracker:
  enabled: true
  instance_ring:
    kvstore:
      store: inmemory
  partition_ring:
    kvstore:
      store: inmemory
";

    fn test_usage_tracker_module(c: &MimirConfig) -> UsageTrackerModule {
        let ut_cfg = crate::targets_usage_tracker::build_config_checked(c).unwrap();
        let reg = Registry::new();
        let (instance_ring, instance_ring_service, _kv) =
            crate::targets_usage_tracker::init_instance_ring(c, &ut_cfg, None, &reg, None).unwrap();
        let (partition_ring, watcher, partition_ring_service, _kv, _editor) =
            crate::targets_usage_tracker::init_partition_ring(
                c,
                &ut_cfg,
                Arc::clone(&instance_ring),
                None,
                &reg,
                None,
            )
            .unwrap();
        UsageTrackerModule {
            tracker: None,
            service: None,
            heartbeat_timeout: ut_cfg.instance_ring.heartbeat_timeout,
            instance_ring,
            partition_ring,
            instance_ring_service,
            partition_ring_watcher: watcher,
            partition_ring_service,
        }
    }

    fn test_logger() -> Arc<dyn Logger> {
        Arc::new(mimir_common::logging::LogSink::new(
            mimir_common::logging::LogFormat::Logfmt,
            mimir_common::logging::LogLevel::Error,
            Box::new(std::io::sink()),
        ))
    }

    // P1-1: distributor.usage_tracker_client parses from YAML (incl. nested grpc) and flags.
    #[test]
    fn usage_tracker_client_config_parses_yaml_and_flags() {
        let c = usage_tracker_client_config(&cfg(&["-target=distributor"], "")).unwrap();
        assert!(!c.ignore_errors);
        assert_eq!(c.reusable_workers, 500);
        assert_eq!(c.requests_hedging_delay, Duration::from_millis(100));

        let c = usage_tracker_client_config(&cfg(
            &[
                "-target=distributor",
                "-distributor.usage-tracker-client.ignore-errors=true",
            ],
            "distributor:
  usage_tracker_client:
    reusable_workers: 7
    requests_hedging_delay: 250ms
    grpc:
      max_recv_msg_size: 1234
      health_check_grace_period: 3s
",
        ))
        .unwrap();
        assert!(c.ignore_errors);
        assert_eq!(c.reusable_workers, 7);
        assert_eq!(c.requests_hedging_delay, Duration::from_millis(250));
        assert_eq!(c.grpc.grpc.max_recv_msg_size, 1234);
        assert_eq!(c.grpc.health_check_grace_period, Duration::from_secs(3));
    }

    #[test]
    fn usage_tracker_client_config_rejects_zero_intervals() {
        for (key, flag) in [
            ("batch_delay", "batch-delay"),
            ("sync_batch_delay", "sync-batch-delay"),
            (
                "users_close_to_limit_poll_interval",
                "users-close-to-limit-poll-interval",
            ),
        ] {
            let yaml = format!("distributor:\n  usage_tracker_client:\n    {key}: 0s\n");
            let err = usage_tracker_client_config(&cfg(&["-target=distributor"], &yaml))
                .err()
                .unwrap_or_else(|| panic!("{key} = 0s must be rejected"))
                .to_string();
            assert_eq!(
                err,
                format!("-distributor.usage-tracker-client.{flag} must be greater than 0")
            );
        }
    }

    #[test]
    fn usage_tracker_client_config_fails_closed_on_unusable_grpc_tls() {
        let yaml = "distributor:
  usage_tracker_client:
    grpc:
      tls_enabled: true
      tls_ca_path: /nonexistent/usage-tracker-ca.pem
";
        let err = usage_tracker_client_config(&cfg(&["-target=distributor"], yaml))
            .err()
            .expect("unreadable CA must fail the config")
            .to_string();
        assert!(
            err.contains("invalid distributor.usage-tracker-client gRPC config"),
            "{err}"
        );
    }

    // P1-1: -usage-tracker.enabled wires the client into the distributor, disabled leaves it off.
    #[tokio::test]
    async fn init_wires_usage_tracker_client_only_when_enabled() {
        let c = cfg(&["-target=distributor"], UT_YAML);
        let ut = test_usage_tracker_module(&c);
        let module = init(
            &c,
            Overrides::new(c.limits.clone()),
            test_inmemory_ingester_ring(),
            Some(&ut),
            None,
            None,
            false,
            test_logger(),
            &Registry::new(),
            9095,
        )
        .expect("distributor init");
        assert!(module.distributor.usage_tracker.is_some());
        assert!(module.usage_tracker_client.is_some());

        let c = cfg(
            &["-target=distributor"],
            "ingester:
  ring:
    kvstore:
      store: inmemory
distributor:
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
",
        );
        let module = init(
            &c,
            Overrides::new(c.limits.clone()),
            test_inmemory_ingester_ring(),
            None,
            None,
            None,
            false,
            test_logger(),
            &Registry::new(),
            9095,
        )
        .expect("distributor init");
        assert!(module.distributor.usage_tracker.is_none());
        assert!(module.usage_tracker_client.is_none());
    }

    // Go: "usage-tracker partition ring is required".
    #[tokio::test]
    async fn init_requires_usage_tracker_module_when_enabled() {
        let c = cfg(&["-target=distributor"], UT_YAML);
        let err = init(
            &c,
            Overrides::new(c.limits.clone()),
            test_inmemory_ingester_ring(),
            None,
            None,
            None,
            false,
            test_logger(),
            &Registry::new(),
            9095,
        )
        .err()
        .expect("must fail without the usage-tracker module");
        assert!(
            err.to_string()
                .contains("usage-tracker partition ring is required"),
            "{err}"
        );
    }

    // P1-1: Distributor::push reaches the wired client from a current_thread runtime without
    // panicking, and a failing client (empty partition ring) rejects the push.
    #[tokio::test(flavor = "current_thread")]
    async fn push_invokes_usage_tracker_client_on_current_thread_runtime() {
        let c = cfg(&["-target=distributor"], UT_YAML);
        let ut = test_usage_tracker_module(&c);
        let module = init(
            &c,
            Overrides::new(c.limits.clone()),
            test_inmemory_ingester_ring(),
            Some(&ut),
            None,
            None,
            false,
            test_logger(),
            &Registry::new(),
            9095,
        )
        .expect("distributor init");
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let req = WriteRequest {
            timeseries: vec![mimir_proto::cortexpb::TimeSeries {
                labels: vec![mimir_proto::cortexpb::LabelPair {
                    name: bytes::Bytes::from_static(b"__name__"),
                    value: bytes::Bytes::from_static(b"ut_metric"),
                }],
                samples: vec![mimir_proto::cortexpb::Sample {
                    value: 1.0,
                    timestamp_ms: now_ms,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        module
            .distributor
            .set_state(DistributorServiceState::Running);
        let err = module
            .distributor
            .push_request("tenant-a", req)
            .await
            .expect_err("usage-tracker failure must reject the push");
        let msg = err.to_string();
        assert!(
            msg.contains("failed to enforce max series limit"),
            "push must fail inside the usage-tracker call, got: {msg}"
        );
        assert!(!msg.contains("panicked"), "{msg}");
    }
}

#[cfg(test)]
mod reactive_limiter_tests {
    use super::*;

    fn cfg_from_args(args: &[&str]) -> MimirConfig {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let outcome = crate::cli::parse_cli_for_run("mimir", &args);
        outcome
            .config
            .unwrap_or_else(|| panic!("{}", outcome.stderr))
    }

    #[test]
    fn distributor_reactive_limiter_defaults_match_go_distributor() {
        let c = reactive_limiter_config(&MimirConfig::default());
        assert!(!c.enabled);
        assert_eq!(c.min_limit, 2);
        assert_eq!(c.max_limit, 200);
        assert_eq!(c.initial_limit, 20);
        assert_eq!(c.initial_rejection_factor, 1.0);
        assert_eq!(c.max_rejection_factor, 2.0);
    }

    #[test]
    fn distributor_reactive_limiter_flags_reach_config() {
        let cfg = cfg_from_args(&[
            "-target=distributor",
            "-distributor.reactive-limiter.enabled=true",
            "-distributor.reactive-limiter.min-limit=3",
            "-distributor.reactive-limiter.max-limit=300",
            "-distributor.reactive-limiter.initial-limit=30",
            "-distributor.reactive-limiter.max-limit-factor=6",
            "-distributor.reactive-limiter.max-limit-factor-decay=2",
            "-distributor.reactive-limiter.min-limit-factor=1.5",
            "-distributor.reactive-limiter.recent-window-min-duration=2s",
            "-distributor.reactive-limiter.recent-window-max-duration=40s",
            "-distributor.reactive-limiter.recent-window-min-samples=60",
            "-distributor.reactive-limiter.recent-quantile=0.8",
            "-distributor.reactive-limiter.baseline-window-age=11",
            "-distributor.reactive-limiter.correlation-window=51",
            "-distributor.reactive-limiter.initial-rejection-factor=1.5",
            "-distributor.reactive-limiter.max-rejection-factor=2.5",
        ]);
        let c = reactive_limiter_config(&cfg);
        let want = mimir_config::ReactiveLimiterConfig {
            enabled: true,
            min_limit: 3,
            max_limit: 300,
            initial_limit: 30,
            max_limit_factor: 6.0,
            max_limit_factor_decay: 2.0,
            min_limit_factor: 1.5,
            recent_window_min_duration: mimir_config::GoDuration::from_secs(2),
            recent_window_max_duration: mimir_config::GoDuration::from_secs(40),
            recent_window_min_samples: 60,
            recent_quantile: 0.8,
            baseline_window_age: 11,
            correlation_window: 51,
            initial_rejection_factor: 1.5,
            max_rejection_factor: 2.5,
        };
        assert_eq!(c, want);
    }

    #[test]
    fn distributor_ring_duration_accepts_bare_zero() {
        let mut cfg = MimirConfig::default();
        cfg.load_config_from_bytes(b"distributor:\n  ring:\n    heartbeat_period: 0\n", false)
            .unwrap();
        let ring = distributor_ring_config(&cfg).unwrap();
        assert_eq!(ring.heartbeat_period, Duration::ZERO);
    }

    #[tokio::test]
    async fn ingester_push_exports_client_span_matching_wire_trace_on_ok_and_error() {
        use mimir_common::tracing::{
            ExportedSpan, PropagatorSet, SamplerKind, SpanAttrValue, TracingRuntime,
        };
        use mimir_proto::ingesterpb::ingester_server::{Ingester, IngesterServer};
        use tokio_stream::wrappers::ReceiverStream;

        struct CapturePushIngester {
            last_md: Arc<parking_lot::Mutex<HashMap<String, String>>>,
            fail: Arc<std::sync::atomic::AtomicBool>,
        }

        #[tonic::async_trait]
        impl Ingester for CapturePushIngester {
            type QueryStreamStream =
                ReceiverStream<Result<mimir_proto::ingesterpb::QueryStreamResponse, tonic::Status>>;
            type LabelNamesAndValuesStream = ReceiverStream<
                Result<mimir_proto::ingesterpb::LabelNamesAndValuesResponse, tonic::Status>,
            >;
            type LabelValuesCardinalityStream = ReceiverStream<
                Result<mimir_proto::ingesterpb::LabelValuesCardinalityResponse, tonic::Status>,
            >;
            type ActiveSeriesStream = ReceiverStream<
                Result<mimir_proto::ingesterpb::ActiveSeriesResponse, tonic::Status>,
            >;
            type SearchLabelNamesStream =
                ReceiverStream<Result<mimir_proto::ingesterpb::SearchResultBatch, tonic::Status>>;
            type SearchLabelValuesStream =
                ReceiverStream<Result<mimir_proto::ingesterpb::SearchResultBatch, tonic::Status>>;

            async fn push(
                &self,
                r: tonic::Request<WriteRequest>,
            ) -> Result<tonic::Response<WriteResponse>, tonic::Status> {
                let mut m = HashMap::new();
                for kv in r.metadata().iter() {
                    if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv {
                        if let Ok(s) = v.to_str() {
                            m.insert(k.as_str().to_string(), s.to_string());
                        }
                    }
                }
                *self.last_md.lock() = m;
                if self.fail.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(tonic::Status::resource_exhausted("rate limit"));
                }
                Ok(tonic::Response::new(WriteResponse::default()))
            }
            async fn query_stream(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::QueryRequest>,
            ) -> Result<tonic::Response<Self::QueryStreamStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn query_exemplars(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::ExemplarQueryRequest>,
            ) -> Result<
                tonic::Response<mimir_proto::ingesterpb::ExemplarQueryResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn label_values(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelValuesRequest>,
            ) -> Result<tonic::Response<mimir_proto::ingesterpb::LabelValuesResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn label_names(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelNamesRequest>,
            ) -> Result<tonic::Response<mimir_proto::ingesterpb::LabelNamesResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn user_stats(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::UserStatsRequest>,
            ) -> Result<tonic::Response<mimir_proto::ingesterpb::UserStatsResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn all_user_stats(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::UserStatsRequest>,
            ) -> Result<tonic::Response<mimir_proto::ingesterpb::UsersStatsResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn metrics_for_label_matchers(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::MetricsForLabelMatchersRequest>,
            ) -> Result<
                tonic::Response<mimir_proto::ingesterpb::MetricsForLabelMatchersResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn metrics_metadata(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::MetricsMetadataRequest>,
            ) -> Result<
                tonic::Response<mimir_proto::ingesterpb::MetricsMetadataResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn label_names_and_values(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelNamesAndValuesRequest>,
            ) -> Result<tonic::Response<Self::LabelNamesAndValuesStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn label_values_cardinality(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelValuesCardinalityRequest>,
            ) -> Result<tonic::Response<Self::LabelValuesCardinalityStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn active_series(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::ActiveSeriesRequest>,
            ) -> Result<tonic::Response<Self::ActiveSeriesStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn search_label_names(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::SearchLabelNamesRequest>,
            ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn search_label_values(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::SearchLabelValuesRequest>,
            ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("u"))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let last_md = Arc::new(parking_lot::Mutex::new(HashMap::new()));
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let svc = IngesterServer::new(CapturePushIngester {
            last_md: Arc::clone(&last_md),
            fail: Arc::clone(&fail),
        });
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let spans = Arc::new(parking_lot::Mutex::new(Vec::<ExportedSpan>::new()));
        let cap = Arc::clone(&spans);
        let rt = Arc::new(TracingRuntime {
            enabled: true,
            service_name: "mimir-distributor".to_string(),
            propagators: PropagatorSet::default(),
            sampler: SamplerKind::ParentBasedAlwaysOn,
            resource_attributes: Vec::new(),
            exporter: Some(Arc::new(move |s| cap.lock().push(s))),
        });

        let settings = grpc_client_settings(&mimir_config::IngesterClientConfig::default());
        let raw_ch = settings
            .connect(&addr.to_string())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let ch = crate::ingester_query_client::uninstrumented_ingester_channel(raw_ch, &settings);
        let client = GrpcIngesterPushClient {
            client: IngesterClient::new(ch),
            cluster_label: "prod".to_string(),
            addr: addr.to_string(),
            tracing_override: Some(Arc::clone(&rt)),
        };

        let parent = mimir_common::tracing::TraceContext {
            trace_id: [0x12; 16],
            span_id: [0x34; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("vendor=p5".to_string()),
            baggage: Some("region=west".to_string()),
        };

        // 1. Successful push
        mimir_common::tracing::with_trace_context(parent.clone(), async {
            client
                .push(
                    &mimir_ring::ring::replication_set_tracker::RingContext::background(),
                    "tenant-a",
                    &WriteRequest::default(),
                    &tonic::metadata::MetadataMap::new(),
                )
                .await
                .unwrap();
        })
        .await;
        let md_ok = last_md.lock().clone();
        assert_eq!(
            md_ok.get("x-scope-orgid").map(String::as_str),
            Some("tenant-a")
        );
        assert_eq!(md_ok.get("x-cluster").map(String::as_str), Some("prod"));
        assert_eq!(
            md_ok.get("tracestate").map(String::as_str),
            Some("vendor=p5")
        );
        assert_eq!(
            md_ok.get("baggage").map(String::as_str),
            Some("region=west")
        );
        let wire_tp =
            mimir_common::tracing::parse_traceparent(md_ok.get("traceparent").unwrap()).unwrap();
        assert_eq!(wire_tp.trace_id, parent.trace_id);
        assert_ne!(wire_tp.span_id, parent.span_id);
        let wire_utid = mimir_common::tracing::parse_uber_trace_id(
            md_ok
                .get("uber-trace-id")
                .expect("Jaeger uber-trace-id must be forwarded"),
        )
        .unwrap();
        assert_eq!(wire_utid.trace_id, parent.trace_id);
        assert_eq!(wire_utid.span_id, wire_tp.span_id);
        assert!(wire_utid.sampled);
        let s_ok = spans.lock()[0].clone();
        assert_eq!(s_ok.span_id, wire_tp.span_id);
        assert_eq!(s_ok.parent_span_id, Some(parent.span_id));
        assert_eq!(s_ok.name, "cortex.Ingester/Push");
        assert_eq!(s_ok.trace_state(), Some("vendor=p5"));
        assert!(!s_ok.status_error);

        // 2. Failing push (RESOURCE_EXHAUSTED)
        fail.store(true, std::sync::atomic::Ordering::Release);
        let err = mimir_common::tracing::with_trace_context(parent.clone(), async {
            client
                .push(
                    &mimir_ring::ring::replication_set_tracker::RingContext::background(),
                    "tenant-a",
                    &WriteRequest::default(),
                    &tonic::metadata::MetadataMap::new(),
                )
                .await
        });
        assert!(err.await.is_err());
        let s_err = spans.lock()[1].clone();
        assert!(s_err.status_error);
        assert!(s_err.attributes.iter().any(|a| {
            a.key == "rpc.response.status_code"
                && a.value == SpanAttrValue::String("RESOURCE_EXHAUSTED".to_string())
        }));
        srv.abort();
    }

    #[tokio::test]
    async fn push_pool_tls_handshake_error_includes_ingester_id_and_specific_tls_cause() {
        use tokio::io::AsyncWriteExt as _;

        // Keep listener bound deterministically (no port-reuse race) and send invalid TLS bytes
        // so the client's TLS handshake fails with an explicit TLS protocol error.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let _ = sock
                    .write_all(b"HTTP/1.1 400 Plaintext Not TLS\r\n\r\n")
                    .await;
                let _ = sock.shutdown().await;
            }
        });

        let mut cfg = mimir_config::IngesterClientConfig::default();
        cfg.grpc_client_config.tls_enabled = true;
        cfg.grpc_client_config.tls_insecure_skip_verify = true;
        let pool = GrpcIngesterPushPool::new(cfg, String::new());
        // Use an ingester ID with NO TLS keywords so the cause check cannot match the wrapper (F5).
        let inst = mimir_proto::ringpb::InstanceDesc {
            id: "ing-peer-0".to_string(),
            addr: addr.to_string(),
            ..Default::default()
        };
        let err = match pool.get_client_for_instance(&inst).await {
            Ok(_) => panic!("TLS connect against plaintext peer must fail"),
            Err(e) => e,
        };
        let msg = err.to_string();
        let cause = msg
            .strip_prefix("failed pushing to ingester ing-peer-0: ")
            .unwrap_or_else(|| panic!("TLS failure must include ingester id wrapper, got: {msg}"));
        let cause_lower = cause.to_ascii_lowercase();
        assert_ne!(
            cause_lower.trim(),
            "transport error",
            "TLS failure must include nested error chain, not bare transport error: {msg}"
        );
        assert!(
            cause_lower.contains("tls")
                || cause_lower.contains("invalid")
                || cause_lower.contains("corrupt")
                || cause_lower.contains("handshake")
                || cause_lower.contains("unexpected eof")
                || cause_lower.contains("record"),
            "nested cause after wrapper must describe the plaintext TLS handshake error, got: {cause:?}"
        );
        let _ = peer.await;
    }

    #[tokio::test]
    async fn push_pool_health_checks_grace_replacement_stale_and_nonblocking_distributor_shutdown()
    {
        use http_body_util::BodyExt as _;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        type PushProbeBarrier =
            Arc<parking_lot::Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>>;

        #[derive(Clone)]
        struct BarrierHealthSvc {
            serving: Arc<AtomicBool>,
            calls: Arc<AtomicUsize>,
            barrier: PushProbeBarrier,
        }

        impl tower::Service<http::Request<tonic::body::BoxBody>> for BarrierHealthSvc {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = std::convert::Infallible;
            type Future = std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
            >;

            fn poll_ready(
                &mut self,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<(), Self::Error>> {
                std::task::Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
                let serving = Arc::clone(&self.serving);
                let calls = Arc::clone(&self.calls);
                let barrier = self.barrier.lock().take();
                Box::pin(async move {
                    assert_eq!(
                        req.uri().path(),
                        "/grpc.health.v1.Health/Check",
                        "push pool health check must target /grpc.health.v1.Health/Check"
                    );
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    assert!(body.len() >= 5, "missing gRPC frame header");
                    let frame_len =
                        u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
                    assert_eq!(body.len(), 5 + frame_len, "gRPC frame length mismatch");
                    let decoded: crate::grpc::HealthCheckRequest =
                        prost::Message::decode(&body[5..]).expect("valid HealthCheckRequest");
                    assert_eq!(decoded.service, "");
                    calls.fetch_add(1, Ordering::AcqRel);
                    if let Some((started, release)) = barrier {
                        started.notify_one();
                        release.notified().await;
                    }
                    let status_val = if serving.load(Ordering::Acquire) {
                        1
                    } else {
                        2
                    };
                    let resp_msg = crate::grpc::HealthCheckResponse { status: status_val };
                    let mut payload = Vec::new();
                    prost::Message::encode(&resp_msg, &mut payload).unwrap();
                    let mut framed = Vec::with_capacity(5 + payload.len());
                    framed.push(0);
                    framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    framed.extend_from_slice(&payload);
                    Ok(http::Response::builder()
                        .status(200)
                        .header("content-type", "application/grpc")
                        .header("grpc-status", "0")
                        .body(tonic::body::boxed(http_body_util::Full::new(
                            bytes::Bytes::from(framed),
                        )))
                        .unwrap())
                })
            }
        }

        impl tonic::server::NamedService for BarrierHealthSvc {
            const NAME: &'static str = "grpc.health.v1.Health";
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = Arc::new(AtomicBool::new(true));
        let calls = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(parking_lot::Mutex::new(None));
        let svc = BarrierHealthSvc {
            serving: Arc::clone(&serving),
            calls: Arc::clone(&calls),
            barrier: Arc::clone(&barrier),
        };
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let pool = Arc::new(GrpcIngesterPushPool::new(
            mimir_config::IngesterClientConfig::default(),
            String::new(),
        ));
        let inst = mimir_proto::ringpb::InstanceDesc {
            id: "ing-push-hc".to_string(),
            addr: addr.to_string(),
            ..Default::default()
        };
        let _client = pool.get_client_for_instance(&inst).await.unwrap();
        assert_eq!(pool.len(), 1);

        let logger = mimir_common::logging::LogSink::new(
            mimir_common::logging::LogFormat::Logfmt,
            mimir_common::logging::LogLevel::Error,
            Box::new(std::io::sink()),
        );
        let cfg = crate::ingester_query_client::IngesterPoolHealthConfig {
            check_interval: Duration::from_millis(50),
            health_check_enabled: true,
            health_check_timeout: Duration::from_secs(2),
            health_check_grace_period: Duration::from_millis(120),
        };
        let addr_str = addr.to_string();
        let disc = move || Ok(vec![addr_str.clone()]);

        // Failure inside grace does not evict; recovery resets clock; sustained failure evicts.
        serving.store(false, Ordering::Release);
        pool.run_cleanup_iteration(&disc, &cfg, &logger).await;
        assert_eq!(pool.len(), 1);
        serving.store(true, Ordering::Release);
        pool.run_cleanup_iteration(&disc, &cfg, &logger).await;
        assert_eq!(pool.len(), 1);
        assert!(pool
            .clients
            .lock()
            .get(&addr.to_string())
            .unwrap()
            .first_failed_health_check
            .is_none());

        serving.store(false, Ordering::Release);
        pool.run_cleanup_iteration(&disc, &cfg, &logger).await;
        assert_eq!(pool.len(), 1);
        tokio::time::sleep(Duration::from_millis(140)).await;
        pool.run_cleanup_iteration(&disc, &cfg, &logger).await;
        assert_eq!(pool.len(), 0);

        // Stale probe behind barrier must NOT evict a healthy replacement at the same address.
        let _old = pool.get_client_for_instance(&inst).await.unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        *barrier.lock() = Some((Arc::clone(&started), Arc::clone(&release)));
        serving.store(false, Ordering::Release);
        let cfg_zero = crate::ingester_query_client::IngesterPoolHealthConfig {
            health_check_grace_period: Duration::ZERO,
            ..cfg.clone()
        };
        let pool_c = Arc::clone(&pool);
        let addr_c = addr.to_string();
        let task = tokio::spawn(async move {
            let logger = mimir_common::logging::LogSink::new(
                mimir_common::logging::LogFormat::Logfmt,
                mimir_common::logging::LogLevel::Error,
                Box::new(std::io::sink()),
            );
            let disc = move || Ok(vec![addr_c.clone()]);
            pool_c
                .run_cleanup_iteration(&disc, &cfg_zero, &logger)
                .await;
        });
        tokio::time::timeout(Duration::from_secs(2), started.notified())
            .await
            .expect("stale push probe must reach barrier");
        let old_gen = pool
            .clients
            .lock()
            .get(&addr.to_string())
            .unwrap()
            .generation;
        // Evict via real discovery removal and reacquire through normal pool API (F19).
        let cfg_evict = crate::ingester_query_client::IngesterPoolHealthConfig {
            health_check_enabled: false,
            ..cfg.clone()
        };
        let disc_evict = || Ok(Vec::new());
        pool.run_cleanup_iteration(&disc_evict, &cfg_evict, &logger)
            .await;
        assert_eq!(pool.len(), 0);
        let _reacquired = pool.get_client_for_instance(&inst).await.unwrap();
        let replacement_gen = pool
            .clients
            .lock()
            .get(&addr.to_string())
            .unwrap()
            .generation;
        assert_ne!(
            replacement_gen, old_gen,
            "reacquisition must allocate fresh generation"
        );
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("stale push cleanup task must finish")
            .unwrap();
        {
            let guard = pool.clients.lock();
            let entry = guard
                .get(&addr.to_string())
                .expect("reacquired push client must survive stale probe");
            assert_eq!(entry.generation, replacement_gen);
            assert!(entry.first_failed_health_check.is_none());
        }

        // Remove healthy address from discovery with probes disabled -> stale eviction.
        let cfg_no_hc = crate::ingester_query_client::IngesterPoolHealthConfig {
            health_check_enabled: false,
            ..cfg
        };
        let disc_empty = || Ok(Vec::new());
        pool.run_cleanup_iteration(&disc_empty, &cfg_no_hc, &logger)
            .await;
        assert_eq!(pool.len(), 0);

        srv.abort();
    }

    #[tokio::test]
    async fn run_blocking_handler_propagates_trace_and_baggage_across_blocking_pool() {
        let tc = mimir_common::tracing::TraceContext {
            trace_id: [0x61; 16],
            span_id: [0x72; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("vendor=otlp".to_string()),
            baggage: Some("env=blocking".to_string()),
        };
        let captured = Arc::new(parking_lot::Mutex::new(None));
        let cap_cb = Arc::clone(&captured);
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/otlp/v1/metrics")
            .body(Vec::new())
            .unwrap();
        let (parts, body) = req.into_parts();
        let resp = mimir_common::tracing::with_trace_context(tc.clone(), async {
            run_blocking_handler(
                move |_r| {
                    *cap_cb.lock() = mimir_common::tracing::current_propagation_context();
                    axum::http::Response::builder()
                        .status(200)
                        .body(Vec::new())
                        .unwrap()
                },
                parts,
                body,
            )
            .await
        })
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(captured.lock().clone(), Some(tc));
    }

    #[tokio::test]
    async fn distributor_service_background_cleanup_probes_and_shuts_down_despite_stalled_peer() {
        use http_body_util::BodyExt as _;
        use mimir_common::services::{Service as _, ServiceContext};

        use std::sync::atomic::{AtomicUsize, Ordering};

        type Gate =
            Arc<parking_lot::Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>>;

        #[derive(Clone)]
        struct GatedHealthSvc {
            calls: Arc<AtomicUsize>,
            gate: Gate,
        }

        impl tower::Service<http::Request<tonic::body::BoxBody>> for GatedHealthSvc {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = std::convert::Infallible;
            type Future = std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
            >;
            fn poll_ready(
                &mut self,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<(), Self::Error>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
                let calls = Arc::clone(&self.calls);
                let gate = Arc::clone(&self.gate);
                Box::pin(async move {
                    assert_eq!(req.uri().path(), "/grpc.health.v1.Health/Check");
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    assert!(body.len() >= 5, "missing gRPC frame header");
                    let frame_len =
                        u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
                    assert_eq!(body.len(), 5 + frame_len, "gRPC frame length mismatch");
                    let decoded: crate::grpc::HealthCheckRequest =
                        prost::Message::decode(&body[5..]).expect("valid HealthCheckRequest");
                    assert_eq!(decoded.service, "");
                    calls.fetch_add(1, Ordering::AcqRel);
                    let maybe_gate = gate.lock().clone();
                    if let Some((started, release)) = maybe_gate {
                        started.notify_waiters();
                        release.notified().await;
                    }
                    let resp_msg = crate::grpc::HealthCheckResponse { status: 1 };
                    let mut payload = Vec::new();
                    prost::Message::encode(&resp_msg, &mut payload).unwrap();
                    let mut framed = Vec::with_capacity(5 + payload.len());
                    framed.push(0);
                    framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    framed.extend_from_slice(&payload);
                    Ok(http::Response::builder()
                        .status(200)
                        .header("content-type", "application/grpc")
                        .header("grpc-status", "0")
                        .body(tonic::body::boxed(http_body_util::Full::new(
                            bytes::Bytes::from(framed),
                        )))
                        .unwrap())
                })
            }
        }
        impl tonic::server::NamedService for GatedHealthSvc {
            const NAME: &'static str = "grpc.health.v1.Health";
        }

        // Start TWO distinguishable health servers: one populated ONLY in push_pool,
        // one populated ONLY in query_client_pool (F3/F4/F6/F21).
        let push_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let push_addr = push_listener.local_addr().unwrap();
        let push_calls = Arc::new(AtomicUsize::new(0));
        let push_gate: Gate = Arc::new(parking_lot::Mutex::new(None));
        let push_svc = GatedHealthSvc {
            calls: Arc::clone(&push_calls),
            gate: Arc::clone(&push_gate),
        };
        let push_srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(push_svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                    push_listener,
                ))
                .await;
        });

        let query_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let query_addr = query_listener.local_addr().unwrap();
        let query_calls = Arc::new(AtomicUsize::new(0));
        let query_gate: Gate = Arc::new(parking_lot::Mutex::new(None));
        let query_svc = GatedHealthSvc {
            calls: Arc::clone(&query_calls),
            gate: Arc::clone(&query_gate),
        };
        let query_srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(query_svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                    query_listener,
                ))
                .await;
        });

        let c = super::tests::cfg(
            &["-target=querier"],
            "ingester:
  ring:
    kvstore:
      store: inmemory
distributor:
  remote_timeout: 5s
  pool:
    client_cleanup_period: 50ms
    health_check_ingesters: true
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
",
        );
        let logger: Arc<dyn Logger> = Arc::new(mimir_common::logging::LogSink::new(
            mimir_common::logging::LogFormat::Logfmt,
            mimir_common::logging::LogLevel::Error,
            Box::new(std::io::sink()),
        ));
        let ring_access = super::tests::test_inmemory_ingester_ring();
        let push_inst = mimir_proto::ringpb::InstanceDesc {
            id: "ing-push".to_string(),
            addr: push_addr.to_string(),
            state: mimir_proto::ringpb::InstanceState::Active as i32,
            timestamp: chrono::Utc::now().timestamp(),
            tokens: vec![1],
            ..Default::default()
        };
        let query_inst = mimir_proto::ringpb::InstanceDesc {
            id: "ing-query".to_string(),
            addr: query_addr.to_string(),
            state: mimir_proto::ringpb::InstanceState::Active as i32,
            timestamp: chrono::Utc::now().timestamp(),
            tokens: vec![2],
            ..Default::default()
        };
        let mut ring_desc = mimir_proto::ringpb::Desc::default();
        ring_desc
            .ingesters
            .insert("ing-push".to_string(), push_inst.clone());
        ring_desc
            .ingesters
            .insert("ing-query".to_string(), query_inst.clone());
        ring_access.ring.update_ring_state(ring_desc);

        let module = init(
            &c,
            Overrides::new(c.limits.clone()),
            ring_access,
            None,
            None,
            None,
            false,
            logger,
            &Registry::new(),
            9095,
        )
        .expect("distributor init");

        let _ = module
            .distributor
            .ingester_pool
            .get_client_for_instance(&push_inst)
            .await
            .unwrap();
        let _ = module
            .distributor
            .query
            .client_pool
            .get_client_for_instance(&query_inst)
            .await
            .unwrap();

        // Phase 1: Hold push probe behind barrier BEFORE starting service;
        // query probes MUST still fire multiple successive ticks while push probe is stalled!
        let push_started = Arc::new(tokio::sync::Notify::new());
        let push_release = Arc::new(tokio::sync::Notify::new());
        *push_gate.lock() = Some((Arc::clone(&push_started), Arc::clone(&push_release)));

        module
            .service
            .start_async(ServiceContext::background())
            .await
            .unwrap();
        module
            .service
            .await_running_ctx(ServiceContext::background())
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(3), push_started.notified())
            .await
            .expect("push probe must reach barrier");
        let q0 = query_calls.load(Ordering::Acquire);
        let q_deadline = std::time::Instant::now() + Duration::from_secs(3);
        while query_calls.load(Ordering::Acquire) < q0 + 2 {
            assert!(
                std::time::Instant::now() < q_deadline,
                "stalled push probe must NOT delay query-pool health probes"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        *push_gate.lock() = None;
        push_release.notify_waiters();

        // Phase 2: Hold query probe behind barrier;
        // push probes MUST continue ticking on their own cadence while query probe is stalled!
        let query_started = Arc::new(tokio::sync::Notify::new());
        let query_release = Arc::new(tokio::sync::Notify::new());
        *query_gate.lock() = Some((Arc::clone(&query_started), Arc::clone(&query_release)));
        tokio::time::timeout(Duration::from_secs(3), query_started.notified())
            .await
            .expect("query probe must reach barrier");
        let p0 = push_calls.load(Ordering::Acquire);
        let p_deadline = std::time::Instant::now() + Duration::from_secs(3);
        while push_calls.load(Ordering::Acquire) < p0 + 2 {
            assert!(
                std::time::Instant::now() < p_deadline,
                "stalled query probe must NOT delay push-pool health probes"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        // Phase 3 (F21): Stop distributor WHILE query probe is STILL held behind its barrier,
        // and await termination BEFORE releasing the barrier (deterministic, no subsecond wall-clock check).
        module.service.stop_async();
        tokio::time::timeout(
            Duration::from_secs(5),
            module
                .service
                .await_terminated_ctx(ServiceContext::background()),
        )
        .await
        .expect("distributor shutdown must terminate while health probe is held behind barrier")
        .unwrap();

        *query_gate.lock() = None;
        query_release.notify_waiters();
        push_srv.abort();
        query_srv.abort();
    }

    #[tokio::test]
    async fn push_pool_emits_request_duration_and_transferred_bytes_metrics_on_live_push() {
        use mimir_proto::ingesterpb::ingester_server::{Ingester, IngesterServer};
        use tokio_stream::wrappers::ReceiverStream;

        struct OkPushIngester;

        #[tonic::async_trait]
        impl Ingester for OkPushIngester {
            type QueryStreamStream =
                ReceiverStream<Result<mimir_proto::ingesterpb::QueryStreamResponse, tonic::Status>>;
            type LabelNamesAndValuesStream = ReceiverStream<
                Result<mimir_proto::ingesterpb::LabelNamesAndValuesResponse, tonic::Status>,
            >;
            type LabelValuesCardinalityStream = ReceiverStream<
                Result<mimir_proto::ingesterpb::LabelValuesCardinalityResponse, tonic::Status>,
            >;
            type ActiveSeriesStream = ReceiverStream<
                Result<mimir_proto::ingesterpb::ActiveSeriesResponse, tonic::Status>,
            >;
            type SearchLabelNamesStream =
                ReceiverStream<Result<mimir_proto::ingesterpb::SearchResultBatch, tonic::Status>>;
            type SearchLabelValuesStream =
                ReceiverStream<Result<mimir_proto::ingesterpb::SearchResultBatch, tonic::Status>>;

            async fn push(
                &self,
                _r: tonic::Request<WriteRequest>,
            ) -> Result<tonic::Response<WriteResponse>, tonic::Status> {
                Ok(tonic::Response::new(WriteResponse::default()))
            }
            async fn query_stream(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::QueryRequest>,
            ) -> Result<tonic::Response<Self::QueryStreamStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn query_exemplars(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::ExemplarQueryRequest>,
            ) -> Result<
                tonic::Response<mimir_proto::ingesterpb::ExemplarQueryResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn label_values(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelValuesRequest>,
            ) -> Result<tonic::Response<mimir_proto::ingesterpb::LabelValuesResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn label_names(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelNamesRequest>,
            ) -> Result<tonic::Response<mimir_proto::ingesterpb::LabelNamesResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn user_stats(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::UserStatsRequest>,
            ) -> Result<tonic::Response<mimir_proto::ingesterpb::UserStatsResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn all_user_stats(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::UserStatsRequest>,
            ) -> Result<tonic::Response<mimir_proto::ingesterpb::UsersStatsResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn metrics_for_label_matchers(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::MetricsForLabelMatchersRequest>,
            ) -> Result<
                tonic::Response<mimir_proto::ingesterpb::MetricsForLabelMatchersResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn metrics_metadata(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::MetricsMetadataRequest>,
            ) -> Result<
                tonic::Response<mimir_proto::ingesterpb::MetricsMetadataResponse>,
                tonic::Status,
            > {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn label_names_and_values(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelNamesAndValuesRequest>,
            ) -> Result<tonic::Response<Self::LabelNamesAndValuesStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn label_values_cardinality(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::LabelValuesCardinalityRequest>,
            ) -> Result<tonic::Response<Self::LabelValuesCardinalityStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn active_series(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::ActiveSeriesRequest>,
            ) -> Result<tonic::Response<Self::ActiveSeriesStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn search_label_names(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::SearchLabelNamesRequest>,
            ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("u"))
            }
            async fn search_label_values(
                &self,
                _: tonic::Request<mimir_proto::ingesterpb::SearchLabelValuesRequest>,
            ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("u"))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(IngesterServer::new(OkPushIngester))
                .serve_with_incoming(incoming)
                .await;
        });

        let reg = Registry::new();
        let duration = prometheus::HistogramVec::new(
            prometheus::HistogramOpts::new(
                "cortex_ingester_client_request_duration_seconds",
                "test duration",
            ),
            &["operation", "status_code"],
        )
        .unwrap();
        let transferred = prometheus::CounterVec::new(
            prometheus::Opts::new(
                "cortex_ingester_client_transferred_bytes_total",
                "test bytes",
            ),
            &["ingester_zone"],
        )
        .unwrap();
        reg.register(Box::new(duration.clone())).unwrap();
        reg.register(Box::new(transferred.clone())).unwrap();

        let pool =
            GrpcIngesterPushPool::new(mimir_config::IngesterClientConfig::default(), String::new());
        assert!(pool.attach_client_metrics(
            mimir_distributor::distributor::IngesterClientMetrics {
                request_duration: Some(duration.clone()),
                transferred_bytes: Some(transferred.clone()),
                ingester_clients: None,
                ingester_client_tracker: Default::default(),
            }
        ));

        let inst = mimir_proto::ringpb::InstanceDesc {
            id: "ing-push-metrics".to_string(),
            addr: addr.to_string(),
            zone: "zone-push".to_string(),
            ..Default::default()
        };
        let client = pool.get_client_for_instance(&inst).await.unwrap();
        let req = WriteRequest {
            timeseries: vec![mimir_proto::cortexpb::TimeSeries {
                labels: vec![mimir_proto::cortexpb::LabelPair {
                    name: bytes::Bytes::from_static(b"__name__"),
                    value: bytes::Bytes::from_static(b"push_pool_metric_test"),
                }],
                samples: vec![mimir_proto::cortexpb::Sample {
                    value: 1.0,
                    timestamp_ms: 1_700_000_000_000,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let ctx = mimir_ring::ring::replication_set_tracker::RingContext::background();
        client
            .push(&ctx, "tenant-a", &req, &tonic::metadata::MetadataMap::new())
            .await
            .unwrap();

        assert_eq!(
            duration
                .with_label_values(&["/cortex.Ingester/Push", "OK"])
                .get_sample_count(),
            1,
            "GrpcIngesterPushPool must record cortex_ingester_client_request_duration_seconds"
        );
        assert!(
            transferred.with_label_values(&["zone-push"]).get() > 0.0,
            "GrpcIngesterPushPool must record cortex_ingester_client_transferred_bytes_total"
        );

        srv.abort();
    }

    #[tokio::test]
    async fn live_rw1_unmodified_negative_zero_preserves_wire_sign_bit_via_prealloc_passthrough() {
        use axum::body::Body;
        use http_body_util::BodyExt as _;
        use mimir_distributor::distributor::{
            Config as DistributorConfig, Distributor, IngesterPushPool, PushRing,
        };
        use mimir_distributor::http_server::{router, HttpPushHandler};
        use mimir_distributor::push::PushMetrics;
        use mimir_ring::ring::replication_set_tracker::BoxDynError;
        use tower::ServiceExt as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured_bodies: Arc<parking_lot::Mutex<Vec<Vec<u8>>>> =
            Arc::new(parking_lot::Mutex::new(Vec::new()));
        let cap = Arc::clone(&captured_bodies);
        let srv = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let cap = Arc::clone(&cap);
                tokio::spawn(async move {
                    let svc = hyper::service::service_fn(
                        move |req: http::Request<hyper::body::Incoming>| {
                            let cap = Arc::clone(&cap);
                            async move {
                                let raw = req.into_body().collect().await.unwrap().to_bytes();
                                if raw.len() >= 5 {
                                    cap.lock().push(raw[5..].to_vec());
                                }
                                let resp = http::Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .header("grpc-status", "0")
                                    .body(http_body_util::Full::new(bytes::Bytes::from_static(&[
                                        0, 0, 0, 0, 0,
                                    ])))
                                    .unwrap();
                                Ok::<_, std::convert::Infallible>(resp)
                            }
                        },
                    );
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), svc)
                    .await;
                });
            }
        });

        struct SingleClientPool(Arc<dyn mimir_distributor::distributor::IngesterPushClient>);
        impl IngesterPushPool for SingleClientPool {
            fn get_client_for_instance<'a>(
                &'a self,
                _instance: &'a mimir_proto::ringpb::InstanceDesc,
            ) -> futures::future::BoxFuture<
                'a,
                Result<Arc<dyn mimir_distributor::distributor::IngesterPushClient>, BoxDynError>,
            > {
                let c = Arc::clone(&self.0);
                Box::pin(async move { Ok(c) })
            }
        }

        struct SingleActiveRing(mimir_proto::ringpb::InstanceDesc);
        impl PushRing for SingleActiveRing {
            fn get_replication_set(
                &self,
                _key: u32,
                _op: mimir_ring::ring::replication_strategy::Operation,
            ) -> Result<
                mimir_ring::ring::replication_strategy::ReplicationSet,
                mimir_ring::ring::RingError,
            > {
                Ok(mimir_ring::ring::replication_strategy::ReplicationSet {
                    instances: vec![self.0.clone()],
                    max_errors: 0,
                    max_unavailable_zones: 0,
                    zone_awareness_enabled: false,
                    partition_id: 0,
                })
            }
            fn replication_factor(&self) -> usize {
                1
            }
            fn instances_count(&self) -> usize {
                1
            }
            fn shuffle_shard(
                self: Arc<Self>,
                _identifier: &str,
                _size: usize,
            ) -> Arc<dyn PushRing> {
                self
            }
        }

        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        let settings = mimir_common::grpc::GrpcClientSettings {
            max_recv_msg_size: usize::MAX,
            max_send_msg_size: usize::MAX,
            grpc_compression: String::new(),
            ..Default::default()
        };
        let push_client: Arc<dyn mimir_distributor::distributor::IngesterPushClient> =
            Arc::new(GrpcIngesterPushClient {
                client: IngesterClient::new(
                    crate::ingester_query_client::uninstrumented_ingester_channel(
                        channel, &settings,
                    ),
                ),
                cluster_label: String::new(),
                addr: addr.to_string(),
                tracing_override: None,
            });
        let pool: Arc<dyn IngesterPushPool> = Arc::new(SingleClientPool(push_client));

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let neg_zero_sample_bytes = {
            let mut s = Vec::new();
            s.push(0x09);
            s.extend_from_slice(&(-0.0_f64).to_le_bytes());
            s.push(0x10);
            prost::encoding::encode_varint(now_ms as u64, &mut s);
            s
        };
        let encode_series = |labels: &[(&str, &str)]| -> Vec<u8> {
            let mut ts = Vec::new();
            for &(k, v) in labels {
                let lp = mimir_proto::cortexpb::LabelPair::from_strs(k, v);
                let mut b = Vec::new();
                prost::Message::encode(&lp, &mut b).unwrap();
                ts.push(0x0a);
                prost::encoding::encode_varint(b.len() as u64, &mut ts);
                ts.extend_from_slice(&b);
            }
            ts.push(0x12);
            prost::encoding::encode_varint(neg_zero_sample_bytes.len() as u64, &mut ts);
            ts.extend_from_slice(&neg_zero_sample_bytes);
            ts
        };
        let encode_rw1 = |series: &[Vec<u8>]| -> Vec<u8> {
            let mut wr = Vec::new();
            for ts in series {
                wr.push(0x0a);
                prost::encoding::encode_varint(ts.len() as u64, &mut wr);
                wr.extend_from_slice(ts);
            }
            snap::raw::Encoder::new().compress_vec(&wr).unwrap()
        };
        let long_env = "prefix_value_0123456789_0123456789_0123456789_0123456789_0123456789_0123456789_0123456789_end";
        assert!(long_env.len() > mimir_config::LABEL_VALUE_HASH_LEN + 10);
        let snappy_body = encode_rw1(&[encode_series(&[
            ("__name__", "wt_neg_zero"),
            ("drop_me", "gone"),
            ("env", long_env),
        ])]);
        let neg_zero_pattern: [u8; 9] = [0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80];

        let run_case = |limits: mimir_config::LimitsConfig, caching: Option<bool>| {
            let pool = Arc::clone(&pool);
            let snappy_body = snappy_body.clone();
            let captured_bodies = Arc::clone(&captured_bodies);
            async move {
                captured_bodies.lock().clear();
                let mut dist_cfg = DistributorConfig::default();
                dist_cfg.timeseries_unmarshal_caching_optimization_enabled = caching;
                let ring: Arc<dyn PushRing> =
                    Arc::new(SingleActiveRing(mimir_proto::ringpb::InstanceDesc {
                        id: "ing-1".to_string(),
                        addr: addr.to_string(),
                        state: mimir_proto::ringpb::InstanceState::Active as i32,
                        ..Default::default()
                    }));
                let dist = Arc::new(
                    Distributor::builder(
                        dist_cfg,
                        Arc::new(mimir_config::Overrides::new(limits)),
                        ring,
                        pool,
                    )
                    .build(),
                );
                let handler = HttpPushHandler {
                    distributor: Arc::clone(&dist),
                    metrics: Arc::new(PushMetrics::new(None)),
                    retry: Default::default(),
                    max_request_size: 1 << 20,
                    allow_skip_label_name_validation: false,
                    allow_skip_label_count_validation: false,
                };
                let app = router(handler);
                let req = http::Request::builder()
                    .method("POST")
                    .uri("/api/v1/push")
                    .header("x-scope-orgid", "tenant-prealloc")
                    .header("content-type", "application/x-protobuf")
                    .header("content-encoding", "snappy")
                    .body(Body::from(snappy_body))
                    .unwrap();
                let resp = app.oneshot(req).await.unwrap();
                assert_eq!(resp.status(), http::StatusCode::OK);
                let wire = captured_bodies.lock().pop().expect("ingester Push body");
                let has_neg_zero = wire
                    .windows(neg_zero_pattern.len())
                    .any(|w| w == neg_zero_pattern);
                let decoded = <mimir_proto::cortexpb::WriteRequest as prost::Message>::decode(
                    wire.as_slice(),
                )
                .expect("outbound Push wire must decode cleanly");
                assert!(
                    !decoded.timeseries.is_empty(),
                    "outbound Push must be non-empty"
                );
                (has_neg_zero, decoded)
            }
        };

        // 1. Unmodified RW1 with exemplars enabled (> 0) and caching enabled -> MUST preserve -0.0 sign bit on wire!
        let mut l_prealloc = mimir_config::LimitsConfig::default();
        l_prealloc.max_global_exemplars_per_user = 1000;
        let (has_nz, decoded) = run_case(l_prealloc.clone(), Some(true)).await;
        assert!(
            has_nz,
            "unmodified RW1 push must preserve raw -0.0 field 1 wire bytes via PreallocTimeseries passthrough"
        );
        assert_eq!(decoded.timeseries.len(), 1);

        // 2. -timeseries-unmarshal-caching-optimization-enabled=false -> MUST NOT retain raw bytes!
        let (has_nz, decoded) = run_case(l_prealloc.clone(), Some(false)).await;
        assert!(
            !has_nz,
            "disabling timeseries_unmarshal_caching_optimization_enabled must omit raw -0.0 field 1"
        );
        assert_eq!(decoded.timeseries.len(), 1);

        // Verify build_distributor_config propagates the CLI flag value.
        let mut flag_cfg = MimirConfig::default();
        flag_cfg.timeseries_unmarshal_caching_optimization_enabled = false;
        assert_eq!(
            build_distributor_config(&flag_cfg)
                .unwrap()
                .timeseries_unmarshal_caching_optimization_enabled,
            Some(false)
        );

        // 3. max_global_exemplars_per_user == 0 -> Go calls ClearExemplars() -> fresh marshal omits field 1!
        let mut l_no_ex = mimir_config::LimitsConfig::default();
        l_no_ex.max_global_exemplars_per_user = 0;
        let (has_nz, decoded) = run_case(l_no_ex, Some(true)).await;
        assert!(
            !has_nz,
            "max_global_exemplars_per_user=0 must invalidate prealloc cache and omit field 1"
        );
        assert_eq!(decoded.timeseries.len(), 1);

        // 4. metric_relabel_configs active -> Go calls SetLabels() -> fresh marshal omits field 1!
        let mut l_relabel = mimir_config::LimitsConfig::default();
        l_relabel.max_global_exemplars_per_user = 1000;
        l_relabel.metric_relabel_configs = vec![mimir_config::MetricRelabelConfig {
            action: Some("keep".to_string()),
            source_labels: vec!["__name__".to_string()],
            regex: Some(".*".to_string()),
            ..Default::default()
        }];
        let (has_nz, decoded) = run_case(l_relabel, Some(true)).await;
        assert!(
            !has_nz,
            "metric_relabel_configs must invalidate prealloc cache and omit field 1"
        );
        assert_eq!(decoded.timeseries.len(), 1);

        // 5a. Label validation Truncate (prefix+hash) -> MUST invalidate raw bytes AND send exact prefix+hash value on wire!
        let max_len = mimir_config::LABEL_VALUE_HASH_LEN + 9;
        let expected_hash = mimir_distributor::validate::hash_label_value(long_env.as_bytes());
        let expected_trunc = format!("{}{}", &long_env[..9], expected_hash);
        let mut l_trunc = mimir_config::LimitsConfig::default();
        l_trunc.max_global_exemplars_per_user = 1000;
        l_trunc.max_label_value_length = max_len as i64;
        l_trunc.label_value_length_over_limit_strategy =
            mimir_config::LabelValueLengthOverLimitStrategy::Truncate;
        let (has_nz, decoded) = run_case(l_trunc, Some(true)).await;
        assert!(
            !has_nz,
            "label validation truncate must invalidate prealloc cache and omit raw -0.0 field 1"
        );
        let env_val = decoded.timeseries[0]
            .labels
            .iter()
            .find(|l| l.name.as_ref() == b"env")
            .expect("env label present")
            .value_str()
            .unwrap();
        assert_eq!(
            env_val, expected_trunc,
            "expected exact prefix+hash Truncate value on wire"
        );

        // 5b. Label validation Drop (hash-only) -> MUST invalidate raw bytes AND send exact hash-only value on wire!
        let mut l_val_drop = mimir_config::LimitsConfig::default();
        l_val_drop.max_global_exemplars_per_user = 1000;
        l_val_drop.max_label_value_length = max_len as i64;
        l_val_drop.label_value_length_over_limit_strategy =
            mimir_config::LabelValueLengthOverLimitStrategy::Drop;
        let (has_nz, decoded) = run_case(l_val_drop, Some(true)).await;
        assert!(
            !has_nz,
            "label validation drop must invalidate prealloc cache and omit raw -0.0 field 1"
        );
        let env_val = decoded.timeseries[0]
            .labels
            .iter()
            .find(|l| l.name.as_ref() == b"env")
            .expect("env label present")
            .value_str()
            .unwrap();
        assert_eq!(
            env_val, expected_hash,
            "expected exact hash-only Drop value on wire"
        );

        // 6. drop_labels drops a label -> MUST invalidate raw bytes AND omit the dropped label on wire!
        let mut l_drop = mimir_config::LimitsConfig::default();
        l_drop.max_global_exemplars_per_user = 1000;
        l_drop.drop_labels = vec!["drop_me".to_string()];
        let (has_nz, decoded) = run_case(l_drop, Some(true)).await;
        assert!(
            !has_nz,
            "drop_labels must invalidate prealloc cache and omit raw -0.0 field 1"
        );
        assert!(
            !decoded.timeseries[0]
                .labels
                .iter()
                .any(|l| l.name.as_ref() == b"drop_me"),
            "drop_me label must be absent on wire"
        );

        srv.abort();
    }

    #[test]
    fn blocking_push_callback_owns_cleanup_while_rpc_finishes() {
        use std::sync::atomic::Ordering;
        use std::sync::Barrier;

        use mimir_distributor::distributor_test_support::{prepare, PrepConfig};

        struct BlockingClient {
            started: Arc<Barrier>,
            release: Arc<Barrier>,
        }
        impl mimir_distributor::distributor::IngesterPushClient for BlockingClient {
            fn push<'a>(
                &'a self,
                _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _user_id: &'a str,
                _req: &'a WriteRequest,
                _metadata: &'a tonic::metadata::MetadataMap,
            ) -> futures::future::BoxFuture<
                'a,
                Result<WriteResponse, mimir_ring::ring::replication_set_tracker::BoxDynError>,
            > {
                self.started.wait();
                self.release.wait();
                Box::pin(async { Ok(WriteResponse::default()) })
            }
        }
        struct BlockingPool {
            client: Arc<BlockingClient>,
        }
        impl mimir_distributor::distributor::IngesterPushPool for BlockingPool {
            fn get_client_for_instance<'a>(
                &'a self,
                _instance: &'a mimir_proto::ringpb::InstanceDesc,
            ) -> futures::future::BoxFuture<
                'a,
                Result<
                    Arc<dyn mimir_distributor::distributor::IngesterPushClient>,
                    mimir_ring::ring::replication_set_tracker::BoxDynError,
                >,
            > {
                let client = Arc::clone(&self.client)
                    as Arc<dyn mimir_distributor::distributor::IngesterPushClient>;
                Box::pin(async move { Ok(client) })
            }
        }

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let prepared = prepare(PrepConfig::default()).remove(0);
        let mut distributor = prepared.distributor;
        let started = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        distributor.ingester_pool = Arc::new(BlockingPool {
            client: Arc::new(BlockingClient {
                started: Arc::clone(&started),
                release: Arc::clone(&release),
            }),
        });
        let distributor = Arc::new(distributor);
        let shared = mimir_distributor::distributor::SharedRequestState::new(
            mimir_distributor::distributor::RequestState::default(),
        );
        let mut state = shared.lock().clone();
        distributor.start_push_request(&mut state, 64).unwrap();
        *shared.lock() = state;

        let cleanup_guard = claim_inflight_cleanup(&distributor, Some(&shared));
        let push = blocking_push(
            Arc::clone(&distributor),
            "user".to_string(),
            rt.handle().clone(),
            Some(shared.clone()),
            cleanup_guard,
        );
        let worker = std::thread::spawn(move || {
            let mut req = mimir_distributor::otel::OtlpPushRequest {
                timeseries: vec![mimir_proto::timeseries::PreallocTimeseries {
                    timeseries: Some(Box::new(mimir_proto::timeseries::PoolTimeSeries {
                        labels: vec![
                            mimir_proto::compat::LabelAdapter::new("__name__", "blocked"),
                            mimir_proto::compat::LabelAdapter::new("job", "test"),
                        ],
                        samples: vec![mimir_proto::cortexpb::Sample {
                            value: 1.0,
                            timestamp_ms: 1,
                        }],
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            };
            let _ = push(&mut req);
        });

        started.wait();
        let state = shared.lock().clone();
        assert!(shared.handler_claimed_for_test());
        distributor.finish_push_request(&state);
        // The RPC-finished callback must see the handler's claim and leave the
        // in-flight request alone while the blocking push is still running.
        assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 1);
        assert!(
            distributor
                .inflight_push_requests_bytes
                .load(Ordering::SeqCst)
                > 0
        );

        release.wait();
        worker.join().unwrap();
        assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 0);
        assert_eq!(
            distributor
                .inflight_push_requests_bytes
                .load(Ordering::SeqCst),
            0
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn otlp_influx_handler_owns_inflight_cleanup_across_async_handoff() {
        use std::sync::atomic::Ordering;

        use mimir_distributor::distributor::{
            IngesterPushClient, RequestState, SharedRequestState,
        };
        use mimir_distributor::distributor_test_support::{prepare, PrepConfig};

        struct BlockingClient {
            started: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
        }
        impl IngesterPushClient for BlockingClient {
            fn push<'a>(
                &'a self,
                _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _user_id: &'a str,
                _req: &'a WriteRequest,
                _metadata: &'a tonic::metadata::MetadataMap,
            ) -> futures::future::BoxFuture<
                'a,
                Result<WriteResponse, mimir_ring::ring::replication_set_tracker::BoxDynError>,
            > {
                let started = Arc::clone(&self.started);
                let release = Arc::clone(&self.release);
                Box::pin(async move {
                    started.notify_one();
                    release.notified().await;
                    Ok(WriteResponse::default())
                })
            }
        }
        struct BlockingPool {
            client: Arc<BlockingClient>,
        }
        impl mimir_distributor::distributor::IngesterPushPool for BlockingPool {
            fn get_client_for_instance<'a>(
                &'a self,
                _instance: &'a mimir_proto::ringpb::InstanceDesc,
            ) -> futures::future::BoxFuture<
                'a,
                Result<
                    Arc<dyn IngesterPushClient>,
                    mimir_ring::ring::replication_set_tracker::BoxDynError,
                >,
            > {
                let client = Arc::clone(&self.client) as Arc<dyn IngesterPushClient>;
                Box::pin(async move { Ok(client) })
            }
        }

        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let mut prepared = prepare(PrepConfig::default()).remove(0);
        prepared.distributor.ingester_pool = Arc::new(BlockingPool {
            client: Arc::new(BlockingClient {
                started: Arc::clone(&started),
                release: Arc::clone(&release),
            }),
        });
        let distributor = Arc::new(prepared.distributor);
        let shared = SharedRequestState::new(RequestState::default());
        let mut state = shared.lock().clone();
        distributor.start_push_request(&mut state, 64).unwrap();
        *shared.lock() = state;

        let (release_body_tx, release_body_rx) = tokio::sync::oneshot::channel::<()>();
        let body = Body::from_stream(futures::stream::once(async move {
            let _ = release_body_rx.await;
            Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"cpu value=1 1\n"))
        }));
        let mut req = Request::builder()
            .method("POST")
            .uri("/api/v1/write/influx/write")
            .header("x-scope-orgid", "user")
            .body(body)
            .unwrap();
        req.extensions_mut().insert(shared.clone());
        let handler_d = Arc::clone(&distributor);
        let handler = tokio::spawn(async move { handle_influx(handler_d, req).await });

        // The handler runs on another worker thread; bound the wait by time,
        // not by a yield count, so a loaded CI runner cannot starve it.
        tokio::time::timeout(Duration::from_secs(5), async {
            while !shared.handler_claimed_for_test() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("handler did not claim inflight cleanup within 5s");

        // Simulate the gRPC method limiter finishing while the handler is
        // still waiting on the body. The handler owns cleanup, so counters
        // must remain until the blocking ingester push completes.
        let state = shared.lock().clone();
        distributor.finish_push_request(&state);
        assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 1);
        assert!(
            distributor
                .inflight_push_requests_bytes
                .load(Ordering::SeqCst)
                > 0
        );
        assert!(!shared.cleanup_released());

        release_body_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), started.notified())
            .await
            .expect("blocking ingester push must start");
        assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 1);
        assert!(
            distributor
                .inflight_push_requests_bytes
                .load(Ordering::SeqCst)
                > 0
        );
        assert!(!shared.cleanup_released());

        release.notify_one();
        let resp = tokio::time::timeout(Duration::from_secs(5), handler)
            .await
            .expect("handler must finish")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 0);
        assert_eq!(
            distributor
                .inflight_push_requests_bytes
                .load(Ordering::SeqCst),
            0
        );
        assert!(shared.cleanup_released());

        // Repeated gRPC-side finish is idempotent after the handler's guard
        // has released the counters.
        let state = shared.lock().clone();
        distributor.finish_push_request(&state);
        assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 0);
        assert_eq!(
            distributor
                .inflight_push_requests_bytes
                .load(Ordering::SeqCst),
            0
        );
    }
}
