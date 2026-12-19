//! Ported from github.com/grafana/mimir/pkg/storegateway/gateway.go

use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::time::MissedTickBehavior;

use mimir_common::services::{
    self, BoxFuture, FailureWatcher, ManagedBasicService, Service, ServiceContext, ServiceError,
    ServiceManager, State,
};
use mimir_config::limits::LimitsConfig;
use mimir_config::{CompartmentsConfig, GoDuration, Overrides};
use mimir_proto::ringpb::{Desc, InstanceState};
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::kv::KvClient;
use mimir_ring::lifecycler::BasicLifecycler;
use mimir_ring::ring::replication_set::has_replication_set_changed;
use mimir_ring::ring::util::{get_instance_addr, wait_instance_state, wait_ring_tokens_stability};
use mimir_ring::ring::Ring;
use prometheus::{CounterVec, Gauge, Opts, Registry};

pub use crate::bucket::{BucketStore, BucketStoreStats};
use crate::bucket_stores::AllowList;
pub use crate::bucket_stores::BucketStores;
use crate::dynamic_replication::{
    DynamicReplication, DynamicReplicationConfig, MaxTimeDynamicReplication, NopDynamicReplication,
};
use crate::gateway_blocks_http::BlocksPageRequest;
use crate::gateway_prepare_shutdown_http::PrepareShutdownState;
use crate::gateway_ring::{
    BlocksOwnerSync, RingConfig, RING_KEY, RING_NAME_FOR_CLIENT, RING_NAME_FOR_SERVER,
};
use crate::gateway_ring_http::RingStatusPage;
use crate::gateway_tenants_http::tenants_page;

pub const SYNC_REASON_INITIAL: &str = "initial";
pub const SYNC_REASON_PERIODIC: &str = "periodic";
pub const SYNC_REASON_RING_CHANGE: &str = "ring-change";

pub const ERR_INVALID_TENANT_SHARD_SIZE: &str = "shard size value must be greater or equal to 0";
pub const ERR_TENANT_SHARD_SIZE_WITH_SHARD_SIZE_PER_ZONE: &str =
    "tenant shard size must be 0 when tenant shard size per zone is set";

/// Store-gateway config matching gateway.go Config.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Config {
    pub sharding_ring: RingConfig,
    pub dynamic_replication: DynamicReplicationConfig,
    pub enabled_tenants: Vec<String>,
    pub disabled_tenants: Vec<String>,
    pub read_compartment_id: i64,
    pub compartments: CompartmentsConfig,
}

impl Config {
    pub fn validate(&self, limits: &LimitsConfig) -> Result<(), String> {
        if limits.store_gateway_tenant_shard_size < 0 {
            return Err(format!(
                "invalid tenant shard size: {ERR_INVALID_TENANT_SHARD_SIZE}"
            ));
        }
        if limits.store_gateway_tenant_shard_size_per_zone < 0 {
            return Err(format!(
                "invalid tenant shard size per zone: {ERR_INVALID_TENANT_SHARD_SIZE}"
            ));
        }
        if limits.store_gateway_tenant_shard_size_per_zone > 0
            && limits.store_gateway_tenant_shard_size > 0
        {
            return Err(ERR_TENANT_SHARD_SIZE_WITH_SHARD_SIZE_PER_ZONE.to_string());
        }
        self.dynamic_replication.validate()?;

        if self.compartments.enabled {
            let num = self.compartments.read.num_compartments;
            if self.read_compartment_id < 0 || self.read_compartment_id >= num {
                return Err(format!(
                    "store-gateway read compartment ID {} is out of range [0, {num})",
                    self.read_compartment_id
                ));
            }
        } else if self.read_compartment_id != 0 {
            return Err(
                "store-gateway read compartment ID must be 0 when compartments are disabled"
                    .to_string(),
            );
        }
        Ok(())
    }

    pub fn register_flags_into<T: 'static>(
        &self,
        f: &mut mimir_config::flags::FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        f.i64_var(
            "store-gateway.read-compartment-id",
            self.read_compartment_id,
            "The read compartment this store-gateway serves. Only used when compartments are enabled.",
            move |t| &get(t).read_compartment_id,
            move |t| &mut get_mut(t).read_compartment_id,
        );
        let _ = (
            get,
            get_mut,
            &self.sharding_ring,
            &self.dynamic_replication,
            &self.enabled_tenants,
            &self.disabled_tenants,
        );
    }
}

pub trait ActivityTracker: Send + Sync {
    fn insert(&self, activity_generator: Box<dyn FnOnce() -> String + Send>) -> i64;
    fn delete(&self, activity_index: i64);
}

pub struct StoreGateway {
    service: Arc<ManagedBasicService>,
    pub gateway_cfg: Config,
    pub storage_cfg: mimir_config::BlocksStorageConfig,
    pub logger: tracing::Span,
    pub stores: Arc<crate::gateway::BucketStores>,
    pub tracker: Option<Arc<dyn ActivityTracker>>,
    pub ring_lifecycler: Arc<BasicLifecycler>,
    pub ring: Arc<Ring>,
    pub subservices: parking_lot::Mutex<Option<Arc<ServiceManager>>>,
    pub subservices_watcher: Arc<FailureWatcher>,
    pub bucket_sync: CounterVec,
    pub shutdown_marker: Gauge,
    shutdown_marker_set: parking_lot::Mutex<bool>,
}

impl StoreGateway {
    pub fn state(&self) -> State {
        self.service.state()
    }

    pub fn start_async(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        futures::executor::block_on(self.service.start_async(ctx))
    }

    pub async fn await_running(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        self.service.await_running_ctx(ctx).await
    }

    pub fn stop_async(&self) {
        self.service.stop_async();
    }

    pub async fn await_terminated(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        self.service.await_terminated_ctx(ctx).await
    }

    pub fn service(&self) -> Arc<dyn Service> {
        self.service.clone()
    }

    pub fn sync_stores(&self, reason: &str) {
        self.bucket_sync.with_label_values(&[reason]).inc();
        let stores = Arc::clone(&self.stores);
        let reason = reason.to_string();
        spawn_store_sync(stores, reason);
    }

    pub fn ring_handler(&self, accept: &str) -> RingStatusPage {
        let running = self.state() == State::Running;
        let (status, body) = crate::gateway_ring_http::ring_handler(&self.ring, running, accept);
        let message = if running {
            String::new()
        } else {
            "Store gateway is not running yet.".to_string()
        };
        RingStatusPage {
            status,
            message,
            body,
        }
    }

    pub fn blocks_handler(&self, tenant: &str, query: &str, accept: &str) -> (u16, String, String) {
        let response = self.blocks_handler_response(tenant, query, accept, SystemTime::now());
        (response.status, response.content_type, response.body)
    }

    pub fn blocks_handler_response(
        &self,
        tenant: &str,
        query: &str,
        accept: &str,
        now: SystemTime,
    ) -> crate::gateway_blocks_http::BlocksPageResponse {
        crate::gateway_blocks_http::blocks_handler(&self.stores, tenant, query, accept, now)
    }

    pub fn tenants_handler(&self, accept: &str) -> (u16, String, String) {
        match self.stores.scan_users() {
            Ok(tenants) => {
                let now = SystemTime::now();
                if accept.contains("application/json") {
                    return (
                        200,
                        "application/json".to_string(),
                        crate::gateway_tenants_http::tenants_json(&tenants, now),
                    );
                }
                let body = tenants_page(&tenants, now);
                (200, "text/html; charset=utf-8".to_string(), body)
            }
            Err(err) => (
                200,
                "text/plain; charset=utf-8".to_string(),
                format!("Can't read tenants: {err}"),
            ),
        }
    }

    pub fn request_activity(
        &self,
        name: &str,
        ctx: &RequestContext,
        req: &dyn std::fmt::Debug,
    ) -> String {
        let user = ctx.user_id.as_deref().unwrap_or("");
        let trace = ctx.trace_id.as_deref().unwrap_or("");
        format!("{name}: user={user:?} trace={trace:?} request={req:?}")
    }

    pub fn record_activity(
        &self,
        name: &str,
        ctx: &RequestContext,
        req: &dyn std::fmt::Debug,
    ) -> Option<(i64, Arc<dyn ActivityTracker>)> {
        let tracker = self.tracker.clone()?;
        let name = name.to_string();
        let ctx = ctx.clone();
        let text = format!("{name:?} {ctx:?} {req:?}");
        let index = tracker.insert(Box::new(move || text));
        Some((index, tracker))
    }

    pub fn set_prepare_shutdown(&self) {
        self.ring_lifecycler
            .set_keep_instance_in_the_ring_on_shutdown(false);
        self.shutdown_marker.set(1.0);
        *self.shutdown_marker_set.lock() = true;
    }

    pub fn unset_prepare_shutdown(&self) {
        self.ring_lifecycler
            .set_keep_instance_in_the_ring_on_shutdown(
                !self.gateway_cfg.sharding_ring.unregister_on_shutdown,
            );
        self.shutdown_marker.set(0.0);
        *self.shutdown_marker_set.lock() = false;
    }

    pub fn set_prepare_shutdown_from_shutdown_marker(&self) -> Result<(), String> {
        let path = mimir_common::shutdownmarker::get_path(&self.storage_cfg.bucket_store.sync_dir);
        let found = mimir_common::shutdownmarker::exists(&path)
            .map_err(|e| format!("failed to check store-gateway shutdown marker: {e}"))?;
        if found {
            self.set_prepare_shutdown();
        }
        Ok(())
    }

    pub fn unset_prepare_shutdown_marker(&self) {
        let path = mimir_common::shutdownmarker::get_path(&self.storage_cfg.bucket_store.sync_dir);
        let _ = mimir_common::shutdownmarker::remove(path);
    }
}

#[derive(Clone, Debug, Default)]
pub struct RequestContext {
    pub user_id: Option<String>,
    pub trace_id: Option<String>,
}

#[allow(clippy::too_many_arguments)]
pub fn new_store_gateway(
    gateway_cfg: Config,
    storage_cfg: mimir_config::BlocksStorageConfig,
    bucket: Arc<mimir_storage::BucketClient>,
    ring_store: Arc<dyn KvClient>,
    limits: Arc<Overrides>,
    logger: Option<tracing::Span>,
    reg: Option<&Registry>,
    tracker: Option<Arc<dyn ActivityTracker>>,
) -> Result<Arc<StoreGateway>, String> {
    let lifecycler_cfg = gateway_cfg
        .sharding_ring
        .to_lifecycler_config()
        .map_err(|e| format!("invalid ring lifecycler config: {e}"))?;

    let (ring_name, ring_key) = if gateway_cfg.compartments.enabled {
        (
            mimir_common::compartments::with_read_compartment_suffix(
                RING_NAME_FOR_SERVER,
                gateway_cfg.read_compartment_id.max(0) as usize,
            ),
            mimir_common::compartments::with_read_compartment_suffix(
                RING_KEY,
                gateway_cfg.read_compartment_id.max(0) as usize,
            ),
        )
    } else {
        (RING_NAME_FOR_SERVER.to_string(), RING_KEY.to_string())
    };

    let mut delegate: Arc<dyn mimir_ring::lifecycler::BasicLifecyclerDelegate> =
        Arc::new(mimir_ring::lifecycler::InstanceRegisterDelegate::new(
            InstanceState::Joining,
            lifecycler_cfg.num_tokens,
        ));
    delegate = Arc::new(mimir_ring::lifecycler::LeaveOnStoppingDelegate::new(
        delegate,
    ));
    delegate = Arc::new(mimir_ring::lifecycler::TokensPersistencyDelegate::new(
        gateway_cfg.sharding_ring.tokens_file_path.clone(),
        InstanceState::Joining,
        delegate,
    ));
    if gateway_cfg.sharding_ring.auto_forget_enabled
        && gateway_cfg.sharding_ring.auto_forget_unhealthy_periods > 0
    {
        delegate = Arc::new(mimir_ring::lifecycler::AutoForgetDelegate::new(
            Duration::from_secs(
                (gateway_cfg
                    .sharding_ring
                    .auto_forget_unhealthy_periods
                    .max(0) as u64)
                    .saturating_mul(gateway_cfg.sharding_ring.heartbeat_timeout.as_secs()),
            ),
            delegate,
        ));
    }

    let lifecycler_addr = lifecycler_cfg.addr.clone();
    let lifecycler_registerer =
        reg.map(|r| mimir_ring::kv::Registerer::new(r).wrap_with_prefix("cortex_"));
    let ring_lifecycler = BasicLifecycler::new(
        lifecycler_cfg,
        &ring_name,
        &ring_key,
        Arc::clone(&ring_store),
        delegate,
        lifecycler_registerer
            .as_ref()
            .map(|r| r as &dyn mimir_ring::kv::AsRegisterer),
    );
    let ring = gateway_cfg
        .sharding_ring
        .build_ring_with_name(Arc::clone(&ring_store), reg, &ring_name, &ring_key)
        .map_err(|e| format!("create ring client: {e}"))?;

    let dynamic_replication: Arc<dyn DynamicReplication> =
        if gateway_cfg.dynamic_replication.enabled {
            Arc::new(MaxTimeDynamicReplication::new(
                gateway_cfg.dynamic_replication.max_time_threshold,
                gateway_cfg.dynamic_replication.multiple
                    * gateway_cfg.sharding_ring.replication_factor,
                storage_cfg
                    .bucket_store
                    .sync_interval
                    .as_std()
                    .unwrap_or_default()
                    * 3,
            ))
        } else {
            Arc::new(NopDynamicReplication::new(
                gateway_cfg.sharding_ring.replication_factor,
            ))
        };

    let sharding_strategy = Arc::new(crate::sharding_strategy::ShuffleShardingStrategy::new(
        Arc::clone(&ring),
        gateway_cfg.sharding_ring.instance_id.clone(),
        lifecycler_addr,
        dynamic_replication,
        Arc::new(ShardingLimitsAdapter(Arc::clone(&limits))),
    ));

    let stores = Arc::new(
        BucketStores::with_registry((*bucket).clone(), reg)
            .with_sharding_strategy(sharding_strategy)
            .with_allowed_tenants(AllowList::new(
                &gateway_cfg.enabled_tenants,
                &gateway_cfg.disabled_tenants,
            ))
            .with_sync_dir(storage_cfg.bucket_store.sync_dir.clone())
            .with_cache_bucket_id(cache_bucket_id(&gateway_cfg))
            .try_with_bucket_store_config(storage_cfg.bucket_store.clone())?
            .with_limits(Arc::clone(&limits)),
    );

    let bucket_sync = CounterVec::new(
        Opts::new(
            "cortex_storegateway_bucket_sync_total",
            "Total number of times the bucket sync operation triggered.",
        ),
        &["reason"],
    )
    .map_err(|e| e.to_string())?;
    for reason in [
        SYNC_REASON_INITIAL,
        SYNC_REASON_PERIODIC,
        SYNC_REASON_RING_CHANGE,
    ] {
        bucket_sync.with_label_values(&[reason]).inc_by(0.0);
    }
    if let Some(reg) = reg {
        reg.register(Box::new(bucket_sync.clone()))
            .map_err(|e| e.to_string())?;
    }

    let shutdown_marker = Gauge::with_opts(Opts::new(
        "cortex_storegateway_prepare_shutdown_requested",
        "If the store-gateway has been requested to prepare for shutdown via endpoint or marker file.",
    ))
    .map_err(|e| e.to_string())?;
    if let Some(reg) = reg {
        reg.register(Box::new(shutdown_marker.clone()))
            .map_err(|e| e.to_string())?;
    }

    let g = Arc::new_cyclic(|weak: &std::sync::Weak<StoreGateway>| {
        let g_start = weak.clone();
        let g_run = weak.clone();
        let g_stop = weak.clone();
        let start: Box<
            dyn Fn(ServiceContext) -> BoxFuture<'static, Result<(), ServiceError>> + Send + Sync,
        > = Box::new(move |ctx: ServiceContext| {
            let g = g_start.clone();
            Box::pin(async move {
                let Some(g) = g.upgrade() else {
                    return Err(ServiceError::Canceled);
                };
                g.starting(ctx).await
            })
        });
        let run: Box<
            dyn Fn(ServiceContext) -> BoxFuture<'static, Result<(), ServiceError>> + Send + Sync,
        > = Box::new(move |ctx: ServiceContext| {
            let g = g_run.clone();
            Box::pin(async move {
                let Some(g) = g.upgrade() else {
                    return Err(ServiceError::Canceled);
                };
                g.running(ctx).await
            })
        });
        let stop: Box<
            dyn Fn(Option<ServiceError>) -> BoxFuture<'static, Result<(), ServiceError>>
                + Send
                + Sync,
        > = Box::new(move |err: Option<ServiceError>| {
            let g = g_stop.clone();
            Box::pin(async move {
                let Some(g) = g.upgrade() else {
                    return Ok(());
                };
                g.stopping(err).await
            })
        });
        let service = services::basic_service(Some(start), Some(run), Some(stop));
        StoreGateway {
            service,
            gateway_cfg,
            storage_cfg,
            logger: logger.unwrap_or_else(tracing::Span::none),
            stores,
            tracker,
            ring_lifecycler,
            ring,
            subservices: parking_lot::Mutex::new(None),
            subservices_watcher: Arc::new(FailureWatcher::new()),
            bucket_sync,
            shutdown_marker,
            shutdown_marker_set: parking_lot::Mutex::new(false),
        }
    });
    Ok(g)
}

pub fn lifecycler_cfg_addr(cfg: &Config) -> Result<String, String> {
    let addr = get_instance_addr(
        &cfg.sharding_ring.instance_addr,
        &cfg.sharding_ring.instance_interface_names,
        cfg.sharding_ring.instance_enable_ipv6,
    )
    .map_err(|e| e.to_string())?;
    let port = mimir_ring::ring::util::get_instance_port(
        cfg.sharding_ring.instance_port,
        cfg.sharding_ring.listen_port,
    );
    Ok(mimir_ring::ring::util::join_host_port(
        &addr,
        &port.to_string(),
    ))
}

struct ShardingLimitsAdapter(Arc<Overrides>);

impl crate::sharding_strategy::ShardingLimits for ShardingLimitsAdapter {
    fn store_gateway_tenant_shard_size(&self, user_id: &str) -> i64 {
        self.0.for_tenant(user_id).store_gateway_tenant_shard_size
    }

    fn store_gateway_tenant_shard_size_per_zone(&self, user_id: &str) -> i64 {
        self.0
            .for_tenant(user_id)
            .store_gateway_tenant_shard_size_per_zone
    }
}

pub struct PrepareShutdownHandler<'a> {
    pub gateway: &'a StoreGateway,
}

impl StoreGateway {
    async fn starting(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        self.set_prepare_shutdown_from_shutdown_marker()
            .map_err(ServiceError::failure)?;
        let lifecycler = self.ring_lifecycler.clone().into_service();
        let ring_service = self.ring.clone().into_service();
        let manager = ServiceManager::new(vec![
            lifecycler as Arc<dyn Service>,
            ring_service as Arc<dyn Service>,
        ])
        .map_err(|e| {
            ServiceError::failure(format!("unable to start store-gateway dependencies: {e}"))
        })?;
        self.subservices_watcher.watch_manager(&manager);
        *self.subservices.lock() = Some(Arc::clone(&manager));
        services::start_manager_and_await_healthy(ctx.clone(), &manager)
            .await
            .map_err(|e| {
                ServiceError::failure(format!("unable to start store-gateway dependencies: {e}"))
            })?;

        let ring_ctx = mimir_ring::ring::replication_set_tracker::RingContext::background();
        wait_instance_state(
            &ring_ctx,
            self.ring.as_ref(),
            self.ring_lifecycler.instance_id(),
            InstanceState::Joining,
        )
        .await
        .map_err(|e| ServiceError::failure(e.to_string()))?;

        if self.gateway_cfg.sharding_ring.wait_stability_min_duration > Duration::ZERO {
            let _ = wait_ring_tokens_stability(
                &ring_ctx,
                self.ring.as_ref(),
                BlocksOwnerSync,
                self.gateway_cfg.sharding_ring.wait_stability_min_duration,
                self.gateway_cfg.sharding_ring.wait_stability_max_duration,
            )
            .await;
        }

        self.bucket_sync
            .with_label_values(&[SYNC_REASON_INITIAL])
            .inc();
        let stores = Arc::clone(&self.stores);
        tokio::task::spawn_blocking(move || stores.initial_sync())
            .await
            .map_err(|err| ServiceError::failure(format!("initial sync task failed: {err}")))?
            .map_err(ServiceError::failure)?;
        self.ring_lifecycler
            .change_state(InstanceState::Active)
            .await
            .map_err(|e| {
                ServiceError::failure(format!("switch instance to ACTIVE in the ring: {e}"))
            })?;
        wait_instance_state(
            &ring_ctx,
            self.ring.as_ref(),
            self.ring_lifecycler.instance_id(),
            InstanceState::Active,
        )
        .await
        .map_err(|e| ServiceError::failure(e.to_string()))?;
        Ok(())
    }

    async fn running(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        let sync_interval = self
            .storage_cfg
            .bucket_store
            .sync_interval
            .as_std()
            .unwrap_or(Duration::from_secs(15 * 60));
        let mut sync_ticker = tokio::time::interval_at(
            tokio::time::Instant::now() + jitter(sync_interval, 0.2),
            jitter(sync_interval, 0.2),
        );
        sync_ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut ring_state = self.ring.get_all_healthy(BlocksOwnerSync).ok();
        let ring_check = jitter(self.gateway_cfg.sharding_ring.ring_check_period, 0.2);
        let mut ring_ticker =
            tokio::time::interval_at(tokio::time::Instant::now() + ring_check, ring_check);
        ring_ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = ctx.canceled() => return Ok(()),
                _ = sync_ticker.tick() => {
                    self.sync_stores_inline(SYNC_REASON_PERIODIC).await;
                }
                _ = ring_ticker.tick() => {
                    let current = self.ring.get_all_healthy(BlocksOwnerSync).ok();
                    if let (Some(before), Some(after)) = (&ring_state, &current) {
                        if has_replication_set_changed(before, after) {
                            ring_state = current;
                            self.sync_stores_inline(SYNC_REASON_RING_CHANGE).await;
                        }
                    } else if ring_state.is_some() != current.is_some() {
                        ring_state = current;
                        self.sync_stores_inline(SYNC_REASON_RING_CHANGE).await;
                    }
                }
                maybe = self.subservices_watcher.recv() => {
                    if let Some(failure) = maybe {
                        return Err(ServiceError::failure(format!("store gateway subservice failed: {failure}")));
                    }
                }
            }
        }
    }

    async fn stopping(&self, _err: Option<ServiceError>) -> Result<(), ServiceError> {
        let subservices = self.subservices.lock().take();
        if let Some(manager) = subservices {
            let _ =
                services::stop_manager_and_await_stopped(ServiceContext::background(), &manager)
                    .await;
        }
        self.unset_prepare_shutdown_marker();
        self.stores.signal_shutdown();
        let stores = Arc::clone(&self.stores);
        match tokio::task::spawn_blocking(move || stores.close_all()).await {
            Ok(Err(err)) => tracing::warn!(%err, "failed to stop store-gateway stores"),
            Err(err) => tracing::warn!(%err, "failed to stop store-gateway stores"),
            Ok(Ok(())) => {}
        }
        Ok(())
    }

    /// Go syncStores, run inline in the `running` loop so syncs never overlap.
    async fn sync_stores_inline(&self, reason: &str) {
        self.bucket_sync.with_label_values(&[reason]).inc();
        let stores = Arc::clone(&self.stores);
        match tokio::task::spawn_blocking(move || stores.sync_blocks()).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::warn!(%reason, %err, "failed to synchronize TSDB blocks"),
            Err(err) => tracing::warn!(%reason, %err, "failed to synchronize TSDB blocks"),
        }
    }
}

fn spawn_store_sync(stores: Arc<BucketStores>, reason: String) {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        tokio::task::spawn_blocking(move || {
            if let Err(err) = stores.sync_blocks() {
                tracing::warn!(%reason, %err, "failed to synchronize TSDB blocks");
            }
        });
        // Ensure the runtime keeps the task referenced; dropping the join handle
        // detaches it, matching Go's fire-and-forget sync goroutines.
        let _ = handle;
    }
}

fn jitter(d: Duration, factor: f64) -> Duration {
    if d.is_zero() {
        return Duration::from_millis(1);
    }
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos() as u64;
    let spread = (d.as_nanos() as f64 * factor) as u64;
    let delta = if spread == 0 { 0 } else { nanos % (spread * 2) };
    let base = d.as_nanos() as i128 - spread as i128 + delta as i128;
    Duration::from_nanos(base.max(1) as u64)
}

pub fn in_memory_kv(codec: Arc<dyn mimir_ring::kv::Codec>) -> Arc<dyn KvClient> {
    Arc::new(InMemoryKv::new(codec))
}

pub fn ring_key_for_compartment(cfg: &Config) -> String {
    if cfg.compartments.enabled {
        mimir_common::compartments::with_read_compartment_suffix(
            RING_KEY,
            cfg.read_compartment_id.max(0) as usize,
        )
    } else {
        RING_KEY.to_string()
    }
}

pub fn _unused_ring_name_client() -> &'static str {
    RING_NAME_FOR_CLIENT
}

pub fn _unused_go_duration() -> GoDuration {
    GoDuration::ZERO
}

pub fn _unused_desc() -> Desc {
    Desc::default()
}

pub fn _unused_blocks_page_request() -> BlocksPageRequest {
    BlocksPageRequest::default()
}

pub fn _unused_prepare_shutdown_state() -> PrepareShutdownState {
    PrepareShutdownState::default()
}

#[allow(dead_code)]
fn _ring_key() -> &'static str {
    RING_KEY
}

/// Go gateway.go `cacheBucketID`: empty (pre-bucket-ID cache keys stay valid), or
/// `blocks-rc-<id>` per read compartment so compartments sharing a cache don't collide.
pub fn cache_bucket_id(gateway_cfg: &Config) -> String {
    if gateway_cfg.compartments.enabled {
        mimir_common::compartments::with_read_compartment_suffix(
            "blocks",
            gateway_cfg.read_compartment_id.max(0) as usize,
        )
    } else {
        String::new()
    }
}
