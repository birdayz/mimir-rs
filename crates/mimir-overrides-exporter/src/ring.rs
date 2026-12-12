//! Overrides-exporter ring and its leader-election semantics.
//!
//! Ported from github.com/grafana/mimir/pkg/util/validation/exporter/ring.go

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::Request;
use axum::http::HeaderMap;
use axum::response::Response;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::services::{
    basic_service, start_manager_and_await_healthy, stop_manager_and_await_stopped, BoxFuture,
    FailureWatcher, Listener, ListenerHandle, ManagedBasicService, Service, ServiceContext,
    ServiceError, ServiceManager, State,
};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_ring::kv::{
    build_kv_client, registerer_with_kv_name, AsRegisterer, KvClient, Registerer,
};
use mimir_ring::lifecycler::{
    AutoForgetDelegate, BasicLifecycler, BasicLifecyclerDelegate, InstanceRegisterDelegate,
    LeaveOnStoppingDelegate,
};
use mimir_ring::ring::http::{RingPageHandler, StatusPageConfig};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_ring::ring::replication_set_tracker::RingContext;
use mimir_ring::ring::replication_strategy::{DefaultReplicationStrategy, Operation};
use mimir_ring::ring::util::{wait_instance_state, wait_ring_tokens_stability};
use mimir_ring::ring::{Ring, RingSettings};
use prometheus::Registry;

/// Key under which the overrides-exporter ring is stored in the KV store.
pub const RING_KEY: &str = "overrides-exporter";
/// Number of tokens each overrides-exporter owns. One token is enough to
/// establish a leader.
pub const RING_NUM_TOKENS: usize = 1;
/// The special token that makes its owner the ring leader.
pub const LEADER_TOKEN: u32 = 0;

/// Go ringOp: ACTIVE and LEAVING instances are healthy, no extended states.
pub fn ring_op() -> Operation {
    Operation::new(&[InstanceState::Active, InstanceState::Leaving], &[])
}

/// Errors returned while creating or querying the overrides-exporter ring.
#[derive(Debug, thiserror::Error)]
pub enum RingError {
    #[error("{0}")]
    Other(String),
    #[error("empty ring")]
    EmptyRing,
    #[error("{0}")]
    EmptyRingWith(String),
}

impl From<String> for RingError {
    fn from(s: String) -> Self {
        RingError::Other(s)
    }
}

impl RingError {
    /// Go errors.Is(err, ring.ErrEmptyRing).
    pub fn is_empty_ring(&self) -> bool {
        matches!(self, RingError::EmptyRing | RingError::EmptyRingWith(_))
    }
}

#[derive(Clone)]
pub struct OverridesExporterRing {
    inner: Arc<OverridesExporterRingInner>,
}

struct OverridesExporterRingInner {
    config: super::RingConfig,
    client: Arc<Ring>,
    lifecycler: Arc<BasicLifecycler>,
    lifecycler_service: Arc<ManagedBasicService>,
    ring_service: Arc<ManagedBasicService>,
    manager: Arc<ServiceManager>,
    watcher: Arc<FailureWatcher>,
    http: RingPageHandler,
    logger: Arc<dyn Logger>,
    service: Arc<ManagedBasicService>,
}

impl OverridesExporterRing {
    /// Go newRing.
    pub fn new(
        config: super::RingConfig,
        logger: Arc<dyn Logger>,
        registerer: Option<&Registry>,
    ) -> Result<Self, RingError> {
        let reg = registerer.map(|r| Registerer::new(r).wrap_with_prefix("cortex_"));
        let kv = match &config.common.kv_mock {
            Some(mock) => mock.0.clone(),
            None => {
                // Go kv.NewClient(cfg.Common.KVStore, ring.GetCodec(),
                //   kv.RegistererWithKVName(reg, "overrides-exporter-lifecycler"), logger).
                let kv_reg = registerer_with_kv_name(reg.as_ref(), "overrides-exporter-lifecycler");
                build_kv_client(
                    &config.common.kvstore,
                    ring_desc_codec(),
                    None,
                    kv_reg.as_ref(),
                )
                .map_err(|e| {
                    RingError::Other(format!(
                        "failed to initialize overrides-exporter's KV store: {e}"
                    ))
                })?
            }
        };
        let ring_reg = registerer_with_kv_name(reg.as_ref(), "overrides-exporter-ring");
        let ring_kv = match &config.common.kv_mock {
            Some(mock) => mock.0.clone(),
            None => build_kv_client(
                &config.common.kvstore,
                ring_desc_codec(),
                None,
                ring_reg.as_ref(),
            )
            .map_err(|e| {
                RingError::Other(format!(
                    "failed to initialize overrides-exporter's ring KV store: {e}"
                ))
            })?,
        };
        Self::new_with_kv_and_ring_kv(config, logger, registerer, kv, ring_kv)
    }

    /// Builds a ring on top of the provided KV client. Go tests inject this via
    /// the KV store mock; production uses new(), which applies the configured
    /// KV backend and prefix.
    pub fn new_with_kv(
        config: super::RingConfig,
        logger: Arc<dyn Logger>,
        registerer: Option<&Registry>,
        kv: Arc<dyn KvClient>,
    ) -> Result<Self, RingError> {
        Self::new_with_kv_and_ring_kv(config, logger, registerer, kv.clone(), kv)
    }

    fn new_with_kv_and_ring_kv(
        config: super::RingConfig,
        logger: Arc<dyn Logger>,
        registerer: Option<&Registry>,
        kv: Arc<dyn KvClient>,
        ring_kv: Arc<dyn KvClient>,
    ) -> Result<Self, RingError> {
        let reg = registerer.map(|r| Registerer::new(r).wrap_with_prefix("cortex_"));

        let base_delegate: Arc<dyn BasicLifecyclerDelegate> = Arc::new(
            InstanceRegisterDelegate::new(InstanceState::Active, RING_NUM_TOKENS),
        );
        let mut delegate: Arc<dyn BasicLifecyclerDelegate> =
            Arc::new(LeaveOnStoppingDelegate::new(base_delegate));
        if config.auto_forget_unhealthy_periods > 0 {
            let forget_period = Duration::from_nanos(
                (config.auto_forget_unhealthy_periods as u64)
                    .saturating_mul(config.common.heartbeat_timeout.0.max(0) as u64),
            );
            delegate = Arc::new(AutoForgetDelegate::new(forget_period, delegate));
        }

        let lifecycler_config = config
            .to_basic_lifecycler_config(logger.clone())
            .map_err(|e| RingError::Other(e.to_string()))?;
        let lifecycler = BasicLifecycler::new(
            lifecycler_config,
            "overrides-exporter",
            RING_KEY,
            kv.clone(),
            delegate,
            reg.as_ref().map(|r| r as &dyn AsRegisterer),
        );

        let ring_config = config.to_ring_config();
        let mut settings = RingSettings::from(&ring_config);
        // Go toRingConfig sets SubringCacheDisabled = true.
        settings.subring_cache_disabled = true;
        let client = Ring::with_store_and_strategy(
            settings,
            "overrides-exporter",
            RING_KEY,
            ring_kv,
            Arc::new(DefaultReplicationStrategy),
            reg.as_ref().map(|r| r as &dyn AsRegisterer),
        )
        .map_err(|e| {
            RingError::Other(format!(
                "failed to create a overrides-exporter ring client: {e}"
            ))
        })?;

        let lifecycler_service = lifecycler.clone().into_service();
        let ring_service = client.clone().into_service();
        let manager =
            ServiceManager::new(vec![lifecycler_service.clone(), ring_service.clone()])
                .map_err(|e| RingError::Other(format!("failed to create service manager: {e}")))?;
        let watcher = Arc::new(FailureWatcher::new());
        let http = RingPageHandler::new(
            client.clone(),
            config
                .common
                .heartbeat_timeout
                .as_std()
                .unwrap_or(Duration::ZERO),
            StatusPageConfig::default(),
        );

        let mut ring = Self {
            inner: Arc::new(OverridesExporterRingInner {
                config,
                client,
                lifecycler,
                lifecycler_service,
                ring_service,
                manager,
                watcher,
                http,
                logger,
                service: basic_service(None, None, None),
            }),
        };
        let service = build_ring_service(ring.clone());
        let mut inner = clone_ring_inner(&ring.inner);
        inner.service = service;
        ring.inner = Arc::new(inner);
        Ok(ring)
    }

    pub fn config(&self) -> &super::RingConfig {
        &self.inner.config
    }

    pub fn client(&self) -> &Arc<Ring> {
        &self.inner.client
    }

    pub fn lifecycler(&self) -> &Arc<BasicLifecycler> {
        &self.inner.lifecycler
    }

    pub fn lifecycler_service(&self) -> &Arc<ManagedBasicService> {
        &self.inner.lifecycler_service
    }

    pub fn manager(&self) -> &Arc<ServiceManager> {
        &self.inner.manager
    }

    pub fn service(&self) -> &Arc<ManagedBasicService> {
        &self.inner.service
    }

    pub fn ring_client(&self) -> Arc<Ring> {
        self.inner.client.clone()
    }

    pub fn ring_client_service(&self) -> Arc<ManagedBasicService> {
        self.inner.ring_service.clone()
    }

    /// Go overridesExporterRing.isLeader: resolves the ring leader and checks
    /// whether this instance owns it.
    pub fn is_leader(&self) -> Result<bool, RingError> {
        let leader = ring_leader(self.inner.client.as_ref())?;
        Ok(self.is_owner(&leader))
    }

    /// IsOwner check: whether the given leader instance is this replica.
    pub fn is_owner(&self, leader: &InstanceDesc) -> bool {
        leader.addr == self.inner.lifecycler.instance_addr()
    }

    pub async fn handle_http_async(
        &self,
        headers: &HeaderMap,
        raw_query: Option<&str>,
    ) -> Response {
        self.inner.http.handle_get(headers, raw_query).await
    }

    pub async fn handle_http_post_async(&self, req: Request) -> Response {
        self.inner.http.handle_post(req).await
    }

    /// Go overridesExporterRing.starting.
    pub async fn starting(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        self.inner.watcher.watch_manager(&self.inner.manager);
        start_manager_and_await_healthy(ctx.clone(), &self.inner.manager)
            .await
            .map_err(|e| {
                ServiceError::failure(format!(
                    "unable to start overrides-exporter ring subservice manager: {e}"
                ))
            })?;

        self.inner.logger.log(
            LogLevel::Info,
            &[(
                "msg",
                "waiting until overrides-exporter is ACTIVE in the ring",
            )],
        );
        let ring_ctx = service_ring_context(ctx.clone());
        wait_instance_state(
            &ring_ctx,
            self.inner.client.as_ref(),
            self.inner.lifecycler.instance_id(),
            InstanceState::Active,
        )
        .await
        .map_err(|e| {
            ServiceError::failure(format!(
                "overrides-exporter failed to become ACTIVE in the ring: {e}"
            ))
        })?;
        self.inner.logger.log(
            LogLevel::Info,
            &[("msg", "overrides-exporter is ACTIVE in the ring")],
        );

        if self.inner.config.wait_stability_min_duration.0 > 0 {
            let min_waiting = self
                .inner
                .config
                .wait_stability_min_duration
                .as_std()
                .unwrap_or(Duration::ZERO);
            let max_waiting = self
                .inner
                .config
                .wait_stability_max_duration
                .as_std()
                .unwrap_or(Duration::ZERO);
            self.inner.logger.log(
                LogLevel::Info,
                &[
                    (
                        "msg",
                        "waiting until overrides-exporter ring topology is stable",
                    ),
                    ("min_waiting", &format!("{min_waiting:?}")),
                    ("max_waiting", &format!("{max_waiting:?}")),
                ],
            );
            let ring_ctx = service_ring_context(ctx);
            match wait_ring_tokens_stability(
                &ring_ctx,
                self.inner.client.as_ref(),
                ring_op(),
                min_waiting,
                max_waiting,
            )
            .await
            {
                Ok(()) => self.inner.logger.log(
                    LogLevel::Info,
                    &[("msg", "overrides-exporter ring topology is stable")],
                ),
                Err(_) => self.inner.logger.log(
                    LogLevel::Warn,
                    &[(
                        "msg",
                        "overrides-exporter ring topology is not stable after the max waiting time, proceeding anyway",
                    )],
                ),
            }
        }
        Ok(())
    }

    /// Go overridesExporterRing.running.
    pub async fn running(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        tokio::select! {
            _ = ctx.canceled() => Ok(()),
            failure = self.inner.watcher.recv() => {
                match failure {
                    Some(f) => Err(ServiceError::failure(format!(
                        "a subservice of overrides-exporter ring has failed: {f}"
                    ))),
                    None => Ok(()),
                }
            }
        }
    }

    /// Go overridesExporterRing.stopping.
    pub async fn stopping(&self) -> Result<(), ServiceError> {
        stop_manager_and_await_stopped(ServiceContext::background(), &self.inner.manager)
            .await
            .map_err(|e| {
                ServiceError::failure(format!(
                    "failed to stop overrides-exporter's ring subservice manager: {e}"
                ))
            })?;
        Ok(())
    }
}

fn clone_ring_inner(inner: &Arc<OverridesExporterRingInner>) -> OverridesExporterRingInner {
    OverridesExporterRingInner {
        config: inner.config.clone(),
        client: inner.client.clone(),
        lifecycler: inner.lifecycler.clone(),
        lifecycler_service: inner.lifecycler_service.clone(),
        ring_service: inner.ring_service.clone(),
        manager: inner.manager.clone(),
        watcher: inner.watcher.clone(),
        http: inner.http.clone(),
        logger: inner.logger.clone(),
        service: inner.service.clone(),
    }
}

fn build_ring_service(ring: OverridesExporterRing) -> Arc<ManagedBasicService> {
    let starting = {
        let ring = ring.clone();
        Box::new(move |ctx: ServiceContext| {
            let ring = ring.clone();
            Box::pin(async move { ring.starting(ctx).await })
                as BoxFuture<'static, Result<(), ServiceError>>
        })
    };
    let running = {
        let ring = ring.clone();
        Box::new(move |ctx: ServiceContext| {
            let ring = ring.clone();
            Box::pin(async move { ring.running(ctx).await })
                as BoxFuture<'static, Result<(), ServiceError>>
        })
    };
    let stopping = {
        let ring = ring;
        Box::new(move |_err: Option<ServiceError>| {
            let ring = ring.clone();
            Box::pin(async move { ring.stopping().await })
                as BoxFuture<'static, Result<(), ServiceError>>
        })
    };
    basic_service(Some(starting), Some(running), Some(stopping))
        .with_name("overrides-exporter-ring")
}

impl Service for OverridesExporterRing {
    fn service_name(&self) -> String {
        self.inner.service.service_name()
    }

    fn start_async(&self, parent_ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.inner.service.start_async(parent_ctx)
    }

    fn await_running(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.inner.service.await_running()
    }

    fn await_running_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.inner.service.await_running_ctx(ctx)
    }

    fn stop_async(&self) {
        self.inner.service.stop_async();
    }

    fn await_terminated(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.inner.service.await_terminated()
    }

    fn await_terminated_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.inner.service.await_terminated_ctx(ctx)
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.inner.service.failure_case()
    }

    fn state(&self) -> State {
        self.inner.service.state()
    }

    fn add_listener(&self, listener: Arc<dyn Listener>) -> ListenerHandle {
        self.inner.service.add_listener(listener)
    }
}

fn service_ring_context(ctx: ServiceContext) -> RingContext {
    let (ring_ctx, cancel) = RingContext::background().with_cancel();
    let cancel = Arc::new(cancel);
    tokio::spawn(async move {
        ctx.canceled().await;
        cancel.cancel(None);
    });
    ring_ctx
}

/// Go ringLeader.
pub fn ring_leader(ring: &Ring) -> Result<InstanceDesc, RingError> {
    let rs = match ring.get(LEADER_TOKEN, ring_op()) {
        Err(mimir_ring::ring::RingError::EmptyRing) => {
            return Err(RingError::EmptyRingWith(format!(
                "failed to get a healthy instance for token {LEADER_TOKEN}: empty ring"
            )));
        }
        Err(other) => {
            return Err(RingError::Other(format!(
                "failed to get a healthy instance for token {LEADER_TOKEN}: {other}"
            )));
        }
        Ok(rs) => rs,
    };
    if rs.instances.is_empty() {
        return Err(RingError::EmptyRingWith(format!(
            "failed to get a healthy instance for token {LEADER_TOKEN}: empty ring"
        )));
    }
    if rs.instances.len() != 1 {
        return Err(RingError::Other(format!(
            "got {} instances for token {LEADER_TOKEN} (but expected 1)",
            rs.instances.len()
        )));
    }
    Ok(rs.instances[0].clone())
}

/// Convert a UNIX timestamp into seconds since the epoch.
pub fn unix_seconds(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
