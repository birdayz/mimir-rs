//! Query scheduler service.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/scheduler.go

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_common::logging::Logger;
use mimir_common::queue::QueueError;
use mimir_common::services::{
    basic_service, start_manager_and_await_healthy, stop_manager_and_await_stopped, FailureWatcher,
    ManagedBasicService, Service, ServiceContext, ServiceError, ServiceManager, State,
};
use mimir_proto::schedulerpb::{FrontendToScheduler, SchedulerToFrontend};
use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use prometheus::Registry;
use tonic::Status;

use crate::active_users::ActiveUsersCleanupService;
use crate::metrics::SchedulerMetrics;
use crate::scheduler_queue::{Limits, SchedulerQueue};
use crate::query_component_utilization::{InflightKey, KeyRef};
use crate::scheduler_request::{RequestContext, RequestKey, RequestMeta, SchedulerRequest};
use crate::schedulerdiscovery::config::Config as DiscoveryConfig;
use crate::schedulerdiscovery::MODE_RING;

pub const ERR_SCHEDULER_IS_NOT_RUNNING: &str = "scheduler is not running";

pub const RESERVATION_REJECTED_DISABLED: &str = "disabled";
pub const RESERVATION_REJECTED_INVALID: &str = "invalid";
pub const RESERVATION_REJECTED_SLOTS_ABOVE_LIMIT: &str = "slots_above_limit";
pub const RESERVATION_REJECTED_DUPLICATE: &str = "duplicate";
pub const RESERVATION_REJECTED_PER_TENANT_LIMIT: &str = "per_tenant_limit";

pub const ERR_QUEUE_RESERVATION_DISABLED: &str =
    "queue reservation is not enabled on this query-scheduler";
pub const ERR_INVALID_QUEUE_RESERVATION_TIMEOUT: &str =
    "the queue reservation timeout must be greater than 0 when queue reservation is enabled";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchedulerError {
    #[error("{0}")]
    Message(String),
}

impl From<String> for SchedulerError {
    fn from(value: String) -> Self {
        Self::Message(value)
    }
}

impl From<&str> for SchedulerError {
    fn from(value: &str) -> Self {
        Self::Message(value.to_string())
    }
}

pub type LimitsRef = Arc<dyn Limits>;

#[derive(Debug, Clone, PartialEq)]
pub struct GrpcClientConfig {
    pub max_recv_msg_size: i64,
    pub max_send_msg_size: i64,
    pub grpc_compression: String,
    pub initial_stream_window_size: u32,
    pub initial_connection_window_size: u32,
    pub tls_enabled: bool,
    pub tls_cert_path: String,
    pub tls_key_path: String,
    pub tls_ca_path: String,
    pub tls_server_name: String,
    pub tls_insecure_skip_verify: bool,
    pub tls_cipher_suites: String,
    pub tls_min_version: String,
    pub connect_timeout: Duration,
    pub keepalive_time: Duration,
    pub keepalive_timeout: Duration,
    pub cluster_validation_label: String,
}

impl Default for GrpcClientConfig {
    fn default() -> Self {
        Self {
            max_recv_msg_size: 100 * 1024 * 1024,
            max_send_msg_size: 100 * 1024 * 1024,
            grpc_compression: String::new(),
            initial_stream_window_size: 65535,
            initial_connection_window_size: 65535,
            tls_enabled: false,
            tls_cert_path: String::new(),
            tls_key_path: String::new(),
            tls_ca_path: String::new(),
            tls_server_name: String::new(),
            tls_insecure_skip_verify: false,
            tls_cipher_suites: String::new(),
            tls_min_version: String::new(),
            connect_timeout: Duration::from_secs(5),
            keepalive_time: Duration::from_secs(20),
            keepalive_timeout: Duration::from_secs(10),
            cluster_validation_label: String::new(),
        }
    }
}

impl GrpcClientConfig {
    /// Translates the scheduler's gRPC client config (mirrors dskit grpcclient.Config) into
    /// tonic channel settings used when reporting errors back to the frontend.
    pub fn apply_to_endpoint(
        &self,
        endpoint: tonic::transport::Endpoint,
    ) -> Result<tonic::transport::Endpoint, String> {
        let keepalive_time = if self.keepalive_time.is_zero() {
            Duration::from_secs(20)
        } else {
            self.keepalive_time
        };
        let keepalive_timeout = if self.keepalive_timeout.is_zero() {
            Duration::from_secs(10)
        } else {
            self.keepalive_timeout
        };
        let mut endpoint = endpoint
            .tcp_keepalive(Some(keepalive_time))
            .http2_keep_alive_interval(keepalive_time)
            .keep_alive_timeout(keepalive_timeout)
            .keep_alive_while_idle(true);
        if self.connect_timeout > Duration::ZERO {
            endpoint = endpoint.connect_timeout(self.connect_timeout);
        }
        let (stream_window, conn_window) = mimir_common::grpc::effective_http2_window_sizes(
            u64::from(self.initial_stream_window_size),
            u64::from(self.initial_connection_window_size),
        );
        endpoint = endpoint
            .initial_stream_window_size(Some(stream_window))
            .initial_connection_window_size(Some(conn_window));
        Ok(endpoint)
    }

    /// Builds the TLS client config from the configured dskit TLS settings.
    pub fn tls_client_config(&self) -> Result<mimir_common::tls::ClientConfig, String> {
        if !self.tls_enabled {
            return Ok(mimir_common::tls::ClientConfig::default());
        }
        let tls = mimir_common::tls::ClientConfig {
            cert_path: self.tls_cert_path.clone(),
            key_path: self.tls_key_path.clone(),
            ca_path: self.tls_ca_path.clone(),
            server_name: self.tls_server_name.clone(),
            insecure_skip_verify: self.tls_insecure_skip_verify,
            cipher_suites: self.tls_cipher_suites.clone(),
            min_version: self.tls_min_version.clone(),
        };
        // Resolve eagerly so configuration errors surface before dialing, as dskit does.
        tls.get_tls_config().map_err(|e| e.to_string())?;
        Ok(tls)
    }

}

pub const DEFAULT_INITIAL_WINDOW_SIZE: u32 = 65535;

#[derive(Debug, Clone)]
pub struct Config {
    pub max_outstanding_per_tenant: usize,
    pub querier_forget_delay: Duration,
    pub queue_max_wait_metric_enabled: bool,
    pub max_queue_length_metric_enabled: bool,
    pub queue_reservation_enabled: bool,
    pub queue_reservation_timeout: Duration,
    pub grpc_client_config: GrpcClientConfig,
    pub discovery: DiscoveryConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_outstanding_per_tenant: 100,
            querier_forget_delay: Duration::ZERO,
            queue_max_wait_metric_enabled: true,
            max_queue_length_metric_enabled: false,
            queue_reservation_enabled: false,
            queue_reservation_timeout: Duration::from_secs(5),
            grpc_client_config: GrpcClientConfig::default(),
            discovery: DiscoveryConfig::default(),
        }
    }
}

impl Config {
    pub fn register_flags(&mut self) {
        self.discovery.ring.register_flags();
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.queue_reservation_enabled && self.queue_reservation_timeout.is_zero() {
            return Err(ERR_INVALID_QUEUE_RESERVATION_TIMEOUT.to_string());
        }
        self.discovery.validate()
    }
}

pub(crate) struct ConnectedFrontend {
    addr: Arc<str>,
    connections: usize,
    ctx: RequestContext,
}

pub(crate) enum PendingEntry {
    Shared(Arc<RequestMeta>),
    Owned(Box<SchedulerRequest>),
}

impl PendingEntry {
    fn is_dispatched(&self) -> bool {
        match self {
            Self::Shared(meta) => meta.is_dispatched(),
            Self::Owned(req) => req.is_dispatched(),
        }
    }

    fn ctx(&self) -> &RequestContext {
        match self {
            Self::Shared(meta) => &meta.ctx,
            Self::Owned(req) => &req.ctx,
        }
    }

    fn enqueue_time(&self) -> SystemTime {
        match self {
            Self::Shared(meta) => meta.enqueue_time,
            Self::Owned(req) => req.enqueue_time,
        }
    }

    fn to_request(&self) -> SchedulerRequest {
        match self {
            Self::Shared(meta) => meta.to_pending_scheduler_request(),
            Self::Owned(req) => (**req).clone(),
        }
    }
}

#[derive(Default)]
struct SchedulerDependencies {
    active_users: Option<Arc<ActiveUsersCleanupService>>,
    memberlist_kv: Option<Arc<mimir_ring::kv::memberlist::MemberlistKv>>,
    grpc_listen_port: i64,
    tracing: Option<mimir_common::tracing::TracingRuntime>,
}

pub(crate) struct SchedulerInner {
    tracing: Option<mimir_common::tracing::TracingRuntime>,
    pub(crate) cfg: Config,
    pub(crate) log: Arc<dyn Logger>,
    pub(crate) connected_frontends: Mutex<HashMap<Arc<str>, ConnectedFrontend>>,
    pub(crate) frontend_lifecycle: Arc<tokio::sync::Mutex<()>>,
    pub(crate) queue: Arc<SchedulerQueue>,
    pub(crate) active_users: RwLock<Arc<ActiveUsersCleanupService>>,
    pub(crate) inflight_requests: Mutex<HashMap<InflightKey, PendingEntry>>,
    pub(crate) inflight_request_count: AtomicI64,
    pub(crate) scheduler_lifecycler: Option<Arc<mimir_ring::lifecycler::BasicLifecycler>>,
    pub(crate) ring_http: Option<crate::http::SchedulerRingHttp>,
    pub(crate) subservices: Arc<ServiceManager>,
    pub(crate) subservices_watcher: Arc<FailureWatcher>,
    pub(crate) metrics: SchedulerMetrics,
}

pub struct Scheduler {
    pub(crate) inner: Arc<SchedulerInner>,
    pub(crate) service: Arc<ManagedBasicService>,
    weak_self: std::sync::Weak<Scheduler>,
}

impl Scheduler {
    pub fn new(
        cfg: Config,
        limits: Arc<dyn Limits>,
        log: Arc<dyn Logger>,
        registerer: Option<&Registry>,
    ) -> Result<Arc<Self>, String> {
        Self::new_internal(cfg, limits, log, registerer, SchedulerDependencies::default())
    }

    pub fn new_with_tracing(
        cfg: Config, limits: Arc<dyn Limits>, log: Arc<dyn Logger>, registerer: Option<&Registry>, runtime: mimir_common::tracing::TracingRuntime,
    ) -> Result<Arc<Self>, String> {
        Self::new_internal(cfg, limits, log, registerer, SchedulerDependencies { tracing: Some(runtime), ..Default::default() })
    }

    fn trace_runtime(&self) -> Option<&mimir_common::tracing::TracingRuntime> {
        self.inner.tracing.as_ref().or_else(|| mimir_common::tracing::global_tracing()).filter(|rt| rt.enabled)
    }

    fn new_internal(
        cfg: Config,
        limits: Arc<dyn Limits>,
        log: Arc<dyn Logger>,
        registerer: Option<&Registry>,
        deps: SchedulerDependencies,
    ) -> Result<Arc<Self>, String> {
        let SchedulerDependencies { active_users, memberlist_kv, grpc_listen_port, tracing } = deps;
        let metrics = SchedulerMetrics::new(
            cfg.max_outstanding_per_tenant,
            cfg.queue_max_wait_metric_enabled,
            cfg.max_queue_length_metric_enabled,
            cfg.queue_reservation_enabled,
        )?;
        metrics.register(registerer)?;

        let queue = SchedulerQueue::new(
            cfg.max_outstanding_per_tenant,
            cfg.querier_forget_delay,
            limits.clone(),
            metrics.queue_length.clone(),
            metrics.max_queue_length.clone(),
            metrics.discarded_requests.clone(),
            metrics.enqueue_duration.clone(),
            metrics.querier_inflight_requests.clone(),
            Some(metrics.reservation_metrics()),
        )?;

        let active_users = active_users.unwrap_or_else(|| {
            ActiveUsersCleanupService::new_with_default_values(Arc::new({
                let metrics = metrics.clone();
                let queue = queue.clone();
                move |user| {
                    metrics.cleanup_for_inactive_user(&user);
                    queue.invalidate_tenant_metrics(&user)
                }
            }))
        });

        let reaper_logger = log.clone();
        let mut subservices: Vec<Arc<dyn Service>> = vec![queue.clone(), active_users.clone()];
        if cfg.queue_reservation_enabled {
            let reaper = mimir_common::services::timer_service(
                Duration::from_millis(250),
                None,
                {
                    let queue = queue.clone();
                    let metrics = metrics.clone();
                    let active_users = active_users.clone();
                    let timeout = cfg.queue_reservation_timeout;
                    move |_ctx| {
                        let queue = queue.clone();
                        let metrics = metrics.clone();
                        let active_users = active_users.clone();
                        let logger = reaper_logger.clone();
                        Box::pin(async move {
                            crate::scheduler_helpers::reap_reservations_at(
                                &queue,
                                &metrics,
                                active_users.as_ref(),
                                logger.as_ref(),
                                SystemTime::now(),
                                timeout,
                            )
                            .await;
                            Ok(())
                        })
                    }
                },
                None,
            )
            .with_name("reservation reaper");
            subservices.push(reaper);
        }

        let mut scheduler_lifecycler = None;
        let mut ring_http = None;
        if cfg.discovery.service_discovery_mode == MODE_RING {
            let lifecycler = crate::schedulerdiscovery::ring::new_ring_lifecycler(
                cfg.discovery.ring.clone(),
                memberlist_kv.clone(),
                grpc_listen_port,
                registerer,
            )
            .map_err(|e| e.to_string())?;
            subservices.push(lifecycler.clone().into_service());
            scheduler_lifecycler = Some(lifecycler);
            let ring = crate::schedulerdiscovery::ring::new_ring_client(
                cfg.discovery.ring.clone(),
                "query-scheduler".to_string(),
                memberlist_kv,
                registerer,
            )
            .map_err(|e| e.to_string())?;
            ring_http = Some(crate::http::SchedulerRingHttp::new(
                ring,
                cfg.discovery
                    .ring
                    .heartbeat_timeout
                    .as_std()
                    .unwrap_or(Duration::ZERO),
            ));
        }

        let subservices = ServiceManager::new(subservices).map_err(|e| e.to_string())?;
        let subservices_watcher = Arc::new(FailureWatcher::new());

        let this = Arc::new_cyclic(|weak: &std::sync::Weak<Self>| {
            let inner = Arc::new(SchedulerInner {
                tracing,
                cfg,
                log,
                connected_frontends: Mutex::new(HashMap::new()),
                frontend_lifecycle: Arc::default(),
                queue,
                active_users: RwLock::new(active_users),
                inflight_requests: Mutex::new(HashMap::new()),
                inflight_request_count: AtomicI64::new(0),
                scheduler_lifecycler,
                ring_http,
                subservices,
                subservices_watcher,
                metrics,
            });
            let service = basic_service(
                Some(Box::new({
                    let weak = weak.clone();
                    move |ctx| {
                        let weak = weak.clone();
                        Box::pin(async move {
                            let this = weak
                                .upgrade()
                                .ok_or_else(|| ServiceError::failure("scheduler dropped"))?;
                            this.starting(ctx).await
                        })
                    }
                })),
                Some(Box::new({
                    let weak = weak.clone();
                    move |ctx| {
                        let weak = weak.clone();
                        Box::pin(async move {
                            let this = weak
                                .upgrade()
                                .ok_or_else(|| ServiceError::failure("scheduler dropped"))?;
                            this.running(ctx).await
                        })
                    }
                })),
                Some(Box::new({
                    let weak = weak.clone();
                    move |failure| {
                        let weak = weak.clone();
                        Box::pin(async move {
                            let this = weak
                                .upgrade()
                                .ok_or_else(|| ServiceError::failure("scheduler dropped"))?;
                            this.stopping(failure).await
                        })
                    }
                })),
            );
            Self {
                inner,
                service,
                weak_self: weak.clone(),
            }
        });
        Ok(this)
    }

    pub fn new_with_active_users(
        cfg: Config,
        limits: Arc<dyn Limits>,
        log: Arc<dyn Logger>,
        registerer: Option<&Registry>,
        active_users: Arc<ActiveUsersCleanupService>,
    ) -> Result<Arc<Self>, String> {
        Self::new_internal(cfg, limits, log, registerer, SchedulerDependencies { active_users: Some(active_users), ..Default::default() })
    }

    /// Creates a scheduler with the process-wide memberlist KV and the actual gRPC listen port,
    /// so the ring lifecycler can advertise an address other schedulers/frontends can reach.
    pub fn new_with_memberlist(
        cfg: Config,
        limits: Arc<dyn Limits>,
        log: Arc<dyn Logger>,
        registerer: Option<&Registry>,
        memberlist_kv: Option<Arc<mimir_ring::kv::memberlist::MemberlistKv>>,
        grpc_listen_port: i64,
    ) -> Result<Arc<Self>, String> {
        Self::new_internal(
            cfg,
            limits,
            log,
            registerer,
            SchedulerDependencies { memberlist_kv, grpc_listen_port, ..Default::default() },
        )
    }

    async fn starting(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        self.inner
            .subservices_watcher
            .watch_manager(&self.inner.subservices);
        start_manager_and_await_healthy(ctx, &self.inner.subservices)
            .await
            .map_err(|e| {
                ServiceError::failure(format!("unable to start scheduler subservices: {e}"))
            })
    }

    async fn running(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        let mut ticker = tokio::time::interval(Duration::from_millis(250));
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    self.inner
                        .metrics
                        .inflight_requests
                        .observe(self.inner.inflight_request_count.load(Ordering::Acquire) as f64);
                    if self.inner.cfg.queue_max_wait_metric_enabled {
                        self.observe_queue_max_wait();
                    }
                    self.inner.metrics.set_connection_gauges(
                        self.inner.queue.get_connected_querier_workers_metric(),
                        self.get_connected_frontend_clients_metric(),
                    );
                }
                failure = self.inner.subservices_watcher.recv() => {
                    let failure = failure
                        .map(|f| f.to_string())
                        .unwrap_or_else(|| "unknown subservice failure".to_string());
                    return Err(ServiceError::failure(format!(
                        "scheduler subservice failed: {failure}"
                    )));
                }
                _ = ctx.canceled() => return Ok(()),
            }
        }
    }

    async fn stopping(&self, _failure: Option<ServiceError>) -> Result<(), ServiceError> {
        let ctx = ServiceContext::background().with_timeout(Duration::from_secs(10 * 60));
        stop_manager_and_await_stopped(ctx, &self.inner.subservices)
            .await
            .map_err(|e| ServiceError::failure(e.to_string()))
    }

    fn is_running(&self) -> bool {
        self.service.state() == State::Running
    }

    fn is_running_or_stopping(&self) -> bool {
        matches!(self.service.state(), State::Running | State::Stopping)
    }

    pub fn state(&self) -> State {
        self.service.state()
    }

    pub fn config(&self) -> &Config {
        &self.inner.cfg
    }

    pub fn queue(&self) -> &Arc<SchedulerQueue> {
        &self.inner.queue
    }

    pub fn active_users(&self) -> Arc<ActiveUsersCleanupService> {
        self.inner.active_users.read().clone()
    }

    pub fn set_active_users(&self, active_users: Arc<ActiveUsersCleanupService>) {
        *self.inner.active_users.write() = active_users;
    }

    pub fn scheduler_lifecycler(&self) -> Option<&Arc<mimir_ring::lifecycler::BasicLifecycler>> {
        self.inner.scheduler_lifecycler.as_ref()
    }

    pub fn ring_http(&self) -> Option<&crate::http::SchedulerRingHttp> {
        self.inner.ring_http.as_ref()
    }

    pub fn metrics(&self) -> &SchedulerMetrics {
        &self.inner.metrics
    }

    pub fn queue_reservation_enabled(&self) -> bool {
        self.inner.cfg.queue_reservation_enabled
    }

    pub fn max_outstanding_per_tenant(&self) -> usize {
        self.inner.cfg.max_outstanding_per_tenant
    }

    pub fn queue_reservation_timeout(&self) -> Duration {
        self.inner.cfg.queue_reservation_timeout
    }

    pub fn pending_requests_snapshot(&self) -> Vec<SchedulerRequest> {
        self.inner
            .inflight_requests
            .lock()
            .values()
            .map(PendingEntry::to_request)
            .collect()
    }

    pub fn queue_error_response_for_test(error: Option<&QueueError>) -> SchedulerToFrontend {
        crate::scheduler_helpers::queue_error_response(error)
    }

    pub fn frontend_error_forward_outcome_for_test(ctx: &RequestContext, error: &Status) -> String {
        crate::scheduler_helpers::frontend_error_forward_outcome(ctx, error)
    }

    pub fn cancel_reason_for_test(ctx: &RequestContext) -> String {
        crate::scheduler_helpers::cancel_reason(ctx)
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn frontend_connected_for_test(
        &self,
        msg: &FrontendToScheduler,
    ) -> Result<(String, RequestContext), Status> {
        let (addr, ctx) = self.frontend_connected(msg).await?;
        Ok((addr.to_string(), ctx))
    }

    pub fn add_request_to_pending(&self, req: SchedulerRequest) {
        let key = InflightKey(Arc::from(req.frontend_addr.as_str()), req.query_id);
        let mut inflight = self.inner.inflight_requests.lock();
        inflight.insert(key, PendingEntry::Owned(Box::new(req)));
        self.inner
            .inflight_request_count
            .store(inflight.len() as i64, Ordering::Release);
    }

    pub(crate) fn add_meta_to_pending(&self, meta: &Arc<RequestMeta>) {
        let key = InflightKey(Arc::clone(&meta.frontend_addr), meta.query_id);
        let mut inflight = self.inner.inflight_requests.lock();
        inflight.insert(key, PendingEntry::Shared(Arc::clone(meta)));
        self.inner
            .inflight_request_count
            .store(inflight.len() as i64, Ordering::Release);
    }

    pub fn pending_request(&self, key: &RequestKey) -> Option<SchedulerRequest> {
        self.inner
            .inflight_requests
            .lock()
            .get(&KeyRef(&key.frontend_addr, key.query_id))
            .map(PendingEntry::to_request)
    }

    pub fn pending_request_count(&self) -> usize {
        self.inner.inflight_requests.lock().len()
    }

    pub fn is_pending(&self, key: &RequestKey) -> bool {
        self.inner
            .inflight_requests
            .lock()
            .contains_key(&KeyRef(&key.frontend_addr, key.query_id))
    }

    pub(crate) fn remove_pending(&self, frontend_addr: &str, query_id: u64) -> Option<PendingEntry> {
        let mut inflight = self.inner.inflight_requests.lock();
        let entry = inflight.remove(&KeyRef(frontend_addr, query_id));
        if entry.is_some() {
            self.inner
                .inflight_request_count
                .store(inflight.len() as i64, Ordering::Release);
        }
        entry
    }

    pub fn cancel_request_and_remove_from_pending(
        &self,
        key: &RequestKey,
        reason: &str,
    ) -> Option<SchedulerRequest> {
        let entry = self.remove_pending(&key.frontend_addr, key.query_id)?;
        entry.ctx().cancel(reason.to_string());
        Some(entry.to_request())
    }

    pub fn cleanup_metrics_for_inactive_user(&self, user: &str) {
        self.inner.metrics.cleanup_for_inactive_user(user);
        self.inner.queue.invalidate_tenant_metrics(user);
    }

    pub fn observe_queue_max_wait(&self) {
        let Some(gauge) = &self.inner.metrics.queue_max_wait else {
            return;
        };
        if self.inner.inflight_request_count.load(Ordering::Acquire) == 0 {
            gauge.set(0.0);
            return;
        }
        let inflight = self.inner.inflight_requests.lock();
        let mut oldest: Option<SystemTime> = None;
        for req in inflight.values() {
            if req.is_dispatched() {
                continue;
            }
            if req.ctx().is_cancelled() {
                continue;
            }
            let enqueue_time = req.enqueue_time();
            if oldest.is_none_or(|current| enqueue_time < current) {
                oldest = Some(enqueue_time);
            }
        }
        match oldest {
            None => gauge.set(0.0),
            Some(oldest) => {
                let elapsed = SystemTime::now()
                    .duration_since(oldest)
                    .unwrap_or(Duration::ZERO)
                    .as_secs_f64();
                gauge.set(elapsed);
            }
        }
    }

    pub async fn reap_reservations_at(&self, now: SystemTime) {
        let active_users = self.inner.active_users.read().clone();
        crate::scheduler_helpers::reap_reservations_at(
            &self.inner.queue,
            &self.inner.metrics,
            active_users.as_ref(),
            self.inner.log.as_ref(),
            now,
            self.inner.cfg.queue_reservation_timeout,
        )
        .await;
    }

    pub fn get_connected_frontend_clients_metric(&self) -> f64 {
        self.inner
            .connected_frontends
            .lock()
            .values()
            .map(|frontend| frontend.connections)
            .sum::<usize>() as f64
    }

    pub(crate) fn clone_for_callback(&self) -> Arc<Scheduler> {
        self.weak_self
            .upgrade()
            .unwrap_or_else(|| unreachable!("scheduler dropped while running"))
    }
}

#[path = "scheduler_part2.rs"]
pub(crate) mod scheduler_part2;

pub use self::scheduler_part2::{
    frontend_response_stream, querier_response_stream,
    ChannelFrontendLoopIo, ChannelQuerierLoopIo, FrontendLoopIo, QuerierLoopIo,
};
pub use crate::scheduler_helpers::{
    cancel_reason, cancelled_request_error_forward_outcome, frontend_error_forward_outcome,
    queue_error_response,
};

impl Scheduler {
    pub async fn forward_error_to_frontend_for_test(
        &self,
        ctx: &RequestContext,
        req: &SchedulerRequest,
        request_err: &str,
    ) {
        self.forward_error_to_frontend(ctx, req, request_err).await;
    }
}

impl Service for Scheduler {
    fn service_name(&self) -> String {
        self.service.service_name()
    }

    fn start_async(
        &self,
        parent_ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.start_async(parent_ctx)
    }

    fn await_running(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running()
    }

    fn await_running_ctx(
        &self,
        ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running_ctx(ctx)
    }

    fn stop_async(&self) {
        self.service.stop_async();
    }

    fn await_terminated(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated()
    }

    fn await_terminated_ctx(
        &self,
        ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated_ctx(ctx)
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.service.failure_case()
    }

    fn state(&self) -> State {
        self.service.state()
    }

    fn add_listener(
        &self,
        listener: Arc<dyn mimir_common::services::Listener>,
    ) -> mimir_common::services::ListenerHandle {
        self.service.add_listener(listener)
    }
}
