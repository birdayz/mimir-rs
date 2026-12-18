//! Ruler service, rule synchronization, and query APIs.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/ruler.go,
//! ruler_ring.go, and ruler_sync_queue.go.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::api::{
    next_token, token_greater_than_or_equal, ERR_ALERTING_RULES_EVALUATION_DISABLED,
    ERR_RULES_EVALUATION_DISABLED,
};
use crate::config::Config;
use crate::engine::GroupStateDesc;
use crate::manager::{
    apply_rule_group_limits, filter_rule_groups_by_enabled, filter_rule_groups_by_not_missing,
    DefaultMultiTenantManager, RuleGroupsByUser, RulesLimits,
};
use crate::rulestore::{Options, RuleStore};

pub const RULER_RING_KEY: &str = "ring";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuleSyncReason {
    Initial,
    Periodic,
    RingChange,
    ApiChange,
}

#[derive(Clone)]
pub struct RulerMetrics {
    pub sync_total: Arc<Mutex<HashMap<String, u64>>>,
    pub sync_duration_seconds: Arc<Mutex<Vec<f64>>>,
    pub list_rules_seconds: Arc<Mutex<Vec<f64>>>,
    pub load_rule_groups_seconds: Arc<Mutex<Vec<f64>>>,
    pub ring_check_errors: Arc<Mutex<u64>>,
    pub prom: Arc<RulerPromMetrics>,
}

#[derive(Clone)]
pub struct RulerPromMetrics {
    pub list_rules_seconds: prometheus::Histogram,
    pub load_rule_groups_seconds: prometheus::Histogram,
    pub ring_check_errors_total: prometheus::Counter,
    pub sync_rules_total: prometheus::CounterVec,
    pub sync_rules_duration_seconds: prometheus::Histogram,
    pub clients: prometheus::Gauge,
    pub client_request_duration: prometheus::HistogramVec,
}

impl RulerPromMetrics {
    fn new() -> Self {
        let histogram = |name: &str, help: &str, buckets: Vec<f64>| {
            prometheus::Histogram::with_opts(
                prometheus::HistogramOpts::new(name, help).buckets(buckets),
            )
            .unwrap_or_else(|_| std::process::abort())
        };
        let sync_rules_total = prometheus::CounterVec::new(
            prometheus::Opts::new(
                "cortex_ruler_sync_rules_total",
                "Total number of times the ruler sync operation triggered.",
            ),
            &["reason"],
        )
        .unwrap_or_else(|_| std::process::abort());
        for reason in ["initial", "periodic", "ring-change", "api-change"] {
            sync_rules_total.with_label_values(&[reason]);
        }
        Self {
            list_rules_seconds: histogram(
                "cortex_ruler_list_rules_seconds",
                "Time spent listing rules.",
                vec![0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 15.0, 30.0],
            ),
            load_rule_groups_seconds: histogram(
                "cortex_ruler_load_rule_groups_seconds",
                "Time spent loading the rule groups owned by this ruler from the object storage. This metric tracks the timing of both full and partial sync.",
                vec![0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 15.0, 30.0],
            ),
            ring_check_errors_total: prometheus::Counter::new(
                "cortex_ruler_ring_check_errors_total",
                "Number of errors that have occurred when checking the ring for ownership",
            )
            .unwrap_or_else(|_| std::process::abort()),
            sync_rules_total,
            sync_rules_duration_seconds: histogram(
                "cortex_ruler_sync_rules_duration_seconds",
                "Time spent syncing all rule groups owned by this ruler instance. This metric tracks the timing of both full and partial sync, and includes the time spent loading rule groups from the storage.",
                vec![1.0, 5.0, 10.0, 30.0, 60.0, 300.0, 600.0, 1800.0, 3600.0],
            ),
            clients: prometheus::Gauge::new(
                "cortex_ruler_clients",
                "The current number of ruler clients in the pool.",
            )
            .unwrap_or_else(|_| std::process::abort()),
            client_request_duration: prometheus::HistogramVec::new(
                prometheus::HistogramOpts::new(
                    "cortex_ruler_client_request_duration_seconds",
                    "Time spent executing requests to the ruler.",
                )
                .buckets(prometheus::exponential_buckets(0.008, 4.0, 7).unwrap_or_default()),
                &["operation", "status_code"],
            )
            .unwrap_or_else(|_| std::process::abort()),
        }
    }

    fn register(&self, registry: &prometheus::Registry) {
        let _ = registry.register(Box::new(self.list_rules_seconds.clone()));
        let _ = registry.register(Box::new(self.load_rule_groups_seconds.clone()));
        let _ = registry.register(Box::new(self.ring_check_errors_total.clone()));
        let _ = registry.register(Box::new(self.sync_rules_total.clone()));
        let _ = registry.register(Box::new(self.sync_rules_duration_seconds.clone()));
        let _ = registry.register(Box::new(self.clients.clone()));
        let _ = registry.register(Box::new(self.client_request_duration.clone()));
    }
}

impl Default for RulerMetrics {
    fn default() -> Self {
        Self {
            sync_total: Arc::new(Mutex::new(HashMap::new())),
            sync_duration_seconds: Arc::new(Mutex::new(Vec::new())),
            list_rules_seconds: Arc::new(Mutex::new(Vec::new())),
            load_rule_groups_seconds: Arc::new(Mutex::new(Vec::new())),
            ring_check_errors: Arc::new(Mutex::new(0)),
            prom: Arc::new(RulerPromMetrics::new()),
        }
    }
}

impl RulerMetrics {
    pub fn register(&self, registry: &prometheus::Registry) {
        self.prom.register(registry);
    }
}

pub struct SyncQueue {
    queue: Mutex<HashSet<String>>,
    notify: Notify,
    poll_interval: Duration,
}

impl SyncQueue {
    pub fn new(poll_interval: Duration) -> Self {
        Self {
            queue: Mutex::new(HashSet::new()),
            notify: Notify::new(),
            poll_interval,
        }
    }

    pub fn enqueue(&self, users: &[String]) {
        let mut queue = self.queue.lock();
        for user in users {
            queue.insert(user.clone());
        }
        drop(queue);
        self.notify.notify_one();
    }

    pub fn drain(&self) -> Vec<String> {
        let mut queue = self.queue.lock();
        queue.drain().collect()
    }

    pub fn poll_interval(&self) -> Duration {
        self.poll_interval
    }

    pub async fn wait_for_work(&self) {
        self.notify.notified().await;
    }
}

/// Client side of the cortex.Ruler gRPC service, used to fan out GetRules
/// and SyncRules to the other rulers in the ring.
#[async_trait::async_trait]
pub trait RulerClientPool: Send + Sync {
    async fn rules(
        &self,
        addr: &str,
        user: &str,
        request: mimir_proto::rulerpb::RulesRequest,
    ) -> Result<mimir_proto::rulerpb::RulesResponse, String>;
    async fn sync_rules(&self, addr: &str, user_ids: Vec<String>) -> Result<(), String>;
}

/// Tonic implementation of [`RulerClientPool`] honoring configured gRPC TLS/mTLS settings.
#[derive(Default)]
pub struct GrpcRulerClientPool {
    grpc_config: crate::config::GrpcClientConfig,
    channels: Mutex<HashMap<String, tonic::transport::Channel>>,
    request_duration: Option<prometheus::HistogramVec>,
}

impl GrpcRulerClientPool {
    /// newRulerClientFactory: every RPC observes `cortex_ruler_client_request_duration_seconds`
    /// (dskit grpcclient.Instrument).
    pub fn with_request_duration(request_duration: prometheus::HistogramVec) -> Self {
        Self {
            grpc_config: crate::config::GrpcClientConfig::default(),
            channels: Mutex::new(HashMap::new()),
            request_duration: Some(request_duration),
        }
    }

    pub fn with_config(
        grpc_config: crate::config::GrpcClientConfig,
        request_duration: Option<prometheus::HistogramVec>,
    ) -> Self {
        Self {
            grpc_config,
            channels: Mutex::new(HashMap::new()),
            request_duration,
        }
    }

    pub fn grpc_config(&self) -> &crate::config::GrpcClientConfig {
        &self.grpc_config
    }

    pub fn endpoint(&self, addr: &str) -> Result<mimir_common::grpc::GrpcEndpoint, String> {
        self.grpc_config.build_endpoint(addr)
    }

    fn channel(&self, addr: &str) -> Result<tonic::transport::Channel, String> {
        if let Some(c) = self.channels.lock().get(addr) {
            return Ok(c.clone());
        }
        let channel = self.endpoint(addr)?.connect_lazy();
        self.channels
            .lock()
            .insert(addr.to_string(), channel.clone());
        Ok(channel)
    }

    fn client(
        &self,
        addr: &str,
    ) -> Result<
        mimir_proto::rulerpb::ruler_client::RulerClient<
            mimir_common::grpc_compression::GrpcCompressionChannel,
        >,
        String,
    > {
        let channel = self.channel(addr)?;
        let settings = self.grpc_config.to_grpc_client_settings();
        Ok(mimir_proto::rulerpb::ruler_client::RulerClient::new(
            settings.compression_channel(channel),
        )
        .max_decoding_message_size(settings.max_recv_msg_size)
        .max_encoding_message_size(settings.max_send_msg_size))
    }

    fn insert_cluster_label<T>(&self, req: &mut tonic::Request<T>) -> Result<(), String> {
        if !self.grpc_config.cluster_validation_label.is_empty() {
            let v = tonic::metadata::MetadataValue::try_from(
                self.grpc_config.cluster_validation_label.as_str(),
            )
            .map_err(|e| e.to_string())?;
            req.metadata_mut().insert("x-cluster", v);
        }
        Ok(())
    }

    fn observe<T>(
        &self,
        method: &str,
        start: std::time::Instant,
        result: &Result<T, tonic::Status>,
    ) {
        if let Some(histogram) = &self.request_duration {
            histogram
                .with_label_values(&[method, client_instrumentation_label(result.as_ref().err())])
                .observe(start.elapsed().as_secs_f64());
        }
    }
}

/// dskit middleware instrumentationLabel.getInstrumentationLabel for client interceptors
/// (masked HTTP statuses, gRPC codes not reported).
fn client_instrumentation_label(err: Option<&tonic::Status>) -> &'static str {
    match err.map(tonic::Status::code) {
        None | Some(tonic::Code::Ok) => "2xx",
        Some(tonic::Code::Cancelled) => "cancel",
        Some(_) => "error",
    }
}

#[async_trait::async_trait]
impl RulerClientPool for GrpcRulerClientPool {
    async fn rules(
        &self,
        addr: &str,
        user: &str,
        request: mimir_proto::rulerpb::RulesRequest,
    ) -> Result<mimir_proto::rulerpb::RulesResponse, String> {
        let mut client = self.client(addr)?;
        let mut req = tonic::Request::new(request);
        let value = tonic::metadata::MetadataValue::try_from(user).map_err(|e| e.to_string())?;
        req.metadata_mut().insert("x-scope-orgid", value);
        self.insert_cluster_label(&mut req)?;
        let start = std::time::Instant::now();
        let result = client.rules(req).await;
        self.observe("/ruler.Ruler/Rules", start, &result);
        result.map(|r| r.into_inner()).map_err(|e| e.to_string())
    }

    async fn sync_rules(&self, addr: &str, user_ids: Vec<String>) -> Result<(), String> {
        let mut client = self.client(addr)?;
        let mut req = tonic::Request::new(mimir_proto::rulerpb::SyncRulesRequest { user_ids });
        req.metadata_mut().insert(
            "x-scope-orgid",
            tonic::metadata::MetadataValue::from_static(""),
        );
        self.insert_cluster_label(&mut req)?;
        let start = std::time::Instant::now();
        let result = client.sync_rules(req).await;
        self.observe("/ruler.Ruler/SyncRules", start, &result);
        result.map(|_| ()).map_err(|e| e.to_string())
    }
}

/// The ring this ruler shards rule groups with, and its own identity in it.
#[derive(Clone)]
pub struct RulerRingMembership {
    pub ring: Arc<crate::ring::RulerRing>,
    pub instance_id: String,
    pub instance_addr: String,
}

pub struct Ruler {
    pub cfg: Config,
    pub manager: Arc<DefaultMultiTenantManager>,
    pub store: Arc<dyn RuleStore>,
    pub limits: Arc<dyn RulesLimits>,
    pub metrics: RulerMetrics,
    pub outbound_sync_queue: Arc<SyncQueue>,
    pub inbound_sync_queue: Arc<SyncQueue>,
    pub tasks: Mutex<Vec<JoinHandle<()>>>,
    pub running: Mutex<bool>,
    pub scheduler: Arc<crate::scheduler::Scheduler>,
    pub sync_backoff: mimir_common::backoff::BackoffConfig,
    membership: parking_lot::RwLock<Option<RulerRingMembership>>,
    clients: parking_lot::RwLock<Option<Arc<dyn RulerClientPool>>>,
    notifier: parking_lot::RwLock<Option<Arc<dyn crate::notifier::AlertNotifier>>>,
    active_blocking_syncs: Arc<std::sync::atomic::AtomicUsize>,
    blocking_sync_done: Arc<tokio::sync::Notify>,
}

struct BlockingSyncGuard {
    active: Arc<std::sync::atomic::AtomicUsize>,
    done: Arc<tokio::sync::Notify>,
}

impl BlockingSyncGuard {
    fn new(active: Arc<std::sync::atomic::AtomicUsize>, done: Arc<tokio::sync::Notify>) -> Self {
        active.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self { active, done }
    }
}

impl Drop for BlockingSyncGuard {
    fn drop(&mut self) {
        if self
            .active
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
            == 1
        {
            self.done.notify_waiters();
        }
    }
}

impl Ruler {
    pub fn new(
        cfg: Config,
        manager: Arc<DefaultMultiTenantManager>,
        store: Arc<dyn RuleStore>,
        limits: Arc<dyn RulesLimits>,
    ) -> Self {
        let metrics = RulerMetrics::default();
        let default_clients: Arc<dyn RulerClientPool> = Arc::new(GrpcRulerClientPool::with_config(
            cfg.ruler_client.clone(),
            Some(metrics.prom.client_request_duration.clone()),
        ));
        Self {
            outbound_sync_queue: Arc::new(SyncQueue::new(cfg.outbound_sync_queue_poll_interval)),
            inbound_sync_queue: Arc::new(SyncQueue::new(cfg.inbound_sync_queue_poll_interval)),
            cfg,
            manager,
            store,
            limits,
            metrics,
            tasks: Mutex::new(Vec::new()),
            running: Mutex::new(false),
            scheduler: Arc::new(crate::scheduler::Scheduler::default()),
            sync_backoff: mimir_common::backoff::BackoffConfig {
                min_backoff: Duration::from_secs(3),
                max_backoff: Duration::from_secs(15),
                max_retries: 3,
            },
            membership: parking_lot::RwLock::new(None),
            clients: parking_lot::RwLock::new(Some(default_clients)),
            notifier: parking_lot::RwLock::new(None),
            active_blocking_syncs: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            blocking_sync_done: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Enables ring sharding: only rule groups owned by this instance are
    /// loaded (filterRuleGroupsByOwnership), restricted to the tenant's
    /// shuffle shard when `ruler_tenant_shard_size > 0`.
    pub fn set_ring(&self, membership: RulerRingMembership) {
        *self.membership.write() = Some(membership);
    }

    pub fn ring_membership(&self) -> Option<RulerRingMembership> {
        self.membership.read().clone()
    }

    pub fn set_client_pool(&self, clients: Arc<dyn RulerClientPool>) {
        *self.clients.write() = Some(clients);
    }

    pub fn client_pool(&self) -> Option<Arc<dyn RulerClientPool>> {
        self.clients.read().clone()
    }

    fn user_ring(
        &self,
        membership: &RulerRingMembership,
        user: &str,
    ) -> Option<Arc<mimir_ring::ring::Ring>> {
        let shard_size = self.limits.ruler_tenant_shard_size(user);
        if shard_size > 0 {
            let sub = membership.ring.shuffle_shard(user, shard_size as usize);
            sub.has_instance(&membership.instance_id).then_some(sub)
        } else {
            Some(Arc::clone(&membership.ring.ring))
        }
    }

    fn filter_rule_groups_by_ownership(
        &self,
        user: &str,
        groups: Vec<mimir_proto::rulespb::RuleGroupDesc>,
        ring: &mimir_ring::ring::Ring,
        instance_addr: &str,
        reason: RuleSyncReason,
    ) -> Result<Vec<mimir_proto::rulespb::RuleGroupDesc>, String> {
        let op = if reason == RuleSyncReason::Initial {
            crate::ring::RULE_SYNC_RING_OP
        } else {
            crate::ring::RULE_EVAL_RING_OP
        };
        let mut owned = Vec::new();
        for g in groups {
            match ring.get(crate::manager::token_for_group(&g), op) {
                Ok(set) => {
                    if set
                        .instances
                        .first()
                        .is_some_and(|i| i.addr == instance_addr)
                    {
                        owned.push(g);
                    }
                }
                Err(err) => {
                    self.metrics.prom.ring_check_errors_total.inc();
                    *self.metrics.ring_check_errors.lock() += 1;
                    let msg = format!("error reading ring to verify rule group ownership: {err}");
                    tracing::error!(
                        user,
                        namespace = %g.namespace,
                        group = %g.name,
                        err = %msg,
                        "failed to check if the ruler replica owns the rule group"
                    );
                    if reason == RuleSyncReason::Initial {
                        return Err(msg);
                    }
                }
            }
        }
        Ok(owned)
    }
}

impl Ruler {
    pub fn start(&self) {
        let mut running = self.running.lock();
        if *running {
            return;
        }
        *running = true;
        self.manager.start();
    }

    /// Starts per-group evaluation (Group.run for every loaded group) with
    /// notifications delivered through `notifier`.
    pub fn start_evaluations(&self, notifier: Option<Arc<dyn crate::notifier::AlertNotifier>>) {
        *self.notifier.write() = notifier.clone();
        self.manager.set_notifier(notifier.clone());
        self.scheduler.start(Arc::clone(&self.manager), notifier);
    }

    pub fn set_notifier(&self, notifier: Option<Arc<dyn crate::notifier::AlertNotifier>>) {
        *self.notifier.write() = notifier.clone();
        self.manager.set_notifier(notifier);
    }

    /// Gracefully stops the ruler, draining in-flight rule evaluations and
    /// waiting for notification senders to flush queued alerts within `timeout`.
    pub async fn shutdown(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        *self.running.lock() = false;
        // Fence in-flight sync closures immediately so they cannot map additional tenants or
        // install managers while shutdown drains.
        self.manager.mark_stopping();
        for task in self.tasks.lock().drain(..) {
            task.abort();
        }
        // Wait for any already-running spawn_blocking sync jobs to finish before manager cleanup.
        while self
            .active_blocking_syncs
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
        {
            let notified = self.blocking_sync_done.notified();
            if self
                .active_blocking_syncs
                .load(std::sync::atomic::Ordering::Acquire)
                == 0
            {
                break;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            if tokio::time::timeout(remaining, notified).await.is_err() {
                break;
            }
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        self.scheduler.shutdown(remaining).await;
        let notifier = self.notifier.write().take();
        self.manager.set_notifier(None);
        if let Some(notifier) = notifier {
            let remaining = deadline.saturating_duration_since(Instant::now());
            notifier.shutdown(remaining).await;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        self.manager.stop_with_timeout(remaining).await;
    }

    #[cfg(test)]
    pub async fn wait_for_blocking_syncs(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while self
            .active_blocking_syncs
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
        {
            let notified = self.blocking_sync_done.notified();
            if self
                .active_blocking_syncs
                .load(std::sync::atomic::Ordering::Acquire)
                == 0
            {
                return true;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            if tokio::time::timeout(remaining, notified).await.is_err() {
                return false;
            }
        }
        true
    }

    pub fn stop(&self) {
        let timeout = self.cfg.notification_timeout;
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
                tokio::task::block_in_place(|| handle.block_on(self.shutdown(timeout)));
                return;
            }
            *self.running.lock() = false;
            self.manager.mark_stopping();
            for task in self.tasks.lock().drain(..) {
                task.abort();
            }
            self.scheduler.stop();
            self.manager.set_notifier(None);
            self.manager.stop();
            if let Some(notifier) = self.notifier.write().take() {
                handle.spawn(async move {
                    notifier.shutdown(timeout).await;
                });
            }
            return;
        }
        match tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
        {
            Ok(rt) => rt.block_on(self.shutdown(timeout)),
            Err(_) => {
                *self.running.lock() = false;
                for task in self.tasks.lock().drain(..) {
                    task.abort();
                }
                self.scheduler.stop();
                self.manager.set_notifier(None);
                self.manager.stop();
                let _ = self.notifier.write().take();
            }
        }
    }

    /// Ruler.initialSync: retries initial rule synchronization with exponential
    /// backoff and fails startup if all attempts fail.
    pub async fn initial_sync(&self) -> Result<(), String> {
        let mut boff = mimir_common::backoff::Backoff::new(self.sync_backoff);
        let mut last_err: Option<String> = None;
        while boff.ongoing() {
            if let Some(ref err) = last_err {
                tracing::warn!(
                    %err,
                    num_retries = boff.num_retries(),
                    "unable to do initial sync; will retry"
                );
            }
            match self.sync_rules(&[], RuleSyncReason::Initial, true).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    last_err = Some(err);
                    let delay = boff.next_delay();
                    if boff.ongoing() && !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                }
            }
        }
        match last_err {
            Some(err) => Err(format!("unable to do initial sync: {err}")),
            None => Err(format!(
                "unable to do initial sync: {}",
                boff.err()
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "backoff terminated".into())
            )),
        }
    }

    /// Ruler.run: initial sync (with retry; fails startup if retries are
    /// exhausted), then periodic sync with jitter, ring-change sync (with
    /// optional debounce), inbound API-change syncs and outbound SyncRules
    /// fan-out.
    pub async fn run(self: Arc<Self>) -> Result<(), String> {
        self.initial_sync().await?;
        self.run_loop().await;
        Ok(())
    }

    /// The part of Ruler.run after the initial sync (done in starting()).
    pub async fn run_loop(self: Arc<Self>) {
        let outbound = Arc::clone(&self);
        let outbound_task = tokio::spawn(async move { outbound.run_outbound_sync_queue().await });
        self.tasks.lock().push(outbound_task);
        let mut periodic = tokio::time::interval(mimir_common::time::duration_with_jitter(
            self.cfg.poll_interval,
            0.1,
        ));
        periodic.tick().await;
        let mut ring_ticker = tokio::time::interval(mimir_common::time::duration_with_jitter(
            Duration::from_secs(5),
            0.2,
        ));
        ring_ticker.tick().await;
        let mut inbound = tokio::time::interval(
            self.cfg
                .inbound_sync_queue_poll_interval
                .max(Duration::from_millis(10)),
        );
        inbound.tick().await;
        let mut ring_last = self.ring_membership().and_then(|m| {
            m.ring
                .ring
                .get_all_healthy(crate::ring::RULE_EVAL_RING_OP)
                .ok()
        });
        let mut debounce_deadline: Option<tokio::time::Instant> = None;
        let mut first_pending_at: Option<tokio::time::Instant> = None;
        loop {
            let debounce = async {
                match debounce_deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending::<()>().await,
                }
            };
            let result = tokio::select! {
                _ = periodic.tick() => self.sync_rules(&[], RuleSyncReason::Periodic, true).await,
                _ = ring_ticker.tick() => {
                    let curr = self.ring_membership().and_then(|m| m.ring.ring.get_all_healthy(crate::ring::RULE_EVAL_RING_OP).ok());
                    let changed = match (&ring_last, &curr) {
                        (Some(a), Some(b)) => mimir_ring::ring::replication_set::has_replication_set_changed(a, b),
                        (None, None) => false,
                        _ => true,
                    };
                    if changed {
                        ring_last = curr;
                        if self.cfg.ring_change_debounce.is_zero() {
                            self.sync_rules(&[], RuleSyncReason::RingChange, true).await
                        } else {
                            let now = tokio::time::Instant::now();
                            let first = *first_pending_at.get_or_insert(now);
                            let max_at = first + self.cfg.ring_change_max_debounce;
                            debounce_deadline = Some((now + self.cfg.ring_change_debounce).min(max_at.max(now)));
                            Ok(())
                        }
                    } else {
                        Ok(())
                    }
                }
                _ = debounce => {
                    debounce_deadline = None;
                    first_pending_at = None;
                    self.sync_rules(&[], RuleSyncReason::RingChange, true).await
                }
                _ = inbound.tick() => {
                    let users = self.inbound_sync_queue.drain();
                    if users.is_empty() {
                        Ok(())
                    } else {
                        let mut users = users;
                        users.sort();
                        self.sync_rules(&users, RuleSyncReason::ApiChange, false).await
                    }
                }
            };
            if let Err(err) = result {
                tracing::error!(%err, "unable to sync rules");
            }
        }
    }

    async fn run_outbound_sync_queue(&self) {
        let mut tick = tokio::time::interval(
            self.cfg
                .outbound_sync_queue_poll_interval
                .max(Duration::from_millis(10)),
        );
        loop {
            tick.tick().await;
            let mut users = self.outbound_sync_queue.drain();
            if users.is_empty() {
                continue;
            }
            users.sort();
            self.notify_sync_rules_to_ring(users).await;
        }
    }

    /// notifySyncRules: calls SyncRules on every ruler in the ring (fire and
    /// forget); without a ring only this instance is notified.
    pub async fn notify_sync_rules_to_ring(&self, users: Vec<String>) {
        let clients = self.clients.read().clone();
        let Some((membership, clients)) = self.ring_membership().zip(clients) else {
            self.inbound_sync_queue.enqueue(&users);
            return;
        };
        let op = crate::ring::RULE_SYNC_RING_OP;
        let rulers = match membership
            .ring
            .ring
            .get_subring_for_operation_states(op)
            .get_replication_set_for_operation(op)
        {
            Ok(set) => set,
            Err(err) => {
                tracing::warn!(%err, "failed to trigger rules sync on remote rulers upon user config change (the config will be re-synced periodically)");
                return;
            }
        };
        let calls = rulers.instances.iter().map(|inst| {
            let clients = Arc::clone(&clients);
            let users = users.clone();
            let addr = inst.addr.clone();
            async move { clients.sync_rules(&addr, users).await }
        });
        let errors: Vec<String> = futures::future::join_all(calls)
            .await
            .into_iter()
            .filter_map(Result::err)
            .collect();
        if !errors.is_empty() {
            tracing::warn!(err = %errors.join("; "), "failed to trigger rules sync on remote rulers upon user config change (the config will be re-synced periodically)");
        }
    }

    pub async fn notify_sync_rules_async(&self, user: &str) {
        if self.limits.ruler_sync_rules_on_changes_enabled(user) {
            self.outbound_sync_queue.enqueue(&[user.to_string()]);
        }
    }

    pub async fn sync_rules(
        &self,
        user_ids: &[String],
        reason: RuleSyncReason,
        cache_lookup_enabled: bool,
    ) -> Result<(), String> {
        let start = Instant::now();
        let opts = Options {
            disable_cache: !cache_lookup_enabled,
        };
        let mut configs = if user_ids.is_empty() {
            let list_start = Instant::now();
            let users = self
                .store
                .list_all_users(opts)
                .await
                .map_err(|e| e.to_string())?;
            let configs = self
                .list_rule_groups_for_users(&users, opts, reason)
                .await?;
            self.metrics
                .prom
                .list_rules_seconds
                .observe(list_start.elapsed().as_secs_f64());
            configs
        } else {
            self.list_rule_groups_for_users(user_ids, opts, reason)
                .await?
        };
        let load_start = Instant::now();
        let missing = self
            .store
            .load_rule_groups(&mut configs, opts)
            .await
            .map_err(|e| e.to_string())?;
        self.metrics
            .prom
            .load_rule_groups_seconds
            .observe(load_start.elapsed().as_secs_f64());
        configs = filter_rule_groups_by_not_missing(&configs, &missing);
        configs = filter_rule_groups_by_enabled(&configs, self.limits.as_ref());
        configs = apply_rule_group_limits(&configs, self.limits.as_ref(), &self.cfg);
        if self.manager.is_stopped() {
            return Ok(());
        }
        if user_ids.is_empty() {
            if tokio::runtime::Handle::try_current().is_ok() {
                let manager = Arc::clone(&self.manager);
                let sync_guard = BlockingSyncGuard::new(
                    Arc::clone(&self.active_blocking_syncs),
                    Arc::clone(&self.blocking_sync_done),
                );
                tokio::task::spawn_blocking(move || {
                    let _guard = sync_guard;
                    manager.sync_full_rule_groups(&configs);
                })
                .await
                .map_err(|e| format!("rule sync task panicked: {e}"))?;
            } else {
                self.manager.sync_full_rule_groups(&configs);
            }
        } else {
            for user in user_ids {
                configs.entry(user.clone()).or_default();
            }
            if tokio::runtime::Handle::try_current().is_ok() {
                let manager = Arc::clone(&self.manager);
                let sync_guard = BlockingSyncGuard::new(
                    Arc::clone(&self.active_blocking_syncs),
                    Arc::clone(&self.blocking_sync_done),
                );
                tokio::task::spawn_blocking(move || {
                    let _guard = sync_guard;
                    manager.sync_partial_rule_groups(&configs);
                })
                .await
                .map_err(|e| format!("rule sync task panicked: {e}"))?;
            } else {
                self.manager.sync_partial_rule_groups(&configs);
            }
        }
        self.scheduler.notify_sync();
        let elapsed = start.elapsed().as_secs_f64();
        self.metrics.sync_duration_seconds.lock().push(elapsed);
        self.metrics
            .prom
            .sync_rules_duration_seconds
            .observe(elapsed);
        let key = match reason {
            RuleSyncReason::Initial => "initial",
            RuleSyncReason::Periodic => "periodic",
            RuleSyncReason::RingChange => "ring-change",
            RuleSyncReason::ApiChange => "api-change",
        };
        *self
            .metrics
            .sync_total
            .lock()
            .entry(key.to_string())
            .or_insert(0) += 1;
        self.metrics
            .prom
            .sync_rules_total
            .with_label_values(&[key])
            .inc();
        Ok(())
    }

    async fn list_rule_groups_for_users(
        &self,
        users: &[String],
        opts: Options,
        reason: RuleSyncReason,
    ) -> Result<RuleGroupsByUser, String> {
        let membership = self.ring_membership();
        let mut out = RuleGroupsByUser::new();
        for user in users {
            if !mimir_common::allow_list::AllowList::is_allowed(
                Some(&mimir_common::allow_list::AllowList::new(
                    &self.cfg.enabled_tenants,
                    &self.cfg.disabled_tenants,
                )),
                user,
            ) {
                continue;
            }
            let user_ring = match &membership {
                Some(m) => match self.user_ring(m, user) {
                    Some(ring) => Some(ring),
                    None => continue,
                },
                None => None,
            };
            let groups = self
                .store
                .list_rule_groups_for_user_and_namespace(user, "", opts)
                .await
                .map_err(|e| format!("failed to fetch rule groups for user {user}: {e}"))?;
            let groups = match (&membership, user_ring) {
                (Some(m), Some(ring)) => self.filter_rule_groups_by_ownership(
                    user,
                    groups,
                    &ring,
                    &m.instance_addr,
                    reason,
                )?,
                _ => groups,
            };
            if !groups.is_empty() {
                out.insert(user.clone(), groups);
            }
        }
        Ok(out)
    }

    pub fn notify_sync_rules(&self, user_ids: &[String]) -> Vec<String> {
        let mut called = Vec::new();
        for user in user_ids {
            self.inbound_sync_queue.enqueue(std::slice::from_ref(user));
            called.push(user.clone());
        }
        called
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn get_rules(
        &self,
        user: &str,
        filter: &str,
        rule_names: &[String],
        rule_groups: &[String],
        files: &[String],
        exclude_alerts: bool,
        max_groups: i32,
        next_token_value: &str,
    ) -> Result<(Vec<GroupStateDesc>, String, Vec<String>), String> {
        if !self.limits.ruler_recording_rules_evaluation_enabled(user)
            && !self.limits.ruler_alerting_rules_evaluation_enabled(user)
        {
            return Err("all rule evaluation is disabled for user".into());
        }
        let mut groups = self.manager.group_states(user);
        for group in &mut groups {
            if let Some(group_desc) = &mut group.group {
                group_desc.rules = group_rules_from_state(&group.rules);
            }
        }
        groups.sort_by(|a, b| {
            let a = a.group.as_ref();
            let b = b.group.as_ref();
            a.map(|g| (&g.namespace, &g.name))
                .cmp(&b.map(|g| (&g.namespace, &g.name)))
        });
        let mut warnings = Vec::new();
        if !self.limits.ruler_recording_rules_evaluation_enabled(user) {
            warnings.push(ERR_RULES_EVALUATION_DISABLED.into());
        }
        if !self.limits.ruler_alerting_rules_evaluation_enabled(user) {
            warnings.push(ERR_ALERTING_RULES_EVALUATION_DISABLED.into());
        }
        let name_filter: HashSet<&str> = rule_names.iter().map(String::as_str).collect();
        let group_filter: HashSet<&str> = rule_groups.iter().map(String::as_str).collect();
        let file_filter: HashSet<&str> = files.iter().map(String::as_str).collect();
        let mut found_token = next_token_value.is_empty();
        let mut filtered = Vec::new();
        for mut group in groups {
            let group_desc = group.group.clone().unwrap_or_default();
            if !group_filter.is_empty() && !group_filter.contains(group_desc.name.as_str()) {
                continue;
            }
            if !file_filter.is_empty() && !file_filter.contains(group_desc.namespace.as_str()) {
                continue;
            }
            if !found_token {
                let token = next_token(&group_desc.namespace, &group_desc.name);
                if !token_greater_than_or_equal(&token, next_token_value) {
                    continue;
                }
                found_token = true;
            }
            group.rules.retain(|rule| {
                let desc = rule.rule.clone().unwrap_or_default();
                let is_alert = !desc.alert.is_empty();
                let name = if is_alert { &desc.alert } else { &desc.record };
                if !name_filter.is_empty() && !name_filter.contains(name.as_str()) {
                    return false;
                }
                match filter {
                    "alert" => is_alert,
                    "record" => !is_alert,
                    _ => true,
                }
            });
            if exclude_alerts {
                for rule in &mut group.rules {
                    rule.alerts.clear();
                }
            }
            if !group.rules.is_empty() {
                filtered.push(group);
            }
        }
        let mut token = String::new();
        if max_groups > 0 && filtered.len() > max_groups as usize {
            let group_for_token = filtered[max_groups as usize]
                .group
                .clone()
                .unwrap_or_default();
            token = next_token(&group_for_token.namespace, &group_for_token.name);
            filtered.truncate(max_groups as usize);
        }
        Ok((filtered, token, warnings))
    }

    /// Ruler.getLocalRules.
    pub fn get_local_rules(
        &self,
        user: &str,
        req: &mimir_proto::rulerpb::RulesRequest,
    ) -> Result<Vec<mimir_proto::rulerpb::GroupStateDesc>, String> {
        let (get_recording, get_alerting) = match req.filter {
            0 => (true, true),
            1 => (false, true),
            2 => (true, false),
            other => return Err(format!("unexpected rule filter {other}")),
        };
        let file_set: HashSet<&str> = req.file.iter().map(String::as_str).collect();
        let group_set: HashSet<&str> = req.rule_group.iter().map(String::as_str).collect();
        let rule_set: HashSet<&str> = req.rule_name.iter().map(String::as_str).collect();
        let filtered = |set: &HashSet<&str>, v: &str| !set.is_empty() && !set.contains(v);
        let mut found_token = false;
        let mut out = Vec::new();
        for group in self.manager.group_states(user) {
            let desc = group.group.clone().unwrap_or_default();
            if filtered(&group_set, &desc.name) {
                continue;
            }
            if !req.next_token.is_empty() && !found_token {
                if !token_greater_than_or_equal(
                    &next_token(&desc.namespace, &desc.name),
                    &req.next_token,
                ) {
                    continue;
                }
                found_token = true;
            }
            if filtered(&file_set, &desc.namespace) {
                continue;
            }
            let mut active_rules = Vec::new();
            for rule in group.rules {
                let rule_desc = rule.rule.clone().unwrap_or_default();
                let is_alert = !rule_desc.alert.is_empty();
                let name = if is_alert {
                    &rule_desc.alert
                } else {
                    &rule_desc.record
                };
                if filtered(&rule_set, name) {
                    continue;
                }
                if (is_alert && !get_alerting) || (!is_alert && !get_recording) {
                    continue;
                }
                active_rules.push(mimir_proto::rulerpb::RuleStateDesc {
                    rule: rule.rule,
                    state: if is_alert { rule.state } else { String::new() },
                    health: rule.health,
                    last_error: rule.last_error,
                    alerts: if is_alert && !req.exclude_alerts {
                        rule.alerts
                    } else {
                        Vec::new()
                    },
                    evaluation_timestamp: crate::model::go_timestamp_from_ns(
                        rule.evaluation_timestamp_ns,
                    ),
                    evaluation_duration: mimir_proto::well_known::GoDuration(
                        rule.evaluation_duration_ns,
                    ),
                });
            }
            if active_rules.is_empty() {
                continue;
            }
            if req.max_groups > 0 && out.len() == req.max_groups as usize + 1 {
                break;
            }
            out.push(mimir_proto::rulerpb::GroupStateDesc {
                group: Some(desc),
                active_rules,
                evaluation_timestamp: crate::model::go_timestamp_from_ns(
                    group.evaluation_timestamp_ns,
                ),
                evaluation_duration: mimir_proto::well_known::GoDuration(
                    group.evaluation_duration_ns,
                ),
            });
        }
        Ok(out)
    }

    /// The gRPC Ruler.Rules handler.
    pub async fn rules(
        &self,
        user: &str,
        request: &mimir_proto::rulerpb::RulesRequest,
    ) -> Result<mimir_proto::rulerpb::RulesResponse, String> {
        if user.is_empty() {
            return Err("no user id found in context".into());
        }
        let groups = self.get_local_rules(user, request)?;
        let mut warnings = Vec::new();
        if !self.limits.ruler_recording_rules_evaluation_enabled(user) {
            warnings.push(ERR_RULES_EVALUATION_DISABLED.to_string());
        }
        if !self.limits.ruler_alerting_rules_evaluation_enabled(user) {
            warnings.push(ERR_ALERTING_RULES_EVALUATION_DISABLED.to_string());
        }
        Ok(mimir_proto::rulerpb::RulesResponse { groups, warnings })
    }

    /// Ruler.GetRules: fetches the rules from every ruler of the tenant's
    /// shard (or only locally without a ring), merges and paginates them.
    pub async fn get_rules_distributed(
        &self,
        user: &str,
        req: mimir_proto::rulerpb::RulesRequest,
    ) -> Result<(mimir_proto::rulerpb::RulesResponse, String), String> {
        if user.is_empty() {
            return Err("no user id found in context".into());
        }
        if !self.limits.ruler_recording_rules_evaluation_enabled(user)
            && !self.limits.ruler_alerting_rules_evaluation_enabled(user)
        {
            return Err(crate::api::ERR_TENANT_RULE_EVALUATION_DISABLED.into());
        }
        let clients = self.clients.read().clone();
        let mut merged = Vec::new();
        let mut warnings = Vec::new();
        match (self.ring_membership(), clients) {
            (Some(membership), Some(clients)) => {
                let shard_size = self.limits.ruler_tenant_shard_size(user);
                let ring = if shard_size > 0 {
                    membership.ring.shuffle_shard(user, shard_size as usize)
                } else {
                    Arc::clone(&membership.ring.ring)
                };
                let op = crate::ring::RULE_EVAL_RING_OP;
                let rulers = ring
                    .get_subring_for_operation_states(op)
                    .get_replication_set_for_operation(op)
                    .map_err(|e| e.to_string())?;
                let calls = rulers.instances.iter().map(|inst| {
                    let clients = Arc::clone(&clients);
                    let req = req.clone();
                    let (id, addr) = (inst.id.clone(), inst.addr.clone());
                    async move {
                        clients.rules(&addr, user, req).await.map_err(|e| {
                            format!("unable to retrieve rules from ruler {id} {addr}: {e}")
                        })
                    }
                });
                for result in futures::future::join_all(calls).await {
                    let resp = result?;
                    merged.extend(resp.groups);
                    warnings.extend(resp.warnings);
                }
            }
            _ => {
                let resp = self.rules(user, &req).await?;
                merged = resp.groups;
                warnings = resp.warnings;
            }
        }
        merged.sort_by(|a, b| {
            let a = a
                .group
                .as_ref()
                .map(|g| (g.namespace.as_str(), g.name.as_str()));
            let b = b
                .group
                .as_ref()
                .map(|g| (g.namespace.as_str(), g.name.as_str()));
            a.cmp(&b)
        });
        let mut seen = HashSet::new();
        warnings.retain(|w| seen.insert(w.clone()));
        let mut token = String::new();
        if req.max_groups > 0 && merged.len() > req.max_groups as usize {
            let g = merged[req.max_groups as usize]
                .group
                .clone()
                .unwrap_or_default();
            token = next_token(&g.namespace, &g.name);
            merged.truncate(req.max_groups as usize);
        }
        Ok((
            mimir_proto::rulerpb::RulesResponse {
                groups: merged,
                warnings,
            },
            token,
        ))
    }

    pub fn sync_rules_rpc(
        &self,
        request: &mimir_proto::rulerpb::SyncRulesRequest,
    ) -> mimir_proto::rulerpb::SyncRulesResponse {
        self.inbound_sync_queue.enqueue(&request.user_ids);
        mimir_proto::rulerpb::SyncRulesResponse {}
    }
}

fn group_rules_from_state(
    states: &[crate::engine::RuleStateDesc],
) -> Vec<mimir_proto::rulespb::RuleDesc> {
    states.iter().filter_map(|s| s.rule.clone()).collect()
}

impl Ruler {
    #[allow(clippy::await_holding_lock)]
    pub async fn evaluate_once(&self, user: &str, timestamp_ms: i64) -> usize {
        let mut managers = self.manager.user_managers.write();
        let Some(manager) = managers.get_mut(user) else {
            return 0;
        };
        let mut evaluated = 0usize;
        for group in &mut manager.groups {
            let pusher = self.manager.pusher.as_deref();
            group
                .eval(
                    self.manager.queryable.as_ref(),
                    pusher,
                    timestamp_ms,
                    self.manager.evaluation_interval,
                    self.manager.resend_delay,
                    &self.manager.external_url,
                )
                .await;
            evaluated += 1;
        }
        evaluated
    }

    pub async fn evaluate_all_once(&self, timestamp_ms: i64) -> usize {
        let users: Vec<String> = self.manager.user_managers.read().keys().cloned().collect();
        let mut evaluated = 0;
        for user in users {
            evaluated += self.evaluate_once(&user, timestamp_ms).await;
        }
        evaluated
    }

    pub fn group_states(&self, user: &str) -> Vec<GroupStateDesc> {
        self.manager.group_states(user)
    }
}
