//! HA (high-availability) replica tracker.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/ha_tracker.go.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_config::{KVStoreConfig, ModelDuration, Overrides};
use mimir_ring::kv::ha_replica::{replica_desc_codec, ReplicaDesc};
use mimir_ring::kv::memberlist::Mergeable;
use mimir_ring::kv::prefix::PrefixedKvClient;
use mimir_ring::kv::{build_kv_client, KvClient, KvError};
use prometheus::{Counter, CounterVec, GaugeVec, Histogram, HistogramOpts, Opts, Registry};

use crate::errors::{ReplicasDidNotMatchError, TooManyClustersError};

/// HA tracker configuration (`distributor.HATrackerConfig`).
#[derive(Clone, Debug)]
pub struct HATrackerConfig {
    pub enable_ha_tracker: bool,
    pub enable_elected_replica_metric: bool,
    pub kvstore: KVStoreConfig,
}

impl Default for HATrackerConfig {
    fn default() -> Self {
        Self {
            enable_ha_tracker: false,
            enable_elected_replica_metric: false,
            kvstore: KVStoreConfig {
                store: "memberlist".to_string(),
                prefix: "ha-tracker/".to_string(),
                ..KVStoreConfig::default()
            },
        }
    }
}

impl HATrackerConfig {
    /// Applies the HA tracker's custom KV prefix, matching RegisterFlags.
    pub fn register_defaults(&mut self) {
        if self.kvstore.store.is_empty() {
            self.kvstore.store = "memberlist".to_string();
        }
        self.kvstore.prefix = "ha-tracker/".to_string();
    }
}

/// Per-tenant HA tracker limits.
pub trait HaTrackerLimits: Send + Sync {
    fn max_ha_clusters(&self, user: &str) -> i64;
    fn ha_tracker_timeouts(&self, user: &str) -> (Duration, Duration, Duration, Duration);
    fn default_ha_tracker_update_timeout(&self) -> Duration;
    fn max_label_value_length(&self, user: &str) -> i64;
}

/// Plain per-tenant limits, useful outside the runtime overrides.
#[derive(Clone, Debug)]
pub struct HaTrackerLimitsConfig {
    pub max_clusters: i64,
    pub update_timeout: Duration,
    pub update_timeout_jitter_max: Duration,
    pub failover_timeout: Duration,
    pub failover_sample_timeout: Duration,
    pub max_label_value_length: i64,
    pub per_user: HashMap<String, HaTrackerLimitsConfig>,
}

impl Default for HaTrackerLimitsConfig {
    fn default() -> Self {
        Self {
            max_clusters: 100,
            update_timeout: Duration::from_secs(15),
            update_timeout_jitter_max: Duration::from_secs(5),
            failover_timeout: Duration::from_secs(30),
            failover_sample_timeout: Duration::ZERO,
            max_label_value_length: 2048,
            per_user: HashMap::new(),
        }
    }
}

impl HaTrackerLimits for HaTrackerLimitsConfig {
    fn max_ha_clusters(&self, user: &str) -> i64 {
        self.per_user
            .get(user)
            .map(|l| l.max_ha_clusters(user))
            .unwrap_or(self.max_clusters)
    }

    fn ha_tracker_timeouts(&self, user: &str) -> (Duration, Duration, Duration, Duration) {
        if let Some(l) = self.per_user.get(user) {
            return (
                l.update_timeout,
                l.update_timeout_jitter_max,
                l.failover_timeout,
                l.failover_sample_timeout,
            );
        }
        (
            self.update_timeout,
            self.update_timeout_jitter_max,
            self.failover_timeout,
            self.failover_sample_timeout,
        )
    }

    fn default_ha_tracker_update_timeout(&self) -> Duration {
        self.update_timeout
    }

    fn max_label_value_length(&self, user: &str) -> i64 {
        self.per_user
            .get(user)
            .map(|l| l.max_label_value_length)
            .unwrap_or(self.max_label_value_length)
    }
}

fn model_duration(d: ModelDuration) -> Duration {
    d.as_std().unwrap_or(Duration::ZERO)
}

impl HaTrackerLimits for Overrides {
    fn max_ha_clusters(&self, user: &str) -> i64 {
        self.for_tenant(user).ha_max_clusters
    }

    fn ha_tracker_timeouts(&self, user: &str) -> (Duration, Duration, Duration, Duration) {
        let l = self.for_tenant(user);
        (
            model_duration(l.ha_tracker_update_timeout),
            model_duration(l.ha_tracker_update_timeout_jitter_max),
            model_duration(l.ha_tracker_failover_timeout),
            model_duration(l.ha_tracker_sample_failover_timeout),
        )
    }

    fn default_ha_tracker_update_timeout(&self) -> Duration {
        model_duration(self.defaults().ha_tracker_update_timeout)
    }

    fn max_label_value_length(&self, user: &str) -> i64 {
        self.for_tenant(user).max_label_value_length
    }
}

/// Error returned by the HA tracker.
#[derive(Debug)]
pub enum HaTrackerError {
    ReplicasDidNotMatch(ReplicasDidNotMatchError),
    TooManyClusters(TooManyClustersError),
    Kv(KvError),
    Message(String),
}

impl std::fmt::Display for HaTrackerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReplicasDidNotMatch(e) => e.fmt(f),
            Self::TooManyClusters(e) => e.fmt(f),
            Self::Kv(e) => e.fmt(f),
            Self::Message(e) => f.write_str(e),
        }
    }
}

impl std::error::Error for HaTrackerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ReplicasDidNotMatch(e) => Some(e),
            Self::TooManyClusters(e) => Some(e),
            Self::Kv(e) => Some(e),
            Self::Message(_) => None,
        }
    }
}

impl From<KvError> for HaTrackerError {
    fn from(value: KvError) -> Self {
        Self::Kv(value)
    }
}

/// HA tracker operation used by the dedupe middleware.
#[async_trait::async_trait]
pub trait HaTracker: Send + Sync {
    async fn check_replica(
        &self,
        user: &str,
        cluster: &str,
        replica: &str,
        now_ms: i64,
        sample_time_ms: i64,
    ) -> Result<(), HaTrackerError>;

    fn max_label_value_length(&self, user: &str) -> i64;
}

#[derive(Debug, Clone, Default)]
struct HaClusterInfo {
    elected: ReplicaDesc,
    elected_last_seen_timestamp: i64,
    non_elected_last_seen_replica: String,
    non_elected_last_seen_timestamp: i64,
    non_elected_last_seen_sample_time: i64,
}

/// Go `nopHaTracker`: accepts every replica, used when the HA tracker is disabled.
pub struct NopHaTracker {
    limits: Arc<mimir_config::Overrides>,
}

impl NopHaTracker {
    pub fn new(limits: Arc<mimir_config::Overrides>) -> Self {
        Self { limits }
    }
}

#[async_trait::async_trait]
impl HaTracker for NopHaTracker {
    async fn check_replica(
        &self,
        _user: &str,
        _cluster: &str,
        _replica: &str,
        _now_ms: i64,
        _sample_time_ms: i64,
    ) -> Result<(), HaTrackerError> {
        Ok(())
    }

    fn max_label_value_length(&self, user: &str) -> i64 {
        self.limits.for_tenant(user).max_label_value_length
    }
}

type UpdateTimeoutJitterFn = dyn Fn(Duration) -> Duration + Send + Sync;

#[derive(Debug)]
pub struct LabelMetrics<T> {
    vec: T,
    combos: Mutex<BTreeSet<Vec<String>>>,
}

impl LabelMetrics<CounterVec> {
    fn counter(name: &str, help: &str, labels: &[&str], reg: Option<&Registry>) -> Self {
        let vec = CounterVec::new(Opts::new(name, help), labels).unwrap_or_else(|_| {
            CounterVec::new(Opts::new("invalid_counter", "invalid"), labels)
                .or_else(|_| CounterVec::new(Opts::new("invalid", "invalid"), &[]))
                .unwrap_or_else(|err| panic!("valid fallback counter: {err}"))
        });
        if let Some(reg) = reg {
            let _ = reg.register(Box::new(vec.clone()));
        }
        Self {
            vec,
            combos: Mutex::new(BTreeSet::new()),
        }
    }

    pub fn with_label_values(&self, values: &[&str]) -> Counter {
        if let Ok(mut combos) = self.combos.lock() {
            combos.insert(values.iter().map(|v| v.to_string()).collect());
        }
        self.vec.with_label_values(values)
    }

    fn remove_user(&self, user: &str) {
        let mut combos = self.combos.lock().unwrap_or_else(|e| e.into_inner());
        combos.retain(|combo| {
            if combo.first().map(String::as_str) == Some(user) {
                let values: Vec<&str> = combo.iter().map(String::as_str).collect();
                let _ = self.vec.remove_label_values(&values);
                false
            } else {
                true
            }
        });
    }

    fn remove_user_cluster(&self, user: &str, cluster: &str) {
        let mut combos = self.combos.lock().unwrap_or_else(|e| e.into_inner());
        combos.retain(|combo| {
            if combo.len() >= 2 && combo[0] == user && combo[1] == cluster {
                let values: Vec<&str> = combo.iter().map(String::as_str).collect();
                let _ = self.vec.remove_label_values(&values);
                false
            } else {
                true
            }
        });
    }

    fn reset(&self) {
        if let Ok(mut combos) = self.combos.lock() {
            combos.clear();
        }
        self.vec.reset();
    }
}

impl LabelMetrics<GaugeVec> {
    fn gauge(name: &str, help: &str, labels: &[&str], reg: Option<&Registry>) -> Self {
        let vec = GaugeVec::new(Opts::new(name, help), labels).unwrap_or_else(|_| {
            GaugeVec::new(Opts::new("invalid_gauge", "invalid"), labels)
                .or_else(|_| GaugeVec::new(Opts::new("invalid", "invalid"), &[]))
                .unwrap_or_else(|err| panic!("valid fallback gauge: {err}"))
        });
        if let Some(reg) = reg {
            let _ = reg.register(Box::new(vec.clone()));
        }
        Self {
            vec,
            combos: Mutex::new(BTreeSet::new()),
        }
    }

    pub fn with_label_values(&self, values: &[&str]) -> prometheus::Gauge {
        if let Ok(mut combos) = self.combos.lock() {
            combos.insert(values.iter().map(|v| v.to_string()).collect());
        }
        self.vec.with_label_values(values)
    }

    fn remove_user(&self, user: &str) {
        let mut combos = self.combos.lock().unwrap_or_else(|e| e.into_inner());
        combos.retain(|combo| {
            if combo.first().map(String::as_str) == Some(user) {
                let values: Vec<&str> = combo.iter().map(String::as_str).collect();
                let _ = self.vec.remove_label_values(&values);
                false
            } else {
                true
            }
        });
    }

    fn remove_user_cluster(&self, user: &str, cluster: &str) {
        let mut combos = self.combos.lock().unwrap_or_else(|e| e.into_inner());
        combos.retain(|combo| {
            if combo.len() >= 2 && combo[0] == user && combo[1] == cluster {
                let values: Vec<&str> = combo.iter().map(String::as_str).collect();
                let _ = self.vec.remove_label_values(&values);
                false
            } else {
                true
            }
        });
    }

    fn reset(&self) {
        if let Ok(mut combos) = self.combos.lock() {
            combos.clear();
        }
        self.vec.reset();
    }
}

/// Default HA tracker backed by a KV store.
pub struct DefaultHaTracker {
    pub cfg: HATrackerConfig,
    limits: Arc<dyn HaTrackerLimits>,
    client: Arc<dyn KvClient>,
    clusters: RwLock<HashMap<String, HashMap<String, HaClusterInfo>>>,

    pub elected_replica_status: LabelMetrics<CounterVec>,
    pub elected_replica_changes: LabelMetrics<CounterVec>,
    pub elected_replica_timestamp: LabelMetrics<GaugeVec>,
    pub last_election_timestamp: LabelMetrics<GaugeVec>,
    pub total_reelections: LabelMetrics<GaugeVec>,
    pub elected_replica_propagation_time: Histogram,
    pub kv_cas_calls: LabelMetrics<CounterVec>,

    pub cleanup_runs: Counter,
    pub replicas_marked_for_deletion: Counter,
    pub deleted_replicas: Counter,
    pub marking_for_deletions_failed: Counter,
    pub replicas_desc_failed_type_assertions: Counter,

    compute_update_timeout_jitter: Mutex<Option<Box<UpdateTimeoutJitterFn>>>,
    elected_replica_metric: std::sync::atomic::AtomicBool,
    /// Keys written to the cache (watch event, local CAS, eviction) while a snapshot sync was in
    /// flight. They are newer than the snapshot, so the sync must neither overwrite nor evict
    /// them. Every cache write takes this lock first, as does the sync's apply phase, which keeps
    /// the check and the write atomic.
    change_log: Mutex<ChangeLog>,
    /// Serialises complete snapshot syncs so concurrent ones cannot consume each other's record
    /// of changes.
    resync_lock: tokio::sync::Mutex<()>,
    initial_sync: tokio::sync::watch::Sender<bool>,
    watch_retry_backoff: Mutex<(Duration, Duration)>,
}

#[derive(Default)]
struct ChangeLog {
    tracking: bool,
    touched: HashSet<String>,
}

impl ChangeLog {
    fn record(&mut self, user: &str, cluster: &str) {
        if self.tracking {
            self.touched.insert(format!("{user}/{cluster}"));
        }
    }
}

impl std::fmt::Debug for DefaultHaTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DefaultHaTracker").finish_non_exhaustive()
    }
}

impl DefaultHaTracker {
    pub fn new(
        cfg: HATrackerConfig,
        limits: Arc<dyn HaTrackerLimits>,
        client: Arc<dyn KvClient>,
        reg: Option<&Registry>,
    ) -> Self {
        let histogram = Histogram::with_opts(
            HistogramOpts::new(
                "cortex_ha_tracker_elected_replica_change_propagation_time_seconds",
                "The time it for the distributor to update the replica change.",
            )
            .buckets(vec![
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
            ]),
        )
        .unwrap_or_else(|_| {
            Histogram::with_opts(HistogramOpts::new("invalid_histogram", "invalid"))
                .or_else(|_| {
                    Histogram::with_opts(HistogramOpts::new("fallback_histogram", "fallback"))
                })
                .unwrap_or_else(|err| panic!("valid fallback histogram: {err}"))
        });
        if let Some(reg) = reg {
            let _ = reg.register(Box::new(histogram.clone()));
        }
        let counter = |name: &str, help: &str| {
            let c = Counter::new(name, help)
                .or_else(|_| Counter::new("invalid_counter", "invalid"))
                .or_else(|_| Counter::new("fallback_counter", "fallback"))
                .unwrap_or_else(|err| panic!("valid fallback counter: {err}"));
            if let Some(reg) = reg {
                let _ = reg.register(Box::new(c.clone()));
            }
            c
        };
        Self {
            elected_replica_metric: std::sync::atomic::AtomicBool::new(
                cfg.enable_elected_replica_metric,
            ),
            cfg,
            limits,
            client,
            clusters: RwLock::new(HashMap::new()),
            elected_replica_status: LabelMetrics::counter(
                "cortex_ha_tracker_elected_replica_status",
                "The current elected replica for a user ID/cluster.",
                &["user", "cluster", "replica"],
                reg,
            ),
            elected_replica_changes: LabelMetrics::counter(
                "cortex_ha_tracker_elected_replica_changes_total",
                "The total number of times the elected replica has changed for a user ID/cluster.",
                &["user", "cluster"],
                reg,
            ),
            elected_replica_timestamp: LabelMetrics::gauge(
                "cortex_ha_tracker_elected_replica_timestamp_seconds",
                "The timestamp stored for the currently elected replica, from the KVStore.",
                &["user", "cluster"],
                reg,
            ),
            last_election_timestamp: LabelMetrics::gauge(
                "cortex_ha_tracker_last_election_timestamp_seconds",
                "The timestamp stored for the most recent election, from the KVStore.",
                &["user", "cluster"],
                reg,
            ),
            total_reelections: LabelMetrics::gauge(
                "cortex_ha_tracker_reelections_total",
                "The total number of reelections for a user ID/cluster, from the KVStore.",
                &["user", "cluster"],
                reg,
            ),
            elected_replica_propagation_time: histogram,
            kv_cas_calls: LabelMetrics::counter(
                "cortex_ha_tracker_kv_store_cas_total",
                "The total number of CAS calls to the KV store for a user ID/cluster.",
                &["user", "cluster"],
                reg,
            ),
            cleanup_runs: counter(
                "cortex_ha_tracker_replicas_cleanup_started_total",
                "Number of elected replicas cleanup loops started.",
            ),
            replicas_marked_for_deletion: counter(
                "cortex_ha_tracker_replicas_cleanup_marked_for_deletion_total",
                "Number of elected replicas marked for deletion.",
            ),
            deleted_replicas: counter(
                "cortex_ha_tracker_replicas_cleanup_deleted_total",
                "Number of elected replicas deleted from KV store.",
            ),
            marking_for_deletions_failed: counter(
                "cortex_ha_tracker_replicas_cleanup_delete_failed_total",
                "Number of elected replicas that failed to be marked for deletion, or deleted.",
            ),
            replicas_desc_failed_type_assertions: counter(
                "cortex_ha_tracker_replica_desc_failed_type_assertions_total",
                "Number of failed replicaDesc type assertions in the HA tracker.",
            ),
            compute_update_timeout_jitter: Mutex::new(None),
            change_log: Mutex::new(ChangeLog::default()),
            resync_lock: tokio::sync::Mutex::new(()),
            initial_sync: tokio::sync::watch::channel(false).0,
            watch_retry_backoff: Mutex::new((Duration::from_secs(1), Duration::from_secs(60))),
        }
    }

    /// Bounds of the exponential delay before the KV watch is re-established and the cache
    /// resynchronised after it terminated or a snapshot failed.
    pub fn set_watch_retry_backoff(&self, min: Duration, max: Duration) {
        *self
            .watch_retry_backoff
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = (min, max.max(min));
    }

    pub fn from_config(
        cfg: HATrackerConfig,
        limits: Arc<dyn HaTrackerLimits>,
        memberlist_kv: Option<Arc<mimir_ring::kv::memberlist::MemberlistKv>>,
        reg: Option<&Registry>,
    ) -> Result<Self, KvError> {
        let client = build_kv_client(&cfg.kvstore, replica_desc_codec(), memberlist_kv, reg)?;
        Ok(Self::new(cfg, limits, client, reg))
    }

    pub fn client(&self) -> &Arc<dyn KvClient> {
        &self.client
    }

    pub fn set_enable_elected_replica_metric(&self, enabled: bool) {
        self.elected_replica_metric
            .store(enabled, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn set_compute_update_timeout_jitter<F>(&self, f: F)
    where
        F: Fn(Duration) -> Duration + Send + Sync + 'static,
    {
        if let Ok(mut slot) = self.compute_update_timeout_jitter.lock() {
            *slot = Some(Box::new(f));
        }
    }

    fn update_timeout_jitter(&self, max_jitter: Duration) -> Duration {
        if let Ok(slot) = self.compute_update_timeout_jitter.lock() {
            if let Some(f) = slot.as_ref() {
                return f(max_jitter);
            }
        }
        compute_update_timeout_jitter(max_jitter)
    }

    fn user_timeouts(&self, user: &str) -> (Duration, Duration, Duration, Duration, Duration) {
        let (update, jitter_max, failover, sample_failover) = self.limits.ha_tracker_timeouts(user);
        let jitter = self.update_timeout_jitter(jitter_max);
        (update, jitter, failover, sample_failover, update + jitter)
    }

    fn within_update_timeout(now_ms: i64, received_at_ms: i64, timeout: Duration) -> bool {
        now_ms.saturating_sub(received_at_ms) < timeout.as_millis() as i64
    }

    pub fn update_cache(&self, user: &str, cluster: &str, desc: &ReplicaDesc) {
        let mut log = self.change_log.lock().unwrap_or_else(|e| e.into_inner());
        log.record(user, cluster);
        self.update_cache_locked(user, cluster, desc);
    }

    fn update_cache_locked(&self, user: &str, cluster: &str, desc: &ReplicaDesc) {
        let mut clusters = self.clusters.write().unwrap_or_else(|e| e.into_inner());
        let user_clusters = clusters.entry(user.to_string()).or_default();
        let entry = user_clusters.entry(cluster.to_string()).or_default();

        if desc.replica != entry.elected.replica {
            if self
                .elected_replica_metric
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                self.elected_replica_status
                    .remove_user_cluster(user, cluster);
                self.elected_replica_status
                    .with_label_values(&[user, cluster, &desc.replica])
                    .inc();
            }
            self.elected_replica_changes
                .with_label_values(&[user, cluster])
                .inc();
            self.last_election_timestamp
                .with_label_values(&[user, cluster])
                .set(desc.elected_at as f64 / 1000.0);
            self.total_reelections
                .with_label_values(&[user, cluster])
                .set(desc.elected_changes as f64);
            if entry.non_elected_last_seen_replica == desc.replica {
                entry.elected_last_seen_timestamp = entry.non_elected_last_seen_timestamp;
            } else {
                entry.elected_last_seen_timestamp = 0;
            }
        }
        entry.elected = desc.clone();
        self.elected_replica_timestamp
            .with_label_values(&[user, cluster])
            .set(desc.received_at as f64 / 1000.0);
    }

    pub fn process_kv_store_entry(&self, key: &str, replica: &ReplicaDesc) {
        let Some((user, cluster)) = key.split_once('/') else {
            return;
        };
        if replica.deleted_at > 0 {
            self.cleanup_deleted_replica(user, cluster);
            return;
        }
        self.update_cache(user, cluster, replica);
        let now = unix_millis();
        self.elected_replica_propagation_time
            .observe((now.saturating_sub(replica.received_at).max(0)) as f64 / 1000.0);
    }

    pub fn cleanup_deleted_replica(&self, user: &str, cluster: &str) {
        let mut log = self.change_log.lock().unwrap_or_else(|e| e.into_inner());
        log.record(user, cluster);
        self.cleanup_deleted_replica_locked(user, cluster);
    }

    fn cleanup_deleted_replica_locked(&self, user: &str, cluster: &str) {
        self.elected_replica_status
            .remove_user_cluster(user, cluster);
        self.elected_replica_changes
            .remove_user_cluster(user, cluster);
        self.elected_replica_timestamp
            .remove_user_cluster(user, cluster);
        self.last_election_timestamp
            .remove_user_cluster(user, cluster);
        self.total_reelections.remove_user_cluster(user, cluster);

        let mut clusters = self.clusters.write().unwrap_or_else(|e| e.into_inner());
        if let Some(user_clusters) = clusters.get_mut(user) {
            user_clusters.remove(cluster);
            if user_clusters.is_empty() {
                clusters.remove(user);
            }
        }
    }

    /// Starts the supervised KV watch that keeps the local cache in sync.
    ///
    /// Like Go's `loop` this is a single `WatchPrefix` that never re-lists the prefix while it
    /// is healthy. Unlike Go, the watch is supervised: it is subscribed first and the cache is
    /// then synchronised from a complete KV snapshot, so no election between listing and
    /// subscribing is missed. When the watch terminates without the service being stopped (for
    /// instance etcd rejecting the credentials) it is re-established with cancellable backoff and
    /// the cache is resynchronised, which also evicts keys that were deleted meanwhile.
    pub fn start_watching(
        self: &Arc<Self>,
        ctx: mimir_common::services::ServiceContext,
    ) -> tokio::task::JoinHandle<()> {
        let tracker = Arc::clone(self);
        tokio::spawn(async move { tracker.supervise_watch(ctx).await })
    }

    fn on_watch_event(&self, key: &str, value: Box<dyn std::any::Any + Send + Sync>) {
        if mimir_ring::kv::is_key_deleted(value.as_ref()) {
            if let Some((user, cluster)) = key.split_once('/') {
                self.cleanup_deleted_replica(user, cluster);
            }
            return;
        }
        match value.downcast::<ReplicaDesc>() {
            Ok(replica) => self.process_kv_store_entry(key, &replica),
            Err(_) => {
                self.replicas_desc_failed_type_assertions.inc();
            }
        }
    }

    async fn supervise_watch(self: Arc<Self>, ctx: mimir_common::services::ServiceContext) {
        let (min_backoff, max_backoff) = *self
            .watch_retry_backoff
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut delay = min_backoff;
        while !ctx.is_canceled() {
            let session_start = std::time::Instant::now();
            let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
            let callback_tracker = Arc::clone(&self);
            let client = Arc::clone(&self.client);
            let watch = client.watch_prefix_ready(
                "",
                ctx.clone(),
                Box::new(move || {
                    let _ = ready_tx.send(());
                }),
                Box::new(move |key, value| {
                    callback_tracker.on_watch_event(key, value);
                    true
                }),
            );
            tokio::pin!(watch);

            let mut sync_delay = min_backoff;
            let subscribed = tokio::select! {
                _ = ctx.canceled() => return,
                _ = &mut watch => false,
                ready = ready_rx => ready.is_ok(),
            };
            let mut watch_alive = subscribed;
            while watch_alive {
                tokio::select! {
                    _ = ctx.canceled() => return,
                    _ = &mut watch => watch_alive = false,
                    res = self.resync_from_kv() => match res {
                        Ok(()) => {
                            self.initial_sync.send_replace(true);
                            break;
                        }
                        Err(err) => {
                            tracing::warn!(%err, "HA tracker KV sync failed, retrying");
                            tokio::select! {
                                _ = ctx.canceled() => return,
                                _ = &mut watch => watch_alive = false,
                                _ = tokio::time::sleep(sync_delay) => {}
                            }
                            sync_delay = (sync_delay * 2).min(max_backoff);
                        }
                    },
                }
            }
            if watch_alive {
                tokio::select! {
                    _ = ctx.canceled() => return,
                    _ = &mut watch => {}
                }
            }
            if ctx.is_canceled() {
                return;
            }
            tracing::warn!("HA tracker KV watch terminated unexpectedly, resubscribing");
            if session_start.elapsed() > max_backoff {
                delay = min_backoff;
            }
            tokio::select! {
                _ = ctx.canceled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
            delay = (delay * 2).min(max_backoff);
        }
    }

    /// Lists every key and reads its value. Any list or get failure fails the whole snapshot, so
    /// an incomplete snapshot can never be mistaken for absent keys. Returns the keys present
    /// (including ones whose value has an unexpected type) and the decoded entries.
    async fn snapshot_kv(
        &self,
    ) -> Result<(HashSet<String>, Vec<(String, ReplicaDesc)>), HaTrackerError> {
        let keys = self.client.list("").await?;
        let mut present = HashSet::with_capacity(keys.len());
        let mut entries = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(value) = self.client.get(&key).await? {
                present.insert(key.clone());
                match value.downcast::<ReplicaDesc>() {
                    Ok(desc) => entries.push((key, *desc)),
                    Err(_) => {
                        self.replicas_desc_failed_type_assertions.inc();
                    }
                }
            }
        }
        Ok((present, entries))
    }

    fn cached_keys(&self) -> HashSet<String> {
        let clusters = self.clusters.read().unwrap_or_else(|e| e.into_inner());
        clusters
            .iter()
            .flat_map(|(user, by_cluster)| {
                by_cluster
                    .keys()
                    .map(move |cluster| format!("{user}/{cluster}"))
            })
            .collect()
    }

    /// Makes the cache match a complete KV snapshot: stores present entries and evicts cached keys
    /// that no longer exist in KV (physically deleted while no watch event reached us). Keys the
    /// watch delivered after the sync began are left to the watch, and a failed snapshot changes
    /// nothing.
    pub async fn resync_from_kv(&self) -> Result<(), HaTrackerError> {
        struct StopTracking<'a>(&'a Mutex<ChangeLog>);
        impl Drop for StopTracking<'_> {
            fn drop(&mut self) {
                let mut log = self.0.lock().unwrap_or_else(|e| e.into_inner());
                log.tracking = false;
                log.touched.clear();
            }
        }
        let _serialised = self.resync_lock.lock().await;
        {
            let mut log = self.change_log.lock().unwrap_or_else(|e| e.into_inner());
            log.tracking = true;
            log.touched.clear();
        }
        let _stop_tracking = StopTracking(&self.change_log);
        let cached_before = self.cached_keys();
        let (present, entries) = self.snapshot_kv().await?;

        let log = self.change_log.lock().unwrap_or_else(|e| e.into_inner());
        for (key, desc) in &entries {
            if log.touched.contains(key) {
                continue;
            }
            if let Some((user, cluster)) = key.split_once('/') {
                if desc.deleted_at > 0 {
                    self.cleanup_deleted_replica_locked(user, cluster);
                } else {
                    self.update_cache_locked(user, cluster, desc);
                }
            }
        }
        for key in cached_before {
            if !present.contains(&key) && !log.touched.contains(&key) {
                if let Some((user, cluster)) = key.split_once('/') {
                    self.cleanup_deleted_replica_locked(user, cluster);
                }
            }
        }
        Ok(())
    }

    /// Waits until the supervised watch (see [`Self::start_watching`]) is subscribed and the
    /// cache holds a complete KV snapshot, the HA tracker's readiness condition.
    pub async fn wait_initial_sync(
        &self,
        ctx: &mimir_common::services::ServiceContext,
    ) -> Result<(), HaTrackerError> {
        let mut rx = self.initial_sync.subscribe();
        loop {
            if *rx.borrow_and_update() {
                return Ok(());
            }
            tokio::select! {
                _ = ctx.canceled() => {
                    return Err(HaTrackerError::Message(
                        "canceled before the HA tracker KV state was synchronised".to_string(),
                    ));
                }
                changed = rx.changed() => {
                    if changed.is_err() {
                        return Err(HaTrackerError::Message("HA tracker dropped".to_string()));
                    }
                }
            }
        }
    }

    /// Returns the per-user timeout tuple used by checkReplica/updateKVStore.
    pub fn user_timeouts_for_test(&self, user: &str) -> (Duration, Duration, Duration, Duration) {
        let (update, jitter, failover, sample_failover, _) = self.user_timeouts(user);
        (update, jitter, failover, sample_failover)
    }

    pub async fn sync_state_on_start(&self) -> Result<(), HaTrackerError> {
        self.resync_from_kv().await
    }

    pub fn within_update_timeout_for(&self, user: &str, now_ms: i64, received_at_ms: i64) -> bool {
        let (_, _, _, _, timeout) = self.user_timeouts(user);
        Self::within_update_timeout(now_ms, received_at_ms, timeout)
    }

    pub fn default_update_timeout(&self) -> Duration {
        self.limits.default_ha_tracker_update_timeout()
    }

    pub async fn update_kv_store(
        &self,
        user: &str,
        cluster: &str,
        replica: &str,
        now_ms: i64,
        sample_time_ms: i64,
        received_at_ms: i64,
    ) -> Result<(), HaTrackerError> {
        let key = format!("{user}/{cluster}");
        let (_, _, failover_timeout, failover_sample_timeout, effective_update_timeout) =
            self.user_timeouts(user);
        let replica_owned = replica.to_string();
        let resulting = Arc::new(Mutex::new(None::<ReplicaDesc>));
        let resulting_cb = Arc::clone(&resulting);

        let result = mimir_ring::kv::cas_typed::<ReplicaDesc, _>(
            self.client.as_ref(),
            &key,
            move |current| {
                let mut elected_at;
                let mut elected_changes = 0i64;
                if let Some(desc) = current {
                    if desc.deleted_at == 0 {
                        if Self::within_update_timeout(
                            now_ms,
                            desc.received_at,
                            effective_update_timeout,
                        ) {
                            if let Ok(mut slot) = resulting_cb.lock() {
                                *slot = Some(desc.clone());
                            }
                            return Ok(None);
                        }
                        elected_at = desc.elected_at;
                        elected_changes = desc.elected_changes;
                        if elected_at == 0 {
                            elected_at = now_ms;
                        }
                        if desc.replica != replica_owned {
                            if now_ms.saturating_sub(desc.received_at)
                                < failover_timeout.as_millis() as i64
                            {
                                if let Ok(mut slot) = resulting_cb.lock() {
                                    *slot = Some(desc.clone());
                                }
                                return Ok(None);
                            }
                            if failover_sample_timeout > Duration::ZERO
                                && sample_time_ms.saturating_sub(desc.received_at)
                                    < failover_sample_timeout.as_millis() as i64
                            {
                                if let Ok(mut slot) = resulting_cb.lock() {
                                    *slot = Some(desc.clone());
                                }
                                return Ok(None);
                            }
                            elected_at = now_ms;
                            elected_changes = desc.elected_changes + 1;
                        }
                    } else {
                        elected_at = now_ms;
                        elected_changes = 0;
                    }
                } else {
                    elected_at = now_ms;
                }

                let desc = ReplicaDesc {
                    replica: replica_owned.clone(),
                    received_at: received_at_ms,
                    deleted_at: 0,
                    elected_at,
                    elected_changes,
                };
                if let Ok(mut slot) = resulting_cb.lock() {
                    *slot = Some(desc.clone());
                }
                Ok(Some((desc, true)))
            },
        )
        .await;
        self.kv_cas_calls.with_label_values(&[user, cluster]).inc();
        result?;
        if let Some(desc) = resulting.lock().ok().and_then(|slot| slot.clone()) {
            self.update_cache(user, cluster, &desc);
        }
        Ok(())
    }

    pub async fn update_kv_store_all(&self, now_ms: i64) {
        let snapshot: Vec<(String, String, HaClusterInfo)> = {
            let clusters = self.clusters.read().unwrap_or_else(|e| e.into_inner());
            let mut out = Vec::new();
            for (user, user_clusters) in clusters.iter() {
                for (cluster, entry) in user_clusters {
                    out.push((user.clone(), cluster.clone(), entry.clone()));
                }
            }
            out
        };

        for (user, cluster, entry) in snapshot {
            let (_, _, _, failover_sample_timeout, effective_update_timeout) =
                self.user_timeouts(&user);
            if Self::within_update_timeout(
                now_ms,
                entry.elected.received_at,
                effective_update_timeout,
            ) {
                continue;
            }
            let (replica, received_at, sample_time) = if Self::within_update_timeout(
                now_ms,
                entry.elected_last_seen_timestamp,
                effective_update_timeout,
            ) {
                (
                    entry.elected.replica.clone(),
                    entry.elected_last_seen_timestamp,
                    now_ms,
                )
            } else if Self::within_update_timeout(
                now_ms,
                entry.non_elected_last_seen_timestamp,
                effective_update_timeout,
            ) {
                let sample_time = if failover_sample_timeout > Duration::ZERO {
                    entry.non_elected_last_seen_sample_time
                } else {
                    now_ms
                };
                (
                    entry.non_elected_last_seen_replica.clone(),
                    entry.non_elected_last_seen_timestamp,
                    sample_time,
                )
            } else {
                continue;
            };
            let _ = self
                .update_kv_store(&user, &cluster, &replica, now_ms, sample_time, received_at)
                .await;
        }
    }

    pub async fn cleanup_old_replicas(&self, deadline_ms: i64) {
        self.cleanup_runs.inc();
        if let Err(err) = self.resync_from_kv().await {
            tracing::warn!(%err, "HA tracker cache reconciliation failed");
        }
        let keys = match self.client.list("").await {
            Ok(keys) => keys,
            Err(_) => return,
        };
        let now_ms = unix_millis();
        let mut deleted_keys = Vec::new();
        for key in keys {
            let value = match self.client.get(&key).await {
                Ok(Some(value)) => value,
                _ => continue,
            };
            let Ok(desc) = value.downcast::<ReplicaDesc>() else {
                continue;
            };
            if desc.deleted_at > 0 {
                if desc.deleted_at > deadline_ms {
                    continue;
                }
                if self.client.delete(&key).await.is_err() {
                    self.marking_for_deletions_failed.inc();
                } else {
                    self.deleted_replicas.inc();
                    deleted_keys.push(key);
                }
                continue;
            }
            if desc.received_at >= deadline_ms {
                continue;
            }

            let marked = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let marked_in_cas = Arc::clone(&marked);
            let result = mimir_ring::kv::cas_typed::<ReplicaDesc, _>(
                self.client.as_ref(),
                &key,
                move |current| {
                    let Some(current) = current else {
                        return Ok(None);
                    };
                    if current.deleted_at > 0 || current.received_at >= deadline_ms {
                        return Ok(None);
                    }
                    let mut updated = current.clone();
                    updated.deleted_at = now_ms;
                    marked_in_cas.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(Some((updated, true)))
                },
            )
            .await;
            if result.is_err() {
                self.marking_for_deletions_failed.inc();
            } else if marked.load(std::sync::atomic::Ordering::SeqCst) {
                self.replicas_marked_for_deletion.inc();
                if let Some((user, cluster)) = key.split_once('/') {
                    self.cleanup_deleted_replica(user, cluster);
                }
            }
        }
        for key in deleted_keys {
            if let Some((user, cluster)) = key.split_once('/') {
                self.cleanup_deleted_replica(user, cluster);
            }
        }
    }

    pub fn cleanup_ha_tracker_metrics_for_user(&self, user: &str) {
        self.elected_replica_status.remove_user(user);
        self.elected_replica_changes.remove_user(user);
        self.elected_replica_timestamp.remove_user(user);
        self.last_election_timestamp.remove_user(user);
        self.total_reelections.remove_user(user);
        self.kv_cas_calls.remove_user(user);
    }

    pub fn reset_metrics(&self) {
        self.elected_replica_status.reset();
        self.elected_replica_changes.reset();
        self.elected_replica_timestamp.reset();
        self.last_election_timestamp.reset();
        self.total_reelections.reset();
        self.kv_cas_calls.reset();
    }

    pub fn debug_cluster(&self, user: &str, cluster: &str) -> Option<HaClusterInfoDebug> {
        let clusters = self.clusters.read().unwrap_or_else(|e| e.into_inner());
        clusters
            .get(user)
            .and_then(|c| c.get(cluster))
            .map(|info| HaClusterInfoDebug {
                elected: info.elected.clone(),
                elected_last_seen_timestamp: info.elected_last_seen_timestamp,
                non_elected_last_seen_replica: info.non_elected_last_seen_replica.clone(),
                non_elected_last_seen_timestamp: info.non_elected_last_seen_timestamp,
                non_elected_last_seen_sample_time: info.non_elected_last_seen_sample_time,
            })
    }

    pub fn debug_user_cluster_count(&self, user: &str) -> usize {
        self.clusters
            .read()
            .ok()
            .and_then(|c| c.get(user).map(HashMap::len))
            .unwrap_or(0)
    }

    pub fn debug_cluster_count(&self) -> usize {
        self.clusters
            .read()
            .map(|c| c.values().map(HashMap::len).sum())
            .unwrap_or(0)
    }
}

#[derive(Clone, Debug)]
pub struct HaClusterInfoDebug {
    pub elected: ReplicaDesc,
    pub elected_last_seen_timestamp: i64,
    pub non_elected_last_seen_replica: String,
    pub non_elected_last_seen_timestamp: i64,
    pub non_elected_last_seen_sample_time: i64,
}

#[async_trait::async_trait]
impl HaTracker for DefaultHaTracker {
    async fn check_replica(
        &self,
        user: &str,
        cluster: &str,
        replica: &str,
        now_ms: i64,
        sample_time_ms: i64,
    ) -> Result<(), HaTrackerError> {
        {
            let mut clusters = self.clusters.write().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = clusters.get_mut(user).and_then(|c| c.get_mut(cluster)) {
                if entry.elected.replica == replica {
                    entry.elected_last_seen_timestamp = now_ms;
                    return Ok(());
                }
                entry.non_elected_last_seen_replica = replica.to_string();
                entry.non_elected_last_seen_timestamp = now_ms;
                entry.non_elected_last_seen_sample_time = sample_time_ms;
                return Err(HaTrackerError::ReplicasDidNotMatch(
                    ReplicasDidNotMatchError::new(replica, entry.elected.replica.clone()),
                ));
            }
        }

        let cluster_count = self.debug_user_cluster_count(user);
        let limit = self.limits.max_ha_clusters(user);
        if limit > 0 && cluster_count + 1 > limit as usize {
            return Err(HaTrackerError::TooManyClusters(TooManyClustersError::new(
                limit,
            )));
        }

        self.update_kv_store(user, cluster, replica, now_ms, sample_time_ms, now_ms)
            .await?;
        let mut clusters = self.clusters.write().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = clusters.get_mut(user).and_then(|c| c.get_mut(cluster)) {
            if entry.elected.replica == replica {
                entry.elected_last_seen_timestamp = now_ms;
                return Ok(());
            }
            entry.non_elected_last_seen_replica = replica.to_string();
            entry.non_elected_last_seen_timestamp = now_ms;
            entry.non_elected_last_seen_sample_time = sample_time_ms;
            return Err(HaTrackerError::ReplicasDidNotMatch(
                ReplicasDidNotMatchError::new(replica, entry.elected.replica.clone()),
            ));
        }
        Ok(())
    }

    fn max_label_value_length(&self, user: &str) -> i64 {
        self.limits.max_label_value_length(user)
    }
}

pub fn compute_update_timeout_jitter(max_jitter: Duration) -> Duration {
    if max_jitter.is_zero() {
        return Duration::ZERO;
    }
    let max_nanos = max_jitter.as_nanos().min(i64::MAX as u128) as i64;
    let span = max_nanos.saturating_mul(2);
    if span <= 0 {
        return Duration::ZERO;
    }
    let offset = rand::random::<i64>().rem_euclid(span);
    Duration::from_nanos(offset.saturating_sub(max_nanos) as u64)
}

/// Returns the HA labels in (cluster, replica) order, matching findHALabels.
pub fn find_ha_labels(
    replica_label: &str,
    cluster_label: &str,
    labels: &[(String, String)],
) -> (String, String) {
    let mut cluster = String::new();
    let mut replica = String::new();
    for (name, value) in labels {
        if name == replica_label {
            replica = value.clone();
        }
        if name == cluster_label {
            cluster = value.clone();
        }
    }
    (cluster, replica)
}

const HA_RAW_LABEL_KEY_PREFIX: &str = "\u{0}mimir-ha-label:";

/// Lossless string key for HA label bytes.
///
/// Go strings are arbitrary bytes, but the HA tracker's public API is
/// string-based. Valid UTF-8 is kept readable (and all existing behavior stays
/// unchanged); non-UTF-8 bytes, and valid strings starting with our private
/// prefix, are hex-escaped. The prefix escape makes the mapping injective, so
/// b"\xff" and b"\xfe" can never collapse into U+FFFD.
fn ha_label_key(raw: &[u8]) -> String {
    if !raw.starts_with(HA_RAW_LABEL_KEY_PREFIX.as_bytes()) {
        if let Ok(value) = std::str::from_utf8(raw) {
            return value.to_string();
        }
    }
    let mut out = String::with_capacity(HA_RAW_LABEL_KEY_PREFIX.len() + raw.len() * 2);
    out.push_str(HA_RAW_LABEL_KEY_PREFIX);
    for byte in raw {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// `checkSample`: accepts non-HA samples, rejects non-elected replicas and
/// returns whether the replica label should be removed before storage.
pub async fn check_sample(
    tracker: &dyn HaTracker,
    user: &str,
    cluster: &[u8],
    replica: &[u8],
    sample_time_ms: i64,
    now_ms: i64,
) -> Result<bool, HaTrackerError> {
    if cluster.is_empty() || replica.is_empty() {
        return Ok(false);
    }
    if replica.len() as i64 > tracker.max_label_value_length(user) {
        return Ok(false);
    }
    let cluster = ha_label_key(cluster);
    let replica = ha_label_key(replica);
    tracker
        .check_replica(user, &cluster, &replica, now_ms, sample_time_ms)
        .await?;
    Ok(true)
}

fn unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Builds a prefixed KV client for tests (Go `kv.PrefixClient`).
pub fn prefixed_client(client: Arc<dyn KvClient>, prefix: &str) -> Arc<dyn KvClient> {
    Arc::new(PrefixedKvClient::new(client, prefix.to_string()))
}

pub fn replica_codec() -> Arc<dyn mimir_ring::kv::Codec> {
    replica_desc_codec()
}

pub fn merge_replica_desc(desc: &mut ReplicaDesc, other: &ReplicaDesc) -> Option<ReplicaDesc> {
    desc.merge_with(Some(other))
}

/// Return the mergeable trait object view, used when registering with memberlist.
pub fn as_mergeable(desc: ReplicaDesc) -> Box<dyn Mergeable> {
    Box::new(desc)
}
