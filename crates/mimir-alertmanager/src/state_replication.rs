//! Replication of Alertmanager silences and notification-log state.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/state_replication.go

use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot, Notify};

use mimir_common::services::{
    basic_service, ManagedBasicService, Service, ServiceContext, ServiceError,
    State as ServiceState,
};

use crate::alertspb::FullStateDesc;
use crate::alertstore::AlertStore;
use crate::clusterpb::{FullState, Part};

pub const DEFAULT_SETTLE_READ_TIMEOUT: Duration = Duration::from_secs(15);
/// Capacity of the outbound partial-state queue and of the pre-settle replay
/// buffer. Overflowing keys are resent as one full-state part instead.
pub const OUTBOUND_QUEUE_CAPACITY: usize = 1024;
/// Bound on overflowed parts kept for individual delivery. Past it the
/// oldest is evicted; its key is dirty, so the snapshot still carries it.
pub const HELD_QUEUE_CAPACITY: usize = OUTBOUND_QUEUE_CAPACITY;
/// Held parts sent per loop pass, so queued updates and dirty snapshots
/// keep making progress while overflow continues.
const MAX_HELD_PER_PASS: usize = 16;
/// Go `AlertmanagerClient.RemoteTimeout` default, applied per replicated part.
pub const DEFAULT_PEER_SEND_TIMEOUT: Duration = Duration::from_secs(2);
/// Slack past the settle deadline for a replicator to hand back the peer
/// responses it collected before the deadline.
const PEER_READ_GRACE: Duration = Duration::from_secs(1);
/// Bounds of the exponential backoff between full-state resends of a dirty
/// key that the peers did not accept.
const DIRTY_RETRY_MIN_BACKOFF: Duration = Duration::from_millis(100);
const DIRTY_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(10);
pub const SYNC_FROM_REPLICA: &str = "from-replica";
pub const SYNC_FROM_STORAGE: &str = "from-storage";
pub const SYNC_USER_NOT_FOUND: &str = "user-not-found";
pub const SYNC_FAILED: &str = "failed";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllReplicasUserNotFound;

impl std::fmt::Display for AllReplicasUserNotFound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("user not found on all replicas")
    }
}
impl std::error::Error for AllReplicasUserNotFound {}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum ReplicateError {
    #[error("{0}")]
    Message(String),
    #[error("user not found on all replicas")]
    AllReplicasUserNotFound,
    /// A peer answered `UpdateState` with a non-OK status. Go only logs
    /// this, so it is not counted as a replication failure, but the part
    /// was not accepted.
    #[error("{0}")]
    Rejected(String),
}

#[async_trait]
pub trait ClusterState: Send + Sync {
    fn marshal_binary(&self) -> Result<Vec<u8>, String>;
    fn merge(&self, data: &[u8]) -> Result<(), String>;
    /// Whether a later full-state snapshot of this key carries the queued
    /// partial update `part`, so it may be dropped once that snapshot was
    /// accepted.
    fn covered_by_snapshot(&self, _part: &[u8]) -> bool {
        true
    }
}

#[async_trait]
pub trait Replicator: Send + Sync {
    async fn replicate_state_for_user(
        &self,
        user_id: &str,
        part: &Part,
    ) -> Result<(), ReplicateError>;
    /// Like `replicate_state_for_user`, but `Ok` only once every peer
    /// accepted `part`; used to retire a full-state repair.
    async fn replicate_state_for_user_to_all(
        &self,
        user_id: &str,
        part: &Part,
    ) -> Result<(), ReplicateError> {
        self.replicate_state_for_user(user_id, part).await
    }
    /// Abort sends still in flight for this tenant.
    fn shutdown(&self) {}
    fn position_for_user(&self, user_id: &str) -> usize;
    /// Position of this instance in the tenant's replica set as confirmed by
    /// the ring: `None` on a ring lookup error or when this instance is no
    /// longer one of the tenant's replicas.
    fn confirmed_position_for_user(&self, user_id: &str) -> Option<usize> {
        Some(self.position_for_user(user_id))
    }
    /// Go `ReadFullStateForUser(ctx)` with `deadline` as the ctx deadline:
    /// responses that arrived before it are returned even if other replicas
    /// are still pending.
    async fn read_full_state_for_user(
        &self,
        user_id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<Vec<FullState>, ReplicateError>;
}

pub trait StateChannel: Send + Sync {
    fn broadcast(&self, data: Vec<u8>);
}

struct Envelope {
    part: Part,
    seq: u64,
    ack: Option<oneshot::Sender<()>>,
}

thread_local! {
    static MERGING_INITIAL_STATE: Cell<bool> = const { Cell::new(false) };
}

/// Broadcasts caused by merging the initial peer/storage state are not
/// re-gossiped (Go `broadcast` ignores them while not Ready).
struct InitialMergeGuard;

impl InitialMergeGuard {
    fn enter() -> Self {
        MERGING_INITIAL_STATE.with(|m| m.set(true));
        Self
    }
}

impl Drop for InitialMergeGuard {
    fn drop(&mut self) {
        MERGING_INITIAL_STATE.with(|m| m.set(false));
    }
}

/// A key whose partial updates did not fit the queue. `generation` grows on
/// every overflow; the key is only clean once the peers accepted a full-state
/// snapshot taken at its latest generation.
struct DirtyKey {
    generation: u64,
    attempts: u32,
    retry_at: Option<tokio::time::Instant>,
}

/// Bounded outbound path shared by the replicated state and its channels.
/// Local writes made before the initial sync settles are buffered and
/// replayed once Ready; any part that does not fit is not dropped but marks
/// its key dirty, and the replication loop then sends that key's full state
/// until the peers accept it.
struct Outbound {
    tx: mpsc::Sender<Envelope>,
    replication_factor: usize,
    ready: AtomicBool,
    shutdown: AtomicBool,
    pending: Mutex<VecDeque<Part>>,
    dirty: Mutex<BTreeMap<String, DirtyKey>>,
    dirty_generation: AtomicU64,
    dirty_notify: Notify,
    overflowed: AtomicU64,
    next_seq: AtomicU64,
    /// Per key, the last sequence number covered by a full-state snapshot
    /// the peers accepted: queued parts up to it are older and must not
    /// follow it.
    superseded: Mutex<BTreeMap<String, u64>>,
    /// Classifies each key's parts. Separate from `ReplicatedState::states`,
    /// which is held across `merge` and so across this path's broadcasts.
    /// Weak: each state owns a channel, and so this `Outbound`.
    states: Mutex<BTreeMap<String, Weak<dyn ClusterState>>>,
    /// Overflowed parts no snapshot carries (silence expiries), kept for
    /// individual delivery: a rejected snapshot must not lose them. Holds at
    /// most one copy of each distinct part and at most
    /// `HELD_QUEUE_CAPACITY` parts.
    held: Mutex<VecDeque<(Part, u64)>>,
}

impl Outbound {
    fn broadcast(&self, part: Part) {
        if self.shutdown.load(Ordering::SeqCst)
            || self.replication_factor <= 1
            || MERGING_INITIAL_STATE.with(Cell::get)
        {
            return;
        }
        let mut pending = self.pending.lock();
        if !self.ready.load(Ordering::SeqCst) {
            if self.dirty.lock().contains_key(&part.key) {
                self.hold_undeliverable(part);
                return;
            }
            if pending.len() >= OUTBOUND_QUEUE_CAPACITY {
                self.mark_dirty_locked(&mut pending, part);
                return;
            }
            pending.push_back(part);
            return;
        }
        drop(pending);
        self.enqueue(part);
    }

    fn seq(&self) -> u64 {
        self.next_seq.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn enqueue(&self, part: Part) {
        let seq = self.seq();
        if let Err(mpsc::error::TrySendError::Full(envelope)) = self.tx.try_send(Envelope {
            part,
            seq,
            ack: None,
        }) {
            self.overflowed.fetch_add(1, Ordering::Relaxed);
            let key = envelope.part.key.clone();
            if self.must_deliver(&envelope.part) {
                self.hold(envelope.part, envelope.seq);
            }
            self.mark_dirty(key);
            self.dirty_notify.notify_one();
        }
    }

    fn mark_dirty_locked(&self, pending: &mut VecDeque<Part>, part: Part) {
        self.overflowed.fetch_add(1, Ordering::Relaxed);
        let key = part.key.clone();
        for queued in std::mem::take(pending) {
            if queued.key == key {
                self.hold_undeliverable(queued);
            } else {
                pending.push_back(queued);
            }
        }
        self.hold_undeliverable(part);
        self.mark_dirty(key);
    }

    /// Whether `part` must reach the peers on its own because no snapshot
    /// carries it.
    fn must_deliver(&self, part: &Part) -> bool {
        let state = self.states.lock().get(&part.key).and_then(Weak::upgrade);
        state.is_some_and(|s| !s.covered_by_snapshot(&part.data))
    }

    fn hold_undeliverable(&self, part: Part) {
        if self.must_deliver(&part) {
            self.hold(part, self.seq());
        }
    }

    fn hold(&self, part: Part, seq: u64) {
        let mut held = self.held.lock();
        if held.iter().any(|(p, _)| *p == part) {
            return;
        }
        if held.len() >= HELD_QUEUE_CAPACITY {
            held.pop_front();
        }
        held.push_back((part, seq));
    }

    fn mark_dirty(&self, key: String) {
        let generation = self.dirty_generation.fetch_add(1, Ordering::SeqCst) + 1;
        self.dirty
            .lock()
            .entry(key)
            .and_modify(|d| d.generation = generation)
            .or_insert(DirtyKey {
                generation,
                attempts: 0,
                retry_at: None,
            });
    }

    /// Flip to Ready and replay, in order, every write buffered while settling.
    fn mark_ready(&self) {
        let mut pending = self.pending.lock();
        self.ready.store(true, Ordering::SeqCst);
        for part in pending.drain(..) {
            self.enqueue(part);
        }
        if !self.dirty.lock().is_empty() {
            self.dirty_notify.notify_one();
        }
    }

    /// Dirty keys due for a full-state resend, with the generation the
    /// snapshot about to be taken covers.
    fn due_dirty(&self, now: tokio::time::Instant) -> Vec<(String, u64)> {
        self.dirty
            .lock()
            .iter()
            .filter(|(_, d)| d.retry_at.is_none_or(|at| at <= now))
            .map(|(key, d)| (key.clone(), d.generation))
            .collect()
    }

    /// Sequence number of the last part queued so far. Read before taking
    /// a snapshot: every part up to it was applied before being queued, so
    /// the snapshot carries it.
    fn snapshot_seq(&self) -> u64 {
        self.next_seq.load(Ordering::SeqCst)
    }

    /// Mark the parts of `key` up to `upto` as covered by an accepted
    /// snapshot.
    fn supersede_queued(&self, key: &str, upto: u64) {
        self.superseded
            .lock()
            .entry(key.to_string())
            .and_modify(|u| *u = (*u).max(upto))
            .or_insert(upto);
    }

    fn is_superseded(&self, part: &Part, seq: u64) -> bool {
        self.superseded
            .lock()
            .get(&part.key)
            .is_some_and(|upto| seq <= *upto)
    }

    fn next_dirty_retry(&self) -> Option<tokio::time::Instant> {
        self.dirty.lock().values().filter_map(|d| d.retry_at).min()
    }

    /// Clear `key` only if the peers accepted the snapshot of its latest
    /// generation; otherwise back off before resending.
    fn settle_dirty(&self, key: &str, generation: u64, delivered: bool) {
        let mut dirty = self.dirty.lock();
        let Some(entry) = dirty.get_mut(key) else {
            return;
        };
        if delivered {
            if entry.generation == generation {
                dirty.remove(key);
            } else {
                entry.attempts = 0;
                entry.retry_at = None;
            }
            return;
        }
        entry.attempts = entry.attempts.saturating_add(1);
        let backoff = DIRTY_RETRY_MIN_BACKOFF
            .saturating_mul(1u32 << (entry.attempts - 1).min(16))
            .min(DIRTY_RETRY_MAX_BACKOFF);
        entry.retry_at = Some(tokio::time::Instant::now() + backoff);
    }

    #[cfg(test)]
    fn is_dirty(&self, key: &str) -> bool {
        self.dirty.lock().contains_key(key)
    }
}

pub struct StateChannelHandle {
    outbound: Arc<Outbound>,
    key: String,
}

impl StateChannel for StateChannelHandle {
    fn broadcast(&self, data: Vec<u8>) {
        self.outbound.broadcast(Part {
            key: self.key.clone(),
            data,
        });
    }
}

struct Metrics {
    partial_merges: prometheus::IntCounterVec,
    partial_failed: prometheus::IntCounterVec,
    replication: prometheus::IntCounterVec,
    replication_failed: prometheus::IntCounterVec,
    fetch_replica: prometheus::IntCounter,
    fetch_replica_failed: prometheus::IntCounter,
    initial_sync_total: prometheus::IntCounter,
    initial_sync_completed: prometheus::IntCounterVec,
    initial_sync_duration: prometheus::Histogram,
}

fn counter(name: &str, help: &str) -> prometheus::IntCounter {
    prometheus::IntCounter::new(name, help)
        .unwrap_or_else(|_| panic!("invalid static counter definition: {name}"))
}

fn counter_vec(name: &str, help: &str, labels: &[&str]) -> prometheus::IntCounterVec {
    prometheus::IntCounterVec::new(prometheus::Opts::new(name, help), labels)
        .unwrap_or_else(|_| panic!("invalid static counter vec definition: {name}"))
}

impl Metrics {
    fn new(reg: Option<&prometheus::Registry>, user: &str, keys: &[String]) -> Self {
        let partial_merges = counter_vec(
            "alertmanager_partial_state_merges_total",
            "Number of times we have received a partial state to merge for a key.",
            &["key"],
        );
        let partial_failed = counter_vec(
            "alertmanager_partial_state_merges_failed_total",
            "Number of times we have failed to merge a partial state received for a key.",
            &["key"],
        );
        let replication = counter_vec(
            "alertmanager_state_replication_total",
            "Number of times we have tried to replicate a state to other alertmanagers.",
            &["key"],
        );
        let replication_failed = counter_vec(
            "alertmanager_state_replication_failed_total",
            "Number of times we have failed to replicate a state to other alertmanagers.",
            &["key"],
        );
        let fetch_replica = counter(
            "alertmanager_state_fetch_replica_state_total",
            "Number of times we have tried to read and merge the full state from another replica.",
        );
        let fetch_replica_failed = counter(
            "alertmanager_state_fetch_replica_state_failed_total",
            "Number of times we have failed to read and merge the full state from another replica.",
        );
        let initial_sync_total = counter(
            "alertmanager_state_initial_sync_total",
            "Number of times we have tried to sync initial state from peers or remote storage.",
        );
        let initial_sync_completed = counter_vec(
            "alertmanager_state_initial_sync_completed_total",
            "Number of times we have completed syncing initial state for each possible outcome.",
            &["outcome"],
        );
        let initial_sync_duration = prometheus::Histogram::with_opts(
            prometheus::HistogramOpts::new(
                "alertmanager_state_initial_sync_duration_seconds",
                "Time spent syncing initial state from peers or remote storage.",
            )
            .buckets(vec![0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 15.0, 30.0, 60.0, 120.0, 300.0]),
        )
        .unwrap_or_else(|_| panic!("invalid alertmanager_state_initial_sync_duration_seconds definition"));
        if let Some(reg) = reg {
            let _ = reg.register(Box::new(initial_sync_duration.clone()));
            let _ = reg.register(Box::new(partial_merges.clone()));
            let _ = reg.register(Box::new(partial_failed.clone()));
            let _ = reg.register(Box::new(replication.clone()));
            let _ = reg.register(Box::new(replication_failed.clone()));
            let _ = reg.register(Box::new(fetch_replica.clone()));
            let _ = reg.register(Box::new(fetch_replica_failed.clone()));
            let _ = reg.register(Box::new(initial_sync_total.clone()));
            let _ = reg.register(Box::new(initial_sync_completed.clone()));
        }
        for key in keys {
            partial_merges.with_label_values(&[key]);
            partial_failed.with_label_values(&[key]);
            replication.with_label_values(&[key]);
            replication_failed.with_label_values(&[key]);
        }
        for outcome in [
            SYNC_FROM_REPLICA,
            SYNC_FROM_STORAGE,
            SYNC_USER_NOT_FOUND,
            SYNC_FAILED,
        ] {
            initial_sync_completed.with_label_values(&[outcome]);
        }
        let _ = user;
        Self {
            partial_merges,
            partial_failed,
            replication,
            replication_failed,
            fetch_replica,
            fetch_replica_failed,
            initial_sync_total,
            initial_sync_completed,
            initial_sync_duration,
        }
    }
}

struct Runtime {
    state: OnceLock<Weak<ReplicatedState>>,
}

impl Runtime {
    fn state(&self) -> Option<Arc<ReplicatedState>> {
        self.state.get()?.upgrade()
    }
}

pub struct ReplicatedState {
    user_id: String,
    replication_factor: usize,
    replicator: Arc<dyn Replicator>,
    store: Arc<dyn AlertStore>,
    settle_read_timeout: AtomicU64,
    peer_send_timeout: AtomicU64,
    store_read_timeout: Duration,
    restore_succeeded: AtomicBool,
    states: Mutex<BTreeMap<String, Arc<dyn ClusterState>>>,
    outbound: Arc<Outbound>,
    rx: Mutex<Option<mpsc::Receiver<Envelope>>>,
    shutdown_notify: Arc<Notify>,
    metrics: Metrics,
    runtime: Arc<Runtime>,
    service: Arc<ManagedBasicService>,
}

impl ReplicatedState {
    pub fn new(
        user_id: String,
        replication_factor: usize,
        replicator: Arc<dyn Replicator>,
        store: Arc<dyn AlertStore>,
        read_timeout: Duration,
        registry: Option<&prometheus::Registry>,
    ) -> Arc<Self> {
        let (tx, rx) = mpsc::channel(OUTBOUND_QUEUE_CAPACITY);
        let keys = vec!["nflog".to_string(), "silences".to_string()];
        let metrics = Metrics::new(registry, &user_id, &keys);
        let runtime = Arc::new(Runtime {
            state: OnceLock::new(),
        });
        let service = Self::build_service(runtime.clone());
        let this = Arc::new(Self {
            user_id,
            replication_factor,
            replicator,
            store,
            settle_read_timeout: AtomicU64::new(duration_nanos(DEFAULT_SETTLE_READ_TIMEOUT)),
            peer_send_timeout: AtomicU64::new(duration_nanos(DEFAULT_PEER_SEND_TIMEOUT)),
            store_read_timeout: read_timeout,
            restore_succeeded: AtomicBool::new(false),
            states: Mutex::new(BTreeMap::new()),
            outbound: Arc::new(Outbound {
                tx,
                replication_factor,
                ready: AtomicBool::new(false),
                shutdown: AtomicBool::new(false),
                pending: Mutex::new(VecDeque::new()),
                dirty: Mutex::new(BTreeMap::new()),
                dirty_generation: AtomicU64::new(0),
                dirty_notify: Notify::new(),
                overflowed: AtomicU64::new(0),
                next_seq: AtomicU64::new(0),
                superseded: Mutex::new(BTreeMap::new()),
                states: Mutex::new(BTreeMap::new()),
                held: Mutex::new(VecDeque::new()),
            }),
            rx: Mutex::new(Some(rx)),
            shutdown_notify: Arc::new(Notify::new()),
            metrics,
            runtime,
            service,
        });
        let _ = this.runtime.state.set(Arc::downgrade(&this));
        this
    }

    fn build_service(runtime: Arc<Runtime>) -> Arc<ManagedBasicService> {
        let start_runtime = runtime.clone();
        let run_runtime = runtime.clone();
        let stop_runtime = runtime;
        basic_service(
            Some(Box::new(move |_ctx| {
                let runtime = start_runtime.clone();
                Box::pin(async move {
                    let Some(state) = runtime.state() else {
                        return Ok(());
                    };
                    state.start().await.map_err(ServiceError::failure)
                })
            })),
            Some(Box::new(move |ctx| {
                let runtime = run_runtime.clone();
                Box::pin(async move {
                    let Some(state) = runtime.state() else {
                        return Ok(());
                    };
                    state.run_loop(ctx).await;
                    Ok(())
                })
            })),
            Some(Box::new(move |_failure| {
                let runtime = stop_runtime.clone();
                Box::pin(async move {
                    if let Some(state) = runtime.state() {
                        state.initiate_shutdown();
                    }
                    Ok(())
                })
            })),
        )
    }

    pub fn add_state(&self, key: String, state: Arc<dyn ClusterState>) -> Arc<dyn StateChannel> {
        self.outbound
            .states
            .lock()
            .insert(key.clone(), Arc::downgrade(&state));
        self.states.lock().insert(key.clone(), state);
        self.metrics.partial_merges.with_label_values(&[&key]);
        self.metrics.partial_failed.with_label_values(&[&key]);
        self.metrics.replication.with_label_values(&[&key]);
        self.metrics.replication_failed.with_label_values(&[&key]);
        Arc::new(StateChannelHandle {
            outbound: self.outbound.clone(),
            key,
        })
    }

    pub fn ready(&self) -> bool {
        self.outbound.ready.load(Ordering::SeqCst)
    }

    /// Go `settleReadTimeout`: bound on reading the initial state from peers.
    pub fn settle_read_timeout(&self) -> Duration {
        Duration::from_nanos(self.settle_read_timeout.load(Ordering::SeqCst))
    }

    pub fn set_settle_read_timeout(&self, timeout: Duration) {
        self.settle_read_timeout
            .store(duration_nanos(timeout), Ordering::SeqCst);
    }

    /// Bound on replicating one part to the peers.
    pub fn peer_send_timeout(&self) -> Duration {
        Duration::from_nanos(self.peer_send_timeout.load(Ordering::SeqCst))
    }

    pub fn set_peer_send_timeout(&self, timeout: Duration) {
        self.peer_send_timeout
            .store(duration_nanos(timeout), Ordering::SeqCst);
    }

    /// Parts that did not fit the bounded queue and were coalesced into a
    /// full-state resend of their key.
    pub fn overflowed_parts(&self) -> u64 {
        self.outbound.overflowed.load(Ordering::Relaxed)
    }

    pub fn position(&self) -> usize {
        self.replicator.position_for_user(&self.user_id)
    }

    /// Position used to elect the persisting replica. Unlike `position`
    /// (the notification fallback), an unconfirmed membership is `None`.
    pub fn confirmed_position_for_persist(&self) -> Option<usize> {
        self.replicator.confirmed_position_for_user(&self.user_id)
    }

    /// Whether the initial state was recovered from a peer or from storage
    /// (including a confirmed absent snapshot), or the stored snapshot was
    /// merged since. Only then may this replica serve its state to peers or
    /// overwrite the stored snapshot.
    pub fn is_restored(&self) -> bool {
        self.restore_succeeded.load(Ordering::SeqCst)
    }

    /// Read and merge the stored snapshot unless the state was already
    /// recovered. Called before the persister's first overwrite.
    pub async fn ensure_restored(&self) -> Result<(), String> {
        if self.is_restored() {
            return Ok(());
        }
        match self.read_stored_state().await {
            Err(crate::alertstore::AlertStoreError::NotFound(_)) => {}
            Ok(desc) => {
                if let Some(state) = desc.state {
                    self.merge_full_states(&[state])?;
                }
            }
            Err(e) => {
                return Err(format!(
                    "failed to read state from storage before overwriting it: {e}"
                ))
            }
        }
        self.restore_succeeded.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn read_stored_state(&self) -> Result<FullStateDesc, crate::alertstore::AlertStoreError> {
        if self.store_read_timeout.is_zero() {
            return self.store.get_full_state(&self.user_id).await;
        }
        match tokio::time::timeout(
            self.store_read_timeout,
            self.store.get_full_state(&self.user_id),
        )
        .await
        {
            Ok(r) => r,
            Err(_) => Err(crate::alertstore::AlertStoreError::ObjectStore(
                "state read timed out".into(),
            )),
        }
    }

    pub fn merge_partial_state(&self, part: &Part) -> Result<(), String> {
        self.metrics
            .partial_merges
            .with_label_values(&[&part.key])
            .inc();
        let states = self.states.lock();
        let Some(state) = states.get(&part.key) else {
            self.metrics
                .partial_failed
                .with_label_values(&[&part.key])
                .inc();
            return Err("key not found while merging".into());
        };
        if let Err(e) = state.merge(&part.data) {
            self.metrics
                .partial_failed
                .with_label_values(&[&part.key])
                .inc();
            return Err(e);
        }
        Ok(())
    }

    pub fn merge_full_states(&self, full_states: &[FullState]) -> Result<(), String> {
        let states = self.states.lock();
        for state in full_states {
            for part in &state.parts {
                let Some(st) = states.get(&part.key) else {
                    continue;
                };
                st.merge(&part.data).map_err(|e| {
                    format!(
                        "failed to merge part of full state for key: {}: {e}",
                        part.key
                    )
                })?;
            }
        }
        Ok(())
    }

    pub fn get_full_state(&self) -> Result<FullState, String> {
        let states = self.states.lock();
        let mut parts = Vec::with_capacity(states.len());
        for (key, state) in states.iter() {
            parts.push(Part {
                key: key.clone(),
                data: state
                    .marshal_binary()
                    .map_err(|e| format!("failed to encode state for key: {key}: {e}"))?,
            });
        }
        Ok(FullState { parts })
    }

    async fn read_replica_state(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<Vec<FullState>, ReplicateError> {
        let state = self.runtime.state();
        match state {
            Some(state) => {
                tokio::select! {
                    result = state.replicator.read_full_state_for_user(&state.user_id, deadline) => result,
                    _ = state.shutdown_notify.notified() => Err(ReplicateError::Message("state replication stopped".into())),
                }
            }
            None => Err(ReplicateError::Message("state replication stopped".into())),
        }
    }

    pub async fn start(&self) -> Result<(), String> {
        self.metrics.initial_sync_total.inc();
        let _timer = self.metrics.initial_sync_duration.start_timer();
        if self.replication_factor > 1 {
            self.metrics.fetch_replica.inc();
            let deadline = tokio::time::Instant::now() + self.settle_read_timeout();
            let read = match tokio::time::timeout_at(
                deadline + PEER_READ_GRACE,
                self.read_replica_state(deadline),
            )
            .await
            {
                Ok(read) => read,
                Err(_) => Err(ReplicateError::Message("context deadline exceeded".into())),
            };
            match read {
                Ok(states) => match self.merge_initial_states(&states) {
                    Ok(()) => {
                        // Peer state is authoritative: re-merging an older
                        // stored snapshot would resurrect peer deletions.
                        self.restore_succeeded.store(true, Ordering::SeqCst);
                        self.metrics
                            .initial_sync_completed
                            .with_label_values(&[SYNC_FROM_REPLICA])
                            .inc();
                        self.outbound.mark_ready();
                        return Ok(());
                    }
                    Err(_) => {
                        self.metrics.fetch_replica_failed.inc();
                    }
                },
                Err(ReplicateError::AllReplicasUserNotFound) => {}
                Err(_) => {
                    self.metrics.fetch_replica_failed.inc();
                }
            }
        }

        match self.read_stored_state().await {
            Err(crate::alertstore::AlertStoreError::NotFound(_)) => {
                self.restore_succeeded.store(true, Ordering::SeqCst);
                self.metrics
                    .initial_sync_completed
                    .with_label_values(&[SYNC_USER_NOT_FOUND])
                    .inc();
            }
            Ok(desc) => {
                match desc.state {
                    Some(state) => {
                        if self.merge_initial_states(&[state]).is_ok() {
                            self.restore_succeeded.store(true, Ordering::SeqCst);
                            self.metrics
                                .initial_sync_completed
                                .with_label_values(&[SYNC_FROM_STORAGE])
                                .inc();
                            self.outbound.mark_ready();
                            return Ok(());
                        }
                    }
                    None => self.restore_succeeded.store(true, Ordering::SeqCst),
                }
                self.metrics
                    .initial_sync_completed
                    .with_label_values(&[SYNC_FAILED])
                    .inc();
            }
            Err(_) => {
                self.metrics
                    .initial_sync_completed
                    .with_label_values(&[SYNC_FAILED])
                    .inc();
            }
        }
        self.outbound.mark_ready();
        Ok(())
    }

    fn merge_initial_states(&self, full_states: &[FullState]) -> Result<(), String> {
        let _guard = InitialMergeGuard::enter();
        self.merge_full_states(full_states)
    }

    fn is_shutdown(&self) -> bool {
        self.outbound.shutdown.load(Ordering::SeqCst)
    }

    fn initiate_shutdown(&self) {
        if self.outbound.shutdown.swap(true, Ordering::SeqCst) {
            return;
        }
        self.outbound.states.lock().clear();
        self.outbound.held.lock().clear();
        self.replicator.shutdown();
        self.shutdown_notify.notify_waiters();
        self.outbound.dirty_notify.notify_one();
        let _ = self.outbound.tx.try_send(Envelope {
            part: Part::default(),
            seq: 0,
            ack: None,
        });
    }

    /// Go `state.broadcast`, except that writes made before the initial
    /// sync settles are replayed once Ready instead of being dropped.
    pub fn broadcast(&self, key: String, data: Vec<u8>) {
        self.outbound.broadcast(Part { key, data });
    }

    /// Sends directly to the replication loop, bypassing broadcast's RF guard.
    pub fn send_part(&self, part: Part) {
        if self.is_shutdown() {
            return;
        }
        self.outbound.enqueue(part);
    }

    pub async fn broadcast_and_wait(&self, key: String, data: Vec<u8>) {
        if !self.ready() || self.is_shutdown() || self.replication_factor <= 1 {
            return;
        }
        let (ack, done) = oneshot::channel();
        let send = self.outbound.tx.send(Envelope {
            part: Part { key, data },
            seq: self.outbound.seq(),
            ack: Some(ack),
        });
        let sent = tokio::select! {
            sent = send => sent.is_ok(),
            _ = self.shutdown_notify.notified() => false,
        };
        if sent {
            let _ = done.await;
        }
    }

    /// Whether the replication succeeded; with `all_peers`, whether every
    /// peer accepted `part`.
    async fn replicate(&self, ctx: &ServiceContext, part: &Part, all_peers: bool) -> bool {
        self.metrics
            .replication
            .with_label_values(&[&part.key])
            .inc();
        let replicate = tokio::time::timeout(self.peer_send_timeout(), async {
            if all_peers {
                self.replicator
                    .replicate_state_for_user_to_all(&self.user_id, part)
                    .await
            } else {
                self.replicator
                    .replicate_state_for_user(&self.user_id, part)
                    .await
            }
        });
        let result = tokio::select! {
            result = replicate => Some(result.unwrap_or_else(|_| {
                Err(ReplicateError::Message("context deadline exceeded".into()))
            })),
            _ = ctx.canceled() => None,
            _ = self.shutdown_notify.notified() => None,
        };
        if matches!(result, Some(Err(ref e)) if !matches!(e, ReplicateError::Rejected(_))) {
            self.metrics
                .replication_failed
                .with_label_values(&[&part.key])
                .inc();
        }
        matches!(result, Some(Ok(())))
    }

    /// Deliver up to `MAX_HELD_PER_PASS` overflowed parts that no snapshot
    /// carries, ahead of the dirty keys' snapshots, which a peer may reject
    /// as oversized. Producers can refill `held` during each send, so the
    /// rest waits for the next pass.
    async fn replicate_held(&self, ctx: &ServiceContext) {
        for _ in 0..MAX_HELD_PER_PASS {
            if self.is_shutdown() || ctx.is_canceled() {
                return;
            }
            let Some((part, seq)) = self.outbound.held.lock().pop_front() else {
                return;
            };
            if !self.superseded(&part, seq) {
                let _ = self.replicate(ctx, &part, false).await;
            }
        }
        if !self.outbound.held.lock().is_empty() {
            self.outbound.dirty_notify.notify_one();
            tokio::task::yield_now().await;
        }
    }

    /// Resend the full state of every due key whose partial updates
    /// overflowed; a key stays dirty until the peers accept the snapshot of
    /// its latest generation.
    async fn replicate_dirty(&self, ctx: &ServiceContext) {
        for (key, generation) in self.outbound.due_dirty(tokio::time::Instant::now()) {
            let state = self.states.lock().get(&key).cloned();
            let Some(state) = state else {
                self.outbound.dirty.lock().remove(&key);
                continue;
            };
            let snapshot_seq = self.outbound.snapshot_seq();
            let delivered = match state.marshal_binary() {
                Ok(data) => {
                    self.replicate(
                        ctx,
                        &Part {
                            key: key.clone(),
                            data,
                        },
                        true,
                    )
                    .await
                }
                Err(_) => {
                    self.metrics
                        .replication_failed
                        .with_label_values(&[&key])
                        .inc();
                    false
                }
            };
            if self.is_shutdown() || ctx.is_canceled() {
                return;
            }
            if delivered {
                self.outbound.supersede_queued(&key, snapshot_seq);
            }
            self.outbound.settle_dirty(&key, generation, delivered);
        }
    }

    /// Whether an accepted snapshot queued after `part` already carries it.
    fn superseded(&self, part: &Part, seq: u64) -> bool {
        if !self.outbound.is_superseded(part, seq) {
            return false;
        }
        let state = self.states.lock().get(&part.key).cloned();
        state.is_none_or(|s| s.covered_by_snapshot(&part.data))
    }

    async fn run_loop(&self, ctx: ServiceContext) {
        let mut rx = match self.rx.lock().take() {
            Some(rx) => rx,
            None => return,
        };
        loop {
            let next_retry = self.outbound.next_dirty_retry();
            let retry_due = async move {
                match next_retry {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            let envelope = tokio::select! {
                biased;
                _ = ctx.canceled() => break,
                envelope = rx.recv() => match envelope {
                    Some(envelope) => Some(envelope),
                    None => break,
                },
                _ = self.outbound.dirty_notify.notified() => None,
                _ = retry_due => None,
            };
            if self.is_shutdown() {
                if let Some(ack) = envelope.and_then(|e| e.ack) {
                    let _ = ack.send(());
                }
                continue;
            }
            if let Some(Envelope { part, seq, ack }) = envelope {
                if self.replication_factor > 1 && !self.superseded(&part, seq) {
                    let _ = self.replicate(&ctx, &part, false).await;
                }
                if let Some(ack) = ack {
                    let _ = ack.send(());
                }
            }
            if self.replication_factor > 1 {
                self.replicate_held(&ctx).await;
                self.replicate_dirty(&ctx).await;
            }
        }
        self.initiate_shutdown();
        while let Ok(envelope) = rx.try_recv() {
            if let Some(ack) = envelope.ack {
                let _ = ack.send(());
            }
        }
    }

    pub fn service(&self) -> Arc<dyn Service> {
        self.service.clone()
    }

    #[cfg(test)]
    pub(crate) fn mark_dirty_for_test(&self, key: &str) {
        self.outbound.mark_dirty(key.to_string());
        self.outbound.dirty_notify.notify_one();
    }

    #[cfg(test)]
    pub(crate) fn is_dirty_for_test(&self, key: &str) -> bool {
        self.outbound.is_dirty(key)
    }
}

#[async_trait]
impl Service for ReplicatedState {
    fn service_name(&self) -> String {
        format!("alertmanager-state-{}", self.user_id)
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
        self.initiate_shutdown();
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
    fn state(&self) -> ServiceState {
        self.service.state()
    }
    fn add_listener(
        &self,
        listener: Arc<dyn mimir_common::services::Listener>,
    ) -> mimir_common::services::ListenerHandle {
        self.service.add_listener(listener)
    }
}

#[async_trait]
impl crate::state_persister::PersistableState for ReplicatedState {
    fn position(&self) -> usize {
        ReplicatedState::position(self)
    }
    fn confirmed_position_for_persist(&self) -> Option<usize> {
        ReplicatedState::confirmed_position_for_persist(self)
    }
    async fn ensure_restored(&self) -> Result<(), String> {
        ReplicatedState::ensure_restored(self).await
    }
    async fn get_full_state(&self) -> Result<FullState, String> {
        ReplicatedState::get_full_state(self)
    }
    /// Go `WaitReady`: `AwaitRunning` on the replication service.
    async fn wait_ready(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        self.service.await_running_ctx(ctx).await
    }
}

impl crate::dispatch::ClusterPeer for ReplicatedState {
    fn position(&self) -> usize {
        ReplicatedState::position(self)
    }
    fn ready(&self) -> bool {
        ReplicatedState::ready(self)
    }
}

pub type State = ReplicatedState;

fn duration_nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
