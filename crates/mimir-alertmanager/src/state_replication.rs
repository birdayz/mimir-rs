//! Replication of Alertmanager silences and notification-log state.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/state_replication.go

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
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
}

#[async_trait]
pub trait ClusterState: Send + Sync {
    fn marshal_binary(&self) -> Result<Vec<u8>, String>;
    fn merge(&self, data: &[u8]) -> Result<(), String>;
}

#[async_trait]
pub trait Replicator: Send + Sync {
    async fn replicate_state_for_user(
        &self,
        user_id: &str,
        part: &Part,
    ) -> Result<(), ReplicateError>;
    fn position_for_user(&self, user_id: &str) -> usize;
    async fn read_full_state_for_user(
        &self,
        user_id: &str,
    ) -> Result<Vec<FullState>, ReplicateError>;
}

pub trait StateChannel: Send + Sync {
    fn broadcast(&self, data: Vec<u8>);
}

struct Envelope {
    part: Part,
    ack: Option<oneshot::Sender<()>>,
}

pub struct StateChannelHandle {
    tx: mpsc::UnboundedSender<Envelope>,
    key: String,
    ready: Arc<AtomicBool>,
    replication_factor: usize,
    shutdown: Arc<AtomicBool>,
}

impl StateChannel for StateChannelHandle {
    fn broadcast(&self, data: Vec<u8>) {
        if !self.ready.load(Ordering::SeqCst)
            || self.shutdown.load(Ordering::SeqCst)
            || self.replication_factor <= 1
        {
            return;
        }
        let _ = self.tx.send(Envelope {
            part: Part {
                key: self.key.clone(),
                data,
            },
            ack: None,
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
        if let Some(reg) = reg {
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
    pub settle_read_timeout: Duration,
    store_read_timeout: Duration,
    states: Mutex<BTreeMap<String, Arc<dyn ClusterState>>>,
    tx: mpsc::UnboundedSender<Envelope>,
    rx: Mutex<Option<mpsc::UnboundedReceiver<Envelope>>>,
    ready: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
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
        let (tx, rx) = mpsc::unbounded_channel();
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
            settle_read_timeout: DEFAULT_SETTLE_READ_TIMEOUT,
            store_read_timeout: read_timeout,
            states: Mutex::new(BTreeMap::new()),
            tx,
            rx: Mutex::new(Some(rx)),
            ready: Arc::new(AtomicBool::new(false)),
            shutdown: Arc::new(AtomicBool::new(false)),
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
        self.states.lock().insert(key.clone(), state);
        self.metrics.partial_merges.with_label_values(&[&key]);
        self.metrics.partial_failed.with_label_values(&[&key]);
        self.metrics.replication.with_label_values(&[&key]);
        self.metrics.replication_failed.with_label_values(&[&key]);
        Arc::new(StateChannelHandle {
            tx: self.tx.clone(),
            key,
            ready: self.ready.clone(),
            replication_factor: self.replication_factor,
            shutdown: self.shutdown.clone(),
        })
    }

    pub fn ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }

    pub fn position(&self) -> usize {
        self.replicator.position_for_user(&self.user_id)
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

    async fn read_replica_state(&self) -> Result<Vec<FullState>, ReplicateError> {
        let state = self.runtime.state();
        match state {
            Some(state) => {
                tokio::select! {
                    result = state.replicator.read_full_state_for_user(&state.user_id) => result,
                    _ = state.shutdown_notify.notified() => Err(ReplicateError::Message("state replication stopped".into())),
                }
            }
            None => Err(ReplicateError::Message("state replication stopped".into())),
        }
    }

    pub async fn start(&self) -> Result<(), String> {
        self.metrics.initial_sync_total.inc();
        if self.replication_factor > 1 {
            self.metrics.fetch_replica.inc();
            let read = self.read_replica_state().await;
            match read {
                Ok(states) => match self.merge_full_states(&states) {
                    Ok(()) => {
                        self.metrics
                            .initial_sync_completed
                            .with_label_values(&[SYNC_FROM_REPLICA])
                            .inc();
                        self.ready.store(true, Ordering::SeqCst);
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

        let stored: Result<FullStateDesc, _> = if self.store_read_timeout.is_zero() {
            self.store.get_full_state(&self.user_id).await
        } else {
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
        };
        match stored {
            Err(crate::alertstore::AlertStoreError::NotFound(_)) => {
                self.metrics
                    .initial_sync_completed
                    .with_label_values(&[SYNC_USER_NOT_FOUND])
                    .inc();
            }
            Ok(desc) => {
                if let Some(state) = desc.state {
                    if self.merge_full_states(&[state]).is_ok() {
                        self.metrics
                            .initial_sync_completed
                            .with_label_values(&[SYNC_FROM_STORAGE])
                            .inc();
                        self.ready.store(true, Ordering::SeqCst);
                        return Ok(());
                    }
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
        self.ready.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn initiate_shutdown(&self) {
        if self.shutdown.swap(true, Ordering::SeqCst) {
            return;
        }
        self.shutdown_notify.notify_waiters();
        let _ = self.tx.send(Envelope {
            part: Part::default(),
            ack: None,
        });
    }

    pub fn broadcast(&self, key: String, data: Vec<u8>) {
        if !self.ready() || self.shutdown.load(Ordering::SeqCst) || self.replication_factor <= 1 {
            return;
        }
        let _ = self.tx.send(Envelope {
            part: Part { key, data },
            ack: None,
        });
    }

    /// Sends directly to the replication loop, bypassing broadcast's RF guard.
    pub fn send_part(&self, part: Part) {
        if self.shutdown.load(Ordering::SeqCst) {
            return;
        }
        let _ = self.tx.send(Envelope { part, ack: None });
    }

    pub async fn broadcast_and_wait(&self, key: String, data: Vec<u8>) {
        if !self.ready() || self.shutdown.load(Ordering::SeqCst) || self.replication_factor <= 1 {
            return;
        }
        let (ack, done) = oneshot::channel();
        if self
            .tx
            .send(Envelope {
                part: Part { key, data },
                ack: Some(ack),
            })
            .is_ok()
        {
            let _ = done.await;
        }
    }

    async fn run_loop(&self, ctx: ServiceContext) {
        let mut rx = match self.rx.lock().take() {
            Some(rx) => rx,
            None => return,
        };
        loop {
            let envelope = tokio::select! {
                biased;
                _ = ctx.canceled() => break,
                envelope = rx.recv() => match envelope {
                    Some(envelope) => envelope,
                    None => break,
                },
            };
            if self.shutdown.load(Ordering::SeqCst) {
                if let Some(ack) = envelope.ack {
                    let _ = ack.send(());
                }
                continue;
            }
            let Envelope { part, ack } = envelope;
            if self.replication_factor > 1 {
                self.metrics
                    .replication
                    .with_label_values(&[&part.key])
                    .inc();
                let replicate = self
                    .replicator
                    .replicate_state_for_user(&self.user_id, &part);
                let result = tokio::select! {
                    result = replicate => Some(result),
                    _ = ctx.canceled() => None,
                    _ = self.shutdown_notify.notified() => None,
                };
                if matches!(result, Some(Err(_))) {
                    self.metrics
                        .replication_failed
                        .with_label_values(&[&part.key])
                        .inc();
                }
            }
            if let Some(ack) = ack {
                let _ = ack.send(());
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

impl crate::dispatch::ClusterPeer for ReplicatedState {
    fn position(&self) -> usize {
        ReplicatedState::position(self)
    }
    fn ready(&self) -> bool {
        ReplicatedState::ready(self)
    }
}

pub type State = ReplicatedState;
