//! Consumer and consumer-worker connection tracking.
//!
//! Ported from github.com/grafana/mimir/pkg/queue/consumer_connections.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const UNREGISTERED_WORKER_ID: i64 = -1;

#[derive(Clone, Default)]
pub struct WorkerId(Arc<AtomicI64>);

impl WorkerId {
    pub fn get(&self) -> i64 {
        self.0.load(Ordering::Acquire)
    }

    pub fn set(&self, worker_id: i64) {
        self.0.store(worker_id, Ordering::Release);
    }
}

impl std::fmt::Debug for WorkerId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.get().fmt(formatter)
    }
}

impl From<i64> for WorkerId {
    fn from(worker_id: i64) -> Self {
        Self(Arc::new(AtomicI64::new(worker_id)))
    }
}

impl PartialEq<i64> for WorkerId {
    fn eq(&self, other: &i64) -> bool {
        self.get() == *other
    }
}

impl PartialEq<WorkerId> for i64 {
    fn eq(&self, other: &WorkerId) -> bool {
        *self == other.get()
    }
}

impl PartialEq for WorkerId {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}

impl Eq for WorkerId {}

#[derive(Debug, Clone)]
pub struct ConsumerWorkerConn {
    pub consumer_id: String,
    // Shared so that registering or deregistering a clone updates the caller's
    // connection, matching the pointer semantics of the Go implementation.
    pub worker_id: WorkerId,
    pub ctx: ConsumerContext,
}

#[derive(Debug, Clone)]
pub struct ConsumerContext {
    canceled: std::sync::Arc<std::sync::atomic::AtomicBool>,
    notify: std::sync::Arc<tokio::sync::Notify>,
}

impl Default for ConsumerContext {
    fn default() -> Self {
        Self::background()
    }
}

impl ConsumerContext {
    pub fn background() -> Self {
        Self {
            canceled: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            notify: std::sync::Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub fn cancel(&self) {
        if !self
            .canceled
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            self.notify.notify_waiters();
        }
    }

    pub fn is_canceled(&self) -> bool {
        self.canceled.load(std::sync::atomic::Ordering::Acquire)
    }

    pub async fn canceled(&self) {
        loop {
            if self.is_canceled() {
                return;
            }
            let notified = self.notify.notified();
            if self.is_canceled() {
                return;
            }
            notified.await;
        }
    }
}

impl ConsumerWorkerConn {
    pub fn new_unregistered(ctx: ConsumerContext, consumer_id: impl Into<String>) -> Self {
        Self {
            ctx,
            consumer_id: consumer_id.into(),
            worker_id: WorkerId::from(UNREGISTERED_WORKER_ID),
        }
    }

    pub fn worker_id(&self) -> i64 {
        self.worker_id.get()
    }

    pub fn set_worker_id(&self, worker_id: i64) {
        self.worker_id.set(worker_id);
    }

    pub fn is_registered(&self) -> bool {
        self.worker_id() != UNREGISTERED_WORKER_ID
    }
}

#[derive(Debug)]
pub struct ConsumerWorkerDequeueRequest {
    pub conn: ConsumerWorkerConn,
    pub last_tenant_index: TenantIndex,
    pub response_tx: tokio::sync::mpsc::UnboundedSender<ConsumerWorkerDequeueResponse>,
    pub response_rx: Option<tokio::sync::mpsc::UnboundedReceiver<ConsumerWorkerDequeueResponse>>,
}

#[derive(Debug)]
pub struct ConsumerWorkerDequeueResponse {
    pub item: Option<crate::queue::queue::Item>,
    pub last_tenant_index: TenantIndex,
    pub err: Option<QueueError>,
}

pub use crate::queue::queue::{QueueError, TenantIndex};

impl ConsumerWorkerDequeueRequest {
    pub fn clone_for_dispatch(&self) -> Self {
        Self {
            conn: self.conn.clone(),
            last_tenant_index: self.last_tenant_index,
            response_tx: self.response_tx.clone(),
            response_rx: None,
        }
    }

    pub fn new(consumer_worker_conn: ConsumerWorkerConn, last_tenant_idx: TenantIndex) -> Self {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        Self {
            conn: consumer_worker_conn,
            last_tenant_index: last_tenant_idx,
            response_tx: tx,
            response_rx: Some(rx),
        }
    }

    pub fn take_receiver(
        &mut self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<ConsumerWorkerDequeueResponse>> {
        self.response_rx.take()
    }

    pub fn send_error(&self, err: QueueError) -> bool {
        self.send_response(ConsumerWorkerDequeueResponse {
            item: None,
            last_tenant_index: self.last_tenant_index,
            err: Some(err),
        })
    }

    pub fn try_send_response(
        &self,
        response: ConsumerWorkerDequeueResponse,
    ) -> Result<(), ConsumerWorkerDequeueResponse> {
        if self.conn.ctx.is_canceled() {
            return Err(response);
        }
        self.response_tx.send(response).map_err(|error| error.0)
    }

    pub fn send_response(&self, response: ConsumerWorkerDequeueResponse) -> bool {
        self.try_send_response(response).is_ok()
    }
}

#[derive(Debug)]
struct ConsumerState {
    worker_conns: Vec<Option<ConsumerWorkerConn>>,
    active_worker_conns: usize,
    shutting_down: bool,
    disconnected_at: Option<Instant>,
}

impl ConsumerState {
    fn is_active(&self) -> bool {
        self.active_worker_conns > 0
    }

    fn add_worker_conn(&mut self, conn: &mut ConsumerWorkerConn) {
        for (index, worker_conn) in self.worker_conns.iter_mut().enumerate() {
            if worker_conn.is_none() {
                conn.set_worker_id(index as i64);
                *worker_conn = Some(conn.clone());
                self.active_worker_conns += 1;
                return;
            }
        }
        conn.set_worker_id(self.worker_conns.len() as i64);
        self.worker_conns.push(Some(conn.clone()));
        self.active_worker_conns += 1;
    }

    fn remove_worker_conn(&mut self, conn: &mut ConsumerWorkerConn) {
        for index in 0..self.worker_conns.len() {
            let matches = self.worker_conns[index]
                .as_ref()
                .is_some_and(|worker| worker.worker_id() == conn.worker_id());
            if !matches {
                continue;
            }
            if index == self.worker_conns.len() - 1 {
                self.worker_conns.truncate(index);
            } else {
                self.worker_conns[index] = None;
            }
            conn.set_worker_id(UNREGISTERED_WORKER_ID);
            self.active_worker_conns -= 1;
            break;
        }
    }
}

#[derive(Debug)]
pub struct ConsumerConnections {
    consumers_by_id: HashMap<String, ConsumerState>,
    consumer_forget_delay: Duration,
}

impl ConsumerConnections {
    pub fn new(forget_delay: Duration) -> Self {
        Self {
            consumers_by_id: HashMap::new(),
            consumer_forget_delay: forget_delay,
        }
    }

    pub fn consumer_is_available(&self, consumer_id: &str) -> bool {
        self.consumers_by_id
            .get(consumer_id)
            .is_some_and(|state| !state.shutting_down)
    }

    pub fn add_consumer_worker_conn(&mut self, conn: &mut ConsumerWorkerConn) -> bool {
        assert!(
            !conn.is_registered(),
            "received request to register a consumer-worker which was already registered"
        );
        if let Some(consumer) = self.consumers_by_id.get_mut(&conn.consumer_id) {
            consumer.add_worker_conn(conn);
            consumer.shutting_down = false;
            consumer.disconnected_at = None;
            return false;
        }
        let mut state = ConsumerState {
            worker_conns: Vec::new(),
            active_worker_conns: 0,
            shutting_down: false,
            disconnected_at: None,
        };
        state.add_worker_conn(conn);
        self.consumers_by_id.insert(conn.consumer_id.clone(), state);
        true
    }

    pub fn remove_consumer_worker_conn(
        &mut self,
        conn: &mut ConsumerWorkerConn,
        now: Instant,
    ) -> bool {
        if !self
            .consumers_by_id
            .get(&conn.consumer_id)
            .is_some_and(ConsumerState::is_active)
        {
            panic!("unexpected number of connections for consumer");
        }
        assert!(
            conn.is_registered(),
            "received request to deregister a consumer-worker which was not already registered"
        );
        let consumer = match self.consumers_by_id.get_mut(&conn.consumer_id) {
            Some(consumer) => consumer,
            None => panic!("unexpected number of connections for consumer"),
        };
        consumer.remove_worker_conn(conn);
        if consumer.is_active() {
            return false;
        }
        if consumer.shutting_down || self.consumer_forget_delay == Duration::ZERO {
            self.consumers_by_id.remove(&conn.consumer_id);
            return true;
        }
        consumer.disconnected_at = Some(now);
        false
    }

    pub fn shutdown_consumer(&mut self, consumer_id: &str) -> bool {
        let Some(consumer) = self.consumers_by_id.get_mut(consumer_id) else {
            return false;
        };
        if !consumer.is_active() {
            self.consumers_by_id.remove(consumer_id);
            return true;
        }
        consumer.shutting_down = true;
        false
    }

    pub fn remove_forgettable_consumers(&mut self, now: Instant) -> Vec<String> {
        if self.consumer_forget_delay == Duration::ZERO {
            return Vec::new();
        }
        let threshold = now.checked_sub(self.consumer_forget_delay);
        let mut removable = Vec::new();
        self.consumers_by_id.retain(|consumer_id, consumer| {
            let remove = consumer.active_worker_conns == 0
                && match (consumer.disconnected_at, threshold) {
                    (Some(disconnected_at), Some(threshold)) => disconnected_at < threshold,
                    _ => false,
                };
            if remove {
                removable.push(consumer_id.clone());
            }
            !remove
        });
        removable
    }

    pub fn worker_id_for_consumer(&self, consumer_id: &str) -> Option<i64> {
        self.consumers_by_id.get(consumer_id).and_then(|consumer| {
            consumer
                .worker_conns
                .iter()
                .flatten()
                .map(|conn| conn.worker_id())
                .max()
        })
    }

    pub fn is_empty(&self) -> bool {
        self.consumers_by_id.is_empty()
    }

    pub fn len(&self) -> usize {
        self.consumers_by_id.len()
    }

    pub fn contains_key(&self, consumer_id: &str) -> bool {
        self.consumers_by_id.contains_key(consumer_id)
    }
}
