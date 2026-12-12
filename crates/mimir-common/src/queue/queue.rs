//! Request queue service and dispatcher.
//!
//! Ported from github.com/grafana/mimir/pkg/queue/queue.go

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use parking_lot::Mutex;
use prometheus::{CounterVec, GaugeVec, Histogram};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot, Notify};
use tracing::{debug, error, info, warn};

use crate::queue::consumer_connections::{
    ConsumerContext, ConsumerWorkerConn, ConsumerWorkerDequeueRequest,
    ConsumerWorkerDequeueResponse,
};
use crate::queue::max_queue_length::MaxQueueLengthGauge;
use crate::queue::queue_broker::{QueueBroker, TenantItem, UNKNOWN_DIMENSION};
use crate::queue::reservation::{
    ClosedReservation, IdleSlotsGauge, Reservation, ReservationHeap, ReservationKey,
    ReservationMetrics, ReservationOutcome,
};
use crate::services::{self, ManagedBasicService, Service, ServiceContext, ServiceError, State};

pub const FORGET_CHECK_PERIOD: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Error)]
pub enum QueueError {
    #[error("invalid tenant id")]
    InvalidTenantID,
    #[error("too many outstanding requests")]
    TooManyRequests,
    #[error("queue is stopped")]
    Stopped,
    #[error("consumer has informed the scheduler it is shutting down")]
    ConsumerShuttingDown,
    #[error("consumer worker has disconnected")]
    ConsumerWorkerDisconnected,
    #[error("the slots of a reservation must be greater than 0")]
    InvalidReservationSlots,
    #[error("a reservation with this ID is already open")]
    ReservationExists,
    #[error("the reservation requests more slots than the per-tenant queue cap")]
    ReservationExceedsCap,
    #[error("no reservation is open with this ID")]
    ReservationNotFound,
    #[error("the reservation belongs to another tenant")]
    ReservationOtherTenant,
    #[error("the reservation has no idle slot")]
    ReservationNoIdleSlot,
    #[error("the reservation timeout must be greater than 0")]
    InvalidReservationTimeout,
    #[error("too many outstanding requests")]
    ReservationRejected(#[from] ReservationRejectedError),
    #[error("unknown queue op")]
    UnknownQueueOp,
    #[error("cannot await update for non-awaitable consumer-worker operation")]
    NotAwaitable,
    #[error("{0}")]
    Other(String),
}

impl QueueError {
    pub fn is_too_many_requests(&self) -> bool {
        matches!(self, Self::TooManyRequests | Self::ReservationRejected(_))
    }

    pub fn as_reservation_rejected(&self) -> Option<&ReservationRejectedError> {
        match self {
            Self::ReservationRejected(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("too many outstanding requests")]
pub struct ReservationRejectedError {
    pub requested: usize,
    pub queued: usize,
    pub idle: usize,
    pub max_tenant_queue_size: usize,
}

pub type Item = Box<dyn Any + Send>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantIndex {
    pub last: i64,
}

impl TenantIndex {
    pub fn reuse_last_tenant(self) -> Self {
        if self.last >= 0 {
            Self {
                last: self.last - 1,
            }
        } else {
            self
        }
    }
}

pub fn first_tenant() -> TenantIndex {
    TenantIndex { last: -1 }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumerOperationType {
    RegisterConnection,
    UnregisterConnection,
    NotifyShutdown,
    ForgetDisconnected,
}

#[derive(Debug, Clone)]
pub enum ProducerOpKind {
    Enqueue,
    OpenReservation,
    EnqueueIntoReservation,
    CompleteReservation,
    AbortReservation,
    CloseReservationsOfOwner,
    ReapReservations,
}

impl Clone for ProducerOperation {
    fn clone(&self) -> Self {
        Self {
            op: self.op.clone(),
            tenant_id: self.tenant_id.clone(),
            queue_dimension: self.queue_dimension.clone(),
            item: None,
            max_consumers: self.max_consumers,
            success_fn: None,
            reservation_key: self.reservation_key.clone(),
            root_query_id: self.root_query_id.clone(),
            slots: self.slots,
            now: self.now,
            timeout: self.timeout,
            reserved_success_fn: None,
        }
    }
}

pub struct ProducerOperation {
    pub op: ProducerOpKind,
    pub tenant_id: String,
    pub queue_dimension: String,
    pub item: Option<Item>,
    pub max_consumers: i64,
    pub success_fn: Option<Box<dyn FnOnce() + Send>>,
    pub reservation_key: ReservationKey,
    pub root_query_id: String,
    pub slots: usize,
    pub now: SystemTime,
    pub timeout: Duration,
    pub reserved_success_fn: Option<Box<dyn FnOnce(Arc<Reservation>) + Send>>,
}

impl std::fmt::Debug for ProducerOperation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProducerOperation")
            .field("op", &self.op)
            .field("tenant_id", &self.tenant_id)
            .field("queue_dimension", &self.queue_dimension)
            .field("max_consumers", &self.max_consumers)
            .field("reservation_key", &self.reservation_key)
            .field("slots", &self.slots)
            .finish()
    }
}

impl Default for ProducerOperation {
    fn default() -> Self {
        Self {
            op: ProducerOpKind::Enqueue,
            tenant_id: String::new(),
            queue_dimension: String::new(),
            item: None,
            max_consumers: 0,
            success_fn: None,
            reservation_key: ReservationKey::default(),
            root_query_id: String::new(),
            slots: 0,
            now: SystemTime::now(),
            timeout: Duration::ZERO,
            reserved_success_fn: None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ProducerOpResult {
    pub closed: Vec<ClosedReservation>,
}

struct ProducerEnvelope {
    operation: ProducerOperation,
    response: Option<oneshot::Sender<Result<ProducerOpResult, QueueError>>>,
}

pub struct ConsumerWorkerOperation {
    pub conn: ConsumerWorkerConn,
    pub operation: ConsumerOperationType,
    pub done: Option<oneshot::Sender<ConsumerWorkerConn>>,
}

#[derive(Clone)]
pub struct QueueMetrics {
    pub queue_length: GaugeVec,
    pub discarded_requests: CounterVec,
    pub enqueue_duration: Histogram,
    pub max_queue_length: Option<MaxQueueLengthGauge>,
    pub reservation_metrics: ReservationMetrics,
}

pub(crate) struct QueueState {
    pub queue_broker: QueueBroker,
    pub reservations: HashMap<ReservationKey, Arc<Reservation>>,
    pub reservations_by_owner: HashMap<String, HashMap<ReservationKey, Arc<Reservation>>>,
    pub reservation_heap: ReservationHeap,
    pub waiting_dequeue_requests_to_dispatch: VecDeque<ConsumerWorkerDequeueRequest>,
    pub waiting_dequeue_requests_to_dispatch_count: Arc<AtomicI64>,
}

impl QueueState {
    fn new(
        max_outstanding_per_tenant: usize,
        forget_delay: Duration,
        waiting_count: Arc<AtomicI64>,
    ) -> Self {
        Self {
            queue_broker: QueueBroker::new(max_outstanding_per_tenant, forget_delay),
            reservations: HashMap::new(),
            reservations_by_owner: HashMap::new(),
            reservation_heap: ReservationHeap::default(),
            waiting_dequeue_requests_to_dispatch: VecDeque::new(),
            waiting_dequeue_requests_to_dispatch_count: waiting_count,
        }
    }

    fn update_idle_slots(&self, tenant_id: &str, idle_slots: &IdleSlotsGauge) {
        let slots = self
            .queue_broker
            .idle_slots_by_tenant
            .get(tenant_id)
            .copied()
            .unwrap_or(0);
        idle_slots.set(tenant_id, slots);
    }

    fn open_reservation(
        &mut self,
        operation: &ProducerOperation,
        metrics: &QueueMetrics,
    ) -> Result<(), QueueError> {
        if self.reservations.contains_key(&operation.reservation_key) {
            return Err(QueueError::ReservationExists);
        }
        if operation.slots == 0 {
            return Err(QueueError::InvalidReservationSlots);
        }
        if let Err(error) = self
            .queue_broker
            .reserve_for_tenant(&operation.tenant_id, operation.slots)
        {
            if matches!(error, QueueError::ReservationRejected(_)) {
                metrics
                    .reservation_metrics
                    .rejected
                    .with_label_values(&[&operation.tenant_id])
                    .inc();
            }
            return Err(error);
        }
        let reservation = Arc::new(Reservation::new(
            operation.reservation_key.clone(),
            operation.tenant_id.clone(),
            operation.root_query_id.clone(),
            operation.slots,
            operation.now,
        ));
        self.reservations
            .insert(reservation.key.clone(), reservation.clone());
        self.reservations_by_owner
            .entry(reservation.key.owner.clone())
            .or_default()
            .insert(reservation.key.clone(), reservation.clone());
        self.reservation_heap.push(reservation.clone());
        metrics
            .reservation_metrics
            .slots
            .observe(operation.slots as f64);
        self.update_idle_slots(
            &operation.tenant_id,
            &metrics.reservation_metrics.idle_slots,
        );
        Ok(())
    }

    fn enqueue_into_reservation(
        &mut self,
        operation: ProducerOperation,
        metrics: &QueueMetrics,
    ) -> Result<(), QueueError> {
        let Some(reservation) = self.reservations.get(&operation.reservation_key).cloned() else {
            return Err(QueueError::ReservationNotFound);
        };
        if reservation.tenant_id != operation.tenant_id {
            return Err(QueueError::ReservationOtherTenant);
        }
        if reservation.queued() >= reservation.slots {
            return Err(QueueError::ReservationNoIdleSlot);
        }
        self.enqueue(operation, Some(reservation), metrics)
    }

    fn enqueue(
        &mut self,
        operation: ProducerOperation,
        reservation: Option<Arc<Reservation>>,
        metrics: &QueueMetrics,
    ) -> Result<(), QueueError> {
        let tenant_item = TenantItem::new(
            operation.tenant_id.clone(),
            operation.queue_dimension.clone(),
            operation.item.unwrap_or_else(|| Box::new(())),
            reservation.clone(),
        );
        let result = match &reservation {
            Some(_) => self
                .queue_broker
                .enqueue_reserved_item_back(tenant_item, operation.max_consumers as usize),
            None => self
                .queue_broker
                .enqueue_item_back(tenant_item, operation.max_consumers as usize)
                .map(|_| false),
        };
        match result {
            Ok(leaked) => {
                if leaked {
                    warn!(
                        tenant = %operation.tenant_id,
                        "reserved enqueue found no idle slot for the tenant; this is a bug"
                    );
                }
            }
            Err(error) => {
                if error.is_too_many_requests() {
                    metrics
                        .discarded_requests
                        .with_label_values(&[&operation.tenant_id])
                        .inc();
                }
                return Err(error);
            }
        }

        if let Some(reservation) = &reservation {
            reservation.add_inserted();
            reservation.add_queued();
            reservation.inflight.fetch_add(1, Ordering::AcqRel);
            reservation.store_last_activity(operation.now);
            self.update_idle_slots(
                &reservation.tenant_id,
                &metrics.reservation_metrics.idle_slots,
            );
        }
        if let Some(success) = operation.reserved_success_fn {
            if let Some(reservation) = reservation {
                success(reservation);
            }
        } else if let Some(success) = operation.success_fn {
            success();
        }
        metrics
            .queue_length
            .with_label_values(&[&operation.tenant_id])
            .inc();
        if let Some(max_queue_length) = &metrics.max_queue_length {
            max_queue_length.inc(&operation.tenant_id);
        }
        Ok(())
    }

    fn close_reservation(
        &mut self,
        reservation: Arc<Reservation>,
        outcome: ReservationOutcome,
        metrics: &QueueMetrics,
    ) -> ClosedReservation {
        let released = reservation.slots.saturating_sub(reservation.queued());
        let leaked = self
            .queue_broker
            .release_for_tenant(&reservation.tenant_id, released);
        if leaked > 0 {
            warn!(
                tenant = %reservation.tenant_id,
                leaked,
                "reservation release exceeded the idle slots; this is a bug"
            );
        }
        reservation.set_closed(true);
        self.reservations.remove(&reservation.key);
        if let Some(owned) = self.reservations_by_owner.get_mut(&reservation.key.owner) {
            owned.remove(&reservation.key);
            if owned.is_empty() {
                self.reservations_by_owner.remove(&reservation.key.owner);
            }
        }
        self.reservation_heap.remove(reservation.heap_index());
        self.update_idle_slots(
            &reservation.tenant_id,
            &metrics.reservation_metrics.idle_slots,
        );
        ClosedReservation {
            id: reservation.key.id.clone(),
            tenant_id: reservation.tenant_id.clone(),
            root_query_id: reservation.root_query_id.clone(),
            inserted: reservation.inserted(),
            released,
            outcome,
        }
    }

    fn reap_reservations(
        &mut self,
        now: SystemTime,
        timeout: Duration,
        metrics: &QueueMetrics,
    ) -> Result<Vec<ClosedReservation>, QueueError> {
        if timeout == Duration::ZERO {
            return Err(QueueError::InvalidReservationTimeout);
        }
        let mut closed = Vec::new();
        while let Some(reservation) = self.reservation_heap.peek() {
            if reservation.next_check() > now {
                break;
            }
            if reservation.inflight.load(Ordering::Acquire) > 0 {
                let half = timeout / 2;
                let spread = if half.is_zero() {
                    Duration::ZERO
                } else {
                    Duration::from_nanos(rand::random::<u64>() % (half.as_nanos() as u64 + 1))
                };
                reservation.set_next_check(now + timeout - spread);
            } else {
                let idle_for = reservation
                    .last_activity_after_open
                    .load(Ordering::Acquire)
                    .max(0) as u64;
                let idle_until = reservation.opened + Duration::from_nanos(idle_for) + timeout;
                if idle_until > now {
                    reservation.set_next_check(idle_until);
                } else {
                    closed.push(self.close_reservation(
                        reservation,
                        ReservationOutcome::TimedOut,
                        metrics,
                    ));
                    continue;
                }
            }
            self.reservation_heap.fix_root();
        }
        Ok(closed)
    }

    fn process_producer_operation(
        &mut self,
        operation: ProducerOperation,
        metrics: &QueueMetrics,
    ) -> Result<ProducerOpResult, QueueError> {
        let mut result = ProducerOpResult::default();
        match operation.op {
            ProducerOpKind::Enqueue => {
                self.enqueue(operation, None, metrics)?;
            }
            ProducerOpKind::OpenReservation => {
                self.open_reservation(&operation, metrics)?;
            }
            ProducerOpKind::EnqueueIntoReservation => {
                self.enqueue_into_reservation(operation, metrics)?;
            }
            ProducerOpKind::CompleteReservation | ProducerOpKind::AbortReservation => {
                let outcome = if matches!(operation.op, ProducerOpKind::AbortReservation) {
                    ReservationOutcome::Aborted
                } else {
                    ReservationOutcome::Completed
                };
                if let Some(reservation) =
                    self.reservations.get(&operation.reservation_key).cloned()
                {
                    result
                        .closed
                        .push(self.close_reservation(reservation, outcome, metrics));
                }
            }
            ProducerOpKind::CloseReservationsOfOwner => {
                let owner = operation.reservation_key.owner.clone();
                let reservations: Vec<_> = self
                    .reservations_by_owner
                    .get(&owner)
                    .map(|owned| owned.values().cloned().collect())
                    .unwrap_or_default();
                for reservation in reservations {
                    result.closed.push(self.close_reservation(
                        reservation,
                        ReservationOutcome::OwnerDisconnected,
                        metrics,
                    ));
                }
            }
            ProducerOpKind::ReapReservations => {
                result.closed =
                    self.reap_reservations(operation.now, operation.timeout, metrics)?;
            }
        }
        Ok(result)
    }
}

struct QueueParts {
    state: Mutex<QueueState>,
    producer_tx: mpsc::UnboundedSender<ProducerEnvelope>,
    producer_rx: Mutex<Option<mpsc::UnboundedReceiver<ProducerEnvelope>>>,
    consumer_tx: mpsc::UnboundedSender<ConsumerWorkerOperation>,
    consumer_rx: Mutex<Option<mpsc::UnboundedReceiver<ConsumerWorkerOperation>>>,
    dequeue_tx: mpsc::UnboundedSender<ConsumerWorkerDequeueRequest>,
    dequeue_rx: Mutex<Option<mpsc::UnboundedReceiver<ConsumerWorkerDequeueRequest>>>,
    stop_requested_tx: mpsc::UnboundedSender<()>,
    stop_requested_rx: Mutex<Option<mpsc::UnboundedReceiver<()>>>,
    stop_completed: Arc<StopCompleted>,
    metrics: QueueMetrics,
    connected_consumer_workers: Arc<AtomicI64>,
}

struct StopCompleted {
    done: AtomicBool,
    notify: Notify,
}

impl StopCompleted {
    fn new() -> Self {
        Self {
            done: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn complete(&self) {
        self.done.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            if self.done.load(Ordering::Acquire) {
                return;
            }
            let notified = self.notify.notified();
            if self.done.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Clone)]
pub struct Queue {
    parts: Arc<QueueParts>,
    service: Arc<ManagedBasicService>,
    pub max_outstanding_per_tenant: usize,
    pub forget_delay: Duration,
}

impl Queue {
    pub fn new(
        max_outstanding_per_tenant: usize,
        forget_delay: Duration,
        queue_length: GaugeVec,
        max_queue_length: Option<MaxQueueLengthGauge>,
        discarded_requests: CounterVec,
        enqueue_duration: Histogram,
        reservation_metrics: Option<ReservationMetrics>,
    ) -> Result<Self, QueueError> {
        let reservation_metrics =
            reservation_metrics.unwrap_or_else(ReservationMetrics::unregistered);
        let metrics = QueueMetrics {
            queue_length,
            discarded_requests,
            enqueue_duration,
            max_queue_length,
            reservation_metrics,
        };
        let (producer_tx, producer_rx) = mpsc::unbounded_channel();
        let (consumer_tx, consumer_rx) = mpsc::unbounded_channel();
        let (dequeue_tx, dequeue_rx) = mpsc::unbounded_channel();
        let (stop_requested_tx, stop_requested_rx) = mpsc::unbounded_channel();
        let waiting_count = Arc::new(AtomicI64::new(0));
        let parts = Arc::new(QueueParts {
            state: Mutex::new(QueueState::new(
                max_outstanding_per_tenant,
                forget_delay,
                waiting_count,
            )),
            producer_tx,
            producer_rx: Mutex::new(Some(producer_rx)),
            consumer_tx,
            consumer_rx: Mutex::new(Some(consumer_rx)),
            dequeue_tx,
            dequeue_rx: Mutex::new(Some(dequeue_rx)),
            stop_requested_tx,
            stop_requested_rx: Mutex::new(Some(stop_requested_rx)),
            stop_completed: Arc::new(StopCompleted::new()),
            metrics,
            connected_consumer_workers: Arc::new(AtomicI64::new(0)),
        });

        let start_parts = parts.clone();
        let start_fn = Box::new(move |_ctx: ServiceContext| {
            let parts = start_parts.clone();
            Box::pin(async move {
                start_dispatcher(parts);
                Ok::<(), ServiceError>(())
            }) as services::BoxFuture<'static, Result<(), ServiceError>>
        });
        let running_parts = parts.clone();
        let running_fn = Box::new(move |ctx: ServiceContext| {
            let parts = running_parts.clone();
            Box::pin(async move {
                let mut ticker = tokio::time::interval(FORGET_CHECK_PERIOD);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        _ = ctx.canceled() => return Ok(()),
                        _ = ticker.tick() => {
                            let conn = ConsumerWorkerConn::new_unregistered(
                                ConsumerContext::background(),
                                "",
                            );
                            let _ = parts.consumer_tx.send(ConsumerWorkerOperation {
                                conn,
                                operation: ConsumerOperationType::ForgetDisconnected,
                                done: None,
                            });
                        }
                    }
                }
            }) as services::BoxFuture<'static, Result<(), ServiceError>>
        });
        let stop_parts = parts.clone();
        let stopping_fn = Box::new(move |_failure: Option<ServiceError>| {
            let parts = stop_parts.clone();
            Box::pin(async move {
                let _ = parts.stop_requested_tx.send(());
                parts.stop_completed.wait().await;
                Ok::<(), ServiceError>(())
            }) as services::BoxFuture<'static, Result<(), ServiceError>>
        });
        let service = services::basic_service(Some(start_fn), Some(running_fn), Some(stopping_fn))
            .with_name("request queue");
        Ok(Self {
            parts,
            service,
            max_outstanding_per_tenant,
            forget_delay,
        })
    }

    pub fn service(&self) -> Arc<ManagedBasicService> {
        self.service.clone()
    }

    pub fn connected_consumer_workers(&self) -> i64 {
        self.parts
            .connected_consumer_workers
            .load(Ordering::Acquire)
    }

    pub fn get_connected_consumer_workers_metric(&self) -> f64 {
        self.connected_consumer_workers() as f64
    }

    pub fn is_empty(&self) -> bool {
        self.parts.state.lock().queue_broker.is_empty()
    }

    pub fn submit_item_to_enqueue(
        &self,
        tenant_id: impl Into<String>,
        item: Item,
        queue_dimension: impl Into<String>,
        max_consumers: i64,
        success_fn: Option<Box<dyn FnOnce() + Send>>,
    ) -> Result<(), QueueError> {
        let start = Instant::now();
        let result = self.submit_producer_operation(ProducerOperation {
            op: ProducerOpKind::Enqueue,
            tenant_id: tenant_id.into(),
            item: Some(item),
            queue_dimension: queue_dimension.into(),
            max_consumers,
            success_fn,
            ..ProducerOperation::default()
        });
        self.parts
            .metrics
            .enqueue_duration
            .observe(start.elapsed().as_secs_f64());
        result.map(|_| ())
    }

    pub fn submit_open_reservation(
        &self,
        key: ReservationKey,
        tenant_id: impl Into<String>,
        root_query_id: impl Into<String>,
        slots: usize,
        now: SystemTime,
    ) -> Result<(), QueueError> {
        self.submit_producer_operation(ProducerOperation {
            op: ProducerOpKind::OpenReservation,
            reservation_key: key,
            tenant_id: tenant_id.into(),
            root_query_id: root_query_id.into(),
            slots,
            now,
            ..ProducerOperation::default()
        })
        .map(|_| ())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn submit_item_into_reservation(
        &self,
        key: ReservationKey,
        tenant_id: impl Into<String>,
        item: Item,
        queue_dimension: impl Into<String>,
        max_consumers: i64,
        now: SystemTime,
        success_fn: Option<Box<dyn FnOnce(Arc<Reservation>) + Send>>,
    ) -> Result<(), QueueError> {
        let start = Instant::now();
        let result = self.submit_producer_operation(ProducerOperation {
            op: ProducerOpKind::EnqueueIntoReservation,
            reservation_key: key,
            tenant_id: tenant_id.into(),
            item: Some(item),
            queue_dimension: queue_dimension.into(),
            max_consumers,
            now,
            reserved_success_fn: success_fn,
            ..ProducerOperation::default()
        });
        self.parts
            .metrics
            .enqueue_duration
            .observe(start.elapsed().as_secs_f64());
        result.map(|_| ())
    }

    pub fn submit_complete_reservation(
        &self,
        key: ReservationKey,
    ) -> Result<Option<ClosedReservation>, QueueError> {
        self.submit_reservation_close_one(ProducerOpKind::CompleteReservation, key)
    }

    pub fn submit_abort_reservation(
        &self,
        key: ReservationKey,
    ) -> Result<Option<ClosedReservation>, QueueError> {
        self.submit_reservation_close_one(ProducerOpKind::AbortReservation, key)
    }

    fn submit_reservation_close_one(
        &self,
        op: ProducerOpKind,
        key: ReservationKey,
    ) -> Result<Option<ClosedReservation>, QueueError> {
        let result = self.submit_producer_operation(ProducerOperation {
            op,
            reservation_key: key,
            ..ProducerOperation::default()
        })?;
        Ok(result.closed.into_iter().next())
    }

    pub fn submit_close_reservations_of_owner(
        &self,
        owner: impl Into<String>,
    ) -> Result<Vec<ClosedReservation>, QueueError> {
        let result = self.submit_producer_operation(ProducerOperation {
            op: ProducerOpKind::CloseReservationsOfOwner,
            reservation_key: ReservationKey {
                owner: owner.into(),
                id: String::new(),
            },
            ..ProducerOperation::default()
        })?;
        Ok(result.closed)
    }

    pub fn submit_reap_reservations(
        &self,
        now: SystemTime,
        timeout: Duration,
    ) -> Result<Vec<ClosedReservation>, QueueError> {
        let result = self.submit_producer_operation(ProducerOperation {
            op: ProducerOpKind::ReapReservations,
            now,
            timeout,
            ..ProducerOperation::default()
        })?;
        Ok(result.closed)
    }

    fn submit_producer_operation(
        &self,
        operation: ProducerOperation,
    ) -> Result<ProducerOpResult, QueueError> {
        let (tx, rx) = oneshot::channel();
        let envelope = ProducerEnvelope {
            operation,
            response: Some(tx),
        };
        if self.parts.producer_tx.send(envelope).is_err() {
            return Err(QueueError::Stopped);
        }
        match rx.blocking_recv() {
            Ok(result) => result,
            Err(_) => Err(QueueError::Stopped),
        }
    }

    pub async fn await_item_for_consumer(
        &self,
        dequeue_req: ConsumerWorkerDequeueRequest,
    ) -> (Option<Item>, TenantIndex, Result<(), QueueError>) {
        let last_tenant_index = dequeue_req.last_tenant_index;
        if dequeue_req.conn.ctx.is_canceled() {
            return (
                None,
                last_tenant_index,
                Err(QueueError::Other("context canceled".to_string())),
            );
        }
        if self
            .parts
            .dequeue_tx
            .send(dequeue_req.clone_for_dispatch())
            .is_err()
        {
            return (None, last_tenant_index, Err(QueueError::Stopped));
        }
        let Some(mut receiver) = dequeue_req.response_rx else {
            return (
                None,
                last_tenant_index,
                Err(QueueError::Other(
                    "dequeue response receiver already taken".to_string(),
                )),
            );
        };
        tokio::select! {
            biased;
            // The dispatcher sends a queued response (or error) before it closes
            // stop_completed, so prefer the response when both are ready. With an
            // unbiased select, stop_completed could randomly win over a response
            // that was already delivered, unlike Go's unbuffered handoff.
            response = receiver.recv() => {
                match response {
                    Some(response) => (
                        response.item,
                        response.last_tenant_index,
                        response.err.map_or(Ok(()), Err),
                    ),
                    None => (None, last_tenant_index, Err(QueueError::Stopped)),
                }
            }
            _ = dequeue_req.conn.ctx.canceled() => {
                (None, last_tenant_index, Err(QueueError::Other("context canceled".to_string())))
            }
            _ = self.parts.stop_completed.wait() => {
                (None, last_tenant_index, Err(QueueError::Stopped))
            }
        }
    }

    pub async fn await_register_consumer_worker_conn(
        &self,
        conn: ConsumerWorkerConn,
    ) -> Result<ConsumerWorkerConn, QueueError> {
        let (tx, rx) = oneshot::channel();
        if self
            .parts
            .consumer_tx
            .send(ConsumerWorkerOperation {
                conn: conn.clone(),
                operation: ConsumerOperationType::RegisterConnection,
                done: Some(tx),
            })
            .is_err()
        {
            return Err(QueueError::Stopped);
        }
        tokio::select! {
            result = rx => result.map_err(|_| QueueError::Stopped),
            _ = conn.ctx.canceled() => Err(QueueError::Other("context canceled".to_string())),
            _ = self.parts.stop_completed.wait() => Err(QueueError::Stopped),
        }
    }

    pub fn submit_unregister_consumer_worker_conn(&self, conn: ConsumerWorkerConn) {
        let _ = self.parts.consumer_tx.send(ConsumerWorkerOperation {
            conn,
            operation: ConsumerOperationType::UnregisterConnection,
            done: None,
        });
    }

    pub fn submit_notify_consumer_shutdown(&self, consumer_id: impl Into<String>) {
        let conn = ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), consumer_id);
        let _ = self.parts.consumer_tx.send(ConsumerWorkerOperation {
            conn,
            operation: ConsumerOperationType::NotifyShutdown,
            done: None,
        });
    }

    #[allow(dead_code)]
    pub(crate) fn try_send_next_item_for_consumer(
        &self,
        dequeue_req: &ConsumerWorkerDequeueRequest,
    ) -> bool {
        let mut state = self.parts.state.lock();
        let (dequeued, tenant, index, result) =
            state.queue_broker.dequeue_item_for_consumer(dequeue_req);
        if let Err(error) = result {
            let _ = dequeue_req.send_error(error);
            return true;
        }
        let Some(dequeued) = dequeued else {
            return false;
        };
        let tenant = tenant.unwrap_or(crate::queue::tenant_consumer_shards::QueueTenant {
            tenant_id: dequeued.tenant_id.clone(),
            max_consumers: 0,
            shuffle_shard_seed: 0,
            order_index: -1,
        });
        let TenantItem {
            tenant_id: item_tenant_id,
            queue_dimension,
            item,
            reservation,
        } = dequeued;
        let response = ConsumerWorkerDequeueResponse {
            item: Some(item),
            last_tenant_index: TenantIndex { last: index },
            err: None,
        };
        if let Err(response) = dequeue_req.try_send_response(response) {
            let item = TenantItem {
                tenant_id: item_tenant_id,
                queue_dimension,
                item: response.item.unwrap_or_else(|| Box::new(())),
                reservation,
            };
            let tenant_max_consumers = tenant.max_consumers;
            if let Err(error) = state
                .queue_broker
                .enqueue_item_front(item, tenant_max_consumers)
            {
                error!(
                    tenant = %tenant.tenant_id,
                    consumer = %dequeue_req.conn.consumer_id,
                    error = %error,
                    "failed to re-enqueue query request after dequeue"
                );
            }
            return true;
        }
        if let Some(reservation) = &reservation {
            reservation.sub_queued();
            if !reservation.closed() {
                state
                    .queue_broker
                    .return_slot_for_tenant(&reservation.tenant_id);
                state.update_idle_slots(
                    &reservation.tenant_id,
                    &self.parts.metrics.reservation_metrics.idle_slots,
                );
            }
        }
        self.parts
            .metrics
            .queue_length
            .with_label_values(&[&tenant.tenant_id])
            .dec();
        if let Some(max_queue_length) = &self.parts.metrics.max_queue_length {
            max_queue_length.dec(&tenant.tenant_id);
        }
        true
    }

    #[allow(dead_code)]
    pub(crate) fn process_consumer_worker_operation(
        &self,
        operation: ConsumerWorkerOperation,
    ) -> bool {
        let mut state = self.parts.state.lock();
        let mut conn = operation.conn.clone();
        let resharded = match operation.operation {
            ConsumerOperationType::RegisterConnection => {
                self.parts
                    .connected_consumer_workers
                    .fetch_add(1, Ordering::AcqRel);
                state.queue_broker.add_consumer_worker_conn(&mut conn)
            }
            ConsumerOperationType::UnregisterConnection => {
                self.parts
                    .connected_consumer_workers
                    .fetch_sub(1, Ordering::AcqRel);
                state
                    .queue_broker
                    .remove_consumer_worker_conn(&mut conn, Instant::now())
            }
            ConsumerOperationType::NotifyShutdown => state
                .queue_broker
                .notify_consumer_shutdown(&conn.consumer_id),
            ConsumerOperationType::ForgetDisconnected => state
                .queue_broker
                .forget_disconnected_consumers(Instant::now()),
        };
        if let Some(done) = operation.done {
            let _ = done.send(conn);
        }
        resharded
    }

    #[allow(dead_code)]
    pub(crate) fn process_producer_operation_for_test(
        &self,
        operation: ProducerOperation,
    ) -> Result<ProducerOpResult, QueueError> {
        let mut state = self.parts.state.lock();
        state.process_producer_operation(operation, &self.parts.metrics)
    }

    #[allow(dead_code)]
    pub(crate) fn state_for_test(&self) -> parking_lot::MutexGuard<'_, QueueState> {
        self.parts.state.lock()
    }
}

impl Service for Queue {
    fn service_name(&self) -> String {
        self.service.service_name()
    }

    fn start_async(
        &self,
        parent_ctx: ServiceContext,
    ) -> services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.start_async(parent_ctx)
    }

    fn await_running(&self) -> services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running()
    }

    fn await_running_ctx(
        &self,
        ctx: ServiceContext,
    ) -> services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running_ctx(ctx)
    }

    fn stop_async(&self) {
        self.service.stop_async();
    }

    fn await_terminated(&self) -> services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated()
    }

    fn await_terminated_ctx(
        &self,
        ctx: ServiceContext,
    ) -> services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated_ctx(ctx)
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.service.failure_case()
    }

    fn state(&self) -> State {
        self.service.state()
    }

    fn add_listener(&self, listener: Arc<dyn services::Listener>) -> services::ListenerHandle {
        self.service.add_listener(listener)
    }
}

fn start_dispatcher(parts: Arc<QueueParts>) {
    let producer_rx = parts.producer_rx.lock().take();
    let consumer_rx = parts.consumer_rx.lock().take();
    let dequeue_rx = parts.dequeue_rx.lock().take();
    let stop_rx = parts.stop_requested_rx.lock().take();
    let (Some(mut producer_rx), Some(mut consumer_rx), Some(mut dequeue_rx), Some(mut stop_rx)) =
        (producer_rx, consumer_rx, dequeue_rx, stop_rx)
    else {
        parts.stop_completed.complete();
        return;
    };
    tokio::spawn(async move {
        let mut is_stopping = false;
        loop {
            let mut need_to_dispatch = false;
            tokio::select! {
                maybe_stop = stop_rx.recv() => {
                    if maybe_stop.is_some() {
                        is_stopping = true;
                    }
                }
                maybe_consumer = consumer_rx.recv() => {
                    match maybe_consumer {
                        Some(operation) => {
                            let mut state = parts.state.lock();
                            let mut conn = operation.conn.clone();
                            let resharded = match operation.operation {
                                ConsumerOperationType::RegisterConnection => {
                                    parts.connected_consumer_workers.fetch_add(1, Ordering::AcqRel);
                                    state.queue_broker.add_consumer_worker_conn(&mut conn)
                                }
                                ConsumerOperationType::UnregisterConnection => {
                                    parts.connected_consumer_workers.fetch_sub(1, Ordering::AcqRel);
                                    state.queue_broker.remove_consumer_worker_conn(&mut conn, Instant::now())
                                }
                                ConsumerOperationType::NotifyShutdown => {
                                    state.queue_broker.notify_consumer_shutdown(&conn.consumer_id)
                                }
                                ConsumerOperationType::ForgetDisconnected => {
                                    state.queue_broker.forget_disconnected_consumers(Instant::now())
                                }
                            };
                            if let Some(done) = operation.done {
                                let _ = done.send(conn);
                            }
                            need_to_dispatch = resharded;
                        }
                        None => break,
                    }
                }
                maybe_producer = producer_rx.recv() => {
                    match maybe_producer {
                        Some(mut envelope) => {
                            let op = envelope.operation.op.clone();
                            let result = {
                                let mut state = parts.state.lock();
                                state.process_producer_operation(envelope.operation, &parts.metrics)
                            };
                            let is_enqueue = matches!(
                                op,
                                ProducerOpKind::Enqueue | ProducerOpKind::EnqueueIntoReservation
                            ) && result.is_ok();
                            if let Some(response) = envelope.response.take() {
                                let _ = response.send(result);
                            }
                            need_to_dispatch = is_enqueue;
                        }
                        None => break,
                    }
                }
                maybe_dequeue = dequeue_rx.recv() => {
                    match maybe_dequeue {
                        Some(dequeue_req) => {
                            let sent = {
                                let mut state = parts.state.lock();
                                dispatch_waiting(&mut state, &parts, &dequeue_req)
                            };
                            if !sent {
                                let mut state = parts.state.lock();
                                state.waiting_dequeue_requests_to_dispatch_count.fetch_add(1, Ordering::AcqRel);
                                state.waiting_dequeue_requests_to_dispatch.push_back(dequeue_req);
                            }
                        }
                        None => break,
                    }
                }
            }

            if need_to_dispatch {
                let mut state = parts.state.lock();
                let mut index = 0;
                while index < state.waiting_dequeue_requests_to_dispatch.len()
                    && !state.queue_broker.is_empty()
                {
                    let call =
                        state.waiting_dequeue_requests_to_dispatch[index].clone_for_dispatch();
                    if dispatch_waiting(&mut state, &parts, &call) {
                        state.waiting_dequeue_requests_to_dispatch.remove(index);
                        state
                            .waiting_dequeue_requests_to_dispatch_count
                            .fetch_sub(1, Ordering::AcqRel);
                    } else {
                        index += 1;
                    }
                }
            }

            if is_stopping {
                let state = parts.state.lock();
                if state.queue_broker.item_count() == 0 {
                    if parts.connected_consumer_workers.load(Ordering::Acquire) == 0 {
                        info!("queue stop completed: query queue is empty and all workers have been disconnected");
                        break;
                    }
                    drop(state);
                    let mut state = parts.state.lock();
                    while let Some(waiting) = state.waiting_dequeue_requests_to_dispatch.pop_front()
                    {
                        let _ = waiting.send_error(QueueError::Stopped);
                        state
                            .waiting_dequeue_requests_to_dispatch_count
                            .fetch_sub(1, Ordering::AcqRel);
                        debug!(
                            consumer_id = %waiting.conn.consumer_id,
                            worker_id = waiting.conn.worker_id(),
                            "cancelled dequeue request"
                        );
                    }
                    info!("queue stop completed: all query dequeue requests closed");
                    break;
                }
                debug!(
                    queued_requests = state.queue_broker.item_count(),
                    "queue is stopping but query queue is not empty, waiting for query workers to complete remaining requests"
                );
            }
        }
        parts.stop_completed.complete();
    });
}

fn dispatch_waiting(
    state: &mut QueueState,
    parts: &QueueParts,
    dequeue_req: &ConsumerWorkerDequeueRequest,
) -> bool {
    let (dequeued, tenant, index, result) =
        state.queue_broker.dequeue_item_for_consumer(dequeue_req);
    if let Err(error) = result {
        let _ = dequeue_req.send_error(error);
        return true;
    }
    let Some(dequeued) = dequeued else {
        return false;
    };
    let tenant = tenant.unwrap_or(crate::queue::tenant_consumer_shards::QueueTenant {
        tenant_id: dequeued.tenant_id.clone(),
        max_consumers: 0,
        shuffle_shard_seed: 0,
        order_index: -1,
    });
    let TenantItem {
        tenant_id: item_tenant_id,
        queue_dimension,
        item,
        reservation,
    } = dequeued;
    let response = ConsumerWorkerDequeueResponse {
        item: Some(item),
        last_tenant_index: TenantIndex { last: index },
        err: None,
    };
    if let Err(response) = dequeue_req.try_send_response(response) {
        let item = TenantItem {
            tenant_id: item_tenant_id,
            queue_dimension,
            item: response.item.unwrap_or_else(|| Box::new(())),
            reservation,
        };
        let tenant_max_consumers = tenant.max_consumers;
        if let Err(error) = state
            .queue_broker
            .enqueue_item_front(item, tenant_max_consumers)
        {
            error!(
                tenant = %tenant.tenant_id,
                consumer = %dequeue_req.conn.consumer_id,
                error = %error,
                "failed to re-enqueue query request after dequeue"
            );
        }
        return true;
    }
    if let Some(reservation) = &reservation {
        reservation.sub_queued();
        if !reservation.closed() {
            state
                .queue_broker
                .return_slot_for_tenant(&reservation.tenant_id);
            state.update_idle_slots(
                &reservation.tenant_id,
                &parts.metrics.reservation_metrics.idle_slots,
            );
        }
    }
    parts
        .metrics
        .queue_length
        .with_label_values(&[&tenant.tenant_id])
        .dec();
    if let Some(max_queue_length) = &parts.metrics.max_queue_length {
        max_queue_length.dec(&tenant.tenant_id);
    }
    true
}

pub fn downcast_item<T: Any>(item: Item) -> Result<T, Item> {
    match item.downcast::<T>() {
        Ok(value) => Ok(*value),
        Err(item) => Err(item),
    }
}

pub const UNKNOWN_QUEUE_DIMENSION: &str = UNKNOWN_DIMENSION;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
