//! Ported from github.com/grafana/mimir/pkg/frontend/v2/frontend_scheduler_worker.go.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_common::grpc::GrpcClientSettings;
use mimir_common::services::{ManagedBasicService, Service, ServiceContext, ServiceError};
use mimir_proto::schedulerpb::{
    scheduler_for_frontend_client::SchedulerForFrontendClient, FrontendToScheduler,
    FrontendToSchedulerType, SchedulerToFrontend, SchedulerToFrontendStatus,
};
use parking_lot::Mutex;
use prometheus::{Histogram, HistogramOpts, HistogramVec};
use tokio::sync::mpsc;

use crate::v2::frontend::{
    ApiError, ApiErrorKind, CancelRequest, EnqueueResult, EnqueueStatus, Frontend, FrontendError,
    FrontendRequest, GrpcClientConfig, RequestContext, SharedQueue, SharedReceiver, SharedSender,
    SCHEDULER_ADDRESS_LABEL, SCHEDULER_WORKER_CANCEL_CHAN_CAPACITY,
};
use crate::v2::frontend_scheduler_adapter::FrontendToSchedulerAdapter;
use crate::v2::queue_reservation::{ReserveRequest, ReserveResult};
use mimir_common::rootqueryid;

pub const SCHEDULER_WORKER_CANCEL_CAPACITY: usize = SCHEDULER_WORKER_CANCEL_CHAN_CAPACITY;

enum WorkEvent<R, V> {
    Request(Option<R>),
    Reserved(Option<R>),
    Reserve(Option<V>),
}

// Unbiased on purpose: Go's select picks uniformly among ready queues, so a busy
// ordinary queue must not starve the reservation queues.
async fn next_work<R, V>(
    requests: &SharedReceiver<R>,
    reserved: &SharedReceiver<R>,
    reserve: &SharedReceiver<V>,
    supports_reservations: bool,
) -> WorkEvent<R, V> {
    tokio::select! {
        req = requests.recv() => WorkEvent::Request(req),
        req = reserved.recv(), if supports_reservations => WorkEvent::Reserved(req),
        req = reserve.recv(), if supports_reservations => WorkEvent::Reserve(req),
    }
}

struct ReservationStreamCountInner {
    count: usize,
    gone: SharedQueue<()>,
    gone_closed: bool,
}

pub struct ReservationStreamCount {
    inner: Mutex<ReservationStreamCountInner>,
}

impl Default for ReservationStreamCount {
    fn default() -> Self {
        let gone = SharedQueue::new();
        gone.sender().close();
        Self {
            inner: Mutex::new(ReservationStreamCountInner {
                count: 0,
                gone,
                gone_closed: true,
            }),
        }
    }
}

impl ReservationStreamCount {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&self) {
        let mut inner = self.inner.lock();
        if inner.count == 0 {
            inner.gone = SharedQueue::new();
            inner.gone_closed = false;
        }
        inner.count += 1;
    }

    pub fn remove(&self) {
        let mut inner = self.inner.lock();
        inner.count = inner.count.saturating_sub(1);
        if inner.count == 0 && !inner.gone_closed {
            inner.gone.sender().close();
            inner.gone_closed = true;
        }
    }

    pub fn count(&self) -> usize {
        self.inner.lock().count
    }

    pub fn gone(&self) -> SharedReceiver<()> {
        self.inner.lock().gone.receiver()
    }
}

#[derive(Default)]
pub struct WorkerQueues {
    pub requests: SharedQueue<Arc<FrontendRequest>>,
    pub reservations: SharedQueue<ReserveRequest>,
}

struct FrontendSchedulerWorkerInner {
    scheduler_addr: String,
    frontend_addr: String,
    concurrency: usize,
    stopped: AtomicBool,
    stop_notify: tokio::sync::Notify,
    reserved_requests: SharedQueue<Arc<FrontendRequest>>,
    reservation_streams: ReservationStreamCount,
    cancel_ch: mpsc::Sender<CancelRequest>,
    cancel_receiver: tokio::sync::Mutex<mpsc::Receiver<CancelRequest>>,
    enqueue_duration: Histogram,
    requests: SharedReceiver<Arc<FrontendRequest>>,
    reserve_requests: SharedReceiver<ReserveRequest>,
    all_reservation_streams: Arc<ReservationStreamCount>,
    adapter: FrontendToSchedulerAdapter,
    grpc_config: GrpcClientSettings,
}

pub trait Logger: Send + Sync {
    fn log(&self, level: &str, fields: &[(&str, &str)]);
}

pub struct NopLogger;

impl Logger for NopLogger {
    fn log(&self, _level: &str, _fields: &[(&str, &str)]) {}
}

impl std::fmt::Debug for NopLogger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NopLogger")
    }
}

#[derive(Clone)]
pub struct FrontendSchedulerWorker {
    inner: Arc<FrontendSchedulerWorkerInner>,
}

impl FrontendSchedulerWorker {
    // Keep the public constructor signature in lockstep with the upstream worker API.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        scheduler_addr: String,
        frontend_addr: String,
        requests: SharedReceiver<Arc<FrontendRequest>>,
        reserve_requests: SharedReceiver<ReserveRequest>,
        all_reservation_streams: Arc<ReservationStreamCount>,
        adapter: FrontendToSchedulerAdapter,
        concurrency: usize,
        enqueue_duration: Histogram,
        _log: Arc<dyn Logger>,
        grpc_config: GrpcClientConfig,
    ) -> Self {
        let (cancel_ch, cancel_rx) = mpsc::channel(SCHEDULER_WORKER_CANCEL_CAPACITY);
        Self {
            inner: Arc::new(FrontendSchedulerWorkerInner {
                scheduler_addr,
                frontend_addr,
                concurrency,
                stopped: AtomicBool::new(false),
                stop_notify: tokio::sync::Notify::new(),
                reserved_requests: SharedQueue::new(),
                reservation_streams: ReservationStreamCount::new(),
                cancel_ch,
                cancel_receiver: tokio::sync::Mutex::new(cancel_rx),
                enqueue_duration,
                requests,
                reserve_requests,
                all_reservation_streams,
                adapter,
                grpc_config: GrpcClientSettings::from(&grpc_config),
            }),
        }
    }

    pub fn scheduler_addr(&self) -> &str {
        &self.inner.scheduler_addr
    }

    pub fn frontend_addr(&self) -> &str {
        &self.inner.frontend_addr
    }

    pub fn reserved_requests(&self) -> SharedSender<Arc<FrontendRequest>> {
        self.inner.reserved_requests.sender()
    }

    #[doc(hidden)]
    pub fn reserved_requests_receiver(&self) -> SharedReceiver<Arc<FrontendRequest>> {
        self.inner.reserved_requests.receiver()
    }

    pub fn reservation_streams(&self) -> &ReservationStreamCount {
        &self.inner.reservation_streams
    }

    pub fn cancel_sender(&self) -> mpsc::Sender<CancelRequest> {
        self.inner.cancel_ch.clone()
    }

    pub fn cancel_receiver(&self) -> &tokio::sync::Mutex<mpsc::Receiver<CancelRequest>> {
        &self.inner.cancel_receiver
    }

    pub fn start(&self, frontend: Arc<Frontend>) {
        for _ in 0..self.inner.concurrency {
            let worker = self.clone();
            let frontend = frontend.clone();
            tokio::spawn(async move {
                worker.run(frontend).await;
            });
        }
    }

    pub fn stop(&self) {
        self.inner.stopped.store(true, Ordering::Release);
        self.inner.stop_notify.notify_waiters();
        self.inner.reserved_requests.sender().close();
    }

    pub async fn wait_stopped(&self) {
        let mut notified = std::pin::pin!(self.inner.stop_notify.notified());
        notified.as_mut().enable();
        if self.is_stopped() {
            return;
        }
        notified.await;
    }

    pub fn is_stopped(&self) -> bool {
        self.inner.stopped.load(Ordering::Acquire)
    }

    async fn run(self, frontend: Arc<Frontend>) {
        let mut backoff = WorkerBackoff::new();
        while !self.is_stopped() {
            let outcome = self.run_stream(&frontend).await;
            if self.is_stopped() {
                break;
            }
            if outcome.is_ok() {
                backoff.reset();
            } else {
                backoff.wait().await;
            }
        }
    }

    async fn run_stream(&self, _frontend: &Arc<Frontend>) -> Result<(), FrontendError> {
        let scheduler_addr = self.inner.scheduler_addr.clone();
        let settings = &self.inner.grpc_config;
        let channel = settings
            .connect(&scheduler_addr)
            .map_err(FrontendError::message)?
            .connect()
            .await
            .map_err(|err| FrontendError::message(err.to_string()))?;
        let mut client = SchedulerForFrontendClient::new(settings.compression_channel(channel))
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        let (tx, rx) = mpsc::channel(1);
        let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);
        let init = FrontendToScheduler {
            r#type: FrontendToSchedulerType::INIT as i32,
            frontend_address: self.inner.frontend_addr.clone(),
            ..FrontendToScheduler::default()
        };
        // Go's scheduler frontend loop blocks in Recv() until INIT arrives before
        // sending the INIT response. Queue INIT before polling the RPC future:
        // tonic resolves a streaming call's future only after response headers,
        // so awaiting first and sending later deadlocks against the Go scheduler.
        tx.send(init)
            .await
            .map_err(|_| FrontendError::StreamClosed)?;
        let response = client
            .frontend_loop(outbound)
            .await
            .map_err(|err| FrontendError::message(err.to_string()))?;
        let mut inbound = response.into_inner();
        let init_reply = inbound
            .message()
            .await
            .map_err(|err| FrontendError::message(err.to_string()))?
            .ok_or(FrontendError::EndOfStream)?;
        if init_reply.status != SchedulerToFrontendStatus::OK as i32 {
            return Err(FrontendError::message(format!(
                "unexpected status received for init: {}",
                init_reply.status
            )));
        }

        let supports_reservations = init_reply.queue_reservation_supported;
        let reservation_streams = if supports_reservations {
            self.inner.reservation_streams.add();
            self.inner.all_reservation_streams.add();
            Some(ReservationStreamGuard {
                worker: self.clone(),
            })
        } else {
            None
        };
        let streams_gone = self.inner.reservation_streams.gone();
        let _reservation_streams_guard = reservation_streams;

        loop {
            if self.is_stopped() {
                return Ok(());
            }
            let reserved_recv = self.inner.reserved_requests.receiver();
            let requests_recv = self.inner.requests.clone();
            let reserve_recv = self.inner.reserve_requests.clone();
            let cancel_recv = &self.inner.cancel_receiver;

            enum Event {
                Request(Option<Arc<FrontendRequest>>),
                Reserved(Option<Arc<FrontendRequest>>),
                Reserve(Option<ReserveRequest>),
                Cancel(Option<CancelRequest>),
                Stopped,
            }

            let event = tokio::select! {
                biased;
                _ = self.wait_stopped() => Event::Stopped,
                c = async { cancel_recv.lock().await.recv().await } => Event::Cancel(c),
                work = next_work(&requests_recv, &reserved_recv, &reserve_recv, supports_reservations) => match work {
                    WorkEvent::Request(req) => Event::Request(req),
                    WorkEvent::Reserved(req) => Event::Reserved(req),
                    WorkEvent::Reserve(req) => Event::Reserve(req),
                },
            };

            match event {
                Event::Stopped => return Ok(()),
                Event::Request(Some(req)) | Event::Reserved(Some(req)) => {
                    if self.enqueue_request(&tx, &mut inbound, req).await? {
                        continue;
                    }
                }
                Event::Reserve(Some(req)) => {
                    if self
                        .reserve(&tx, &mut inbound, req, streams_gone.clone())
                        .await?
                    {
                        continue;
                    }
                }
                Event::Cancel(Some(cancel)) => {
                    if self.send_cancel(&tx, &mut inbound, cancel).await? {
                        continue;
                    }
                }
                _ => return Ok(()),
            }
        }
    }

    async fn send_cancel(
        &self,
        tx: &mpsc::Sender<FrontendToScheduler>,
        inbound: &mut tonic::Streaming<SchedulerToFrontend>,
        cancel: CancelRequest,
    ) -> Result<bool, FrontendError> {
        let msg_type = if cancel.complete {
            FrontendToSchedulerType::COMPLETE_RESERVATION as i32
        } else {
            FrontendToSchedulerType::CANCEL as i32
        };
        let msg = FrontendToScheduler {
            r#type: msg_type,
            query_id: cancel.query_id,
            reservation_id: cancel.reservation_id,
            root_query_id: cancel.root_query_id,
            ..FrontendToScheduler::default()
        };
        tx.send(msg)
            .await
            .map_err(|_| FrontendError::StreamClosed)?;
        let response = inbound
            .message()
            .await
            .map_err(|err| FrontendError::message(err.to_string()))?
            .ok_or(FrontendError::EndOfStream)?;
        if response.status != SchedulerToFrontendStatus::OK as i32 {
            return Err(FrontendError::message(format!(
                "unexpected status received for cancel or reservation close: {}",
                response.status
            )));
        }
        Ok(true)
    }

    async fn enqueue_request(
        &self,
        tx: &mpsc::Sender<FrontendToScheduler>,
        inbound: &mut tonic::Streaming<SchedulerToFrontend>,
        req: Arc<FrontendRequest>,
    ) -> Result<bool, FrontendError> {
        let _timer = self.inner.enqueue_duration.start_timer();
        let message = match self
            .inner
            .adapter
            .frontend_to_scheduler_enqueue_request(&req, &self.inner.frontend_addr)
        {
            Ok(message) => message,
            Err(err) => {
                let _ = req
                    .enqueue
                    .send(EnqueueResult {
                        status: EnqueueStatus::Failed,
                        client_err: Some(err),
                        ..EnqueueResult::new(EnqueueStatus::Failed)
                    })
                    .await;
                return Ok(true);
            }
        };

        if tx.send(message).await.is_err() {
            let _ = req
                .enqueue
                .send(EnqueueResult::new(EnqueueStatus::Failed))
                .await;
            return Err(FrontendError::StreamClosed);
        }
        let response = match inbound.message().await {
            Ok(Some(response)) => response,
            _ => {
                let _ = req
                    .enqueue
                    .send(EnqueueResult::new(EnqueueStatus::Failed))
                    .await;
                return Err(FrontendError::StreamClosed);
            }
        };

        let result = match SchedulerToFrontendStatus::try_from(response.status) {
            Ok(SchedulerToFrontendStatus::OK) => {
                *req.enqueued_at.lock() = Some(std::time::Instant::now());
                EnqueueResult {
                    status: EnqueueStatus::WaitForResponse,
                    cancel_ch: Some(self.inner.cancel_ch.clone()),
                    ..EnqueueResult::new(EnqueueStatus::WaitForResponse)
                }
            }
            Ok(SchedulerToFrontendStatus::SHUTTING_DOWN) => {
                let _ = req
                    .enqueue
                    .send(EnqueueResult::new(EnqueueStatus::Failed))
                    .await;
                return Err(FrontendError::message("scheduler is shutting down"));
            }
            Ok(SchedulerToFrontendStatus::ERROR) => EnqueueResult {
                status: EnqueueStatus::SchedulerReturnedError,
                scheduler_err: response.error,
                ..EnqueueResult::new(EnqueueStatus::SchedulerReturnedError)
            },
            Ok(SchedulerToFrontendStatus::RESERVATION_NOT_FOUND) => EnqueueResult {
                status: EnqueueStatus::ReservationNotFound,
                scheduler_err: response.error,
                ..EnqueueResult::new(EnqueueStatus::ReservationNotFound)
            },
            Ok(SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT) => EnqueueResult {
                status: EnqueueStatus::TooManyRequests,
                ..EnqueueResult::new(EnqueueStatus::TooManyRequests)
            },
            _ => EnqueueResult::new(EnqueueStatus::Failed),
        };
        let _ = req.enqueue.send(result).await;
        Ok(true)
    }

    async fn reserve(
        &self,
        tx: &mpsc::Sender<FrontendToScheduler>,
        inbound: &mut tonic::Streaming<SchedulerToFrontend>,
        req: ReserveRequest,
        streams_gone: SharedReceiver<()>,
    ) -> Result<bool, FrontendError> {
        let msg = FrontendToScheduler {
            r#type: FrontendToSchedulerType::RESERVE as i32,
            frontend_address: self.inner.frontend_addr.clone(),
            user_id: req.user_id.clone(),
            reservation_id: req.reservation_id.clone(),
            root_query_id: req.root_query_id.clone(),
            slots: req.slots as u64,
            ..FrontendToScheduler::default()
        };
        let result = match tx.send(msg).await {
            Ok(()) => match inbound.message().await {
                Ok(Some(response)) => ReserveResult {
                    worker: Some(self.clone()),
                    streams_gone: Some(streams_gone),
                    transport_err: None,
                    status: SchedulerToFrontendStatus::try_from(response.status)
                        .unwrap_or(SchedulerToFrontendStatus::ERROR),
                    scheduler_err: response.error,
                },
                _ => ReserveResult {
                    worker: Some(self.clone()),
                    streams_gone: Some(streams_gone),
                    transport_err: Some(FrontendError::StreamClosed),
                    status: SchedulerToFrontendStatus::ERROR,
                    scheduler_err: String::new(),
                },
            },
            Err(_) => ReserveResult {
                worker: Some(self.clone()),
                streams_gone: Some(streams_gone),
                transport_err: Some(FrontendError::StreamClosed),
                status: SchedulerToFrontendStatus::ERROR,
                scheduler_err: String::new(),
            },
        };
        let shutting_down = result.status == SchedulerToFrontendStatus::SHUTTING_DOWN;
        let transport_failed = result.transport_err.is_some();
        let _ = req.reply.send(result).await;
        // A failed stream must be reconnected before it can carry any queued
        // reservation aborts. Upstream returns the transport error here.
        if transport_failed {
            return Err(FrontendError::StreamClosed);
        }
        if shutting_down {
            return Err(FrontendError::message("scheduler is shutting down"));
        }
        Ok(true)
    }
}

struct ReservationStreamGuard {
    worker: FrontendSchedulerWorker,
}

impl Drop for ReservationStreamGuard {
    fn drop(&mut self) {
        self.worker.inner.reservation_streams.remove();
        self.worker.inner.all_reservation_streams.remove();
    }
}

struct WorkerBackoff {
    min: Duration,
    max: Duration,
    current: Duration,
}

impl WorkerBackoff {
    fn new() -> Self {
        Self {
            min: Duration::from_millis(250),
            max: Duration::from_secs(2),
            current: Duration::from_millis(250),
        }
    }

    fn reset(&mut self) {
        self.current = self.min;
    }

    async fn wait(&mut self) {
        tokio::time::sleep(self.current).await;
        self.current = (self.current * 2).min(self.max);
    }
}

pub(crate) struct FrontendDiscovery {
    service: Arc<mimir_scheduler::schedulerdiscovery::discovery::DiscoveryService>,
    task: Arc<tokio::task::JoinHandle<()>>,
}

impl FrontendDiscovery {
    fn start(service: Arc<mimir_scheduler::schedulerdiscovery::discovery::DiscoveryService>) -> Self {
        let task = {
            let service = service.clone();
            tokio::spawn(async move {
                let _ = mimir_common::services::start_and_await_running(
                    mimir_common::services::ServiceContext::background(),
                    service.as_ref(),
                )
                .await;
            })
        };
        Self {
            service,
            task: Arc::new(task),
        }
    }

    fn stop(&self) {
        self.service.stop_async();
        self.task.abort();
    }
}

impl FrontendSchedulerWorkers {
    pub fn start_discovery(
        self: &Arc<Self>,
        memberlist_kv: Option<Arc<mimir_ring::kv::memberlist::MemberlistKv>>,
    ) -> Result<(), String> {
        if self.discovery.lock().is_some() {
            return Ok(());
        }
        if !self.cfg.is_scheduler_configured() {
            return Ok(());
        }
        let receiver = Arc::new(DiscoveryNotifications {
            workers: self.clone(),
        });
        let service = mimir_scheduler::schedulerdiscovery::discovery::new_with_memberlist_and_registry(
            self.cfg.query_scheduler_discovery.to_scheduler_discovery_config(),
            memberlist_kv,
            self.cfg.scheduler_address.clone(),
            self.cfg.dns_lookup_period,
            "query-frontend".to_string(),
            receiver,
            self.registry.as_ref(),
        )?;
        let service = Arc::new(service);
        let discovery = FrontendDiscovery::start(service);
        *self.discovery.lock() = Some(discovery);
        Ok(())
    }

    pub fn stop_discovery(&self) {
        if let Some(discovery) = self.discovery.lock().take() {
            discovery.stop();
        }
    }
}

struct DiscoveryNotifications {
    workers: Arc<FrontendSchedulerWorkers>,
}

impl mimir_scheduler::schedulerdiscovery::Notifications for DiscoveryNotifications {
    fn instance_added(&self, instance: mimir_scheduler::schedulerdiscovery::Instance) {
        self.workers
            .instance_added(&instance.address, instance.in_use);
    }
    fn instance_removed(&self, instance: mimir_scheduler::schedulerdiscovery::Instance) {
        self.workers.instance_removed(&instance.address);
    }
    fn instance_changed(&self, instance: mimir_scheduler::schedulerdiscovery::Instance) {
        self.workers
            .instance_changed(&instance.address, instance.in_use);
    }
}

pub struct FrontendSchedulerWorkers {
    registry: Option<prometheus::Registry>,
    pub(crate) cfg: crate::v2::frontend::Config,
    pub(crate) frontend_address: String,
    pub(crate) requests: SharedReceiver<Arc<FrontendRequest>>,
    pub(crate) reserve_requests: SharedReceiver<ReserveRequest>,
    pub(crate) reservation_streams: Arc<ReservationStreamCount>,
    pub(crate) workers: Mutex<HashMap<String, FrontendSchedulerWorker>>,
    pub(crate) enqueue_duration: HistogramVec,
    pub(crate) service: Arc<ManagedBasicService>,
    pub(crate) frontend: Mutex<Option<Arc<Frontend>>>,
    pub(crate) discovery: Mutex<Option<FrontendDiscovery>>,
}

impl FrontendSchedulerWorkers {
    pub fn new(cfg: crate::v2::frontend::Config, frontend_address: String) -> Self {
        let enqueue_duration = HistogramVec::new(
            HistogramOpts::new(
                "cortex_query_frontend_enqueue_duration_seconds",
                "Time spent by requests waiting to join the queue or be rejected.",
            )
            .buckets(vec![0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]),
            &[SCHEDULER_ADDRESS_LABEL],
        )
        .unwrap_or_else(|_| {
            HistogramVec::new(HistogramOpts::new("unused", "unused"), &[])
                .unwrap_or_else(|_| std::process::abort())
        });
        Self {
            registry: None,
            cfg,
            frontend_address,
            requests: SharedQueue::new().receiver(),
            reserve_requests: SharedQueue::new().receiver(),
            reservation_streams: Arc::new(ReservationStreamCount::new()),
            workers: Mutex::new(HashMap::new()),
            enqueue_duration,
            service: mimir_common::services::basic_service(None, None, None),
            frontend: Mutex::new(None),
            discovery: Mutex::new(None),
        }
    }

    pub fn attach_frontend(&self, frontend: Arc<Frontend>) {
        *self.frontend.lock() = Some(frontend);
    }

    pub fn add_scheduler(&self, address: &str) {
        if address.is_empty() {
            return;
        }
        let mut workers = self.workers.lock();
        if workers.contains_key(address) {
            return;
        }
        let observer = self.enqueue_duration.with_label_values(&[address]).clone();
        let worker = FrontendSchedulerWorker::new(
            address.to_string(),
            self.frontend_address.clone(),
            self.requests.clone(),
            self.reserve_requests.clone(),
            self.reservation_streams.clone(),
            FrontendToSchedulerAdapter,
            self.cfg.worker_concurrency.max(1),
            observer,
            Arc::new(NopLogger),
            self.cfg.grpc_client_config.clone(),
        );
        workers.insert(address.to_string(), worker.clone());
        let frontend = self.frontend.lock().clone();
        drop(workers);
        if let Some(frontend) = frontend {
            worker.start(frontend);
        }
    }

    pub fn remove_scheduler(&self, address: &str) {
        if let Some(worker) = self.workers.lock().remove(address) {
            worker.stop();
        }
        let _ = self.enqueue_duration.remove_label_values(&[address]);
    }

    pub fn instance_added(&self, address: &str, in_use: bool) {
        if in_use {
            self.add_scheduler(address);
        }
    }

    pub fn instance_removed(&self, address: &str) {
        self.remove_scheduler(address);
    }

    pub fn instance_changed(&self, address: &str, in_use: bool) {
        if in_use {
            self.add_scheduler(address);
        } else {
            self.remove_scheduler(address);
        }
    }

    pub fn get_workers_count(&self) -> usize {
        self.workers.lock().len()
    }

    pub fn worker(&self, address: &str) -> Option<FrontendSchedulerWorker> {
        self.workers.lock().get(address).cloned()
    }

    pub fn worker_addresses(&self) -> Vec<String> {
        self.workers.lock().keys().cloned().collect()
    }

    pub fn stop_all(&self) {
        self.stop_discovery();
        let workers: Vec<_> = self.workers.lock().drain().collect();
        for (_, worker) in workers {
            worker.stop();
        }
    }

    pub fn service(&self) -> Arc<ManagedBasicService> {
        self.service.clone()
    }

    pub fn enqueue_duration(&self) -> &HistogramVec {
        &self.enqueue_duration
    }

    #[doc(hidden)]
    pub fn reservation_streams(&self) -> &Arc<ReservationStreamCount> {
        &self.reservation_streams
    }
}

impl Frontend {
    pub(crate) fn close_reservation(
        &self,
        worker: &FrontendSchedulerWorker,
        reservation_id: &str,
        root_query_id: &str,
        aborted: bool,
    ) {
        let cancel = CancelRequest {
            query_id: 0,
            reservation_id: reservation_id.to_string(),
            root_query_id: root_query_id.to_string(),
            complete: !aborted,
        };
        if worker.cancel_sender().try_send(cancel).is_err() {
            let _ = rootqueryid::append_log_fields(
                vec![
                    "msg".to_string(),
                    "failed to send queue reservation close to query-scheduler, queue full"
                        .to_string(),
                    "scheduler_address".to_string(),
                    worker.scheduler_addr().to_string(),
                    "reservation_id".to_string(),
                    reservation_id.to_string(),
                    "aborted".to_string(),
                    aborted.to_string(),
                ],
                root_query_id,
            );
        }
    }
}

pub fn error_status(status: SchedulerToFrontendStatus) -> ApiError {
    let kind = match status {
        SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT => ApiErrorKind::TooManyRequests,
        _ => ApiErrorKind::Internal,
    };
    ApiError::new(kind, format!("scheduler status: {status:?}"))
}

pub fn next_request_id() -> u64 {
    static ID: AtomicU64 = AtomicU64::new(1);
    ID.fetch_add(1, Ordering::Relaxed)
}

pub fn request_context_from_parts(
    user_id: &str,
    root_query_id: &str,
    stats: bool,
) -> RequestContext {
    RequestContext::background()
        .with_tenant_ids(vec![user_id.to_string()])
        .with_root_query_id(root_query_id)
        .with_stats(mimir_proto::statspb::SafeStats::from(
            mimir_proto::statspb::Stats {
                remote_execution_request_count: u32::from(stats),
                ..Default::default()
            },
        ))
}

pub fn is_queue_reservation_supported(reply: &SchedulerToFrontend) -> bool {
    reply.queue_reservation_supported
}

pub fn worker_enqueue_outcome(_req: &FrontendRequest) -> String {
    String::new()
}

pub fn worker_cancel_request(query_id: u64) -> CancelRequest {
    CancelRequest {
        query_id,
        ..CancelRequest::default()
    }
}

pub fn worker_root_query_id(ctx: &RequestContext) -> String {
    ctx.root_query_id()
}

pub fn service_error(message: impl Into<String>) -> ServiceError {
    ServiceError::failure(message)
}

pub fn service_context() -> ServiceContext {
    ServiceContext::background()
}

pub fn service_trait(service: &dyn Service) -> String {
    service.service_name()
}

pub fn spawn_worker_task<F>(future: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    tokio::spawn(future);
}

impl FrontendSchedulerWorkers {
    pub fn new_with_queues(
        cfg: crate::v2::frontend::Config,
        frontend_address: String,
        requests: SharedReceiver<Arc<FrontendRequest>>,
        reserve_requests: SharedReceiver<ReserveRequest>,
        registry: Option<&prometheus::Registry>,
    ) -> Self {
        let enqueue_duration = HistogramVec::new(
            HistogramOpts::new(
                "cortex_query_frontend_enqueue_duration_seconds",
                "Time spent by requests waiting to join the queue or be rejected.",
            )
            .buckets(vec![0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]),
            &[SCHEDULER_ADDRESS_LABEL],
        )
        .unwrap_or_else(|_| {
            HistogramVec::new(HistogramOpts::new("unused", "unused"), &[])
                .unwrap_or_else(|_| std::process::abort())
        });
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(enqueue_duration.clone()));
        }
        Self {
            registry: registry.cloned(),
            cfg,
            frontend_address,
            requests,
            reserve_requests,
            reservation_streams: Arc::new(ReservationStreamCount::new()),
            workers: Mutex::new(HashMap::new()),
            enqueue_duration,
            service: mimir_common::services::basic_service(None, None, None),
            frontend: Mutex::new(None),
            discovery: Mutex::new(None),
        }
    }

    pub fn start_workers(self: &Arc<Self>, frontend: Arc<Frontend>) {
        self.attach_frontend(frontend.clone());
        let addresses: Vec<String> = self.workers.lock().keys().cloned().collect();
        for address in addresses {
            if let Some(worker) = self.worker(&address) {
                worker.start(frontend.clone());
            }
        }
        let _ = self.start_discovery(self.cfg.memberlist_kv.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn next_work_does_not_starve_reservation_queues() {
        let requests = SharedQueue::<u32>::new();
        let reserved = SharedQueue::<u32>::new();
        let reserve = SharedQueue::<u32>::new();
        for i in 0..64 {
            let _ = requests.sender().send(i);
        }
        let _ = reserved.sender().send(1000);
        let _ = reserve.sender().send(2000);

        let (mut got_reserved, mut got_reserve) = (false, false);
        for i in 0..64 {
            let _ = requests.sender().send(100 + i);
            match next_work(
                &requests.receiver(),
                &reserved.receiver(),
                &reserve.receiver(),
                true,
            )
            .await
            {
                WorkEvent::Reserved(Some(_)) => got_reserved = true,
                WorkEvent::Reserve(Some(_)) => got_reserve = true,
                _ => {}
            }
            if got_reserved && got_reserve {
                break;
            }
        }
        assert!(got_reserved, "reserved queue starved by ordinary queue");
        assert!(got_reserve, "reserve queue starved by ordinary queue");
    }

    #[tokio::test]
    async fn next_work_ignores_reservation_queues_when_unsupported() {
        let requests = SharedQueue::<u32>::new();
        let reserved = SharedQueue::<u32>::new();
        let reserve = SharedQueue::<u32>::new();
        let _ = reserved.sender().send(1);
        let _ = reserve.sender().send(2);
        let _ = requests.sender().send(3);
        for _ in 0..16 {
            let _ = requests.sender().send(3);
            assert!(matches!(
                next_work(
                    &requests.receiver(),
                    &reserved.receiver(),
                    &reserve.receiver(),
                    false
                )
                .await,
                WorkEvent::Request(Some(3))
            ));
        }
    }
}
