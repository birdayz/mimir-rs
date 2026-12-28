//! Kafka producer client, buffer-limit admission, extended transport metrics, and retry/linger batching.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/ingest/writer_client.go

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use kafka_protocol::error::ResponseError;
use mimir_common::native_histogram::{HistogramOpts, SingleHistogram, DEF_BUCKETS};
use mimir_config::KafkaConfig;
use parking_lot::Mutex as SyncMutex;
use prometheus::core::{Collector, Desc};
use prometheus::proto::{
    Metric as ProtoMetric, MetricFamily, MetricType, Quantile, Summary as ProtoSummary,
};
use prometheus::{Counter, CounterVec, Gauge, Opts, Registry};
use thiserror::Error;
use tokio::sync::{watch, Notify, Semaphore};

use super::compression::KafkaCompression;
use super::kafka_client::{KafkaClientError, PartitionProduceBatch, ProduceRecord, ProducedChunk};
use super::kprom::KpromMetrics;
use super::util::{IngestKafkaClient, KafkaClientExtendedMetrics, SampledOnlyPropagator};

pub const DEFAULT_PRODUCER_LINGER: Duration = Duration::from_millis(50);
pub const DEFAULT_METADATA_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
pub const WRITER_METRICS_PREFIX: &str = "cortex_ingest_storage_writer_";
const PRODUCER_BATCH_MAX_BYTES: usize = 16_000_000;

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum ProducerError {
    #[error("skipped producing Kafka records because context is already done: {0}")]
    CancelledBeforeProducing(String),
    #[error("waiting for Kafka records to be produced and acknowledged: {0}")]
    CancelledWhileWaiting(String),
    #[error("context deadline exceeded")]
    DeadlineExceeded,
    #[error("context canceled")]
    Canceled,
    #[error("Kafka record Timestamp must not be set by the caller; it is reserved for the Kafka client to track produce time")]
    TimestampSet,
    #[error("the maximum amount of records are buffered, cannot buffer more")]
    MaxBuffered,
    #[error("records have timed out before they were able to be produced")]
    RecordTimeout,
    #[error("message too large")]
    MessageTooLarge,
    #[error("message too large (uncompressed_bytes={uncompressed_bytes}{})", compressed_bytes.map(|c| format!(" compressed_bytes={c}")).unwrap_or_default())]
    MessageTooLargeDetail {
        uncompressed_bytes: usize,
        compressed_bytes: Option<usize>,
    },
    #[error("client closed")]
    Closed,
    #[error("{}", super::kerr::message(*.0))]
    Broker(ResponseError),
    #[error("{0}")]
    Other(String),
}

impl From<KafkaClientError> for ProducerError {
    fn from(err: KafkaClientError) -> Self {
        match err {
            KafkaClientError::Broker(response) => Self::Broker(response),
            err => Self::Other(err.to_string()),
        }
    }
}

impl ProducerError {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::RecordTimeout | Self::DeadlineExceeded => "timeout",
            Self::MaxBuffered => "buffer-full",
            Self::MessageTooLarge | Self::MessageTooLargeDetail { .. } => "record-too-large",
            Self::Canceled => "canceled",
            Self::CancelledWhileWaiting(msg) | Self::CancelledBeforeProducing(msg) => {
                if msg.contains("deadline exceeded") {
                    "timeout"
                } else if msg.contains("canceled") {
                    "canceled"
                } else {
                    "other"
                }
            }
            _ => "other",
        }
    }

    pub fn is_message_too_large(&self) -> bool {
        matches!(
            self,
            Self::MessageTooLarge | Self::MessageTooLargeDetail { .. }
        )
    }

    pub fn is_timeout(&self) -> bool {
        matches!(self, Self::RecordTimeout | Self::DeadlineExceeded)
            || matches!(self, Self::CancelledBeforeProducing(m) | Self::CancelledWhileWaiting(m) if m.contains("deadline exceeded"))
    }

    pub fn is_canceled(&self) -> bool {
        matches!(self, Self::Canceled)
            || matches!(self, Self::CancelledBeforeProducing(m) | Self::CancelledWhileWaiting(m) if m.contains("canceled"))
    }
}

/// Cancellation and deadline context for `KafkaProducer::produce_sync`.
#[derive(Clone, Default)]
pub struct ProduceContext {
    pub deadline: Option<Instant>,
    cancel_rx: Option<watch::Receiver<Option<String>>>,
}

pub struct ProduceCancelSource {
    tx: watch::Sender<Option<String>>,
}

impl ProduceCancelSource {
    pub fn new() -> (Self, ProduceContext) {
        let (tx, rx) = watch::channel(None);
        (
            Self { tx },
            ProduceContext {
                deadline: None,
                cancel_rx: Some(rx),
            },
        )
    }

    pub fn with_timeout(dur: Duration) -> (Self, ProduceContext) {
        let (tx, rx) = watch::channel(None);
        (
            Self { tx },
            ProduceContext {
                deadline: Some(Instant::now() + dur),
                cancel_rx: Some(rx),
            },
        )
    }

    pub fn with_deadline(deadline: Instant) -> (Self, ProduceContext) {
        let (tx, rx) = watch::channel(None);
        (
            Self { tx },
            ProduceContext {
                deadline: Some(deadline),
                cancel_rx: Some(rx),
            },
        )
    }

    pub fn cancel(&self) {
        let _ = self.tx.send(Some("context canceled".to_string()));
    }

    pub fn cancel_with_cause(&self, cause: impl Into<String>) {
        let _ = self.tx.send(Some(cause.into()));
    }
}

impl ProduceContext {
    pub fn background() -> Self {
        Self::default()
    }

    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    pub fn with_timeout(mut self, dur: Duration) -> Self {
        self.deadline = Some(Instant::now() + dur);
        self
    }

    pub fn err(&self) -> Option<String> {
        if let Some(ref rx) = self.cancel_rx {
            if let Some(ref cause) = *rx.borrow() {
                return Some(cause.clone());
            }
        }
        if let Some(dl) = self.deadline {
            if Instant::now() >= dl {
                return Some("context deadline exceeded".to_string());
            }
        }
        None
    }

    pub async fn done(&self) -> String {
        if let Some(e) = self.err() {
            return e;
        }
        let mut rx = self.cancel_rx.clone();
        let deadline = self.deadline;

        let cancel_fut = async {
            if let Some(ref mut r) = rx {
                loop {
                    if let Some(ref c) = *r.borrow() {
                        return c.clone();
                    }
                    if r.changed().await.is_err() {
                        return "context canceled".to_string();
                    }
                }
            } else {
                std::future::pending::<String>().await
            }
        };

        let deadline_fut = async {
            if let Some(dl) = deadline {
                tokio::time::sleep_until(tokio::time::Instant::from_std(dl)).await;
                "context deadline exceeded".to_string()
            } else {
                std::future::pending::<String>().await
            }
        };

        tokio::select! {
            c = cancel_fut => c,
            d = deadline_fut => d,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct WriterRecord {
    pub topic: String,
    pub partition: i32,
    pub key: Bytes,
    pub value: Bytes,
    pub headers: Vec<(String, Bytes)>,
    pub timestamp_ms: Option<i64>,
    pub offset: i64,
}

#[derive(Debug, Clone)]
pub struct ProduceResult {
    pub record: WriterRecord,
    pub err: Option<ProducerError>,
}

pub fn first_produce_err(results: &[ProduceResult]) -> Option<&ProducerError> {
    results.iter().find_map(|r| r.err.as_ref())
}

#[derive(Debug, Clone, Default)]
pub struct KafkaWriterClientOptions {
    pub disable_default_topic: bool,
    pub disable_linger: bool,
}

/// Translates configured producer compression codec name into `KafkaCompression`.
pub fn kafka_producer_compression_from_config(name: &str) -> Option<KafkaCompression> {
    match name {
        "none" => Some(KafkaCompression::None),
        "gzip" => Some(KafkaCompression::Gzip),
        "snappy" => Some(KafkaCompression::Snappy),
        "lz4" => Some(KafkaCompression::Lz4),
        "zstd" => Some(KafkaCompression::Zstd),
        _ => None,
    }
}

/// Minimum surface `KafkaProducer` needs from the underlying client (matching `KafkaProducerClient` in Go).
pub type ProduceCallback = Box<dyn FnOnce(WriterRecord, Result<i64, ProducerError>) + Send>;

pub trait KafkaProducerClient: Send + Sync + 'static {
    fn produce(&self, record: WriterRecord, on_done: ProduceCallback);
    fn produce_batch(&self, items: Vec<(WriterRecord, ProduceCallback)>) {
        for (record, on_done) in items {
            self.produce(record, on_done);
        }
    }
    fn buffered_produce_bytes(&self) -> i64;
    fn buffered_produce_records(&self) -> i64;
    fn close(&self);
}

struct QueuedItem {
    record: WriterRecord,
    enqueued_at: Instant,
    on_done: ProduceCallback,
}

struct CoalescedPartitionEntry {
    topic: String,
    partition: i32,
    items: Vec<QueuedItem>,
    earliest_enqueue: Instant,
}

#[derive(Default)]
struct PartitionQueue {
    batches: VecDeque<Vec<QueuedItem>>,
    worker_active: bool,
}

#[derive(Default)]
struct BrokerSinkState {
    pending: Vec<CoalescedPartitionEntry>,
    worker_active: bool,
}

#[derive(Default)]
struct PartitionOrderState {
    next_seq: u64,
    inflight: BTreeSet<u64>,
    inflight_leader: Option<Option<i32>>,
    retrying: BTreeSet<u64>,
    draining_after_retry: bool,
}

/// Per-partition commit-order bookkeeping. While any batch of the partition is in flight the entry
/// stays in `partition_orders`, so a restarted partition worker sees the same state. Once a batch
/// hits a retriable error, new submissions wait until everything in flight has finished and the
/// retrying batches re-produce strictly in sequence order.
#[derive(Default)]
struct PartitionOrder {
    state: SyncMutex<PartitionOrderState>,
    notify: Notify,
}

type PartitionOrders = Arc<SyncMutex<HashMap<(String, i32), Arc<PartitionOrder>>>>;

struct PartitionOrderGuard {
    orders: PartitionOrders,
    key: (String, i32),
    order: Arc<PartitionOrder>,
    seq: u64,
}

impl PartitionOrderGuard {
    fn mark_retrying(&self) {
        let mut st = self.order.state.lock();
        st.retrying.insert(self.seq);
        st.draining_after_retry = true;
    }

    fn is_head(&self) -> bool {
        self.order.state.lock().inflight.first() == Some(&self.seq)
    }
}

impl Drop for PartitionOrderGuard {
    fn drop(&mut self) {
        {
            let mut map = self.orders.lock();
            let mut st = self.order.state.lock();
            st.inflight.remove(&self.seq);
            st.retrying.remove(&self.seq);
            if st.inflight.is_empty() {
                st.draining_after_retry = false;
                st.inflight_leader = None;
                drop(st);
                if map
                    .get(&self.key)
                    .is_some_and(|o| Arc::ptr_eq(o, &self.order))
                {
                    map.remove(&self.key);
                }
            }
        }
        self.order.notify.notify_waiters();
    }
}

struct TopicRefresh {
    in_flight: Semaphore,
    last: watch::Sender<Option<Instant>>,
}

impl Default for TopicRefresh {
    fn default() -> Self {
        Self {
            in_flight: Semaphore::new(1),
            last: watch::Sender::default(),
        }
    }
}

enum GateStop {
    TimedOut,
    Closed,
}

/// Async Kafka writer client with batching, linger, per-broker max in-flight requests, delivery
/// timeouts, SASL authentication, and extended Kafka client metrics.
pub struct KafkaWriterClient {
    inner: Arc<IngestKafkaClient>,
    default_topic: Option<String>,
    compression: KafkaCompression,
    linger: Duration,
    write_timeout: Duration,
    max_inflight_per_broker: usize,
    batch_max_bytes: AtomicUsize,
    buffered_bytes: Arc<AtomicI64>,
    buffered_records: Arc<AtomicI64>,
    queue: Arc<SyncMutex<VecDeque<QueuedItem>>>,
    partition_queues: Arc<SyncMutex<HashMap<(String, i32), PartitionQueue>>>,
    partition_orders: PartitionOrders,
    broker_sems: Arc<SyncMutex<HashMap<Option<i32>, Arc<Semaphore>>>>,
    broker_sinks: Arc<SyncMutex<HashMap<Option<i32>, BrokerSinkState>>>,
    notify: Arc<Notify>,
    closed: Arc<AtomicBool>,
    close_tx: watch::Sender<bool>,
    extended_metrics: Option<KafkaClientExtendedMetrics>,
    kprom_metrics: Option<Arc<KpromMetrics>>,
    metadata_refreshes: SyncMutex<HashMap<String, Arc<TopicRefresh>>>,
    #[cfg(test)]
    test_tracing: SyncMutex<Option<mimir_common::tracing::TracingRuntime>>,
}

impl KafkaWriterClient {
    pub fn new(
        cfg: &KafkaConfig,
        max_inflight_produce_requests: usize,
        registry: Option<&Registry>,
        opts: KafkaWriterClientOptions,
    ) -> Result<Arc<Self>, KafkaClientError> {
        Self::new_with_prefix(cfg, max_inflight_produce_requests, "", registry, opts)
    }

    pub fn new_with_prefix(
        cfg: &KafkaConfig,
        max_inflight_produce_requests: usize,
        metrics_prefix: &str,
        registry: Option<&Registry>,
        opts: KafkaWriterClientOptions,
    ) -> Result<Arc<Self>, KafkaClientError> {
        let kprom = KpromMetrics::new_with_optional_component(metrics_prefix, None, registry);
        let kprom_metrics = registry.is_some().then(|| Arc::clone(&kprom));
        let wire_metrics = KafkaClientExtendedMetrics::new_for_writer(metrics_prefix, registry);
        let extended_metrics = registry.is_some().then(|| wire_metrics.clone());
        let inner = Arc::new(IngestKafkaClient::from_config_for_producer_with_kprom(
            cfg,
            Some(wire_metrics.clone()),
            Some(kprom),
        )?);
        let compression = kafka_producer_compression_from_config(&cfg.producer_compression)
            .unwrap_or(KafkaCompression::Snappy);
        let linger = if opts.disable_linger {
            Duration::ZERO
        } else {
            DEFAULT_PRODUCER_LINGER
        };
        let write_timeout = Duration::from_nanos(cfg.write_timeout.as_nanos().max(0) as u64);
        let default_topic = if opts.disable_default_topic || cfg.topic.is_empty() {
            None
        } else {
            Some(cfg.topic.clone())
        };

        let max_inflight_per_broker = max_inflight_produce_requests.max(1);
        let (close_tx, close_rx) = watch::channel(false);
        let client = Arc::new(Self {
            inner,
            default_topic,
            compression,
            linger,
            write_timeout: if write_timeout.is_zero() {
                Duration::from_secs(10)
            } else {
                write_timeout
            },
            max_inflight_per_broker,
            batch_max_bytes: AtomicUsize::new(PRODUCER_BATCH_MAX_BYTES),
            buffered_bytes: Arc::new(AtomicI64::new(0)),
            buffered_records: Arc::new(AtomicI64::new(0)),
            queue: Arc::new(SyncMutex::new(VecDeque::new())),
            partition_queues: Arc::new(SyncMutex::new(HashMap::new())),
            partition_orders: Arc::new(SyncMutex::new(HashMap::new())),
            broker_sems: Arc::new(SyncMutex::new(HashMap::new())),
            broker_sinks: Arc::new(SyncMutex::new(HashMap::new())),
            notify: Arc::new(Notify::new()),
            closed: Arc::new(AtomicBool::new(false)),
            close_tx,
            extended_metrics,
            kprom_metrics,
            metadata_refreshes: SyncMutex::new(HashMap::new()),
            #[cfg(test)]
            test_tracing: SyncMutex::new(None),
        });

        let c_bg = Arc::downgrade(&client);
        let notify = Arc::clone(&client.notify);
        let closed = Arc::clone(&client.closed);
        tokio::spawn(async move {
            Self::dispatch_loop(c_bg, notify, closed, close_rx).await;
        });

        Ok(client)
    }

    pub fn request_timeout_overhead(&self) -> Duration {
        self.inner.request_timeout()
    }

    pub fn inner(&self) -> &Arc<IngestKafkaClient> {
        &self.inner
    }

    pub fn set_batch_max_bytes(&self, bytes: usize) {
        self.batch_max_bytes.store(bytes, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn set_test_tracing(&self, rt: Option<mimir_common::tracing::TracingRuntime>) {
        *self.test_tracing.lock() = rt;
    }

    fn with_active_tracing<R>(
        &self,
        f: impl FnOnce(Option<&mimir_common::tracing::TracingRuntime>) -> R,
    ) -> R {
        #[cfg(test)]
        if let Some(ref rt) = *self.test_tracing.lock() {
            return f(Some(rt));
        }
        f(mimir_common::tracing::global_tracing())
    }

    pub async fn ping(&self) -> Result<(), KafkaClientError> {
        self.inner.ping().await
    }

    pub async fn produce_sync(&self, mut record: WriterRecord) -> Result<i64, ProducerError> {
        if record.topic.is_empty() {
            if let Some(ref t) = self.default_topic {
                record.topic = t.clone();
            }
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.produce(
            record,
            Box::new(move |_rec, res| {
                let _ = tx.send(res);
            }),
        );
        rx.await.unwrap_or(Err(ProducerError::Closed))
    }

    fn record_buf_bytes(r: &WriterRecord) -> i64 {
        (r.key.len() + r.value.len()) as i64
    }

    /// Returns the per-broker in-flight semaphore (matching franz-go `MaxProduceRequestsInflightPerBroker`).
    fn broker_sem(&self, leader: Option<i32>) -> Arc<Semaphore> {
        let mut map = self.broker_sems.lock();
        let sem = Arc::clone(
            map.entry(leader)
                .or_insert_with(|| Arc::new(Semaphore::new(self.max_inflight_per_broker))),
        );
        if self.closed.load(Ordering::SeqCst) {
            sem.close();
        }
        sem
    }

    /// Registers the next sequence of `key` for `leader`, or hands back the order when a retrying
    /// batch holds new submissions back or an earlier in-flight batch targets a different broker.
    fn try_begin_order_for_leader(
        &self,
        key: &(String, i32),
        leader: Option<i32>,
    ) -> Result<PartitionOrderGuard, Arc<PartitionOrder>> {
        let mut map = self.partition_orders.lock();
        let order = Arc::clone(map.entry(key.clone()).or_default());
        let mut st = order.state.lock();
        if !st.inflight.is_empty()
            && (st.draining_after_retry || st.inflight_leader != Some(leader))
        {
            drop(st);
            return Err(order);
        }
        let seq = st.next_seq;
        st.next_seq += 1;
        if st.inflight.is_empty() {
            st.inflight_leader = Some(leader);
        }
        st.inflight.insert(seq);
        drop(st);
        drop(map);
        Ok(PartitionOrderGuard {
            orders: Arc::clone(&self.partition_orders),
            key: key.clone(),
            order,
            seq,
        })
    }

    /// Checks whether `key` can currently admit a new submission to `leader` without acquiring a
    /// sequence slot yet; returns `Err(order)` when blocked.
    fn check_order_open_for_leader(
        &self,
        key: &(String, i32),
        leader: Option<i32>,
    ) -> Result<(), Arc<PartitionOrder>> {
        let map = self.partition_orders.lock();
        let Some(order) = map.get(key).cloned() else {
            return Ok(());
        };
        let st = order.state.lock();
        if !st.inflight.is_empty()
            && (st.draining_after_retry || st.inflight_leader != Some(leader))
        {
            drop(st);
            return Err(order);
        }
        Ok(())
    }

    async fn wait_until<T>(
        &self,
        order: &PartitionOrder,
        deadline: Instant,
        mut ready: impl FnMut() -> Option<T>,
    ) -> Result<T, GateStop> {
        let mut close_rx = self.close_tx.subscribe();
        loop {
            let notified = order.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(v) = ready() {
                return Ok(v);
            }
            if self.closed.load(Ordering::SeqCst) {
                return Err(GateStop::Closed);
            }
            tokio::select! {
                _ = &mut notified => {}
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                    return Err(GateStop::TimedOut);
                }
                () = async { let _ = close_rx.wait_for(|closed| *closed).await; } => {
                    return Err(GateStop::Closed);
                }
            }
        }
    }

    /// Waits until every earlier batch of the partition has finished. Returns the error that ends
    /// the batch when the wait is cut short.
    async fn wait_for_head(
        self: &Arc<Self>,
        guard: &PartitionOrderGuard,
        topic: &str,
        partition: i32,
        earliest_enqueue: Instant,
    ) -> Option<ProducerError> {
        match self
            .wait_until(&guard.order, earliest_enqueue + self.write_timeout, || {
                guard.is_head().then_some(())
            })
            .await
        {
            Ok(()) => None,
            Err(GateStop::Closed) => Some(ProducerError::Closed),
            Err(GateStop::TimedOut) => {
                self.drain_partition_with_err(topic, partition, ProducerError::RecordTimeout);
                Some(ProducerError::RecordTimeout)
            }
        }
    }

    fn fail_items_with_err(&self, items: Vec<QueuedItem>, err: ProducerError) {
        for mut item in items {
            let bytes = Self::record_buf_bytes(&item.record);
            self.buffered_bytes.fetch_sub(bytes, Ordering::SeqCst);
            self.buffered_records.fetch_sub(1, Ordering::SeqCst);
            self.update_buffered_gauges();
            item.record.offset = -1;
            (item.on_done)(item.record, Err(err.clone()));
        }
    }

    fn fail_entries_dropped_closed(entries: Vec<CoalescedPartitionEntry>) {
        for entry in entries {
            for mut item in entry.items {
                item.record.offset = -1;
                (item.on_done)(item.record, Err(ProducerError::Closed));
            }
        }
    }

    fn drain_closed(&self) {
        let mut drained: Vec<QueuedItem> = {
            let mut q = self.queue.lock();
            self.closed.store(true, Ordering::SeqCst);
            q.drain(..).collect()
        };
        {
            let mut pqs = self.partition_queues.lock();
            for pq in pqs.values_mut() {
                for items in pq.batches.drain(..) {
                    drained.extend(items);
                }
            }
        }
        {
            let mut sinks = self.broker_sinks.lock();
            for sink in sinks.values_mut() {
                for entry in sink.pending.drain(..) {
                    drained.extend(entry.items);
                }
            }
        }
        let _ = self.close_tx.send(true);
        {
            let sems = self.broker_sems.lock();
            for sem in sems.values() {
                sem.close();
            }
        }
        self.notify.notify_waiters();
        self.fail_items_with_err(drained, ProducerError::Closed);
    }

    async fn dispatch_loop(
        weak: Weak<Self>,
        notify: Arc<Notify>,
        closed: Arc<AtomicBool>,
        mut close_rx: watch::Receiver<bool>,
    ) {
        loop {
            if closed.load(Ordering::SeqCst) || *close_rx.borrow_and_update() {
                if let Some(this) = weak.upgrade() {
                    this.drain_closed();
                }
                break;
            }

            let (has_items, linger) = {
                let Some(this) = weak.upgrade() else {
                    break;
                };
                let has_items = !this.queue.lock().is_empty();
                (has_items, this.linger)
            };

            if !has_items {
                tokio::select! {
                    _ = notify.notified() => {},
                    _ = close_rx.changed() => {},
                    _ = tokio::time::sleep(Duration::from_millis(250)) => {},
                }
                continue;
            }

            if !linger.is_zero() {
                tokio::select! {
                    _ = tokio::time::sleep(linger) => {},
                    _ = close_rx.changed() => {},
                }
                if closed.load(Ordering::SeqCst) || *close_rx.borrow_and_update() {
                    if let Some(this) = weak.upgrade() {
                        this.drain_closed();
                    }
                    break;
                }
            }

            // Drain all queued items WITHOUT holding any broker permit so cold topics or a stalled
            // broker can NEVER starve unrelated warm brokers!
            let groups = {
                let Some(this) = weak.upgrade() else {
                    break;
                };
                if closed.load(Ordering::SeqCst) || *close_rx.borrow_and_update() {
                    this.drain_closed();
                    break;
                }
                let batch_items: Vec<QueuedItem> = this.queue.lock().drain(..).collect();
                if batch_items.is_empty() {
                    continue;
                }

                let mut groups: HashMap<(String, i32), Vec<QueuedItem>> = HashMap::new();
                for mut item in batch_items {
                    if item.record.topic.is_empty() {
                        if let Some(ref t) = this.default_topic {
                            item.record.topic = t.clone();
                        }
                    }
                    groups
                        .entry((item.record.topic.clone(), item.record.partition))
                        .or_default()
                        .push(item);
                }
                groups
            };

            if closed.load(Ordering::SeqCst) || *close_rx.borrow_and_update() {
                if let Some(this) = weak.upgrade() {
                    for (_, items) in groups {
                        this.fail_items_with_err(items, ProducerError::Closed);
                    }
                    this.drain_closed();
                } else {
                    for (_, items) in groups {
                        for mut item in items {
                            item.record.offset = -1;
                            (item.on_done)(item.record, Err(ProducerError::Closed));
                        }
                    }
                }
                break;
            }

            let Some(this_strong) = weak.upgrade() else {
                for (_, items) in groups {
                    for mut item in items {
                        item.record.offset = -1;
                        (item.on_done)(item.record, Err(ProducerError::Closed));
                    }
                }
                break;
            };

            let mut warm_broker_order: Vec<i32> = Vec::new();
            let mut warm_by_broker: HashMap<i32, Vec<CoalescedPartitionEntry>> = HashMap::new();
            let mut cold_topic_order: Vec<String> = Vec::new();
            let mut cold_by_topic: HashMap<String, Vec<CoalescedPartitionEntry>> = HashMap::new();

            for ((topic, partition), items) in groups {
                // Split into sub-batches (failing oversized individual records immediately) before
                // queueing into partition_queues or dispatching.
                let sub_batches = this_strong.split_partition_sub_batches(items);
                if sub_batches.is_empty() {
                    continue;
                }
                let first_sub = {
                    let mut pqs = this_strong.partition_queues.lock();
                    let pq = pqs.entry((topic.clone(), partition)).or_default();
                    for sb in sub_batches {
                        pq.batches.push_back(sb);
                    }
                    if pq.worker_active {
                        None
                    } else {
                        pq.worker_active = true;
                        pq.batches.pop_front()
                    }
                };
                let Some(first_sub) = first_sub else {
                    continue;
                };
                let earliest_enqueue = first_sub
                    .iter()
                    .map(|i| i.enqueued_at)
                    .min()
                    .unwrap_or_else(Instant::now);
                let entry = CoalescedPartitionEntry {
                    topic: topic.clone(),
                    partition,
                    items: first_sub,
                    earliest_enqueue,
                };
                if let Some(leader) = this_strong
                    .inner
                    .cached_partition_leader_node(&topic, partition)
                {
                    if !warm_by_broker.contains_key(&leader) {
                        warm_broker_order.push(leader);
                    }
                    warm_by_broker.entry(leader).or_default().push(entry);
                } else {
                    if !cold_by_topic.contains_key(&topic) {
                        cold_topic_order.push(topic.clone());
                    }
                    cold_by_topic.entry(topic).or_default().push(entry);
                }
            }

            for leader in warm_broker_order {
                let entries = warm_by_broker.remove(&leader).unwrap_or_default();
                if !entries.is_empty() {
                    this_strong.enqueue_broker_entries(Some(leader), entries);
                }
            }

            // Route ALL cold-topic groups (including singletons!) through the close-aware,
            // permit-free metadata resolver so close() always wakes them promptly and cold
            // metadata NEVER holds a broker send permit.
            for topic in cold_topic_order {
                let entries = cold_by_topic.remove(&topic).unwrap_or_default();
                if !entries.is_empty() {
                    let weak_this = Arc::downgrade(&this_strong);
                    tokio::spawn(async move {
                        Self::run_cold_topic_coalesced(weak_this, topic, entries).await;
                    });
                }
            }
        }
    }

    /// Enqueues ready entries for `leader` into that broker's coalescing sink and starts the
    /// broker's sink task if idle.
    fn enqueue_broker_entries(
        self: &Arc<Self>,
        leader: Option<i32>,
        entries: Vec<CoalescedPartitionEntry>,
    ) {
        if entries.is_empty() {
            return;
        }
        if self.closed.load(Ordering::SeqCst) {
            self.fail_coalesced_entries_closed(entries);
            return;
        }
        let should_spawn = {
            let mut sinks = self.broker_sinks.lock();
            let sink = sinks.entry(leader).or_default();
            sink.pending.extend(entries);
            if sink.worker_active {
                false
            } else {
                sink.worker_active = true;
                true
            }
        };
        if should_spawn {
            let weak_this = Arc::downgrade(self);
            tokio::spawn(async move {
                Self::run_broker_sink(weak_this, leader).await;
            });
        }
    }

    async fn run_broker_sink(weak_this: Weak<Self>, leader: Option<i32>) {
        loop {
            let Some(this) = weak_this.upgrade() else {
                return;
            };
            let mut close_rx = this.close_tx.subscribe();
            let sem = this.broker_sem(leader);

            // Inspect pending entries, expire any already-overdue ones without starving fresh
            // siblings, and determine the earliest deadline while waiting for a broker permit.
            let (earliest_deadline, expired_entries) = {
                let mut sinks = this.broker_sinks.lock();
                let Some(sink) = sinks.get_mut(&leader) else {
                    return;
                };
                if sink.pending.is_empty() {
                    sink.worker_active = false;
                    sinks.remove(&leader);
                    return;
                }
                let mut live = Vec::with_capacity(sink.pending.len());
                let mut expired = Vec::new();
                for e in sink.pending.drain(..) {
                    if e.earliest_enqueue.elapsed() >= this.write_timeout {
                        expired.push(e);
                    } else {
                        live.push(e);
                    }
                }
                sink.pending = live;
                let min_dl = sink
                    .pending
                    .iter()
                    .map(|e| e.earliest_enqueue + this.write_timeout)
                    .min();
                if min_dl.is_none() {
                    sink.worker_active = false;
                    sinks.remove(&leader);
                }
                (min_dl, expired)
            };

            for e in expired_entries {
                let topic = e.topic;
                let partition = e.partition;
                this.drain_partition_with_err(&topic, partition, ProducerError::RecordTimeout);
                this.release_or_continue_partition_worker(topic, partition);
                this.fail_items_with_err(e.items, ProducerError::RecordTimeout);
            }

            let Some(next_deadline) = earliest_deadline else {
                return;
            };

            if this.closed.load(Ordering::SeqCst) || *close_rx.borrow() {
                let drained = {
                    let mut sinks = this.broker_sinks.lock();
                    sinks.remove(&leader).map(|s| s.pending).unwrap_or_default()
                };
                this.fail_coalesced_entries_closed(drained);
                return;
            }

            let permit = tokio::select! {
                biased;
                res = sem.clone().acquire_owned() => match res {
                    Ok(p) => p,
                    Err(_) => {
                        let drained = {
                            let mut sinks = this.broker_sinks.lock();
                            sinks
                                .remove(&leader)
                                .map(|s| s.pending)
                                .unwrap_or_default()
                        };
                        this.fail_coalesced_entries_closed(drained);
                        return;
                    }
                },
                () = async { let _ = close_rx.wait_for(|c| *c).await; } => {
                    let drained = {
                        let mut sinks = this.broker_sinks.lock();
                        sinks
                            .remove(&leader)
                            .map(|s| s.pending)
                            .unwrap_or_default()
                    };
                    this.fail_coalesced_entries_closed(drained);
                    return;
                }
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(next_deadline)) => {
                    continue;
                }
            };

            // Now that we hold a per-broker send permit, drain ALL pending entries for this broker
            // together into a single coalesced ProduceRequest batch.
            let entries = {
                let mut sinks = this.broker_sinks.lock();
                match sinks.get_mut(&leader) {
                    Some(sink) if !sink.pending.is_empty() => std::mem::take(&mut sink.pending),
                    Some(sink) => {
                        sink.worker_active = false;
                        sinks.remove(&leader);
                        drop(permit);
                        return;
                    }
                    None => {
                        drop(permit);
                        return;
                    }
                }
            };

            let weak = Arc::downgrade(&this);
            tokio::spawn(async move {
                Self::run_coalesced_broker_group(weak, leader, entries, permit).await;
            });
        }
    }

    fn release_or_continue_partition_worker(self: &Arc<Self>, topic: String, partition: i32) {
        let next_sub = {
            let mut pqs = self.partition_queues.lock();
            let key = (topic.clone(), partition);
            match pqs.get_mut(&key) {
                Some(pq) => match pq.batches.pop_front() {
                    Some(batch) => Some(batch),
                    None => {
                        pq.worker_active = false;
                        pqs.remove(&key);
                        None
                    }
                },
                None => None,
            }
        };
        let Some(items) = next_sub else {
            if !self.queue.lock().is_empty() {
                self.notify.notify_one();
            }
            return;
        };
        if self.closed.load(Ordering::SeqCst) {
            self.fail_items_with_err(items, ProducerError::Closed);
            // Drain any remaining batches for this partition too.
            self.drain_partition_with_err(&topic, partition, ProducerError::Closed);
            let mut pqs = self.partition_queues.lock();
            pqs.remove(&(topic, partition));
            return;
        }
        let earliest_enqueue = items
            .iter()
            .map(|i| i.enqueued_at)
            .min()
            .unwrap_or_else(Instant::now);
        let entry = CoalescedPartitionEntry {
            topic: topic.clone(),
            partition,
            items,
            earliest_enqueue,
        };
        if let Some(leader) = self.inner.cached_partition_leader_node(&topic, partition) {
            self.enqueue_broker_entries(Some(leader), vec![entry]);
        } else {
            let weak_this = Arc::downgrade(self);
            tokio::spawn(async move {
                Self::run_cold_topic_coalesced(weak_this, topic, vec![entry]).await;
            });
        }
    }

    fn expire_overdue_coalesced_entries(
        self: &Arc<Self>,
        entries: Vec<CoalescedPartitionEntry>,
    ) -> Vec<CoalescedPartitionEntry> {
        let mut live = Vec::with_capacity(entries.len());
        for entry in entries {
            if entry.earliest_enqueue.elapsed() >= self.write_timeout {
                let topic = entry.topic;
                let partition = entry.partition;
                self.drain_partition_with_err(&topic, partition, ProducerError::RecordTimeout);
                self.release_or_continue_partition_worker(topic, partition);
                self.fail_items_with_err(entry.items, ProducerError::RecordTimeout);
            } else {
                live.push(entry);
            }
        }
        live
    }

    fn fail_coalesced_entries_closed(self: &Arc<Self>, entries: Vec<CoalescedPartitionEntry>) {
        for entry in entries {
            self.release_or_continue_partition_worker(entry.topic, entry.partition);
            self.fail_items_with_err(entry.items, ProducerError::Closed);
        }
    }

    /// Settles and drains already-acknowledged prefix records from `items` using each chunk's
    /// true broker-assigned base offset so retries never re-send acknowledged prefix chunks and
    /// callbacks never infer offsets across interleaved split chunks.
    fn settle_acked_chunks(
        &self,
        items: &mut Vec<QueuedItem>,
        acked_chunks: &[ProducedChunk],
        unacked_start: usize,
    ) {
        if unacked_start == 0 || items.is_empty() {
            return;
        }
        let take = unacked_start.min(items.len());
        let mut settled_items: Vec<Option<QueuedItem>> = items.drain(..take).map(Some).collect();
        for chunk in acked_chunks {
            for rel in 0..chunk.record_count {
                let idx = chunk.record_start + rel;
                if let Some(mut item) = settled_items.get_mut(idx).and_then(Option::take) {
                    let bytes = Self::record_buf_bytes(&item.record);
                    self.buffered_bytes.fetch_sub(bytes, Ordering::SeqCst);
                    self.buffered_records.fetch_sub(1, Ordering::SeqCst);
                    self.update_buffered_gauges();
                    let off = chunk.base_offset + rel as i64;
                    item.record.offset = off;
                    (item.on_done)(item.record, Ok(off));
                }
            }
        }
    }

    fn is_retriable_kafka_err(err: &KafkaClientError) -> bool {
        match err {
            KafkaClientError::Broker(ResponseError::MessageTooLarge) => false,
            KafkaClientError::Broker(resp_err) => {
                super::kgo_retry::is_retriable_response_error(*resp_err)
            }
            KafkaClientError::Io(_)
            | KafkaClientError::RequestTimeout(_)
            | KafkaClientError::ConnectTimeout { .. }
            | KafkaClientError::ChosenBrokerDead
            | KafkaClientError::ConnectionClosed
            | KafkaClientError::UnknownController(_)
            | KafkaClientError::UnknownBroker
            | KafkaClientError::UnexpectedResponse(_) => true,
            // kgo sink.handleReqClientErr: unlike retrying on the same connection,
            // a non-timeout dial failure can recover by moving to another leader.
            KafkaClientError::Dial(_) => true,
            KafkaClientError::Sasl(_)
            | KafkaClientError::Config(_)
            | KafkaClientError::FirstReadEof(_)
            | KafkaClientError::NoSeedBrokers
            | KafkaClientError::Protocol(_) => false,
        }
    }

    /// Waits (holding ZERO broker permits!) until a blocked partition's retry gate clears or its
    /// earlier cross-broker in-flight batch finishes, then re-enqueues the entry onto its current
    /// leader's broker sink (or cold metadata resolver if invalidated).
    async fn wait_order_then_requeue(
        weak_this: Weak<Self>,
        entry: CoalescedPartitionEntry,
        mut order: Arc<PartitionOrder>,
    ) {
        let Some(this) = weak_this.upgrade() else {
            Self::fail_entries_dropped_closed(vec![entry]);
            return;
        };
        let key = (entry.topic.clone(), entry.partition);
        let deadline = entry.earliest_enqueue + this.write_timeout;
        let mut close_rx = this.close_tx.subscribe();
        loop {
            if this.closed.load(Ordering::SeqCst) || *close_rx.borrow() {
                this.fail_coalesced_entries_closed(vec![entry]);
                return;
            }
            if entry.earliest_enqueue.elapsed() >= this.write_timeout {
                let topic = entry.topic;
                let partition = entry.partition;
                this.drain_partition_with_err(&topic, partition, ProducerError::RecordTimeout);
                this.release_or_continue_partition_worker(topic, partition);
                this.fail_items_with_err(entry.items, ProducerError::RecordTimeout);
                return;
            }
            let leader = this
                .inner
                .cached_partition_leader_node(&entry.topic, entry.partition);
            let cur_order = Arc::clone(&order);
            let notified = cur_order.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match this.check_order_open_for_leader(&key, leader) {
                Ok(()) => {
                    if let Some(l) = leader {
                        this.enqueue_broker_entries(Some(l), vec![entry]);
                    } else {
                        let topic = entry.topic.clone();
                        let weak = Arc::downgrade(&this);
                        tokio::spawn(async move {
                            Self::run_cold_topic_coalesced(weak, topic, vec![entry]).await;
                        });
                    }
                    return;
                }
                Err(current) if !Arc::ptr_eq(&current, &cur_order) => {
                    order = current;
                    continue;
                }
                Err(_) => {}
            }
            tokio::select! {
                biased;
                _ = &mut notified => {}
                () = async { let _ = close_rx.wait_for(|c| *c).await; } => {
                    this.fail_coalesced_entries_closed(vec![entry]);
                    return;
                }
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                    let topic = entry.topic;
                    let partition = entry.partition;
                    this.drain_partition_with_err(&topic, partition, ProducerError::RecordTimeout);
                    this.release_or_continue_partition_worker(topic, partition);
                    this.fail_items_with_err(entry.items, ProducerError::RecordTimeout);
                    return;
                }
            }
        }
    }

    /// Coalesce the partition workers' metadata triggers like kgo's updateMetadataLoop.
    /// A failed dial may still see the dead leader during an election. Pace those
    /// ordinary triggers at MetadataMinAge (kgo metadata.go), not once per failed partition.
    async fn refresh_producer_metadata(
        &self,
        topic: &str,
        failed_dial: Option<(i32, Option<i32>)>,
    ) {
        let gate = self
            .metadata_refreshes
            .lock()
            .entry(topic.to_owned())
            .or_default()
            .clone();
        let mut completed = gate.last.subscribe();
        let last = *completed.borrow_and_update();
        let interval = if let Some((partition, attempted)) = failed_dial {
            // Another partition may have moved this batch while its dial was in flight
            // (kgo sink.go). Subscribe first so a move after this check wakes us too.
            let cached = self.inner.cached_partition_leader_node(topic, partition);
            if cached.is_some() && cached != attempted {
                return;
            }
            DEFAULT_METADATA_REFRESH_INTERVAL
        } else {
            Duration::from_millis(10)
        };
        if let Some(at) = last {
            // An urgent refresh may interrupt the ordinary cooldown (kgo prewait).
            tokio::select! {
                _ = completed.changed() => return,
                _ = tokio::time::sleep_until((at + interval).into()) => {},
            }
        }
        let _permit = gate
            .in_flight
            .acquire()
            .await
            .expect("refresh semaphore never closed");
        if completed.has_changed().unwrap_or(false) {
            return;
        }
        let _ = self.inner.refresh_metadata(&[topic]).await;
        gate.last.send_replace(Some(Instant::now()));
    }

    /// Resolves metadata for a cold topic off `dispatch_loop` WITHOUT holding any broker send
    /// permit so warm partitions on healthy brokers are never blocked and `close()` immediately
    /// fails locally held items (both singleton and multi-partition cold groups).
    async fn run_cold_topic_coalesced(
        weak_this: Weak<Self>,
        topic: String,
        mut entries: Vec<CoalescedPartitionEntry>,
    ) {
        let Some(this) = weak_this.upgrade() else {
            Self::fail_entries_dropped_closed(entries);
            return;
        };
        let mut close_rx = this.close_tx.subscribe();
        let meta_fut = this.refresh_producer_metadata(&topic, None);
        tokio::pin!(meta_fut);

        loop {
            if this.closed.load(Ordering::SeqCst) || *close_rx.borrow() {
                this.fail_coalesced_entries_closed(entries);
                return;
            }
            entries = this.expire_overdue_coalesced_entries(entries);
            if entries.is_empty() {
                return;
            }
            let next_deadline = entries
                .iter()
                .map(|e| e.earliest_enqueue + this.write_timeout)
                .min()
                .unwrap();
            tokio::select! {
                biased;
                () = &mut meta_fut => break,
                () = async { let _ = close_rx.wait_for(|c| *c).await; } => {
                    this.fail_coalesced_entries_closed(entries);
                    return;
                }
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(next_deadline)) => {}
            }
        }

        if this.closed.load(Ordering::SeqCst) || *close_rx.borrow() {
            this.fail_coalesced_entries_closed(entries);
            return;
        }
        entries = this.expire_overdue_coalesced_entries(entries);
        if entries.is_empty() {
            return;
        }

        let mut broker_order: Vec<Option<i32>> = Vec::new();
        let mut by_broker: HashMap<Option<i32>, Vec<CoalescedPartitionEntry>> = HashMap::new();
        for entry in entries {
            let leader = this
                .inner
                .cached_partition_leader_node(&entry.topic, entry.partition);
            if !by_broker.contains_key(&leader) {
                broker_order.push(leader);
            }
            by_broker.entry(leader).or_default().push(entry);
        }

        for leader in broker_order {
            let group = by_broker.remove(&leader).unwrap_or_default();
            if !group.is_empty() {
                this.enqueue_broker_entries(leader, group);
            }
        }
    }

    async fn run_coalesced_broker_group(
        weak_this: Weak<Self>,
        leader: Option<i32>,
        mut entries: Vec<CoalescedPartitionEntry>,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) {
        let Some(this) = weak_this.upgrade() else {
            drop(permit);
            Self::fail_entries_dropped_closed(entries);
            return;
        };
        let close_rx = this.close_tx.subscribe();

        if this.closed.load(Ordering::SeqCst) || *close_rx.borrow() {
            this.fail_coalesced_entries_closed(entries);
            drop(permit);
            return;
        }
        entries = this.expire_overdue_coalesced_entries(entries);
        if entries.is_empty() {
            drop(permit);
            return;
        }

        // Bind this broker permit strictly to its destination: re-check current cached leaders
        // after acquiring `permit` and requeue any partition that moved to another broker (or was
        // invalidated) off this broker's permit BEFORE transmitting.
        let mut same_leader_entries: Vec<CoalescedPartitionEntry> =
            Vec::with_capacity(entries.len());
        let mut rerouted_warm_order: Vec<i32> = Vec::new();
        let mut rerouted_warm: HashMap<i32, Vec<CoalescedPartitionEntry>> = HashMap::new();
        let mut rerouted_cold_order: Vec<String> = Vec::new();
        let mut rerouted_cold: HashMap<String, Vec<CoalescedPartitionEntry>> = HashMap::new();
        for entry in entries {
            let cur_leader = this
                .inner
                .cached_partition_leader_node(&entry.topic, entry.partition);
            if cur_leader == leader {
                same_leader_entries.push(entry);
            } else if let Some(new_broker) = cur_leader {
                if !rerouted_warm.contains_key(&new_broker) {
                    rerouted_warm_order.push(new_broker);
                }
                rerouted_warm.entry(new_broker).or_default().push(entry);
            } else {
                if !rerouted_cold.contains_key(&entry.topic) {
                    rerouted_cold_order.push(entry.topic.clone());
                }
                rerouted_cold
                    .entry(entry.topic.clone())
                    .or_default()
                    .push(entry);
            }
        }
        for new_broker in rerouted_warm_order {
            let group = rerouted_warm.remove(&new_broker).unwrap_or_default();
            if !group.is_empty() {
                this.enqueue_broker_entries(Some(new_broker), group);
            }
        }
        for cold_topic in rerouted_cold_order {
            let group = rerouted_cold.remove(&cold_topic).unwrap_or_default();
            if !group.is_empty() {
                let weak_this = Arc::downgrade(&this);
                tokio::spawn(async move {
                    Self::run_cold_topic_coalesced(weak_this, cold_topic, group).await;
                });
            }
        }
        if same_leader_entries.is_empty() {
            drop(permit);
            return;
        }

        // Register each partition's order slot for `leader`. Any partition whose retry gate is
        // closed (or whose earlier in-flight batch is on a different broker) waits off-permit.
        let mut ready: Vec<(CoalescedPartitionEntry, PartitionOrderGuard)> =
            Vec::with_capacity(same_leader_entries.len());
        for entry in same_leader_entries {
            let key = (entry.topic.clone(), entry.partition);
            match this.try_begin_order_for_leader(&key, leader) {
                Ok(order_guard) => ready.push((entry, order_guard)),
                Err(order) => {
                    let weak = Arc::downgrade(&this);
                    tokio::spawn(async move {
                        Self::wait_order_then_requeue(weak, entry, order).await;
                    });
                }
            }
        }
        if ready.is_empty() {
            drop(permit);
            return;
        }

        let batches: Vec<PartitionProduceBatch> = ready
            .iter()
            .map(|(e, _)| PartitionProduceBatch {
                topic: e.topic.clone(),
                partition: e.partition,
                compression: this.compression,
                records: e
                    .items
                    .iter()
                    .map(|i| ProduceRecord {
                        key: Some(i.record.key.clone()),
                        value: Some(i.record.value.clone()),
                        headers: i.record.headers.clone(),
                        timestamp_ms: i.record.timestamp_ms,
                    })
                    .collect(),
            })
            .collect();
        let deadlines: Vec<Option<tokio::time::Instant>> = ready
            .iter()
            .map(|(e, _)| {
                Some(tokio::time::Instant::from_std(
                    e.earliest_enqueue + this.write_timeout,
                ))
            })
            .collect();

        // Issue a SINGLE leader-pinned wire attempt and KEEP each partition's FIFO worker held
        // until the broker response settles (never releasing on socket flush before the response),
        // so a later write on the same partition can never commit before a retry or split tail.
        let produce_close_rx = this.close_tx.subscribe();
        let outcomes = this
            .inner
            .produce_multi_on_leader_once_detailed(
                leader,
                batches,
                deadlines,
                Some(produce_close_rx),
            )
            .await;

        let is_closed = this.closed.load(Ordering::SeqCst) || *close_rx.borrow();
        let mut retriable: Vec<(
            CoalescedPartitionEntry,
            PartitionOrderGuard,
            KafkaClientError,
        )> = Vec::new();
        let mut release_after: Vec<(String, i32)> = Vec::new();

        for ((mut entry, order_guard), outcome) in ready.into_iter().zip(outcomes) {
            this.settle_acked_chunks(
                &mut entry.items,
                &outcome.acked_chunks,
                outcome.unacked_start,
            );
            match outcome.err {
                None => {
                    let key = (entry.topic, entry.partition);
                    drop(order_guard);
                    release_after.push(key);
                }
                Some(_) if entry.items.is_empty() => {
                    let key = (entry.topic, entry.partition);
                    drop(order_guard);
                    release_after.push(key);
                }
                Some(_) if is_closed => {
                    let key = (entry.topic, entry.partition);
                    this.fail_items_with_err(entry.items, ProducerError::Closed);
                    drop(order_guard);
                    release_after.push(key);
                }
                Some(KafkaClientError::Broker(ResponseError::MessageTooLarge)) => {
                    let key = (entry.topic, entry.partition);
                    let uncomp: usize = entry
                        .items
                        .iter()
                        .map(|i| i.record.key.len() + i.record.value.len())
                        .sum();
                    this.fail_items_with_err(
                        entry.items,
                        ProducerError::MessageTooLargeDetail {
                            uncompressed_bytes: uncomp,
                            compressed_bytes: Some(uncomp),
                        },
                    );
                    drop(order_guard);
                    release_after.push(key);
                }
                Some(KafkaClientError::Broker(ResponseError::UnknownTopicOrPartition)) => {
                    let unknown_limit = this.write_timeout.min(Duration::from_secs(2));
                    if entry.earliest_enqueue.elapsed() >= unknown_limit {
                        let key = (entry.topic, entry.partition);
                        this.fail_items_with_err(
                            entry.items,
                            ProducerError::Broker(ResponseError::UnknownTopicOrPartition),
                        );
                        drop(order_guard);
                        release_after.push(key);
                    } else {
                        order_guard.mark_retrying();
                        retriable.push((
                            entry,
                            order_guard,
                            KafkaClientError::Broker(ResponseError::UnknownTopicOrPartition),
                        ));
                    }
                }
                Some(_err) if entry.earliest_enqueue.elapsed() >= this.write_timeout => {
                    let key = (entry.topic.clone(), entry.partition);
                    this.drain_partition_with_err(
                        &entry.topic,
                        entry.partition,
                        ProducerError::RecordTimeout,
                    );
                    this.fail_items_with_err(entry.items, ProducerError::RecordTimeout);
                    drop(order_guard);
                    release_after.push(key);
                }
                Some(err) if !Self::is_retriable_kafka_err(&err) => {
                    let key = (entry.topic, entry.partition);
                    this.fail_items_with_err(entry.items, err.into());
                    drop(order_guard);
                    release_after.push(key);
                }
                Some(err) => {
                    order_guard.mark_retrying();
                    retriable.push((entry, order_guard, err));
                }
            }
        }

        // Release only settled/terminally-failed partitions; retriable partitions keep their
        // `worker_active` ownership through `retry_partition_batch` so later writes cannot overtake.
        for (topic, partition) in release_after.drain(..) {
            this.release_or_continue_partition_worker(topic, partition);
        }
        drop(permit);

        // Each retrying partition schedules its own wire attempts against its destination broker's
        // semaphore (NEVER sharing a single permit across N concurrent retry requests!).
        for (entry, order_guard, err) in retriable {
            let this_spawn = Arc::clone(&this);
            tokio::spawn(async move {
                this_spawn
                    .retry_partition_batch(entry, order_guard, leader, err)
                    .await;
            });
        }
    }

    async fn retry_partition_batch(
        self: Arc<Self>,
        entry: CoalescedPartitionEntry,
        order_guard: PartitionOrderGuard,
        mut attempted_leader: Option<i32>,
        initial_err: KafkaClientError,
    ) {
        let topic = entry.topic;
        let partition = entry.partition;
        let mut items = entry.items;
        let earliest_enqueue = entry.earliest_enqueue;
        let dial_requires_metadata_min_age = |e: &KafkaClientError| {
            super::kgo_retry::is_any_dial_err(e) && !super::kgo_retry::is_retryable_broker_err(e)
        };
        let classify_err = |e: &KafkaClientError| -> (bool, bool) {
            let is_unknown_tp = matches!(
                e,
                KafkaClientError::Broker(ResponseError::UnknownTopicOrPartition)
            );
            let is_leader_or_io = matches!(
                e,
                KafkaClientError::Broker(
                    ResponseError::NotLeaderOrFollower
                        | ResponseError::LeaderNotAvailable
                        | ResponseError::UnknownTopicOrPartition
                        | ResponseError::BrokerNotAvailable
                        | ResponseError::ReplicaNotAvailable
                        | ResponseError::FencedLeaderEpoch
                        | ResponseError::UnknownLeaderEpoch
                        | ResponseError::NotController
                ) | KafkaClientError::Io(_)
                    | KafkaClientError::ConnectionClosed
                    | KafkaClientError::ChosenBrokerDead
                    | KafkaClientError::ConnectTimeout { .. }
                    | KafkaClientError::RequestTimeout(_)
                    | KafkaClientError::UnknownBroker
                    | KafkaClientError::FirstReadEof(_)
            );
            (
                is_unknown_tp,
                is_leader_or_io || dial_requires_metadata_min_age(e),
            )
        };
        let (mut is_unknown_tp, mut is_leader_or_io) = classify_err(&initial_err);
        let mut respect_metadata_min_age = dial_requires_metadata_min_age(&initial_err);
        let mut last_err: ProducerError = initial_err.into();
        let mut retry_backoff = Duration::from_millis(25);
        let mut close_rx = self.close_tx.subscribe();

        loop {
            if self.closed.load(Ordering::SeqCst) || *close_rx.borrow() {
                last_err = ProducerError::Closed;
                break;
            }

            // Wait until this retrying batch is the head of its partition (holding ZERO broker permits).
            if let Some(stop) = self
                .wait_for_head(&order_guard, &topic, partition, earliest_enqueue)
                .await
            {
                last_err = stop;
                break;
            }

            if is_unknown_tp {
                let unknown_limit = self.write_timeout.min(Duration::from_secs(2));
                if earliest_enqueue.elapsed() >= unknown_limit {
                    last_err = ProducerError::Broker(ResponseError::UnknownTopicOrPartition);
                    break;
                }
            }

            if is_leader_or_io {
                let meta_deadline = if is_unknown_tp {
                    earliest_enqueue + self.write_timeout.min(Duration::from_secs(2))
                } else {
                    earliest_enqueue + self.write_timeout
                };
                if Instant::now() >= meta_deadline {
                    if !is_unknown_tp {
                        last_err = ProducerError::RecordTimeout;
                        self.drain_partition_with_err(
                            &topic,
                            partition,
                            ProducerError::RecordTimeout,
                        );
                    }
                    break;
                }
                let meta_fut = self.refresh_producer_metadata(
                    &topic,
                    respect_metadata_min_age.then_some((partition, attempted_leader)),
                );
                tokio::pin!(meta_fut);
                let closed_during_meta = tokio::select! {
                    biased;
                    _ = &mut meta_fut => false,
                    () = async { let _ = close_rx.wait_for(|c| *c).await; } => true,
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(meta_deadline)) => false,
                };
                if closed_during_meta {
                    last_err = ProducerError::Closed;
                    break;
                }
                if is_unknown_tp
                    && earliest_enqueue.elapsed() >= self.write_timeout.min(Duration::from_secs(2))
                {
                    last_err = ProducerError::Broker(ResponseError::UnknownTopicOrPartition);
                    break;
                }
            } else {
                // Backoff sleep for non-leader retriable errors (holding ZERO broker permits).
                let remaining = self
                    .write_timeout
                    .saturating_sub(earliest_enqueue.elapsed());
                if remaining.is_zero() {
                    last_err = ProducerError::RecordTimeout;
                    self.drain_partition_with_err(&topic, partition, ProducerError::RecordTimeout);
                    break;
                }
                let sleep_for = retry_backoff.min(remaining);
                let closed_during_sleep = tokio::select! {
                    biased;
                    () = async { let _ = close_rx.wait_for(|c| *c).await; } => true,
                    _ = tokio::time::sleep(sleep_for) => false,
                };
                if closed_during_sleep {
                    last_err = ProducerError::Closed;
                    break;
                }
            }

            if self.closed.load(Ordering::SeqCst) || *close_rx.borrow() {
                last_err = ProducerError::Closed;
                break;
            }
            if earliest_enqueue.elapsed() >= self.write_timeout {
                if !is_unknown_tp {
                    last_err = ProducerError::RecordTimeout;
                    self.drain_partition_with_err(&topic, partition, ProducerError::RecordTimeout);
                }
                break;
            }

            // Acquire 1 permit bound strictly to the destination broker. If the cached leader
            // changes while waiting for broker A's permit, drop A's permit and acquire B's permit
            // (refreshing off-permit if invalidated) BEFORE sending any wire frame.
            let deadline = earliest_enqueue + self.write_timeout;
            let mut target_leader = self.inner.cached_partition_leader_node(&topic, partition);
            if target_leader.is_none() && !is_leader_or_io {
                let meta_fut = self.refresh_producer_metadata(&topic, None);
                tokio::pin!(meta_fut);
                let closed_during_meta = tokio::select! {
                    biased;
                    _ = &mut meta_fut => false,
                    () = async { let _ = close_rx.wait_for(|c| *c).await; } => true,
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => false,
                };
                if closed_during_meta {
                    last_err = ProducerError::Closed;
                    break;
                }
                if earliest_enqueue.elapsed() >= self.write_timeout {
                    if !is_unknown_tp {
                        last_err = ProducerError::RecordTimeout;
                        self.drain_partition_with_err(
                            &topic,
                            partition,
                            ProducerError::RecordTimeout,
                        );
                    }
                    break;
                }
                target_leader = self.inner.cached_partition_leader_node(&topic, partition);
            }

            let mut acquired_permit: Option<tokio::sync::OwnedSemaphorePermit> = None;
            loop {
                if self.closed.load(Ordering::SeqCst) || *close_rx.borrow() {
                    last_err = ProducerError::Closed;
                    break;
                }
                if earliest_enqueue.elapsed() >= self.write_timeout {
                    if !is_unknown_tp {
                        last_err = ProducerError::RecordTimeout;
                        self.drain_partition_with_err(
                            &topic,
                            partition,
                            ProducerError::RecordTimeout,
                        );
                    }
                    break;
                }
                let sem = self.broker_sem(target_leader);
                let p = tokio::select! {
                    biased;
                    res = sem.clone().acquire_owned() => match res {
                        Ok(p) => p,
                        Err(_) => {
                            last_err = ProducerError::Closed;
                            break;
                        }
                    },
                    () = async { let _ = close_rx.wait_for(|c| *c).await; } => {
                        last_err = ProducerError::Closed;
                        break;
                    }
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                        if !is_unknown_tp {
                            last_err = ProducerError::RecordTimeout;
                            self.drain_partition_with_err(
                                &topic,
                                partition,
                                ProducerError::RecordTimeout,
                            );
                        }
                        break;
                    }
                };
                let current_leader = self.inner.cached_partition_leader_node(&topic, partition);
                if current_leader == target_leader {
                    acquired_permit = Some(p);
                    break;
                }
                // Leader moved while waiting for permit -> drop old broker's permit immediately!
                drop(p);
                if current_leader.is_none() {
                    let meta_fut = self.refresh_producer_metadata(&topic, None);
                    tokio::pin!(meta_fut);
                    let closed_during_meta = tokio::select! {
                        biased;
                        _ = &mut meta_fut => false,
                        () = async { let _ = close_rx.wait_for(|c| *c).await; } => true,
                        _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => false,
                    };
                    if closed_during_meta {
                        last_err = ProducerError::Closed;
                        break;
                    }
                    target_leader = self.inner.cached_partition_leader_node(&topic, partition);
                } else {
                    target_leader = current_leader;
                }
            }
            let Some(permit) = acquired_permit else {
                break;
            };

            if self.closed.load(Ordering::SeqCst) || *close_rx.borrow() {
                drop(permit);
                last_err = ProducerError::Closed;
                break;
            }
            if earliest_enqueue.elapsed() >= self.write_timeout {
                drop(permit);
                if !is_unknown_tp {
                    last_err = ProducerError::RecordTimeout;
                    self.drain_partition_with_err(&topic, partition, ProducerError::RecordTimeout);
                }
                break;
            }

            let records: Vec<ProduceRecord> = items
                .iter()
                .map(|i| ProduceRecord {
                    key: Some(i.record.key.clone()),
                    value: Some(i.record.value.clone()),
                    headers: i.record.headers.clone(),
                    timestamp_ms: i.record.timestamp_ms,
                })
                .collect();

            attempted_leader = target_leader;
            let outcome = self
                .inner
                .produce_single_on_leader_once_detailed(
                    target_leader,
                    PartitionProduceBatch {
                        topic: topic.clone(),
                        partition,
                        compression: self.compression,
                        records,
                    },
                    Some(tokio::time::Instant::from_std(deadline)),
                    Some(self.close_tx.subscribe()),
                )
                .await;
            drop(permit);

            self.settle_acked_chunks(&mut items, &outcome.acked_chunks, outcome.unacked_start);

            match outcome.err {
                None => {
                    drop(order_guard);
                    self.release_or_continue_partition_worker(topic, partition);
                    return;
                }
                Some(_) if items.is_empty() => {
                    drop(order_guard);
                    self.release_or_continue_partition_worker(topic, partition);
                    return;
                }
                Some(_) if self.closed.load(Ordering::SeqCst) || *close_rx.borrow() => {
                    last_err = ProducerError::Closed;
                    break;
                }
                Some(KafkaClientError::Broker(ResponseError::MessageTooLarge)) => {
                    let uncomp: usize = items
                        .iter()
                        .map(|i| i.record.key.len() + i.record.value.len())
                        .sum();
                    last_err = ProducerError::MessageTooLargeDetail {
                        uncompressed_bytes: uncomp,
                        compressed_bytes: Some(uncomp),
                    };
                    break;
                }
                Some(KafkaClientError::Broker(ResponseError::UnknownTopicOrPartition)) => {
                    is_unknown_tp = true;
                    is_leader_or_io = true;
                    respect_metadata_min_age = false;
                    last_err = ProducerError::Broker(ResponseError::UnknownTopicOrPartition);
                    retry_backoff = (retry_backoff * 2).min(Duration::from_millis(250));
                    let remaining = self
                        .write_timeout
                        .saturating_sub(earliest_enqueue.elapsed());
                    if earliest_enqueue.elapsed() >= self.write_timeout.min(Duration::from_secs(2))
                        || remaining.is_zero()
                    {
                        break;
                    }
                    let closed_wait = tokio::select! {
                        biased;
                        () = async { let _ = close_rx.wait_for(|c| *c).await; } => true,
                        _ = tokio::time::sleep(retry_backoff.min(remaining)) => false,
                    };
                    if closed_wait {
                        last_err = ProducerError::Closed;
                        break;
                    }
                }
                Some(err) => {
                    let retriable = Self::is_retriable_kafka_err(&err);
                    let (u, l) = classify_err(&err);
                    is_unknown_tp = u;
                    is_leader_or_io = l;
                    respect_metadata_min_age = dial_requires_metadata_min_age(&err);
                    last_err = err.into();
                    if !retriable {
                        break;
                    }
                    if earliest_enqueue.elapsed() >= self.write_timeout {
                        last_err = ProducerError::RecordTimeout;
                        self.drain_partition_with_err(
                            &topic,
                            partition,
                            ProducerError::RecordTimeout,
                        );
                        break;
                    }
                    retry_backoff = Duration::from_millis(25);
                }
            }
        }

        for mut item in items.drain(..) {
            let bytes = Self::record_buf_bytes(&item.record);
            self.buffered_bytes.fetch_sub(bytes, Ordering::SeqCst);
            self.buffered_records.fetch_sub(1, Ordering::SeqCst);
            self.update_buffered_gauges();
            item.record.offset = -1;
            (item.on_done)(item.record, Err(last_err.clone()));
        }
        drop(order_guard);
        self.release_or_continue_partition_worker(topic, partition);
    }

    fn split_partition_sub_batches(&self, items: Vec<QueuedItem>) -> Vec<Vec<QueuedItem>> {
        let max_batch_bytes = self.batch_max_bytes.load(Ordering::Relaxed);
        let mut valid_items = Vec::with_capacity(items.len());
        for mut item in items {
            let rec_bytes = item.record.key.len() + item.record.value.len();
            if rec_bytes > max_batch_bytes {
                let bytes = Self::record_buf_bytes(&item.record);
                self.buffered_bytes.fetch_sub(bytes, Ordering::SeqCst);
                self.buffered_records.fetch_sub(1, Ordering::SeqCst);
                self.update_buffered_gauges();
                item.record.offset = -1;
                (item.on_done)(
                    item.record,
                    Err(ProducerError::MessageTooLargeDetail {
                        uncompressed_bytes: rec_bytes,
                        compressed_bytes: None,
                    }),
                );
            } else {
                valid_items.push(item);
            }
        }
        if valid_items.is_empty() {
            return Vec::new();
        }

        // Split into sub-batches that fit within PRODUCER_BATCH_MAX_BYTES (matching kgo ProducerBatchMaxBytes).
        let mut sub_batches: Vec<Vec<QueuedItem>> = Vec::new();
        let mut curr_batch: Vec<QueuedItem> = Vec::new();
        let mut curr_bytes: usize = Self::RECORD_BATCH_V2_OVERHEAD;
        for item in valid_items {
            let rec_wire = Self::v2_record_wire_bytes(&item.record, curr_batch.len() as i32);
            if !curr_batch.is_empty() && curr_bytes + rec_wire > max_batch_bytes {
                sub_batches.push(curr_batch);
                curr_batch = Vec::new();
                curr_bytes =
                    Self::RECORD_BATCH_V2_OVERHEAD + Self::v2_record_wire_bytes(&item.record, 0);
                curr_batch.push(item);
            } else {
                curr_bytes += rec_wire;
                curr_batch.push(item);
            }
        }
        if !curr_batch.is_empty() {
            sub_batches.push(curr_batch);
        }
        sub_batches
    }

    const RECORD_BATCH_V2_OVERHEAD: usize = 61;

    fn varint_len(mut v: u64) -> usize {
        let mut len = 1;
        while v >= 0x80 {
            v >>= 7;
            len += 1;
        }
        len
    }

    fn zigzag_varint_len(v: i64) -> usize {
        let z = ((v << 1) ^ (v >> 63)) as u64;
        Self::varint_len(z)
    }

    fn v2_record_wire_bytes(record: &WriterRecord, offset_delta: i32) -> usize {
        let key_len = record.key.len();
        let val_len = record.value.len();
        let mut headers_bytes = Self::zigzag_varint_len(record.headers.len() as i64);
        for (hk, hv) in &record.headers {
            headers_bytes += Self::zigzag_varint_len(hk.len() as i64)
                + hk.len()
                + Self::zigzag_varint_len(hv.len() as i64)
                + hv.len();
        }
        let body_len = 1 // attributes
            + 5 // conservative timestampDelta varlong
            + Self::zigzag_varint_len(offset_delta as i64)
            + Self::zigzag_varint_len(key_len as i64)
            + key_len
            + Self::zigzag_varint_len(val_len as i64)
            + val_len
            + headers_bytes;
        Self::zigzag_varint_len(body_len as i64) + body_len
    }

    /// Drains and fails all queued buffered records belonging to `(topic, partition)`,
    /// matching franz-go per-partition `recBuf` timeout draining.
    fn drain_partition_with_err(self: &Arc<Self>, topic: &str, partition: i32, err: ProducerError) {
        let mut same_partition_items = Vec::new();
        {
            let mut q = self.queue.lock();
            let mut remaining = VecDeque::with_capacity(q.len());
            for item in q.drain(..) {
                if item.record.topic == topic && item.record.partition == partition {
                    same_partition_items.push(item);
                } else {
                    remaining.push_back(item);
                }
            }
            *q = remaining;
        }
        {
            let mut pqs = self.partition_queues.lock();
            if let Some(pq) = pqs.get_mut(&(topic.to_string(), partition)) {
                for items in pq.batches.drain(..) {
                    same_partition_items.extend(items);
                }
            }
        }
        let mut removed_from_sink = 0usize;
        {
            let mut sinks = self.broker_sinks.lock();
            for sink in sinks.values_mut() {
                let mut kept = Vec::with_capacity(sink.pending.len());
                for entry in sink.pending.drain(..) {
                    if entry.topic == topic && entry.partition == partition {
                        removed_from_sink += 1;
                        same_partition_items.extend(entry.items);
                    } else {
                        kept.push(entry);
                    }
                }
                sink.pending = kept;
            }
        }
        self.fail_items_with_err(same_partition_items, err);
        if removed_from_sink > 0 && !self.closed.load(Ordering::SeqCst) {
            self.release_or_continue_partition_worker(topic.to_string(), partition);
        }
    }
    fn update_buffered_gauges(&self) {
        let bytes = self.buffered_bytes.load(Ordering::SeqCst);
        let records = self.buffered_records.load(Ordering::SeqCst);
        if let Some(ref m) = self.extended_metrics {
            m.buffered_produce_bytes.set(bytes as f64);
            m.buffered_produce_records_total.set(records as f64);
        }
        if let Some(ref k) = self.kprom_metrics {
            k.set_buffered_produce(records, bytes);
        }
    }
}

impl KafkaWriterClient {
    fn prepare_enqueued_item(
        &self,
        mut record: WriterRecord,
        on_done: ProduceCallback,
    ) -> Option<QueuedItem> {
        if record.topic.is_empty() {
            if let Some(ref t) = self.default_topic {
                record.topic = t.clone();
            }
        }
        if record.topic.is_empty() {
            record.offset = -1;
            (on_done)(
                record,
                Err(ProducerError::Other("missing topic".to_string())),
            );
            return None;
        }
        if record.partition < 0 {
            record.offset = -1;
            (on_done)(
                record,
                Err(ProducerError::Other(
                    "invalid record partitioning choice".to_string(),
                )),
            );
            return None;
        }

        // Go `newSampledOnlyTracer()`: on enqueue, if the active trace context is sampled,
        // propagate W3C `traceparent` / `tracestate` unconditionally in O(1); when global
        // tracing is enabled, mint a child producer span context and export on completion if
        // an exporter is configured (no unconditional SpanRecorder retention).
        let active_tc = mimir_common::tracing::current_trace_context();
        let on_done: ProduceCallback = if let Some(tc) =
            active_tc.filter(mimir_common::tracing::TraceContext::is_sampled)
        {
            record.headers.retain(|(k, _)| {
                !k.eq_ignore_ascii_case("traceparent") && !k.eq_ignore_ascii_case("tracestate")
            });
            let (prod_ctx, parent_span_id, export_target) = self.with_active_tracing(|rt| {
                let (prod_ctx, parent_span_id, tracing_enabled) =
                    mimir_common::tracing::start_kafka_sampled_span_context_with_runtime(rt, &tc);
                let export_target = if tracing_enabled {
                    rt.filter(|r| r.exporter.is_some()).cloned()
                } else {
                    None
                };
                (prod_ctx, parent_span_id, export_target)
            });
            SampledOnlyPropagator.inject_trace_context(Some(&prod_ctx), &mut record.headers);
            if let Some(rt) = export_target {
                let start_ns = mimir_common::tracing::now_unix_nanos();
                Box::new(move |rec, res| {
                    mimir_common::tracing::export_span_with_runtime(
                        &rt,
                        mimir_common::tracing::ExportedSpan {
                            service_name: rt.service_name.clone(),
                            trace_id: prod_ctx.trace_id,
                            span_id: prod_ctx.span_id,
                            parent_span_id,
                            name: format!("{} publish", rec.topic),
                            kind: 4, // OTLP SPAN_KIND_PRODUCER
                            start_time_unix_nano: start_ns,
                            end_time_unix_nano: mimir_common::tracing::now_unix_nanos(),
                            attributes: vec![
                                mimir_common::tracing::SpanAttribute {
                                    key: "messaging.system".to_string(),
                                    value: mimir_common::tracing::SpanAttrValue::String(
                                        "kafka".to_string(),
                                    ),
                                },
                                mimir_common::tracing::SpanAttribute {
                                    key: "messaging.destination.name".to_string(),
                                    value: mimir_common::tracing::SpanAttrValue::String(
                                        rec.topic.clone(),
                                    ),
                                },
                                mimir_common::tracing::SpanAttribute {
                                    key: "messaging.kafka.destination.partition".to_string(),
                                    value: mimir_common::tracing::SpanAttrValue::Int(
                                        rec.partition as i64,
                                    ),
                                },
                            ],
                            status_error: res.is_err(),
                        },
                    );
                    on_done(rec, res);
                })
            } else {
                on_done
            }
        } else {
            on_done
        };
        Some(QueuedItem {
            record,
            enqueued_at: Instant::now(),
            on_done,
        })
    }
}

impl KafkaProducerClient for KafkaWriterClient {
    fn produce(&self, record: WriterRecord, on_done: ProduceCallback) {
        self.produce_batch(vec![(record, on_done)]);
    }

    fn produce_batch(&self, items: Vec<(WriterRecord, ProduceCallback)>) {
        if items.is_empty() {
            return;
        }
        let prepared: Vec<QueuedItem> = items
            .into_iter()
            .filter_map(|(record, on_done)| self.prepare_enqueued_item(record, on_done))
            .collect();
        if prepared.is_empty() {
            return;
        }
        let mut q = self.queue.lock();
        if self.closed.load(Ordering::SeqCst) {
            drop(q);
            for item in prepared {
                (item.on_done)(item.record, Err(ProducerError::Closed));
            }
            return;
        }
        let mut total_bytes = 0i64;
        let count = prepared.len() as i64;
        for item in prepared {
            total_bytes += Self::record_buf_bytes(&item.record);
            q.push_back(item);
        }
        self.buffered_bytes.fetch_add(total_bytes, Ordering::SeqCst);
        self.buffered_records.fetch_add(count, Ordering::SeqCst);
        self.update_buffered_gauges();
        drop(q);
        self.notify.notify_one();
    }

    fn buffered_produce_bytes(&self) -> i64 {
        self.buffered_bytes.load(Ordering::SeqCst)
    }

    fn buffered_produce_records(&self) -> i64 {
        self.buffered_records.load(Ordering::SeqCst)
    }

    fn close(&self) {
        self.drain_closed();
    }
}

impl Drop for KafkaWriterClient {
    fn drop(&mut self) {
        self.drain_closed();
    }
}

/// Sliding-window Prometheus Summary collector for `buffered_produce_bytes_distribution`.
#[derive(Clone)]
pub struct SlidingWindowSummary {
    desc: Desc,
    max_age: Duration,
    objectives: Vec<f64>,
    state: Arc<SyncMutex<SummaryState>>,
}

struct SummaryState {
    samples: VecDeque<(Instant, f64)>,
    count: u64,
    sum: f64,
}

impl SlidingWindowSummary {
    pub fn new(name: &str, help: &str, objectives: Vec<f64>, max_age: Duration) -> Self {
        let desc = Desc::new(
            name.to_string(),
            help.to_string(),
            Vec::new(),
            HashMap::new(),
        )
        .expect("valid summary desc");
        Self {
            desc,
            max_age,
            objectives,
            state: Arc::new(SyncMutex::new(SummaryState {
                samples: VecDeque::new(),
                count: 0,
                sum: 0.0,
            })),
        }
    }

    pub fn observe(&self, v: f64) {
        let now = Instant::now();
        let mut guard = self.state.lock();
        guard.samples.push_back((now, v));
        guard.count += 1;
        guard.sum += v;
        while let Some(&(ts, _)) = guard.samples.front() {
            if now.duration_since(ts) > self.max_age {
                guard.samples.pop_front();
            } else {
                break;
            }
        }
    }
}

impl Collector for SlidingWindowSummary {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let now = Instant::now();
        let mut guard = self.state.lock();
        while let Some(&(ts, _)) = guard.samples.front() {
            if now.duration_since(ts) > self.max_age {
                guard.samples.pop_front();
            } else {
                break;
            }
        }
        let mut vals: Vec<f64> = guard.samples.iter().map(|&(_, v)| v).collect();
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let mut quantiles = Vec::with_capacity(self.objectives.len());
        for &q in &self.objectives {
            let val = if vals.is_empty() {
                f64::NAN
            } else {
                let idx = ((q * (vals.len() - 1) as f64).round() as usize).min(vals.len() - 1);
                vals[idx]
            };
            let mut pq = Quantile::new();
            pq.set_quantile(q);
            pq.set_value(val);
            quantiles.push(pq);
        }

        let mut summary = ProtoSummary::new();
        summary.set_sample_count(guard.count);
        summary.set_sample_sum(guard.sum);
        summary.set_quantile(quantiles.into());

        let mut metric = ProtoMetric::new();
        metric.set_summary(summary);

        let mut mf = MetricFamily::new();
        mf.set_name(self.desc.fq_name.clone());
        mf.set_help(self.desc.help.clone());
        mf.set_field_type(MetricType::SUMMARY);
        mf.set_metric(vec![metric].into());
        vec![mf]
    }
}

/// High-level KafkaProducer wrapping `KafkaProducerClient` with buffer-limit enforcement,
/// context circuit-breaking, timestamp validation, and metrics.
///
/// Ported from `KafkaProducer` in `pkg/storage/ingest/writer_client.go`.
pub struct KafkaProducer {
    client: Arc<dyn KafkaProducerClient>,
    closed: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    buffered_bytes: Arc<AtomicI64>,
    max_buffered_bytes: i64,

    buffered_produce_bytes: SlidingWindowSummary,
    buffered_produce_bytes_limit: Gauge,
    produce_records_enqueued_total: Counter,
    produce_records_failed_total: CounterVec,
    produce_records_enqueue_duration: SingleHistogram,
    produce_remaining_deadline: SingleHistogram,
}

impl KafkaProducer {
    pub fn new(
        client: Arc<dyn KafkaProducerClient>,
        max_buffered_bytes: i64,
        registry: Option<&Registry>,
    ) -> Arc<Self> {
        Self::new_with_prefix(client, max_buffered_bytes, "", registry)
    }

    pub fn new_with_prefix(
        client: Arc<dyn KafkaProducerClient>,
        max_buffered_bytes: i64,
        prefix: &str,
        registry: Option<&Registry>,
    ) -> Arc<Self> {
        let buffered_produce_bytes = SlidingWindowSummary::new(
            &format!("{prefix}buffered_produce_bytes_distribution"),
            "The buffered produce records in bytes. Quantile buckets keep track of buffered records size over the last 60s.",
            vec![0.5, 0.99, 1.0],
            Duration::from_secs(60),
        );
        let buffered_produce_bytes_limit = Gauge::with_opts(Opts::new(
            format!("{prefix}buffered_produce_bytes_limit"),
            "The bytes limit on buffered produce records. Produce requests fail once this limit is reached.",
        ))
        .expect("valid metric");
        let produce_records_enqueued_total = Counter::with_opts(Opts::new(
            format!("{prefix}produce_records_enqueued_total"),
            "Total number of Kafka records enqueued to be sent to the Kafka backend (includes records that fail to be successfully sent to the Kafka backend).",
        ))
        .expect("valid metric");
        let produce_records_failed_total = CounterVec::new(
            Opts::new(
                format!("{prefix}produce_records_failed_total"),
                "Total number of Kafka records that failed to be sent to the Kafka backend.",
            ),
            &["reason"],
        )
        .expect("valid metric");
        let produce_records_enqueue_duration = SingleHistogram::new(
            HistogramOpts::new(
                format!("{prefix}produce_records_enqueue_duration_seconds"),
                "How long it takes to enqueue produced Kafka records in the client, appending them to the batches that will sent to the Kafka backend (in seconds).",
            )
            .buckets(DEF_BUCKETS.to_vec())
            .native(1.1, 100, Duration::from_secs(3600)),
        )
        .expect("valid metric");
        let produce_remaining_deadline = SingleHistogram::new(
            HistogramOpts::new(
                format!("{prefix}produce_remaining_deadline_seconds"),
                "The remaining deadline (in seconds) when records are requested to be produced.",
            )
            .buckets(DEF_BUCKETS.to_vec())
            .native(1.1, 100, Duration::from_secs(3600)),
        )
        .expect("valid metric");

        if let Some(reg) = registry {
            let _ = reg.register(Box::new(buffered_produce_bytes.clone()));
            let _ = reg.register(Box::new(buffered_produce_bytes_limit.clone()));
            let _ = reg.register(Box::new(produce_records_enqueued_total.clone()));
            let _ = reg.register(Box::new(produce_records_failed_total.clone()));
            let _ = reg.register(Box::new(produce_records_enqueue_duration.clone()));
            let _ = reg.register(Box::new(produce_remaining_deadline.clone()));
        }

        buffered_produce_bytes_limit.set(max_buffered_bytes as f64);

        let producer = Arc::new(Self {
            client,
            closed: Arc::new(AtomicBool::new(false)),
            stop_notify: Arc::new(Notify::new()),
            buffered_bytes: Arc::new(AtomicI64::new(0)),
            max_buffered_bytes,
            buffered_produce_bytes,
            buffered_produce_bytes_limit,
            produce_records_enqueued_total,
            produce_records_failed_total,
            produce_records_enqueue_duration,
            produce_remaining_deadline,
        });

        let p_bg = Arc::downgrade(&producer);
        let closed = Arc::clone(&producer.closed);
        let stop_notify = Arc::clone(&producer.stop_notify);
        tokio::spawn(async move {
            Self::update_metrics_loop(p_bg, closed, stop_notify).await;
        });

        producer
    }

    pub fn from_config(
        cfg: &KafkaConfig,
        max_inflight: usize,
        registry: Option<&Registry>,
        opts: KafkaWriterClientOptions,
    ) -> Result<Arc<Self>, KafkaClientError> {
        Self::from_config_with_prefix(cfg, max_inflight, "", registry, opts)
    }

    pub fn from_config_with_prefix(
        cfg: &KafkaConfig,
        max_inflight: usize,
        metrics_prefix: &str,
        registry: Option<&Registry>,
        opts: KafkaWriterClientOptions,
    ) -> Result<Arc<Self>, KafkaClientError> {
        if cfg.backend.eq_ignore_ascii_case("warpstream") {
            return Err(KafkaClientError::Config(
                "kafka backend \"warpstream\" is not supported by mimir-rs".to_string(),
            ));
        }
        let client =
            KafkaWriterClient::new_with_prefix(cfg, max_inflight, metrics_prefix, registry, opts)?;
        Ok(Self::new_with_prefix(
            client,
            cfg.producer_max_buffered_bytes,
            metrics_prefix,
            registry,
        ))
    }

    pub fn client(&self) -> &Arc<dyn KafkaProducerClient> {
        &self.client
    }

    pub fn buffered_bytes_counter(&self) -> i64 {
        self.buffered_bytes.load(Ordering::SeqCst)
    }

    pub fn buffered_produce_bytes_limit(&self) -> f64 {
        self.buffered_produce_bytes_limit.get()
    }

    pub fn buffered_produce_records(&self) -> i64 {
        self.client.buffered_produce_records()
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.stop_notify.notify_waiters();
        self.client.close();
    }

    async fn update_metrics_loop(
        weak: Weak<Self>,
        closed: Arc<AtomicBool>,
        stop_notify: Arc<Notify>,
    ) {
        let mut ticker = tokio::time::interval(Duration::from_millis(250));
        loop {
            tokio::select! {
                _ = stop_notify.notified() => {
                    if closed.load(Ordering::SeqCst) || weak.strong_count() == 0 {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    if closed.load(Ordering::SeqCst) {
                        break;
                    }
                    let Some(this) = weak.upgrade() else {
                        break;
                    };
                    this.buffered_produce_bytes
                        .observe(this.client.buffered_produce_bytes() as f64);
                }
            }
        }
    }

    /// Produces `records` synchronously to Kafka and returns one `ProduceResult` per record.
    pub async fn produce_sync(
        &self,
        ctx: &ProduceContext,
        records: Vec<WriterRecord>,
    ) -> Vec<ProduceResult> {
        if let Some(dl) = ctx.deadline {
            let rem = dl.saturating_duration_since(Instant::now()).as_secs_f64();
            self.produce_remaining_deadline.observe(rem);
        }

        // Circuit-break if context is already done.
        if let Some(cause) = ctx.err() {
            let count = records.len() as f64;
            self.produce_records_enqueued_total.inc_by(count);
            self.produce_records_failed_total
                .with_label_values(&["cancelled-before-producing"])
                .inc_by(count);
            let err = ProducerError::CancelledBeforeProducing(cause);
            return records
                .into_iter()
                .map(|r| ProduceResult {
                    record: r,
                    err: Some(err.clone()),
                })
                .collect();
        }

        // Reject if any record has Timestamp set.
        if records.iter().any(|r| r.timestamp_ms.is_some()) {
            let count = records.len() as f64;
            self.produce_records_enqueued_total.inc_by(count);
            self.produce_records_failed_total
                .with_label_values(&["record-timestamp-set"])
                .inc_by(count);
            return records
                .into_iter()
                .map(|r| ProduceResult {
                    record: r,
                    err: Some(ProducerError::TimestampSet),
                })
                .collect();
        }

        self.produce_records_enqueued_total
            .inc_by(records.len() as f64);

        // All-or-nothing max buffered bytes admission.
        if self.max_buffered_bytes > 0 {
            let batch_bytes: i64 = records.iter().map(|r| r.value.len() as i64).sum();
            let prev = self.buffered_bytes.fetch_add(batch_bytes, Ordering::SeqCst);
            if prev + batch_bytes > self.max_buffered_bytes {
                self.buffered_bytes.fetch_sub(batch_bytes, Ordering::SeqCst);
                self.produce_records_failed_total
                    .with_label_values(&[ProducerError::MaxBuffered.reason()])
                    .inc_by(records.len() as f64);
                return records
                    .into_iter()
                    .map(|r| ProduceResult {
                        record: r,
                        err: Some(ProducerError::MaxBuffered),
                    })
                    .collect();
            }
        }

        if records.is_empty() {
            return Vec::new();
        }

        let partitions: Vec<i32> = records.iter().map(|r| r.partition).collect();
        let remaining = Arc::new(AtomicUsize::new(records.len()));
        let results = Arc::new(SyncMutex::new(Vec::with_capacity(records.len())));
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let done_tx = Arc::new(SyncMutex::new(Some(done_tx)));

        let max_buffered = self.max_buffered_bytes;
        let buffered_bytes_ctr = Arc::clone(&self.buffered_bytes);
        let failed_total = self.produce_records_failed_total.clone();

        let enqueue_start = Instant::now();
        let mut batch: Vec<(WriterRecord, ProduceCallback)> = Vec::with_capacity(records.len());
        for record in records {
            let rem = Arc::clone(&remaining);
            let res_vec = Arc::clone(&results);
            let dtx = Arc::clone(&done_tx);
            let bctr = Arc::clone(&buffered_bytes_ctr);
            let ftotal = failed_total.clone();

            batch.push((
                record,
                Box::new(move |rec, res| {
                    if max_buffered > 0 {
                        bctr.fetch_sub(rec.value.len() as i64, Ordering::SeqCst);
                    }
                    let err_opt = match res {
                        Ok(_) => None,
                        Err(e) => {
                            ftotal.with_label_values(&[e.reason()]).inc();
                            Some(e)
                        }
                    };
                    {
                        let mut guard = res_vec.lock();
                        guard.push(ProduceResult {
                            record: rec,
                            err: err_opt,
                        });
                    }
                    if rem.fetch_sub(1, Ordering::AcqRel) == 1 {
                        if let Some(tx) = dtx.lock().take() {
                            let _ = tx.send(());
                        }
                    }
                }),
            ));
        }
        self.client.produce_batch(batch);
        self.produce_records_enqueue_duration
            .observe(enqueue_start.elapsed().as_secs_f64());

        tokio::select! {
            _ = done_rx => {
                let mut guard = results.lock();
                std::mem::take(&mut *guard)
            }
            cause = ctx.done() => {
                let err = ProducerError::CancelledWhileWaiting(cause);
                partitions
                    .into_iter()
                    .map(|partition| ProduceResult {
                        record: WriterRecord {
                            partition,
                            ..Default::default()
                        },
                        err: Some(err.clone()),
                    })
                    .collect()
            }
        }
    }
}

impl Drop for KafkaProducer {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
        self.stop_notify.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};
    use kafka_protocol::messages::api_versions_response::{ApiVersion, ApiVersionsResponse};
    use kafka_protocol::messages::metadata_response::{
        MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
    };
    use kafka_protocol::messages::produce_response::{
        PartitionProduceResponse, TopicProduceResponse,
    };
    use kafka_protocol::messages::{
        ApiKey, ApiVersionsRequest, BrokerId, MetadataRequest, MetadataResponse, ProduceRequest,
        ProduceResponse, RequestHeader, ResponseHeader, TopicName,
    };
    use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};
    use mimir_config::types::StringSliceCSV;
    use mimir_config::GoDuration;
    use std::collections::HashSet;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn writer_client_retries_unknown_topic_or_partition_past_200ms_during_expansion() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let expanded = Arc::new(AtomicBool::new(false));
        let exp_c = Arc::clone(&expanded);
        let produce_attempts = Arc::new(AtomicUsize::new(0));
        let pa_c = Arc::clone(&produce_attempts);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let exp = Arc::clone(&exp_c);
                let pa = Arc::clone(&pa_c);
                let port = addr.port() as i32;
                tokio::spawn(async move {
                    let (mut rd, mut wr) = stream.into_split();
                    let mut len_buf = [0u8; 4];
                    while rd.read_exact(&mut len_buf).await.is_ok() {
                        let sz = u32::from_be_bytes(len_buf) as usize;
                        let mut payload = vec![0u8; sz];
                        if rd.read_exact(&mut payload).await.is_err() {
                            break;
                        }
                        let mut buf = Bytes::from(payload);
                        let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                        let ver = i16::from_be_bytes([buf[2], buf[3]]);
                        let Ok(api_key) = ApiKey::try_from(key_i16) else {
                            break;
                        };
                        let hdr_ver = match api_key {
                            ApiKey::ApiVersions => ApiVersionsRequest::header_version(ver),
                            ApiKey::Metadata => MetadataRequest::header_version(ver),
                            ApiKey::Produce => ProduceRequest::header_version(ver),
                            _ => break,
                        };
                        let Ok(req_hdr) = RequestHeader::decode(&mut buf, hdr_ver) else {
                            break;
                        };
                        let mut out = BytesMut::new();
                        out.put_u32(0);
                        let mut resp_hdr = ResponseHeader::default();
                        resp_hdr.correlation_id = req_hdr.correlation_id;
                        resp_hdr
                            .encode(&mut out, api_key.response_header_version(ver))
                            .unwrap();

                        match api_key {
                            ApiKey::ApiVersions => {
                                let _ = ApiVersionsRequest::decode(&mut buf, ver);
                                let mut resp = ApiVersionsResponse::default();
                                for (k, mn, mx) in [
                                    (ApiKey::ApiVersions as i16, 0, 3),
                                    (ApiKey::Metadata as i16, 1, 12),
                                    (ApiKey::Produce as i16, 3, 9),
                                ] {
                                    let mut av = ApiVersion::default();
                                    av.api_key = k;
                                    av.min_version = mn;
                                    av.max_version = mx;
                                    resp.api_keys.push(av);
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Metadata => {
                                let _ = MetadataRequest::decode(&mut buf, ver);
                                let mut resp = MetadataResponse::default();
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(0);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = port;
                                resp.brokers.push(b);
                                resp.controller_id = BrokerId(0);

                                let mut mt = MetadataResponseTopic::default();
                                mt.name = Some(TopicName(StrBytes::from_static_str("ingest")));
                                let count = if exp.load(Ordering::SeqCst) { 2 } else { 1 };
                                for pid in 0..count {
                                    let mut mp = MetadataResponsePartition::default();
                                    mp.partition_index = pid;
                                    mp.leader_id = BrokerId(0);
                                    mt.partitions.push(mp);
                                }
                                resp.topics.push(mt);
                                resp.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Produce => {
                                let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        if rp.index == 1 {
                                            pa.fetch_add(1, Ordering::SeqCst);
                                            if exp.load(Ordering::SeqCst) {
                                                pr.error_code = 0;
                                                pr.base_offset = 77;
                                            } else {
                                                pr.error_code =
                                                    ResponseError::UnknownTopicOrPartition.code();
                                            }
                                        }
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            _ => {}
                        }
                        let frame_len = (out.len() - 4) as u32;
                        out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                        if wr.write_all(&out).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest".to_string(),
            write_timeout: GoDuration::from_secs(3),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);

        let client = KafkaWriterClient::new(
            &cfg,
            1,
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: true,
            },
        )
        .unwrap();

        // Simulate partition 1 propagating after 350ms (past the old 200ms cutoff).
        let exp_flip = Arc::clone(&expanded);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(350)).await;
            exp_flip.store(true, Ordering::SeqCst);
        });

        let res = client
            .produce_sync(WriterRecord {
                topic: "ingest".to_string(),
                partition: 1,
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
                ..Default::default()
            })
            .await
            .expect("produce to newly expanded partition must succeed past 200ms");

        assert_eq!(res, 77);
        assert!(produce_attempts.load(Ordering::SeqCst) >= 2);

        client.close();
        srv.abort();
    }

    async fn spawn_multi_partition_mock_kafka(
        num_partitions: i32,
        stall_partition_0_forever: Arc<AtomicBool>,
        produced_partitions: Arc<SyncMutex<Vec<i32>>>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let stall_p0 = Arc::clone(&stall_partition_0_forever);
                let produced = Arc::clone(&produced_partitions);
                let port = addr.port() as i32;
                tokio::spawn(async move {
                    let (mut rd, mut wr) = stream.into_split();
                    let mut len_buf = [0u8; 4];
                    while rd.read_exact(&mut len_buf).await.is_ok() {
                        let sz = u32::from_be_bytes(len_buf) as usize;
                        let mut payload = vec![0u8; sz];
                        if rd.read_exact(&mut payload).await.is_err() {
                            break;
                        }
                        let mut buf = Bytes::from(payload);
                        let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                        let ver = i16::from_be_bytes([buf[2], buf[3]]);
                        let Ok(api_key) = ApiKey::try_from(key_i16) else {
                            break;
                        };
                        let hdr_ver = match api_key {
                            ApiKey::ApiVersions => ApiVersionsRequest::header_version(ver),
                            ApiKey::Metadata => MetadataRequest::header_version(ver),
                            ApiKey::Produce => ProduceRequest::header_version(ver),
                            _ => break,
                        };
                        let Ok(req_hdr) = RequestHeader::decode(&mut buf, hdr_ver) else {
                            break;
                        };
                        let mut out = BytesMut::new();
                        out.put_u32(0);
                        let mut resp_hdr = ResponseHeader::default();
                        resp_hdr.correlation_id = req_hdr.correlation_id;
                        resp_hdr
                            .encode(&mut out, api_key.response_header_version(ver))
                            .unwrap();

                        match api_key {
                            ApiKey::ApiVersions => {
                                let _ = ApiVersionsRequest::decode(&mut buf, ver);
                                let mut resp = ApiVersionsResponse::default();
                                for (k, mn, mx) in [
                                    (ApiKey::ApiVersions as i16, 0, 3),
                                    (ApiKey::Metadata as i16, 1, 12),
                                    (ApiKey::Produce as i16, 3, 9),
                                ] {
                                    let mut av = ApiVersion::default();
                                    av.api_key = k;
                                    av.min_version = mn;
                                    av.max_version = mx;
                                    resp.api_keys.push(av);
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Metadata => {
                                let _ = MetadataRequest::decode(&mut buf, ver);
                                let mut resp = MetadataResponse::default();
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(0);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = port;
                                resp.brokers.push(b);
                                resp.controller_id = BrokerId(0);

                                let mut mt = MetadataResponseTopic::default();
                                mt.name = Some(TopicName(StrBytes::from_static_str("ingest")));
                                for pid in 0..num_partitions {
                                    let mut mp = MetadataResponsePartition::default();
                                    mp.partition_index = pid;
                                    mp.leader_id = BrokerId(0);
                                    mt.partitions.push(mp);
                                }
                                resp.topics.push(mt);
                                resp.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Produce => {
                                let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                let mut should_stall = false;
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        if rp.index == 0 && stall_p0.load(Ordering::SeqCst) {
                                            should_stall = true;
                                        }
                                        produced.lock().push(rp.index);
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        pr.error_code = 0;
                                        pr.base_offset = 100 + rp.index as i64;
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                if should_stall {
                                    // Stall only this partition's Produce response without blocking
                                    // subsequent requests for healthy partitions on the same socket.
                                    continue;
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            _ => {}
                        }
                        let frame_len = (out.len() - 4) as u32;
                        out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                        if wr.write_all(&out).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (addr, srv)
    }

    #[tokio::test]
    async fn w23_csc_01_dispatch_loop_does_not_deadlock_when_batch_spans_more_partitions_than_max_inflight(
    ) {
        // Spawn 4 distinct leader brokers (2 partitions each -> 4 leader groups) with
        // max_inflight_per_broker = 2 (matching franz-go MaxProduceRequestsInflightPerBroker):
        // - All 4 independent brokers must be able to run concurrently without blocking each other.
        // - Sending >2 concurrent batches to a single broker (broker 0) must cap THAT broker at 2
        //   in-flight requests while brokers 1..3 remain unblocked, and all must complete cleanly.
        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        for _ in 0..4 {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(l.local_addr().unwrap());
            listeners.push(l);
        }
        let addrs_arc = Arc::new(addrs.clone());
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let broker_active: Arc<Vec<AtomicUsize>> =
            Arc::new((0..4).map(|_| AtomicUsize::new(0)).collect());
        let broker_max_concurrent: Arc<Vec<AtomicUsize>> =
            Arc::new((0..4).map(|_| AtomicUsize::new(0)).collect());
        let broker_total_produces: Arc<Vec<AtomicUsize>> =
            Arc::new((0..4).map(|_| AtomicUsize::new(0)).collect());
        let mut srvs = Vec::new();

        for (broker_idx, listener) in listeners.into_iter().enumerate() {
            let all_addrs = Arc::clone(&addrs_arc);
            let rx_base = release_rx.clone();
            let active = Arc::clone(&broker_active);
            let max_c = Arc::clone(&broker_max_concurrent);
            let total = Arc::clone(&broker_total_produces);
            srvs.push(tokio::spawn(async move {
                loop {
                    let Ok((sock, _)) = listener.accept().await else {
                        break;
                    };
                    let all_addrs = Arc::clone(&all_addrs);
                    let rx_conn = rx_base.clone();
                    let active = Arc::clone(&active);
                    let max_c = Arc::clone(&max_c);
                    let total = Arc::clone(&total);
                    tokio::spawn(async move {
                        let (mut rd, wr) = sock.into_split();
                        let wr = Arc::new(tokio::sync::Mutex::new(wr));
                        loop {
                            let mut len_buf = [0u8; 4];
                            if rd.read_exact(&mut len_buf).await.is_err() {
                                break;
                            }
                            let len = u32::from_be_bytes(len_buf) as usize;
                            let mut payload = vec![0u8; len];
                            if rd.read_exact(&mut payload).await.is_err() {
                                break;
                            }
                            let mut buf = Bytes::from(payload);
                            let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                            let ver = i16::from_be_bytes([buf[2], buf[3]]);
                            let api_key = ApiKey::try_from(key_i16).unwrap();
                            let req_hdr = RequestHeader::decode(
                                &mut buf,
                                api_key.request_header_version(ver),
                            )
                            .unwrap();
                            let resp_hdr_ver = if api_key == ApiKey::ApiVersions {
                                0
                            } else {
                                api_key.response_header_version(ver)
                            };
                            let mut resp_hdr = ResponseHeader::default();
                            resp_hdr.correlation_id = req_hdr.correlation_id;

                            match api_key {
                                ApiKey::ApiVersions => {
                                    let mut out = BytesMut::new();
                                    out.put_u32(0);
                                    resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();
                                    let mut r = ApiVersionsResponse::default();
                                    for (k, mn, mx) in [
                                        (ApiKey::ApiVersions as i16, 0, 3),
                                        (ApiKey::Metadata as i16, 0, 12),
                                        (ApiKey::Produce as i16, 3, 9),
                                    ] {
                                        let mut av = ApiVersion::default();
                                        av.api_key = k;
                                        av.min_version = mn;
                                        av.max_version = mx;
                                        r.api_keys.push(av);
                                    }
                                    r.encode(&mut out, ver).unwrap();
                                    let frame_len = (out.len() - 4) as u32;
                                    out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                                    if wr.lock().await.write_all(&out).await.is_err() {
                                        break;
                                    }
                                }
                                ApiKey::Metadata => {
                                    let mut out = BytesMut::new();
                                    out.put_u32(0);
                                    resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();
                                    let mut resp = MetadataResponse::default();
                                    for (nid, a) in all_addrs.iter().enumerate() {
                                        let mut b = MetadataResponseBroker::default();
                                        b.node_id = BrokerId(nid as i32);
                                        b.host = StrBytes::from_static_str("127.0.0.1");
                                        b.port = a.port() as i32;
                                        resp.brokers.push(b);
                                    }
                                    resp.controller_id = BrokerId(0);
                                    let mut mt = MetadataResponseTopic::default();
                                    mt.name = Some(TopicName(StrBytes::from_static_str("ingest")));
                                    for pid in 0..16i32 {
                                        let mut mp = MetadataResponsePartition::default();
                                        mp.partition_index = pid;
                                        mp.leader_id = BrokerId(pid % 4);
                                        mt.partitions.push(mp);
                                    }
                                    resp.topics.push(mt);
                                    resp.encode(&mut out, ver).unwrap();
                                    let frame_len = (out.len() - 4) as u32;
                                    out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                                    if wr.lock().await.write_all(&out).await.is_err() {
                                        break;
                                    }
                                }
                                ApiKey::Produce => {
                                    // Read concurrently so pipelined Produce frames on the same TCP
                                    // connection are immediately observed while replies are gated!
                                    let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                    let cur = active[broker_idx].fetch_add(1, Ordering::SeqCst) + 1;
                                    max_c[broker_idx].fetch_max(cur, Ordering::SeqCst);
                                    total[broker_idx].fetch_add(1, Ordering::SeqCst);
                                    let mut rx = rx_conn.clone();
                                    let wr_c = Arc::clone(&wr);
                                    let active_c = Arc::clone(&active);
                                    tokio::spawn(async move {
                                        let _ = rx.wait_for(|v| *v).await;
                                        active_c[broker_idx].fetch_sub(1, Ordering::SeqCst);
                                        let mut out = BytesMut::new();
                                        out.put_u32(0);
                                        resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();
                                        let mut resp = ProduceResponse::default();
                                        for rt in &req.topic_data {
                                            let mut tr = TopicProduceResponse::default();
                                            tr.name = rt.name.clone();
                                            for rp in &rt.partition_data {
                                                assert_eq!(rp.index % 4, broker_idx as i32);
                                                let mut pr = PartitionProduceResponse::default();
                                                pr.index = rp.index;
                                                pr.error_code = 0;
                                                pr.base_offset = 100 + rp.index as i64;
                                                tr.partition_responses.push(pr);
                                            }
                                            resp.responses.push(tr);
                                        }
                                        resp.encode(&mut out, ver).unwrap();
                                        let frame_len = (out.len() - 4) as u32;
                                        out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                                        let _ = wr_c.lock().await.write_all(&out).await;
                                    });
                                }
                                _ => {}
                            }
                        }
                    });
                }
            }));
        }

        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addrs[0].to_string()]),
            topic: "ingest".to_string(),
            write_timeout: GoDuration::from_secs(5),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);

        // max_inflight_per_broker = 2 across 4 distinct leader brokers (8 partitions).
        let client = KafkaWriterClient::new(
            &cfg,
            2,
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: true,
            },
        )
        .unwrap();
        // Force each record on broker 0 into its own sub-batch so 4 frames target broker 0.
        client.set_batch_max_bytes(96);
        client.inner.refresh_metadata(&["ingest"]).await.unwrap();

        // 1. Send across all 4 brokers concurrently (4 partitions, 1 per broker) -> ALL 4
        //    brokers must enter flight simultaneously (no artificial global cap across leaders!).
        let mut futs = Vec::new();
        for p in 0..4 {
            let c = Arc::clone(&client);
            futs.push(tokio::spawn(async move {
                c.produce_sync(WriterRecord {
                    topic: "ingest".to_string(),
                    partition: p,
                    key: Bytes::from(format!("k-{p}")),
                    value: Bytes::from(format!("v-{p}")),
                    ..Default::default()
                })
                .await
                .map(|off| (p, off))
            }));
        }

        let started = Instant::now();
        while (0..4).any(|b| broker_total_produces[b].load(Ordering::SeqCst) == 0) {
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "expected all 4 independent brokers to receive Produce requests concurrently"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // 2. Enqueue 3 more distinct partitions on broker 0 (4, 8, 12) while broker 0 is held:
        //    broker 0 must hit AND cap at max_inflight_per_broker = 2 simultaneous Produce frames!
        for extra in 1..=3 {
            let pid = extra * 4;
            let c = Arc::clone(&client);
            futs.push(tokio::spawn(async move {
                c.produce_sync(WriterRecord {
                    topic: "ingest".to_string(),
                    partition: pid,
                    key: Bytes::from(format!("b0-extra-{extra}")),
                    value: Bytes::from("x".repeat(48)),
                    ..Default::default()
                })
                .await
                .map(|off| (pid, off))
            }));
        }
        let started2 = Instant::now();
        while broker_active[0].load(Ordering::SeqCst) < 2 {
            assert!(
                started2.elapsed() < Duration::from_secs(3),
                "broker 0 never reached 2 concurrent requests"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(
            broker_active[0].load(Ordering::SeqCst),
            2,
            "broker 0 must cap concurrent in-flight frames at max_inflight_per_broker=2"
        );
        assert_eq!(broker_max_concurrent[0].load(Ordering::SeqCst), 2);

        release_tx.send(true).unwrap();

        let results = tokio::time::timeout(Duration::from_secs(4), futures::future::join_all(futs))
            .await
            .expect("multi-broker batch with per-broker max_inflight=2 must not deadlock");
        for r in results {
            let (p, off) = r.unwrap().expect("produce must succeed");
            assert_eq!(off, 100 + p as i64);
        }
        for b in 0..4 {
            assert!(
                broker_max_concurrent[b].load(Ordering::SeqCst) <= 2,
                "broker {b} exceeded per-broker max_inflight=2"
            );
        }
        assert_eq!(client.buffered_produce_bytes(), 0);
        assert_eq!(client.buffered_produce_records(), 0);

        client.close();
        for srv in srvs {
            srv.abort();
        }
    }
    // Distinct partitions on the same broker pipeline concurrently without waiting for another
    // partition's response, while same-partition writes strictly wait for the prior response so
    // a later batch can never commit ahead of an earlier retry or split tail.
    #[tokio::test]
    async fn partition_batches_are_produced_without_waiting_for_the_previous_response() {
        let stall_p0 = Arc::new(AtomicBool::new(true));
        let produced = Arc::new(SyncMutex::new(Vec::new()));
        let (addr, srv) =
            spawn_multi_partition_mock_kafka(2, Arc::clone(&stall_p0), Arc::clone(&produced)).await;
        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest".to_string(),
            write_timeout: GoDuration::from_secs(5),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);
        let client = KafkaWriterClient::new(
            &cfg,
            20,
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: false,
            },
        )
        .unwrap();
        let produce = |partition: i32, i: usize| {
            let c = Arc::clone(&client);
            tokio::spawn(async move {
                c.produce_sync(WriterRecord {
                    topic: "ingest".to_string(),
                    partition,
                    key: Bytes::from(format!("k-{i}")),
                    value: Bytes::from(format!("v-{i}")),
                    ..Default::default()
                })
                .await
            })
        };
        let first_p0 = produce(0, 0);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while produced.lock().is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "first batch never sent"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Enqueue a second p0 batch (must wait for first_p0's response) AND a p1 batch (must
        // pipeline immediately onto the same broker without waiting for stalled p0).
        let second_p0 = produce(0, 1);
        let first_p1 = produce(1, 2);
        let off_p1 = tokio::time::timeout(Duration::from_secs(2), first_p1)
            .await
            .expect("other partition waited for stalled p0")
            .unwrap()
            .expect("p1 produce failed");
        assert_eq!(off_p1, 101);
        assert_eq!(
            *produced.lock(),
            vec![0, 1],
            "p1 must pipeline immediately while second p0 waits for first p0's broker response"
        );
        client.close();
        let _ = first_p0.await;
        let _ = second_p0.await;
        srv.abort();
    }

    /// Mock Kafka cluster: one listener per broker node. A blackhole broker accepts TCP
    /// connections but never answers any request (a stalled leader). `partition_leaders(round)[p]` is the
    /// node id leading partition `p`; every live broker serves metadata for the whole cluster.
    async fn spawn_cluster_mock_kafka(
        brokers: Vec<(TcpListener, bool)>,
        unavailable: Option<&tokio::net::TcpSocket>,
        partition_leaders: impl Fn(usize) -> Vec<i32> + Clone + Send + 'static,
        produced: Arc<SyncMutex<Vec<(i32, String)>>>,
        metadata_hits: Arc<AtomicUsize>,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        let ports: Vec<i32> = brokers
            .iter()
            .map(|(l, _)| l.local_addr().unwrap().port() as i32)
            .chain(unavailable.map(|s| i32::from(s.local_addr().unwrap().port())))
            .collect();
        let mut handles = Vec::new();
        for (listener, blackhole) in brokers {
            let ports = ports.clone();
            let leaders = partition_leaders.clone();
            let produced = Arc::clone(&produced);
            let metadata_hits = Arc::clone(&metadata_hits);
            handles.push(tokio::spawn(async move {
                let mut held = Vec::new();
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    if blackhole {
                        held.push(stream);
                        continue;
                    }
                    let ports = ports.clone();
                    let leaders = leaders.clone();
                    let produced = Arc::clone(&produced);
                    let metadata_hits = Arc::clone(&metadata_hits);
                    tokio::spawn(async move {
                        let (mut rd, mut wr) = stream.into_split();
                        let mut len_buf = [0u8; 4];
                        let mut next_offsets: HashMap<i32, i64> = HashMap::new();
                        while rd.read_exact(&mut len_buf).await.is_ok() {
                            let sz = u32::from_be_bytes(len_buf) as usize;
                            let mut payload = vec![0u8; sz];
                            if rd.read_exact(&mut payload).await.is_err() {
                                break;
                            }
                            let mut buf = Bytes::from(payload);
                            let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                            let ver = i16::from_be_bytes([buf[2], buf[3]]);
                            let Ok(api_key) = ApiKey::try_from(key_i16) else {
                                break;
                            };
                            let hdr_ver = match api_key {
                                ApiKey::ApiVersions => ApiVersionsRequest::header_version(ver),
                                ApiKey::Metadata => MetadataRequest::header_version(ver),
                                ApiKey::Produce => ProduceRequest::header_version(ver),
                                _ => break,
                            };
                            let Ok(req_hdr) = RequestHeader::decode(&mut buf, hdr_ver) else {
                                break;
                            };
                            let mut out = BytesMut::new();
                            out.put_u32(0);
                            let mut resp_hdr = ResponseHeader::default();
                            resp_hdr.correlation_id = req_hdr.correlation_id;
                            resp_hdr
                                .encode(&mut out, api_key.response_header_version(ver))
                                .unwrap();
                            match api_key {
                                ApiKey::ApiVersions => {
                                    let _ = ApiVersionsRequest::decode(&mut buf, ver);
                                    let mut resp = ApiVersionsResponse::default();
                                    for (k, mn, mx) in [
                                        (ApiKey::ApiVersions as i16, 0, 3),
                                        (ApiKey::Metadata as i16, 1, 12),
                                        (ApiKey::Produce as i16, 3, 9),
                                    ] {
                                        let mut av = ApiVersion::default();
                                        av.api_key = k;
                                        av.min_version = mn;
                                        av.max_version = mx;
                                        resp.api_keys.push(av);
                                    }
                                    resp.encode(&mut out, ver).unwrap();
                                }
                                ApiKey::Metadata => {
                                    let round = metadata_hits.fetch_add(1, Ordering::SeqCst);
                                    let req = MetadataRequest::decode(&mut buf, ver).unwrap();
                                    let mut resp = MetadataResponse::default();
                                    for (node, port) in ports.iter().enumerate() {
                                        let mut b = MetadataResponseBroker::default();
                                        b.node_id = BrokerId(node as i32);
                                        b.host = StrBytes::from_static_str("127.0.0.1");
                                        b.port = *port;
                                        resp.brokers.push(b);
                                    }
                                    resp.controller_id = BrokerId(0);
                                    let mut mt = MetadataResponseTopic::default();
                                    mt.name = req.topics.and_then(|ts| ts.into_iter().next()).and_then(|t| t.name).or_else(||Some(TopicName(StrBytes::from_static_str("ingest"))));
                                    for (pid, leader) in leaders(round).iter().enumerate() {
                                        let mut mp = MetadataResponsePartition::default();
                                        mp.partition_index = pid as i32;
                                        mp.leader_id = BrokerId(*leader);
                                        mt.partitions.push(mp);
                                    }
                                    resp.topics.push(mt);
                                    resp.encode(&mut out, ver).unwrap();
                                }
                                ApiKey::Produce => {
                                    let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                    let mut resp = ProduceResponse::default();
                                    for rt in &req.topic_data {
                                        let mut tr = TopicProduceResponse::default();
                                        tr.name = rt.name.clone();
                                        for rp in &rt.partition_data {
                                            let mut rec_bytes = rp.records.clone().unwrap();
                                            let decoded = kafka_protocol::records::RecordBatchDecoder::decode_with_custom_compression(
                                                &mut rec_bytes,
                                                None::<fn(&mut Bytes, kafka_protocol::records::Compression) -> anyhow::Result<Bytes>>,
                                            )
                                            .unwrap();
                                            let next = next_offsets.entry(rp.index).or_insert(0);
                                            let base = *next;
                                            for rec in &decoded {
                                                let key = String::from_utf8(
                                                    rec.key.as_ref().unwrap().to_vec(),
                                                )
                                                .unwrap();
                                                produced.lock().push((rp.index, key));
                                                *next += 1;
                                            }
                                            let mut pr = PartitionProduceResponse::default();
                                            pr.index = rp.index;
                                            pr.error_code = 0;
                                            pr.base_offset = base;
                                            tr.partition_responses.push(pr);
                                        }
                                        resp.responses.push(tr);
                                    }
                                    resp.encode(&mut out, ver).unwrap();
                                }
                                _ => {}
                            }
                            let frame_len = (out.len() - 4) as u32;
                            out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                            if wr.write_all(&out).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            }));
        }
        handles
    }

    /// Two-broker mock where partition 0 starts on node 0 and moves to node 1 as soon as node 0
    /// rejects a produce with NotLeaderForPartition. Node 1 rejects the first produce of every key
    /// in `reject_once` twice with NotLeaderForPartition, so the rejection always survives the
    /// produce client's single internal leader retry, and commits everything else in arrival order.
    async fn spawn_leader_move_mock(
        brokers: Vec<TcpListener>,
        reject_once: Vec<&'static str>,
        committed: Arc<SyncMutex<Vec<(i64, String)>>>,
        rejected: Arc<SyncMutex<HashMap<String, usize>>>,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        let ports: Vec<i32> = brokers
            .iter()
            .map(|l| l.local_addr().unwrap().port() as i32)
            .collect();
        let leader = Arc::new(std::sync::atomic::AtomicI32::new(0));
        let next_offset = Arc::new(AtomicI64::new(0));
        let reject_once: Arc<HashSet<String>> =
            Arc::new(reject_once.into_iter().map(String::from).collect());
        let mut handles = Vec::new();
        for (node, listener) in brokers.into_iter().enumerate() {
            let ports = ports.clone();
            let leader = Arc::clone(&leader);
            let next_offset = Arc::clone(&next_offset);
            let reject_once = Arc::clone(&reject_once);
            let committed = Arc::clone(&committed);
            let rejected = Arc::clone(&rejected);
            handles.push(tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let ports = ports.clone();
                    let leader = Arc::clone(&leader);
                    let next_offset = Arc::clone(&next_offset);
                    let reject_once = Arc::clone(&reject_once);
                    let committed = Arc::clone(&committed);
                    let rejected = Arc::clone(&rejected);
                    tokio::spawn(async move {
                        let (mut rd, mut wr) = stream.into_split();
                        let mut len_buf = [0u8; 4];
                        while rd.read_exact(&mut len_buf).await.is_ok() {
                            let sz = u32::from_be_bytes(len_buf) as usize;
                            let mut payload = vec![0u8; sz];
                            if rd.read_exact(&mut payload).await.is_err() {
                                break;
                            }
                            let mut buf = Bytes::from(payload);
                            let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                            let ver = i16::from_be_bytes([buf[2], buf[3]]);
                            let Ok(api_key) = ApiKey::try_from(key_i16) else {
                                break;
                            };
                            let hdr_ver = match api_key {
                                ApiKey::ApiVersions => ApiVersionsRequest::header_version(ver),
                                ApiKey::Metadata => MetadataRequest::header_version(ver),
                                ApiKey::Produce => ProduceRequest::header_version(ver),
                                _ => break,
                            };
                            let Ok(req_hdr) = RequestHeader::decode(&mut buf, hdr_ver) else {
                                break;
                            };
                            let mut out = BytesMut::new();
                            out.put_u32(0);
                            let mut resp_hdr = ResponseHeader::default();
                            resp_hdr.correlation_id = req_hdr.correlation_id;
                            resp_hdr
                                .encode(&mut out, api_key.response_header_version(ver))
                                .unwrap();
                            match api_key {
                                ApiKey::ApiVersions => {
                                    let _ = ApiVersionsRequest::decode(&mut buf, ver);
                                    let mut resp = ApiVersionsResponse::default();
                                    for (k, mn, mx) in [
                                        (ApiKey::ApiVersions as i16, 0, 3),
                                        (ApiKey::Metadata as i16, 1, 12),
                                        (ApiKey::Produce as i16, 3, 9),
                                    ] {
                                        let mut av = ApiVersion::default();
                                        av.api_key = k;
                                        av.min_version = mn;
                                        av.max_version = mx;
                                        resp.api_keys.push(av);
                                    }
                                    resp.encode(&mut out, ver).unwrap();
                                }
                                ApiKey::Metadata => {
                                    let _ = MetadataRequest::decode(&mut buf, ver);
                                    let mut resp = MetadataResponse::default();
                                    for (id, port) in ports.iter().enumerate() {
                                        let mut b = MetadataResponseBroker::default();
                                        b.node_id = BrokerId(id as i32);
                                        b.host = StrBytes::from_static_str("127.0.0.1");
                                        b.port = *port;
                                        resp.brokers.push(b);
                                    }
                                    resp.controller_id = BrokerId(0);
                                    let mut mt = MetadataResponseTopic::default();
                                    mt.name = Some(TopicName(StrBytes::from_static_str("ingest")));
                                    let mut mp = MetadataResponsePartition::default();
                                    mp.partition_index = 0;
                                    mp.leader_id = BrokerId(leader.load(Ordering::SeqCst));
                                    mt.partitions.push(mp);
                                    resp.topics.push(mt);
                                    resp.encode(&mut out, ver).unwrap();
                                }
                                ApiKey::Produce => {
                                    let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                    let mut resp = ProduceResponse::default();
                                    for rt in &req.topic_data {
                                        let mut tr = TopicProduceResponse::default();
                                        tr.name = rt.name.clone();
                                        for rp in &rt.partition_data {
                                            let mut rec_bytes = rp.records.clone().unwrap();
                                            let decoded = kafka_protocol::records::RecordBatchDecoder::decode_with_custom_compression(
                                                &mut rec_bytes,
                                                None::<fn(&mut Bytes, kafka_protocol::records::Compression) -> anyhow::Result<Bytes>>,
                                            )
                                            .unwrap();
                                            let key = String::from_utf8(
                                                decoded[0].key.as_ref().unwrap().to_vec(),
                                            )
                                            .unwrap();
                                            let reject = if node == 0 {
                                                leader.store(1, Ordering::SeqCst);
                                                true
                                            } else {
                                                reject_once.contains(&key) && {
                                                    let mut seen = rejected.lock();
                                                    let n = seen.entry(key.clone()).or_default();
                                                    *n += 1;
                                                    *n <= 2
                                                }
                                            };
                                            let mut pr = PartitionProduceResponse::default();
                                            pr.index = rp.index;
                                            if reject {
                                                pr.error_code = ResponseError::NotLeaderOrFollower.code();
                                            } else {
                                                let base = next_offset
                                                    .fetch_add(decoded.len() as i64, Ordering::SeqCst);
                                                committed.lock().push((base, key));
                                                debug_assert_eq!(decoded.len(), 1);
                                                pr.base_offset = base;
                                            }
                                            tr.partition_responses.push(pr);
                                        }
                                        resp.responses.push(tr);
                                    }
                                    resp.encode(&mut out, ver).unwrap();
                                }
                                _ => {}
                            }
                            let frame_len = (out.len() - 4) as u32;
                            out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                            if wr.write_all(&out).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            }));
        }
        handles
    }

    fn produce_with_result(
        client: &Arc<KafkaWriterClient>,
        key: &str,
    ) -> tokio::sync::oneshot::Receiver<Result<i64, ProducerError>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        client.produce(
            test_record(0, key.to_string()),
            Box::new(move |_rec, res| {
                let _ = tx.send(res);
            }),
        );
        rx
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn batch_submitted_behind_a_retrying_batch_commits_after_it_on_the_new_leader() {
        let committed = Arc::new(SyncMutex::new(Vec::new()));
        let rejected = Arc::new(SyncMutex::new(HashMap::new()));
        let l0 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed = l0.local_addr().unwrap();
        let handles = spawn_leader_move_mock(
            vec![l0, l1],
            vec!["batch-a"],
            Arc::clone(&committed),
            Arc::clone(&rejected),
        )
        .await;
        let client = cluster_test_client(seed, 10, 4);
        client.batch_max_bytes.store(96, Ordering::Relaxed);

        let a = produce_with_result(&client, "batch-a");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !rejected.lock().contains_key("batch-a") {
            assert!(
                tokio::time::Instant::now() < deadline,
                "batch A never reached the new leader"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let b = produce_with_result(&client, "batch-b");

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), a)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            0
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), b)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            1
        );
        assert_eq!(
            *committed.lock(),
            vec![(0, "batch-a".to_string()), (1, "batch-b".to_string())]
        );

        client.close();
        for h in handles {
            h.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pipelined_batches_failing_with_not_leader_retry_in_order() {
        let committed = Arc::new(SyncMutex::new(Vec::new()));
        let l0 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed = l0.local_addr().unwrap();
        let handles = spawn_leader_move_mock(
            vec![l0, l1],
            vec!["batch-a", "batch-b"],
            Arc::clone(&committed),
            Arc::new(SyncMutex::new(HashMap::new())),
        )
        .await;
        let client = cluster_test_client(seed, 10, 4);
        client.batch_max_bytes.store(96, Ordering::Relaxed);
        client.ping().await.unwrap();

        let a = produce_with_result(&client, "batch-a");
        let b = produce_with_result(&client, "batch-b");

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), a)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            0
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), b)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            1
        );
        assert_eq!(
            *committed.lock(),
            vec![(0, "batch-a".to_string()), (1, "batch-b".to_string())]
        );

        client.close();
        for h in handles {
            h.abort();
        }
    }

    fn cluster_test_client(
        seed: std::net::SocketAddr,
        write_timeout_secs: u64,
        max_inflight: usize,
    ) -> Arc<KafkaWriterClient> {
        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![seed.to_string()]),
            topic: "ingest".to_string(),
            producer_compression: "none".to_string(),
            write_timeout: GoDuration::from_secs(write_timeout_secs as i64),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);
        KafkaWriterClient::new(
            &cfg,
            max_inflight,
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: true,
            },
        )
        .unwrap()
    }

    fn test_record(partition: i32, key: String) -> WriterRecord {
        WriterRecord {
            topic: "ingest".to_string(),
            partition,
            key: Bytes::from(key),
            value: Bytes::from(vec![b'x'; 24]),
            ..Default::default()
        }
    }

    // Inject the first wire error, then let the real partition retry path handle
    // metadata, ordering, the next Produce request and its completion callback.
    async fn retry_test_record(
        client: &Arc<KafkaWriterClient>,
        partition: i32,
        leader: i32,
        err: KafkaClientError,
    ) -> Result<i64, ProducerError> {
        let record = test_record(partition, format!("p{partition}"));
        let (tx, rx) = tokio::sync::oneshot::channel();
        let item = client
            .prepare_enqueued_item(record, Box::new(move |_, result| tx.send(result).unwrap()))
            .unwrap();
        let key = (item.record.topic.clone(), partition);
        let leader = Some(leader);
        let guard = client
            .try_begin_order_for_leader(&key, leader)
            .unwrap_or_else(|_| panic!("partition busy"));
        guard.mark_retrying();
        let entry = CoalescedPartitionEntry {
            topic: key.0,
            partition,
            earliest_enqueue: item.enqueued_at,
            items: vec![item],
        };
        Arc::clone(client)
            .retry_partition_batch(entry, guard, leader, err)
            .await;
        rx.await.unwrap()
    }

    fn test_dial(kind: super::super::kgo_retry::DialErrorKind) -> KafkaClientError {
        KafkaClientError::Dial(super::super::kgo_retry::DialError {
            addr: "localhost:9092".into(),
            kind,
            source: std::io::Error::other("test dial"),
        })
    }

    #[tokio::test]
    async fn concurrent_partition_retries_share_one_refresh_and_interrupt_cooldown() {
        use super::super::kgo_retry::DialErrorKind;
        for urgent in [false, true] {
            let healthy = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let old = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let seed = healthy.local_addr().unwrap();
            let produced = Arc::new(SyncMutex::new(Vec::new()));
            let hits = Arc::new(AtomicUsize::new(0));
            let handles = spawn_cluster_mock_kafka(
                vec![(healthy, false), (old, true)],
                None,
                |round| vec![if round == 0 { 1 } else { 0 }; 2],
                Arc::clone(&produced),
                Arc::clone(&hits),
            )
            .await;
            let client = cluster_test_client(seed, 5, 4);
            if urgent {
                client.refresh_producer_metadata("ingest", None).await;
            } else {
                client.inner.refresh_metadata(&["ingest"]).await.unwrap();
            }
            assert_eq!(hits.load(Ordering::SeqCst), 1);
            let mut first = std::pin::pin!(retry_test_record(
                &client,
                0,
                1,
                test_dial(DialErrorKind::Refused)
            ));
            let second_err = if urgent {
                KafkaClientError::Broker(ResponseError::NotLeaderOrFollower)
            } else {
                test_dial(DialErrorKind::Refused)
            };
            let mut second = std::pin::pin!(retry_test_record(&client, 1, 1, second_err));
            // On this single-thread runtime the mock cannot answer until we yield.
            // First is either fetching or cooling down before the second trigger.
            assert!(futures::poll!(&mut first).is_pending());
            assert!(futures::poll!(&mut second).is_pending());
            let results = tokio::time::timeout(Duration::from_secs(4), async {
                tokio::join!(first, second)
            })
            .await
            .unwrap();
            assert_eq!(results, (Ok(0), Ok(0)));
            assert_eq!(hits.load(Ordering::SeqCst), 2);
            let mut records = produced.lock().clone();
            records.sort();
            assert_eq!(records, vec![(0, "p0".into()), (1, "p1".into())]);
            // Another refusal from broker 1 reaches the worker only after the
            // shared refresh moved partition 0 to broker 0. No new wait or fetch.
            assert_eq!(
                client.inner.cached_partition_leader_node("ingest", 0),
                Some(0)
            );
            assert_eq!(
                retry_test_record(&client, 0, 1, test_dial(DialErrorKind::Refused)).await,
                Ok(1)
            );
            assert_eq!(hits.load(Ordering::SeqCst), 2);
            client.close();
            for handle in handles {
                handle.abort();
            }
        }
    }

    #[tokio::test]
    async fn concurrent_topics_each_refresh_their_own_metadata() {
        let healthy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed = healthy.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let handles = spawn_cluster_mock_kafka(
            vec![(healthy, false)],
            None,
            |_| vec![0],
            Arc::default(),
            Arc::clone(&hits),
        )
        .await;
        let client = cluster_test_client(seed, 5, 4);
        tokio::join!(
            client.refresh_producer_metadata("ingest", None),
            client.refresh_producer_metadata("other", None)
        );
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        for topic in ["ingest", "other"] {
            assert_eq!(client.inner.cached_partition_leader_node(topic, 0), Some(0));
            let mut record = test_record(0, topic.to_string());
            record.topic = topic.into();
            client.produce_sync(record).await.unwrap();
        }
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        client.close();
        handles[0].abort();
    }

    #[tokio::test]
    async fn transient_dials_retry_cached_leader_and_ordinary_wait_respects_deadline() {
        use super::super::kgo_retry::DialErrorKind;
        let healthy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed = healthy.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let handles = spawn_cluster_mock_kafka(
            vec![(healthy, false)],
            None,
            |_| vec![0],
            Arc::default(),
            Arc::clone(&hits),
        )
        .await;
        let client = cluster_test_client(seed, 1, 4);
        client.refresh_producer_metadata("ingest", None).await;
        for (offset, kind) in [DialErrorKind::TimedOut, DialErrorKind::DnsTemporary]
            .into_iter()
            .enumerate()
        {
            assert_eq!(
                retry_test_record(&client, 0, 0, test_dial(kind)).await,
                Ok(offset as i64)
            );
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        // The transport's dial deadline uses a distinct error. It requests an
        // urgent refresh, not the ten-second ordinary dial cooldown.
        let timeout = KafkaClientError::ConnectTimeout {
            addr: "localhost:9092".into(),
        };
        assert_eq!(retry_test_record(&client, 0, 0, timeout).await, Ok(2));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        let expired = tokio::time::timeout(
            Duration::from_secs(4),
            retry_test_record(&client, 0, 0, test_dial(DialErrorKind::Refused)),
        )
        .await
        .unwrap();
        assert_eq!(expired, Err(ProducerError::RecordTimeout));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        client.close();
        handles[0].abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn refused_leader_dial_refreshes_stale_metadata_and_retries_the_same_record() {
        let healthy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        // Reserve a port without listening: no other test can accept these dials.
        let old_leader = tokio::net::TcpSocket::new_v4().unwrap();
        old_leader.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let seed = healthy.local_addr().unwrap();
        let produced = Arc::new(SyncMutex::new(Vec::new()));
        let hits = Arc::new(AtomicUsize::new(0));
        let handles = spawn_cluster_mock_kafka(
            vec![(healthy, false)],
            Some(&old_leader),
            // Cold load and one stale response before the election completes.
            |round| vec![if round < 2 { 1 } else { 0 }],
            Arc::clone(&produced),
            Arc::clone(&hits),
        )
        .await;
        let client = cluster_test_client(seed, 35, 4);
        let started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(32),
            client.produce_sync(test_record(0, "during".into())),
        )
        .await
        .unwrap();
        assert_eq!(result, Ok(0));
        assert!(
            started.elapsed() >= DEFAULT_METADATA_REFRESH_INTERVAL * 2,
            "metadata retries spun"
        );
        assert_eq!(
            client.inner.cached_partition_leader_node("ingest", 0),
            Some(0)
        );
        assert_eq!(
            client.produce_sync(test_record(0, "after".into())).await,
            Ok(1)
        );
        assert_eq!(hits.load(Ordering::SeqCst), 3);
        assert_eq!(
            *produced.lock(),
            vec![(0, "during".into()), (0, "after".into())]
        );
        client.close();
        handles[0].abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stalled_leader_for_one_partition_does_not_block_healthy_partition() {
        let healthy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed = healthy.local_addr().unwrap();
        let produced = Arc::new(SyncMutex::new(Vec::new()));
        let handles = spawn_cluster_mock_kafka(
            vec![(healthy, false), (stalled, true)],
            None,
            |_| vec![1, 0],
            Arc::clone(&produced),
            Arc::new(AtomicUsize::new(0)),
        )
        .await;
        let client = cluster_test_client(seed, 10, 4);

        let c0 = Arc::clone(&client);
        let stalled_write = tokio::spawn(async move {
            c0.produce_sync(test_record(0, "p0-stalled".to_string()))
                .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;

        for i in 0..5 {
            let res = tokio::time::timeout(
                Duration::from_secs(2),
                client.produce_sync(test_record(1, format!("p1-{i}"))),
            )
            .await
            .expect("healthy partition write blocked behind the stalled leader")
            .expect("healthy partition write failed");
            assert_eq!(res, i);
        }
        assert!(
            !stalled_write.is_finished(),
            "stalled partition write must still be pending"
        );
        assert!(produced.lock().iter().all(|(p, _)| *p == 1));

        client.close();
        let _ = stalled_write.await;
        for h in handles {
            h.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn same_partition_batches_stay_fifo_with_concurrent_metadata_refresh_and_other_partition()
    {
        const TOTAL_BATCHES: usize = 20;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed = listener.local_addr().unwrap();
        let produced = Arc::new(SyncMutex::new(Vec::new()));
        let metadata_hits = Arc::new(AtomicUsize::new(0));
        let handles = spawn_cluster_mock_kafka(
            vec![(listener, false)],
            None,
            |_| vec![0, 0],
            Arc::clone(&produced),
            Arc::clone(&metadata_hits),
        )
        .await;
        let client = cluster_test_client(seed, 10, TOTAL_BATCHES * 2);
        // One record per sub-batch so every record becomes its own pipelined Produce request.
        client.batch_max_bytes.store(96, Ordering::Relaxed);
        client.ping().await.unwrap();
        let hits_before = metadata_hits.load(Ordering::SeqCst);

        let stop = Arc::new(AtomicBool::new(false));
        let refresher = {
            let c = Arc::clone(&client);
            let stop = Arc::clone(&stop);
            tokio::spawn(async move {
                while !stop.load(Ordering::SeqCst) {
                    let _ = c.inner().refresh_metadata(&["ingest"]).await;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
        };

        let mut receivers = Vec::new();
        for i in 0..TOTAL_BATCHES {
            for (partition, prefix) in [(0, "p0"), (1, "p1")] {
                let (tx, rx) = tokio::sync::oneshot::channel();
                client.produce(
                    test_record(partition, format!("{prefix}-{i:02}")),
                    Box::new(move |_rec, res| {
                        let _ = tx.send(res);
                    }),
                );
                receivers.push(rx);
            }
            tokio::task::yield_now().await;
        }
        for rx in receivers {
            tokio::time::timeout(Duration::from_secs(5), rx)
                .await
                .expect("produce timed out")
                .expect("callback dropped")
                .expect("produce failed");
        }
        stop.store(true, Ordering::SeqCst);
        let _ = refresher.await;

        let arrived = produced.lock().clone();
        for (partition, prefix) in [(0, "p0"), (1, "p1")] {
            let got: Vec<&str> = arrived
                .iter()
                .filter(|(p, _)| *p == partition)
                .map(|(_, k)| k.as_str())
                .collect();
            let expected: Vec<String> = (0..TOTAL_BATCHES)
                .map(|i| format!("{prefix}-{i:02}"))
                .collect();
            assert_eq!(got, expected.iter().map(String::as_str).collect::<Vec<_>>());
        }
        assert!(
            metadata_hits.load(Ordering::SeqCst) > hits_before,
            "metadata refreshes must have raced with the writes"
        );

        client.close();
        for h in handles {
            h.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pipelined_same_partition_batches_preserve_exact_fifo_wire_order() {
        const TOTAL_BATCHES: usize = 20;
        let arrived = Arc::new(SyncMutex::new(Vec::<String>::new()));
        let arrived_srv = Arc::clone(&arrived);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let arrived = Arc::clone(&arrived_srv);
                let port = addr.port() as i32;
                tokio::spawn(async move {
                    let (mut rd, mut wr) = stream.into_split();
                    let mut len_buf = [0u8; 4];

                    let mut next_offset = 0i64;
                    while rd.read_exact(&mut len_buf).await.is_ok() {
                        let sz = u32::from_be_bytes(len_buf) as usize;
                        let mut payload = vec![0u8; sz];
                        if rd.read_exact(&mut payload).await.is_err() {
                            break;
                        }
                        let mut buf = Bytes::from(payload);
                        let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                        let ver = i16::from_be_bytes([buf[2], buf[3]]);
                        let Ok(api_key) = ApiKey::try_from(key_i16) else {
                            break;
                        };
                        let hdr_ver = match api_key {
                            ApiKey::ApiVersions => ApiVersionsRequest::header_version(ver),
                            ApiKey::Metadata => MetadataRequest::header_version(ver),
                            ApiKey::Produce => ProduceRequest::header_version(ver),
                            _ => break,
                        };
                        let Ok(req_hdr) = RequestHeader::decode(&mut buf, hdr_ver) else {
                            break;
                        };
                        let mut out = BytesMut::new();
                        out.put_u32(0);
                        let mut resp_hdr = ResponseHeader::default();
                        resp_hdr.correlation_id = req_hdr.correlation_id;
                        resp_hdr
                            .encode(&mut out, api_key.response_header_version(ver))
                            .unwrap();

                        match api_key {
                            ApiKey::ApiVersions => {
                                let _ = ApiVersionsRequest::decode(&mut buf, ver);
                                let mut resp = ApiVersionsResponse::default();
                                for (k, mn, mx) in [
                                    (ApiKey::ApiVersions as i16, 0, 3),
                                    (ApiKey::Metadata as i16, 1, 12),
                                    (ApiKey::Produce as i16, 3, 9),
                                ] {
                                    let mut av = ApiVersion::default();
                                    av.api_key = k;
                                    av.min_version = mn;
                                    av.max_version = mx;
                                    resp.api_keys.push(av);
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Metadata => {
                                let _ = MetadataRequest::decode(&mut buf, ver);
                                let mut resp = MetadataResponse::default();
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(0);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = port;
                                resp.brokers.push(b);
                                resp.controller_id = BrokerId(0);
                                let mut mt = MetadataResponseTopic::default();
                                mt.name = Some(TopicName(StrBytes::from_static_str("ingest")));
                                let mut mp = MetadataResponsePartition::default();
                                mp.partition_index = 0;
                                mp.leader_id = BrokerId(0);
                                mt.partitions.push(mp);
                                resp.topics.push(mt);
                                resp.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Produce => {
                                let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        let mut rec_bytes = rp.records.clone().unwrap();
                                        let decoded = kafka_protocol::records::RecordBatchDecoder::decode_with_custom_compression(
                                            &mut rec_bytes,
                                            None::<fn(&mut Bytes, kafka_protocol::records::Compression) -> anyhow::Result<Bytes>>,
                                        )
                                        .unwrap();
                                        let base = next_offset;
                                        for rec in &decoded {
                                            let key = String::from_utf8(
                                                rec.key.as_ref().unwrap().to_vec(),
                                            )
                                            .unwrap();
                                            arrived.lock().push(key);
                                            next_offset += 1;
                                        }
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        pr.error_code = 0;
                                        pr.base_offset = base;
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                resp.encode(&mut out, ver).unwrap();
                                let frame_len = (out.len() - 4) as u32;
                                out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                                if wr.write_all(&out).await.is_err() {
                                    break;
                                }
                                continue;
                            }
                            _ => {}
                        }
                        let frame_len = (out.len() - 4) as u32;
                        out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                        if wr.write_all(&out).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest".to_string(),
            producer_compression: "none".to_string(),
            write_timeout: GoDuration::from_secs(5),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);
        let client = KafkaWriterClient::new(
            &cfg,
            TOTAL_BATCHES,
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: true,
            },
        )
        .unwrap();
        // Force 1 record per sub-batch so all 20 records become 20 distinct pipelined Produce requests.
        client.batch_max_bytes.store(96, Ordering::Relaxed);

        let mut receivers = Vec::with_capacity(TOTAL_BATCHES);
        for i in 0..TOTAL_BATCHES {
            let (tx, rx) = tokio::sync::oneshot::channel();
            client.produce(
                WriterRecord {
                    topic: "ingest".to_string(),
                    partition: 0,
                    key: Bytes::from(format!("seq-{i:02}")),
                    value: Bytes::from(vec![b'x'; 24]),
                    ..Default::default()
                },
                Box::new(move |_rec, res| {
                    let _ = tx.send(res);
                }),
            );
            receivers.push(rx);
        }

        for (i, rx) in receivers.into_iter().enumerate() {
            let offset = tokio::time::timeout(Duration::from_secs(5), rx)
                .await
                .expect("produce timed out — pipelining stalled")
                .expect("callback dropped")
                .expect("produce failed");
            assert_eq!(offset, i as i64);
        }

        let expected: Vec<String> = (0..TOTAL_BATCHES).map(|i| format!("seq-{i:02}")).collect();
        assert_eq!(*arrived.lock(), expected);

        client.close();
        srv.abort();
    }

    #[tokio::test]
    async fn batch_waiting_for_an_inflight_permit_cannot_overtake_a_retrying_batch() {
        use crate::ingest::kafka_client::process_fetch_partition_batches;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = Arc::new(SyncMutex::new(Vec::<Vec<u8>>::new()));
        let (release_first, release_rx) = watch::channel(false);
        let second_failed = Arc::new(AtomicBool::new(false));
        let (acc_c, failed_c) = (Arc::clone(&accepted), Arc::clone(&second_failed));

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let (acc_c, failed_c, mut rel_c) = (
                    Arc::clone(&acc_c),
                    Arc::clone(&failed_c),
                    release_rx.clone(),
                );
                tokio::spawn(async move {
                    let port = addr.port() as i32;
                    let (mut rd, mut wr) = stream.into_split();
                    let (frame_tx, mut frame_rx) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
                    tokio::spawn(async move {
                        let mut len_buf = [0u8; 4];
                        while rd.read_exact(&mut len_buf).await.is_ok() {
                            let mut payload = vec![0u8; u32::from_be_bytes(len_buf) as usize];
                            if rd.read_exact(&mut payload).await.is_err()
                                || frame_tx.send(Bytes::from(payload)).is_err()
                            {
                                break;
                            }
                        }
                    });
                    let mut deferred_first: Option<BytesMut> = None;
                    loop {
                        let mut buf = tokio::select! {
                            frame = frame_rx.recv() => match frame {
                                Some(f) => f,
                                None => break,
                            },
                            () = async { let _ = rel_c.wait_for(|released| *released).await; }, if deferred_first.is_some() => {
                                let frame = deferred_first.take().unwrap();
                                if wr.write_all(&frame).await.is_err() {
                                    break;
                                }
                                continue;
                            }
                        };
                        let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                        let ver = i16::from_be_bytes([buf[2], buf[3]]);
                        let Ok(api_key) = ApiKey::try_from(key_i16) else {
                            break;
                        };
                        let hdr_ver = match api_key {
                            ApiKey::ApiVersions => ApiVersionsRequest::header_version(ver),
                            ApiKey::Metadata => MetadataRequest::header_version(ver),
                            ApiKey::Produce => ProduceRequest::header_version(ver),
                            _ => break,
                        };
                        let Ok(req_hdr) = RequestHeader::decode(&mut buf, hdr_ver) else {
                            break;
                        };
                        let mut out = BytesMut::new();
                        out.put_u32(0);
                        let mut resp_hdr = ResponseHeader::default();
                        resp_hdr.correlation_id = req_hdr.correlation_id;
                        resp_hdr
                            .encode(&mut out, api_key.response_header_version(ver))
                            .unwrap();
                        let mut defer = false;
                        match api_key {
                            ApiKey::ApiVersions => {
                                let _ = ApiVersionsRequest::decode(&mut buf, ver);
                                let mut resp = ApiVersionsResponse::default();
                                for (k, mn, mx) in [
                                    (ApiKey::ApiVersions as i16, 0, 3),
                                    (ApiKey::Metadata as i16, 1, 12),
                                    (ApiKey::Produce as i16, 3, 9),
                                ] {
                                    let mut av = ApiVersion::default();
                                    av.api_key = k;
                                    av.min_version = mn;
                                    av.max_version = mx;
                                    resp.api_keys.push(av);
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Metadata => {
                                let _ = MetadataRequest::decode(&mut buf, ver);
                                let mut resp = MetadataResponse::default();
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(0);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = port;
                                resp.brokers.push(b);
                                resp.controller_id = BrokerId(0);
                                let mut mt = MetadataResponseTopic::default();
                                mt.name = Some(TopicName(StrBytes::from_static_str("ingest")));
                                let mut mp = MetadataResponsePartition::default();
                                mp.partition_index = 0;
                                mp.leader_id = BrokerId(0);
                                mt.partitions.push(mp);
                                resp.topics.push(mt);
                                resp.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Produce => {
                                let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        let (recs, _, _) = process_fetch_partition_batches(
                                            rp.records.clone().unwrap(),
                                            0,
                                        )
                                        .unwrap();
                                        let tag = recs[0].value[..2].to_vec();
                                        let released = *rel_c.borrow();
                                        if tag == b"r1" && !released {
                                            failed_c.store(true, Ordering::SeqCst);
                                            pr.error_code =
                                                ResponseError::UnknownTopicOrPartition.code();
                                        } else {
                                            acc_c.lock().push(tag.clone());
                                            pr.base_offset = acc_c.lock().len() as i64;
                                            defer = false;
                                        }
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            _ => {}
                        }
                        let frame_len = (out.len() - 4) as u32;
                        out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                        if defer {
                            deferred_first = Some(out);
                            continue;
                        }
                        if wr.write_all(&out).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest".to_string(),
            producer_compression: "none".to_string(),
            write_timeout: GoDuration::from_secs(10),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);
        let client = KafkaWriterClient::new(
            &cfg,
            2,
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: false,
            },
        )
        .unwrap();
        client.set_batch_max_bytes(96);

        let mut receivers = Vec::new();
        for i in 0..3 {
            let (tx, rx) = tokio::sync::oneshot::channel();
            client.produce(
                WriterRecord {
                    topic: "ingest".to_string(),
                    partition: 0,
                    key: Bytes::from(format!("k{i}")),
                    value: Bytes::from(format!("r{i}{}", "x".repeat(24))),
                    ..Default::default()
                },
                Box::new(move |_rec, res| {
                    let _ = tx.send(res);
                }),
            );
            receivers.push(rx);
        }

        // r0 commits first; r1 then fails with retriable UnknownTopicOrPartition while r2 is
        // queued behind it and free broker permits exist. r2 must NEVER overtake retrying r1.
        let started = Instant::now();
        while !second_failed.load(Ordering::SeqCst) {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "r1 never failed"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(
            *accepted.lock(),
            vec![b"r0".to_vec()],
            "r2 must not commit while r1 is retrying"
        );
        release_first.send(true).unwrap();

        for rx in receivers {
            tokio::time::timeout(Duration::from_secs(10), rx)
                .await
                .expect("produce timed out")
                .expect("callback dropped")
                .expect("produce failed");
        }
        assert_eq!(
            *accepted.lock(),
            vec![b"r0".to_vec(), b"r1".to_vec(), b"r2".to_vec()],
            "r2 must not be sent before the retrying r1"
        );
        client.close();
        srv.abort();
    }

    #[tokio::test]
    async fn w23_csc_01_single_partition_timeout_only_drains_timed_out_partition() {
        let stall_p0 = Arc::new(AtomicBool::new(true));
        let produced = Arc::new(SyncMutex::new(Vec::new()));
        let (addr, srv) =
            spawn_multi_partition_mock_kafka(2, Arc::clone(&stall_p0), Arc::clone(&produced)).await;

        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest".to_string(),
            write_timeout: GoDuration::from_millis(200),
            write_timeout_overhead: GoDuration::from_millis(40),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);

        let client = KafkaWriterClient::new(
            &cfg,
            2,
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: false,
            },
        )
        .unwrap();

        // Batch 1: partition 0 stalls and will hit tokio::time::timeout at ~200ms after linger (50ms).
        let (tx0_a, rx0_a) = tokio::sync::oneshot::channel();
        client.produce(
            WriterRecord {
                topic: "ingest".to_string(),
                partition: 0,
                key: Bytes::from_static(b"k0a"),
                value: Bytes::from_static(b"v0a"),
                ..Default::default()
            },
            Box::new(move |_rec, res| {
                let _ = tx0_a.send(res);
            }),
        );

        // Wait until batch 1 is in-flight on partition 0 (past the 50ms linger, before its 200ms timeout).
        while !produced.lock().contains(&0) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Sleep until just before the first batch times out (~155ms elapsed vs ~200ms timeout),
        // then enqueue a second p0 record AND a healthy p1 record so both sit in self.queue
        // during the 50ms linger while p0 times out.
        tokio::time::sleep(Duration::from_millis(105)).await;

        let (tx0_b, rx0_b) = tokio::sync::oneshot::channel();
        client.produce(
            WriterRecord {
                topic: "ingest".to_string(),
                partition: 0,
                key: Bytes::from_static(b"k0b"),
                value: Bytes::from_static(b"v0b"),
                ..Default::default()
            },
            Box::new(move |_rec, res| {
                let _ = tx0_b.send(res);
            }),
        );

        let (tx1, rx1) = tokio::sync::oneshot::channel();
        client.produce(
            WriterRecord {
                topic: "ingest".to_string(),
                partition: 1,
                key: Bytes::from_static(b"k1"),
                value: Bytes::from_static(b"v1"),
                ..Default::default()
            },
            Box::new(move |_rec, res| {
                let _ = tx1.send(res);
            }),
        );

        assert_eq!(rx0_a.await.unwrap(), Err(ProducerError::RecordTimeout));
        assert_eq!(rx0_b.await.unwrap(), Err(ProducerError::RecordTimeout));
        assert_eq!(rx1.await.unwrap(), Ok(101));
        assert_eq!(client.buffered_produce_bytes(), 0);

        client.close();
        srv.abort();
    }

    #[tokio::test]
    async fn w23_csc_01_drop_and_close_release_queued_items_and_buffered_bytes() {
        let stall = Arc::new(AtomicBool::new(true));
        let produced = Arc::new(SyncMutex::new(Vec::new()));
        let (addr, srv) = spawn_multi_partition_mock_kafka(1, stall, produced).await;

        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest".to_string(),
            write_timeout: GoDuration::from_secs(5),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);

        // Case A: close() while items are queued in linger releases KafkaProducer.buffered_bytes.
        let producer = KafkaProducer::from_config_with_prefix(
            &cfg,
            2,
            "",
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: false,
            },
        )
        .unwrap();

        let p_c = Arc::clone(&producer);
        let h = tokio::spawn(async move {
            p_c.produce_sync(
                &ProduceContext::background(),
                vec![WriterRecord {
                    topic: "ingest".to_string(),
                    partition: 0,
                    key: Bytes::from_static(b"k"),
                    value: Bytes::from_static(b"payload-1234"),
                    ..Default::default()
                }],
            )
            .await
        });

        while producer.buffered_bytes_counter() == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        producer.close();

        let res = tokio::time::timeout(Duration::from_secs(1), h)
            .await
            .expect("produce_sync must complete promptly on close")
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].err, Some(ProducerError::Closed));
        assert_eq!(producer.buffered_bytes_counter(), 0);

        // Case B: dropping KafkaWriterClient while queued items exist invokes callbacks and clears bytes.
        let client = KafkaWriterClient::new(
            &cfg,
            2,
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: false,
            },
        )
        .unwrap();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let sim_buffered = Arc::new(AtomicI64::new(12));
        let sim_ctr = Arc::clone(&sim_buffered);
        client.produce(
            WriterRecord {
                topic: "ingest".to_string(),
                partition: 0,
                key: Bytes::from_static(b"k2"),
                value: Bytes::from_static(b"payload-5678"),
                ..Default::default()
            },
            Box::new(move |rec, res| {
                sim_ctr.fetch_sub(rec.value.len() as i64, Ordering::SeqCst);
                let _ = done_tx.send(res);
            }),
        );
        assert_eq!(client.buffered_produce_records(), 1);
        drop(client);
        let res2 = tokio::time::timeout(Duration::from_secs(1), done_rx)
            .await
            .expect("drop must resolve queued callbacks without hanging")
            .unwrap();
        assert_eq!(res2, Err(ProducerError::Closed));
        assert_eq!(sim_buffered.load(Ordering::SeqCst), 0);

        srv.abort();
    }

    #[test]
    fn w23_csc_12a_rejects_warpstream_backend() {
        let cfg = KafkaConfig {
            backend: "warpstream".to_string(),
            address: StringSliceCSV(vec!["127.0.0.1:9092".to_string()]),
            topic: "ingest".to_string(),
            ..Default::default()
        };
        let err = match KafkaProducer::from_config_with_prefix(
            &cfg,
            1,
            "",
            None,
            KafkaWriterClientOptions::default(),
        ) {
            Ok(_) => panic!("expected warpstream backend to be rejected"),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("warpstream"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn d1_4b_retry_loop_timeout_bounds_by_write_timeout_and_drains_same_partition() {
        // Server returns retriable RequestTimedOut on Produce for partition 0 and succeeds on p1.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let port = addr.port() as i32;
        let p0_attempts = Arc::new(AtomicUsize::new(0));
        let p0_attempts_srv = Arc::clone(&p0_attempts);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let p0_c = Arc::clone(&p0_attempts_srv);
                tokio::spawn(async move {
                    let (mut rd, mut wr) = sock.into_split();
                    loop {
                        let mut len_buf = [0u8; 4];
                        if rd.read_exact(&mut len_buf).await.is_err() {
                            break;
                        }
                        let len = u32::from_be_bytes(len_buf) as usize;
                        let mut payload = vec![0u8; len];
                        if rd.read_exact(&mut payload).await.is_err() {
                            break;
                        }
                        let mut buf = Bytes::from(payload);
                        let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                        let ver = i16::from_be_bytes([buf[2], buf[3]]);
                        let api_key = ApiKey::try_from(key_i16).unwrap();
                        let req_hdr =
                            RequestHeader::decode(&mut buf, api_key.request_header_version(ver))
                                .unwrap();
                        let mut out = BytesMut::new();
                        out.put_u32(0);
                        let resp_hdr_ver = if api_key == ApiKey::ApiVersions {
                            0
                        } else {
                            api_key.response_header_version(ver)
                        };
                        let mut resp_hdr = ResponseHeader::default();
                        resp_hdr.correlation_id = req_hdr.correlation_id;
                        resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();

                        match api_key {
                            ApiKey::ApiVersions => {
                                let mut r = ApiVersionsResponse::default();
                                for (k, mn, mx) in [
                                    (ApiKey::ApiVersions as i16, 0, 3),
                                    (ApiKey::Metadata as i16, 0, 12),
                                    (ApiKey::Produce as i16, 3, 9),
                                ] {
                                    let mut av = ApiVersion::default();
                                    av.api_key = k;
                                    av.min_version = mn;
                                    av.max_version = mx;
                                    r.api_keys.push(av);
                                }
                                r.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Metadata => {
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(0);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = port;
                                let mut t = MetadataResponseTopic::default();
                                t.name = Some(TopicName(StrBytes::from_static_str("ingest")));
                                for pid in 0..2 {
                                    let mut p = MetadataResponsePartition::default();
                                    p.partition_index = pid;
                                    p.leader_id = BrokerId(0);
                                    t.partitions.push(p);
                                }
                                let mut r = MetadataResponse::default();
                                r.brokers = vec![b];
                                r.topics = vec![t];
                                r.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Produce => {
                                let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        if rp.index == 0 {
                                            p0_c.fetch_add(1, Ordering::SeqCst);
                                            pr.error_code = ResponseError::RequestTimedOut.code();
                                        } else {
                                            pr.error_code = 0;
                                            pr.base_offset = 100;
                                        }
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            _ => {}
                        }
                        let frame_len = (out.len() - 4) as u32;
                        out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                        if wr.write_all(&out).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        // Large write_timeout_overhead (5s) must NOT extend RecordDeliveryTimeout past write_timeout (150ms)!
        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest".to_string(),
            write_timeout: GoDuration::from_millis(150),
            write_timeout_overhead: GoDuration::from_secs(5),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);

        let client = KafkaWriterClient::new(
            &cfg,
            2,
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: false,
            },
        )
        .unwrap();

        let started = Instant::now();
        let (tx0_a, rx0_a) = tokio::sync::oneshot::channel();
        client.produce(
            WriterRecord {
                topic: "ingest".to_string(),
                partition: 0,
                key: Bytes::from_static(b"k0a"),
                value: Bytes::from_static(b"v0a"),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = tx0_a.send(res);
            }),
        );

        // Wait for at least one retriable Produce attempt on p0 (after 50ms linger), then wait
        // until ~110ms total so p0_b remains in self.queue (linger 50ms -> 160ms) when p0_a hits
        // write_timeout at 150ms.
        while p0_attempts.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        // Enqueue a second p0 record and a healthy p1 record while p0 is retrying.
        let (tx0_b, rx0_b) = tokio::sync::oneshot::channel();
        let p0_b_enqueued = Instant::now();
        client.produce(
            WriterRecord {
                topic: "ingest".to_string(),
                partition: 0,
                key: Bytes::from_static(b"k0b"),
                value: Bytes::from_static(b"v0b"),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = tx0_b.send((res, p0_b_enqueued.elapsed()));
            }),
        );
        let (tx1, rx1) = tokio::sync::oneshot::channel();
        client.produce(
            WriterRecord {
                topic: "ingest".to_string(),
                partition: 1,
                key: Bytes::from_static(b"k1"),
                value: Bytes::from_static(b"v1"),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = tx1.send(res);
            }),
        );

        assert_eq!(rx0_a.await.unwrap(), Err(ProducerError::RecordTimeout));
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(1),
            "RecordDeliveryTimeout must NOT include 5s write_timeout_overhead, took {elapsed:?}"
        );
        let (res0_b, p0_b_elapsed) = rx0_b.await.unwrap();
        assert_eq!(res0_b, Err(ProducerError::RecordTimeout));
        assert!(
            p0_b_elapsed < Duration::from_millis(140),
            "queued p0_b must be drained immediately on retry-loop timeout, took {p0_b_elapsed:?}"
        );
        assert_eq!(rx1.await.unwrap(), Ok(100));
        assert_eq!(client.buffered_produce_bytes(), 0);
        assert_eq!(client.buffered_produce_records(), 0);

        client.close();
        srv.abort();
    }

    #[tokio::test]
    async fn writer_client_injects_traceparent_only_when_sampled() {
        use kafka_protocol::records::RecordBatchDecoder;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        type CapturedHeaders = Arc<SyncMutex<Vec<Vec<(String, Vec<u8>)>>>>;
        let captured_headers: CapturedHeaders = Arc::new(SyncMutex::new(Vec::new()));
        let ch_srv = Arc::clone(&captured_headers);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let ch = Arc::clone(&ch_srv);
                tokio::spawn(async move {
                    let (mut rd, mut wr) = sock.into_split();
                    loop {
                        let mut len_buf = [0u8; 4];
                        if rd.read_exact(&mut len_buf).await.is_err() {
                            break;
                        }
                        let len = u32::from_be_bytes(len_buf) as usize;
                        let mut payload = vec![0u8; len];
                        if rd.read_exact(&mut payload).await.is_err() {
                            break;
                        }
                        let mut buf = Bytes::from(payload);
                        let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                        let ver = i16::from_be_bytes([buf[2], buf[3]]);
                        let api_key = ApiKey::try_from(key_i16).unwrap();
                        let req_hdr =
                            RequestHeader::decode(&mut buf, api_key.request_header_version(ver))
                                .unwrap();
                        let mut out = BytesMut::new();
                        out.put_u32(0);
                        let resp_hdr_ver = if api_key == ApiKey::ApiVersions {
                            0
                        } else {
                            api_key.response_header_version(ver)
                        };
                        let mut resp_hdr = ResponseHeader::default();
                        resp_hdr.correlation_id = req_hdr.correlation_id;
                        resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();

                        match api_key {
                            ApiKey::ApiVersions => {
                                let mut r = ApiVersionsResponse::default();
                                for (k, mn, mx) in [
                                    (ApiKey::ApiVersions as i16, 0, 3),
                                    (ApiKey::Metadata as i16, 0, 12),
                                    (ApiKey::Produce as i16, 3, 9),
                                ] {
                                    let mut av = ApiVersion::default();
                                    av.api_key = k;
                                    av.min_version = mn;
                                    av.max_version = mx;
                                    r.api_keys.push(av);
                                }
                                r.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Metadata => {
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(0);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = addr.port() as i32;
                                let mut t = MetadataResponseTopic::default();
                                t.name = Some(TopicName(StrBytes::from_static_str("ingest-tr")));
                                let mut p = MetadataResponsePartition::default();
                                p.partition_index = 0;
                                p.leader_id = BrokerId(0);
                                t.partitions.push(p);
                                let mut r = MetadataResponse::default();
                                r.brokers = vec![b];
                                r.topics = vec![t];
                                r.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Produce => {
                                let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        if let Some(ref recs_bytes) = rp.records {
                                            let mut raw = recs_bytes.clone();
                                            let decoded = RecordBatchDecoder::decode_with_custom_compression::<
                                                _,
                                                fn(&mut Bytes, kafka_protocol::records::Compression) -> anyhow::Result<Bytes>,
                                            >(&mut raw, None)
                                            .unwrap();
                                            for rec in decoded {
                                                let hdrs: Vec<(String, Vec<u8>)> = rec
                                                    .headers
                                                    .into_iter()
                                                    .map(|(k, v)| {
                                                        (
                                                            k.to_string(),
                                                            v.map(|b| b.to_vec())
                                                                .unwrap_or_default(),
                                                        )
                                                    })
                                                    .collect();
                                                ch.lock().push(hdrs);
                                            }
                                        }
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        pr.error_code = 0;
                                        pr.base_offset = 1;
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            _ => {}
                        }
                        let frame_len = (out.len() - 4) as u32;
                        out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                        if wr.write_all(&out).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest-tr".to_string(),
            producer_compression: "none".to_string(),
            write_timeout: GoDuration::from_secs(2),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);
        let client = KafkaWriterClient::new(
            &cfg,
            4,
            None,
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: true,
            },
        )
        .unwrap();

        let sampled_tc = mimir_common::tracing::TraceContext {
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("rojo=00f067aa0ba902b7".to_string()),
            baggage: None,
        };
        let unsampled_tc = mimir_common::tracing::TraceContext {
            trace_id: [0x33; 16],
            span_id: [0x44; 8],
            sampled: false,
            trace_flags: 0x00,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("rojo=unsampled".to_string()),
            baggage: None,
        };

        // 1. Sampled trace context injects traceparent & tracestate and records publish span.
        mimir_common::tracing::with_trace_context(sampled_tc.clone(), async {
            client
                .produce_sync(WriterRecord {
                    topic: "ingest-tr".to_string(),
                    partition: 0,
                    key: Bytes::from_static(b"t1"),
                    value: Bytes::from_static(b"v1"),
                    ..Default::default()
                })
                .await
                .unwrap();
        })
        .await;

        // 2. Unsampled trace context omits traceparent & tracestate and records no span.
        mimir_common::tracing::with_trace_context(unsampled_tc, async {
            client
                .produce_sync(WriterRecord {
                    topic: "ingest-tr".to_string(),
                    partition: 0,
                    key: Bytes::from_static(b"t2"),
                    value: Bytes::from_static(b"v2"),
                    ..Default::default()
                })
                .await
                .unwrap();
        })
        .await;

        // 3. No trace context omits traceparent & tracestate.
        client
            .produce_sync(WriterRecord {
                topic: "ingest-tr".to_string(),
                partition: 0,
                key: Bytes::from_static(b"t3"),
                value: Bytes::from_static(b"v3"),
                ..Default::default()
            })
            .await
            .unwrap();

        {
            let hdrs = captured_headers.lock();
            assert_eq!(hdrs.len(), 3);
            let tp = hdrs[0]
                .iter()
                .find(|(k, _)| k == "traceparent")
                .map(|(_, v)| String::from_utf8_lossy(v).to_string());
            assert_eq!(tp, Some(sampled_tc.to_traceparent()));
            let ts = hdrs[0]
                .iter()
                .find(|(k, _)| k == "tracestate")
                .map(|(_, v)| String::from_utf8_lossy(v).to_string());
            assert_eq!(ts.as_deref(), Some("rojo=00f067aa0ba902b7"));

            assert!(
                !hdrs[1]
                    .iter()
                    .any(|(k, _)| k == "traceparent" || k == "tracestate"),
                "unsampled trace must not inject headers, got {:?}",
                hdrs[1]
            );
            assert!(
                !hdrs[2]
                    .iter()
                    .any(|(k, _)| k == "traceparent" || k == "tracestate"),
                "absent trace must not inject headers, got {:?}",
                hdrs[2]
            );
        }

        // Now enable a tracing runtime (even with AlwaysOff root sampler) and verify a sampled
        // parent still mints a child producer span (same trace_id, fresh span_id) and exports
        // "<topic> publish" with kind=4 and parent_span_id=Some(sampled_tc.span_id).
        let exported_spans: Arc<SyncMutex<Vec<mimir_common::tracing::ExportedSpan>>> =
            Arc::new(SyncMutex::new(Vec::new()));
        let exp_cap = Arc::clone(&exported_spans);
        client.set_test_tracing(Some(mimir_common::tracing::TracingRuntime {
            enabled: true,
            service_name: "mimir-test".to_string(),
            propagators: mimir_common::tracing::PropagatorSet::default(),
            sampler: mimir_common::tracing::SamplerKind::AlwaysOff,
            resource_attributes: Vec::new(),
            exporter: Some(Arc::new(move |s| {
                exp_cap.lock().push(s);
            })),
        }));
        mimir_common::tracing::with_trace_context(sampled_tc.clone(), async {
            client
                .produce_sync(WriterRecord {
                    topic: "ingest-tr".to_string(),
                    partition: 0,
                    key: Bytes::from_static(b"t4"),
                    value: Bytes::from_static(b"v4"),
                    ..Default::default()
                })
                .await
                .unwrap();
        })
        .await;
        client.set_test_tracing(None);

        let hdrs = captured_headers.lock();
        assert_eq!(hdrs.len(), 4);
        let child_tp = hdrs[3]
            .iter()
            .find(|(k, _)| k == "traceparent")
            .map(|(_, v)| String::from_utf8_lossy(v).to_string())
            .expect("child traceparent must be injected");
        let parsed_child = mimir_common::tracing::parse_traceparent(&child_tp).unwrap();
        assert!(parsed_child.is_sampled());
        assert_eq!(parsed_child.trace_id, sampled_tc.trace_id);
        assert_ne!(parsed_child.span_id, sampled_tc.span_id);
        drop(hdrs);

        let spans = exported_spans.lock();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "ingest-tr publish");
        assert_eq!(spans[0].kind, 4);
        assert_eq!(spans[0].trace_id, sampled_tc.trace_id);
        assert_eq!(spans[0].span_id, parsed_child.span_id);
        assert_eq!(spans[0].parent_span_id, Some(sampled_tc.span_id));
        assert!(!spans[0].status_error);

        client.close();
        srv.abort();
    }

    #[tokio::test]
    async fn writer_client_metrics_carry_node_id_label_via_real_broker_exchange() {
        use bytes::{BufMut, BytesMut};
        use kafka_protocol::messages::api_versions_response::{ApiVersion, ApiVersionsResponse};
        use kafka_protocol::messages::metadata_response::{
            MetadataResponse, MetadataResponseBroker, MetadataResponsePartition,
            MetadataResponseTopic,
        };
        use kafka_protocol::messages::produce_response::{
            PartitionProduceResponse, ProduceResponse, TopicProduceResponse,
        };
        use kafka_protocol::messages::{
            ApiKey, BrokerId, ProduceRequest, RequestHeader, ResponseHeader, TopicName,
        };
        use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
        use mimir_config::types::StringSliceCSV;
        use mimir_config::GoDuration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let (mut rd, mut wr) = stream.split();
                    loop {
                        let mut len_buf = [0u8; 4];
                        if rd.read_exact(&mut len_buf).await.is_err() {
                            break;
                        }
                        let len = u32::from_be_bytes(len_buf) as usize;
                        let mut payload = vec![0u8; len];
                        if rd.read_exact(&mut payload).await.is_err() {
                            break;
                        }
                        let mut buf = Bytes::from(payload);
                        let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                        let ver = i16::from_be_bytes([buf[2], buf[3]]);
                        let api_key = ApiKey::try_from(key_i16).unwrap();
                        let req_hdr =
                            RequestHeader::decode(&mut buf, api_key.request_header_version(ver))
                                .unwrap();
                        let mut out = BytesMut::new();
                        out.put_u32(0);
                        let resp_hdr_ver = if api_key == ApiKey::ApiVersions {
                            0
                        } else {
                            api_key.response_header_version(ver)
                        };
                        let mut resp_hdr = ResponseHeader::default();
                        resp_hdr.correlation_id = req_hdr.correlation_id;
                        resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();

                        match api_key {
                            ApiKey::ApiVersions => {
                                let mut r = ApiVersionsResponse::default();
                                for (k, mn, mx) in [
                                    (ApiKey::ApiVersions as i16, 0, 3),
                                    (ApiKey::Metadata as i16, 0, 12),
                                    (ApiKey::Produce as i16, 3, 9),
                                ] {
                                    let mut av = ApiVersion::default();
                                    av.api_key = k;
                                    av.min_version = mn;
                                    av.max_version = mx;
                                    r.api_keys.push(av);
                                }
                                r.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Metadata => {
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(0);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = addr.port() as i32;
                                let mut t = MetadataResponseTopic::default();
                                t.name = Some(TopicName(StrBytes::from_static_str("ingest-kprom")));
                                let mut p = MetadataResponsePartition::default();
                                p.partition_index = 0;
                                p.leader_id = BrokerId(0);
                                t.partitions.push(p);
                                let mut r = MetadataResponse::default();
                                r.brokers = vec![b];
                                r.topics = vec![t];
                                r.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Produce => {
                                let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        pr.error_code = 0;
                                        pr.base_offset = 1;
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            _ => {}
                        }
                        let frame_len = (out.len() - 4) as u32;
                        out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                        if wr.write_all(&out).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let reg = prometheus::Registry::new();
        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest-kprom".to_string(),
            producer_compression: "none".to_string(),
            write_timeout: GoDuration::from_secs(2),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);
        let client = KafkaWriterClient::new_with_prefix(
            &cfg,
            4,
            WRITER_METRICS_PREFIX,
            Some(&reg),
            KafkaWriterClientOptions {
                disable_default_topic: false,
                disable_linger: true,
            },
        )
        .unwrap();

        let offset = client
            .produce_sync(WriterRecord {
                topic: "ingest-kprom".to_string(),
                partition: 0,
                key: Bytes::from_static(b"tenant-kprom"),
                value: Bytes::from_static(b"payload-bytes"),
                ..Default::default()
            })
            .await
            .expect("produce_sync against fake broker must succeed");
        assert_eq!(offset, 1);

        let mut buf = Vec::new();
        prometheus::Encoder::encode(&prometheus::TextEncoder::new(), &reg.gather(), &mut buf)
            .unwrap();
        let text = String::from_utf8(buf).unwrap();

        let mut saw_connect = false;
        let mut saw_write = false;
        let mut saw_read = false;
        for line in text.lines() {
            if line.starts_with("cortex_ingest_storage_writer_connects_total{node_id=") {
                let val: f64 = line.rsplit(' ').next().unwrap().parse().unwrap();
                assert!(val >= 1.0, "expected connects >= 1: {line}");
                saw_connect = true;
            }
            if line.starts_with("cortex_ingest_storage_writer_write_bytes_total{node_id=") {
                let val: f64 = line.rsplit(' ').next().unwrap().parse().unwrap();
                assert!(val > 0.0, "expected write_bytes > 0: {line}");
                saw_write = true;
            }
            if line.starts_with("cortex_ingest_storage_writer_read_bytes_total{node_id=") {
                let val: f64 = line.rsplit(' ').next().unwrap().parse().unwrap();
                assert!(val > 0.0, "expected read_bytes > 0: {line}");
                saw_read = true;
            }
        }
        assert!(
            saw_connect && saw_write && saw_read,
            "real broker exchange must populate connects/write_bytes/read_bytes with node_id label:\n{text}"
        );
        assert!(
            text.lines()
                .any(|l| l
                    .starts_with(r#"cortex_ingest_storage_writer_write_bytes_total{node_id="0"}"#)),
            "expected broker node_id=\"0\" write_bytes_total:\n{text}"
        );
        assert!(
            text.lines()
                .any(|l| l
                    .starts_with(r#"cortex_ingest_storage_writer_read_bytes_total{node_id="0"}"#)),
            "expected broker node_id=\"0\" read_bytes_total:\n{text}"
        );
        assert!(
            !text
                .lines()
                .any(|l| l.starts_with("cortex_ingest_storage_writer_connects_total ")),
            "connects_total must carry node_id label, not unlabeled:\n{text}"
        );

        client.close();
        srv.abort();
    }
}
