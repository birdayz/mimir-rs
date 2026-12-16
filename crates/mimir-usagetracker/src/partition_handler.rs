//! Per-partition event/snapshot lifecycle for the usage tracker.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/partition_handler.go

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use mimir_common::services::{
    basic_service, start_and_await_running, ManagedBasicService, Service, ServiceContext,
    ServiceError, State,
};
use mimir_storage::bucket::BucketClient;
use mimir_storage::ingest::labeled_registry::{register_labeled_children, LabeledChildren};
use mimir_storage::ingest::{KafkaClient, KafkaReaderClient, KafkaWriterClient};
use parking_lot::Mutex;
use prometheus::{Counter, CounterVec, Gauge, Opts, Registry};
use prost::Message;
use tracing::{debug, error, warn};

use crate::config::Config;
use crate::tenantshard::Factory;
use crate::tracker_store::{Events, Limiter, TrackerStore};
use crate::usagetrackerpb::{SeriesCreatedEvent, SnapshotEvent, SnapshotFile, SnapshotRecord};

const KAFKA_LIST_OFFSET_END: i64 = -1;

/// Longest a snapshot waits for the consumer to apply the events it checkpoints.
const SNAPSHOT_EVENTS_APPLIED_TIMEOUT: Duration = Duration::from_secs(300);

pub const INSTANCE_RECORD_HEADER: &str = "instance";
pub const EVENT_TYPE_RECORD_HEADER: &str = "event_type";
pub const EVENT_TYPE_SERIES_CREATED: &str = "series_created";
pub const EVENT_TYPE_SNAPSHOT: &str = "snapshot";

#[derive(Debug, Clone)]
pub struct KafkaRecord {
    pub offset: i64,
    pub timestamp_ms: i64,
    pub headers: Vec<(String, Vec<u8>)>,
    pub value: Vec<u8>,
}

/// Records decoded from one fetch plus the cursor the broker says to fetch next, which moves past
/// batches that decode to no records (e.g. transaction control batches).
#[derive(Debug, Clone, Default)]
pub struct FetchBatch {
    pub records: Vec<KafkaRecord>,
    pub next_offset: i64,
}

/// Minimal Kafka surface needed by one partition handler. Tests provide an
/// in-memory implementation.
#[async_trait]
pub trait PartitionBroker: Send + Sync {
    async fn produce(
        &self,
        partition: i32,
        headers: Vec<(String, Vec<u8>)>,
        value: Vec<u8>,
    ) -> Result<i64, String>;
    async fn end_offset(&self, partition: i32) -> Result<i64, String>;
    async fn first_offset_after(&self, partition: i32, millis: i64) -> Result<i64, String>;
    async fn fetch(
        &self,
        partition: i32,
        offset: i64,
        max_records: usize,
        max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>, String>;
    async fn fetch_batch(
        &self,
        partition: i32,
        offset: i64,
        max_records: usize,
        max_wait: Duration,
    ) -> Result<FetchBatch, String> {
        let records = self.fetch(partition, offset, max_records, max_wait).await?;
        let next_offset = records.last().map_or(offset, |r| r.offset + 1);
        Ok(FetchBatch {
            records,
            next_offset,
        })
    }
    /// Log start offset of the events partition; brokers that never truncate keep the default.
    async fn events_start_offset(&self, _partition: i32) -> Result<i64, String> {
        Ok(0)
    }
    async fn snapshots_end_offset(&self, partition: i32) -> Result<i64, String> {
        self.end_offset(partition).await
    }
    async fn snapshots_first_offset_after(
        &self,
        partition: i32,
        millis: i64,
    ) -> Result<i64, String> {
        self.first_offset_after(partition, millis).await
    }
    async fn snapshots_fetch(
        &self,
        partition: i32,
        offset: i64,
        max_records: usize,
        max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>, String> {
        self.fetch(partition, offset, max_records, max_wait).await
    }
    /// Registries holding the broker's own metrics (e.g. its Kafka reader clients). The partition
    /// handler exposes them with the `partition` label while it runs and removes them when it
    /// stops.
    fn metrics_registries(&self) -> Vec<Registry> {
        Vec::new()
    }
    async fn close(&self);
}

pub struct KafkaPartitionBroker {
    events_writer: Arc<KafkaWriterClient>,
    snapshots_writer: Arc<KafkaWriterClient>,
    events_reader: Arc<KafkaReaderClient>,
    snapshots_reader: Arc<KafkaReaderClient>,
    events_topic: String,
    snapshots_topic: String,
    compression: mimir_storage::ingest::KafkaCompression,
    fetch_max_wait: Duration,
    metrics: Vec<Registry>,
}

impl KafkaPartitionBroker {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        events_writer: Arc<KafkaWriterClient>,
        snapshots_writer: Arc<KafkaWriterClient>,
        events_reader: Arc<KafkaReaderClient>,
        snapshots_reader: Arc<KafkaReaderClient>,
        events_topic: String,
        snapshots_topic: String,
        compression: mimir_storage::ingest::KafkaCompression,
        fetch_max_wait: Duration,
    ) -> Self {
        Self {
            events_writer,
            snapshots_writer,
            events_reader,
            snapshots_reader,
            events_topic,
            snapshots_topic,
            compression,
            fetch_max_wait,
            metrics: Vec::new(),
        }
    }

    pub fn with_metrics_registries(mut self, metrics: Vec<Registry>) -> Self {
        self.metrics = metrics;
        self
    }

    fn writer(&self, partition: i32) -> (&Arc<KafkaWriterClient>, &str) {
        if partition < 0 {
            (&self.snapshots_writer, self.snapshots_topic.as_str())
        } else {
            (&self.events_writer, self.events_topic.as_str())
        }
    }

    async fn produce_to(
        &self,
        writer: &Arc<KafkaWriterClient>,
        topic: &str,
        partition: i32,
        headers: Vec<(String, Vec<u8>)>,
        value: Vec<u8>,
    ) -> Result<i64, String> {
        let record = mimir_storage::ingest::writer_client::WriterRecord {
            topic: topic.to_string(),
            partition,
            key: Bytes::new(),
            value: Bytes::from(value),
            headers: headers
                .into_iter()
                .map(|(k, v)| (k, Bytes::from(v)))
                .collect(),
            timestamp_ms: None,
            offset: 0,
        };
        let _ = self.compression;
        let _ = &self.events_topic;
        writer.produce_sync(record).await.map_err(|e| e.to_string())
    }
}

#[async_trait]
impl PartitionBroker for KafkaPartitionBroker {
    async fn produce(
        &self,
        partition: i32,
        headers: Vec<(String, Vec<u8>)>,
        value: Vec<u8>,
    ) -> Result<i64, String> {
        let (writer, topic) = self.writer(partition);
        let actual_partition = if partition < 0 {
            -partition - 1
        } else {
            partition
        };
        self.produce_to(writer, topic, actual_partition, headers, value)
            .await
    }

    async fn end_offset(&self, partition: i32) -> Result<i64, String> {
        self.events_reader
            .inner()
            .list_offset_with_timestamp(&self.events_topic, partition, KAFKA_LIST_OFFSET_END)
            .await
            .map(|o| o.offset)
            .map_err(|e| e.to_string())
    }

    async fn first_offset_after(&self, partition: i32, millis: i64) -> Result<i64, String> {
        let offset = self
            .events_reader
            .inner()
            .list_offset_with_timestamp(&self.events_topic, partition, millis)
            .await
            .map(|o| o.offset)
            .map_err(|e| e.to_string())?;
        if offset < 0 {
            return self.end_offset(partition).await;
        }
        Ok(offset)
    }

    async fn snapshots_end_offset(&self, partition: i32) -> Result<i64, String> {
        self.snapshots_reader
            .inner()
            .list_offset_with_timestamp(&self.snapshots_topic, partition, KAFKA_LIST_OFFSET_END)
            .await
            .map(|o| o.offset)
            .map_err(|e| e.to_string())
    }

    async fn snapshots_first_offset_after(
        &self,
        partition: i32,
        millis: i64,
    ) -> Result<i64, String> {
        let offset = self
            .snapshots_reader
            .inner()
            .list_offset_with_timestamp(&self.snapshots_topic, partition, millis)
            .await
            .map(|o| o.offset)
            .map_err(|e| e.to_string())?;
        if offset < 0 {
            return self.snapshots_end_offset(partition).await;
        }
        Ok(offset)
    }

    async fn snapshots_fetch(
        &self,
        partition: i32,
        offset: i64,
        _max_records: usize,
        max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>, String> {
        let res = self
            .snapshots_reader
            .inner()
            .fetch(
                &self.snapshots_topic,
                partition,
                offset,
                max_wait.max(self.fetch_max_wait),
                1,
                50_000_000,
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(res
            .records
            .into_iter()
            .map(|r| KafkaRecord {
                offset: r.offset,
                timestamp_ms: r.timestamp_ms,
                headers: r
                    .headers
                    .into_iter()
                    .map(|(k, v)| (k, v.to_vec()))
                    .collect(),
                value: r.value.to_vec(),
            })
            .collect())
    }

    async fn fetch(
        &self,
        partition: i32,
        offset: i64,
        max_records: usize,
        max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>, String> {
        Ok(self
            .fetch_batch(partition, offset, max_records, max_wait)
            .await?
            .records)
    }

    async fn fetch_batch(
        &self,
        partition: i32,
        offset: i64,
        _max_records: usize,
        max_wait: Duration,
    ) -> Result<FetchBatch, String> {
        let res = self
            .events_reader
            .inner()
            .fetch(
                &self.events_topic,
                partition,
                offset,
                max_wait.max(self.fetch_max_wait),
                1,
                50_000_000,
            )
            .await
            .map_err(|e| e.to_string())?;
        let records = res
            .records
            .into_iter()
            .map(|r| KafkaRecord {
                offset: r.offset,
                timestamp_ms: r.timestamp_ms,
                headers: r
                    .headers
                    .into_iter()
                    .map(|(k, v)| (k, v.to_vec()))
                    .collect(),
                value: r.value.to_vec(),
            })
            .collect();
        Ok(FetchBatch {
            records,
            next_offset: res.next_fetch_offset,
        })
    }

    async fn events_start_offset(&self, partition: i32) -> Result<i64, String> {
        self.events_reader
            .inner()
            .fetch_partition_start_offset(&self.events_topic, partition)
            .await
            .map_err(|e| e.to_string())
    }

    fn metrics_registries(&self) -> Vec<Registry> {
        self.metrics.clone()
    }

    async fn close(&self) {
        self.events_reader.close().await;
        self.snapshots_reader.close().await;
    }
}

pub type ConsumeEventCallback = Arc<dyn Fn(&str) + Send + Sync>;

pub struct PartitionHandler {
    cfg: Arc<Config>,
    partition_id: i32,
    instance_id: String,
    store: Arc<TrackerStore>,
    broker: Arc<dyn PartitionBroker>,
    bucket: Arc<BucketClient>,
    registry: Option<Arc<Registry>>,
    /// Go's per-handler `reg`: the handler's own counters and the partition lifecycler's metrics.
    /// Together with the broker's registries it is exposed through `registry` as one collector
    /// with the `partition` label while the handler runs.
    metrics_registry: Registry,
    partition_collector: Mutex<Option<LabeledChildren>>,
    store_collector_registered: AtomicBool,

    snapshots_tx: tokio::sync::mpsc::Sender<(i64, SnapshotEvent)>,
    snapshots_rx: tokio::sync::Mutex<tokio::sync::mpsc::Receiver<(i64, SnapshotEvent)>>,
    pending_snapshot_offsets: Mutex<BTreeSet<i64>>,
    /// Shard snapshot events that could not be loaded (or queued). Their offsets stay in
    /// `pending_snapshot_offsets`, so the applied watermark never moves past state this instance
    /// lacks; they are retried until loaded or older than the idle timeout.
    failed_snapshot_events: Mutex<BTreeMap<i64, SnapshotEvent>>,
    pending_rx: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>>,

    ignore_snapshot_events_until: AtomicI64,
    loaded_last_snapshot_timestamp: Mutex<Option<SystemTime>>,

    snapshot_load_failed_at_startup: Gauge,
    event_fetch_failures: Counter,
    series_created_events_received: Counter,
    series_created_events_total_errors: CounterVec,
    series_created_events_publish_failures: Counter,
    snapshot_events_received: Counter,
    snapshot_events_total_errors: CounterVec,
    snapshot_events_publish_failures: Counter,

    service: std::sync::OnceLock<Arc<ManagedBasicService>>,
    stopping: Arc<AtomicBool>,
    on_consume_event: Mutex<Option<ConsumeEventCallback>>,
    force_update_limits: Arc<tokio::sync::Notify>,
    consume_offset: AtomicI64,
    last_published_event_offset: AtomicI64,
    lifecycler: Mutex<Option<Arc<mimir_ring::partition_ring::PartitionInstanceLifecycler>>>,
}

impl PartitionHandler {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        partition_id: i32,
        cfg: Arc<Config>,
        broker: Arc<dyn PartitionBroker>,
        bucket: Arc<BucketClient>,
        limiter: Arc<dyn Limiter>,
        new_shard: Factory,
        instance_id: String,
        registry: Option<Arc<Registry>>,
    ) -> Arc<Self> {
        let (pending_tx, pending_rx) = tokio::sync::mpsc::unbounded_channel();
        let events: Arc<dyn Events> = Arc::new(ChannelEvents {
            sender: Arc::new(pending_tx.clone()),
        });
        let store = TrackerStore::new(
            cfg.idle_timeout,
            cfg.user_close_to_limit_percentage_threshold as u64,
            limiter,
            events,
            cfg.enable_verbose_series_creation_deletion_prometheus_metrics,
            cfg.min_time_between_shards_cleanup,
            new_shard,
        );
        let (snapshots_tx, snapshot_rx) =
            tokio::sync::mpsc::channel(cfg.num_shards.max(1) as usize);
        let metrics_registry = Registry::new();
        let metrics = PartitionMetrics::new(&metrics_registry);
        let handler = Arc::new(PartitionHandler {
            cfg,
            partition_id,
            instance_id,
            store,
            broker,
            bucket,
            registry,
            metrics_registry,
            partition_collector: Mutex::new(None),
            store_collector_registered: AtomicBool::new(false),
            snapshots_tx,
            snapshots_rx: tokio::sync::Mutex::new(snapshot_rx),
            pending_rx: tokio::sync::Mutex::new(pending_rx),
            pending_snapshot_offsets: Mutex::new(BTreeSet::new()),
            failed_snapshot_events: Mutex::new(BTreeMap::new()),
            ignore_snapshot_events_until: AtomicI64::new(0),
            loaded_last_snapshot_timestamp: Mutex::new(None),
            snapshot_load_failed_at_startup: metrics.snapshot_load_failed_at_startup,
            event_fetch_failures: metrics.event_fetch_failures,
            series_created_events_received: metrics.series_created_events_received,
            series_created_events_total_errors: metrics.series_created_events_total_errors,
            series_created_events_publish_failures: metrics.series_created_events_publish_failures,
            snapshot_events_received: metrics.snapshot_events_received,
            snapshot_events_total_errors: metrics.snapshot_events_total_errors,
            snapshot_events_publish_failures: metrics.snapshot_events_publish_failures,
            service: std::sync::OnceLock::new(),
            stopping: Arc::new(AtomicBool::new(false)),
            on_consume_event: Mutex::new(None),
            force_update_limits: Arc::new(tokio::sync::Notify::new()),
            consume_offset: AtomicI64::new(0),
            last_published_event_offset: AtomicI64::new(0),
            lifecycler: Mutex::new(None),
        });
        let weak = Arc::downgrade(&handler);
        let service = basic_service(
            Some(Box::new({
                let weak = weak.clone();
                move |ctx| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        if let Some(h) = weak.upgrade() {
                            h.start(ctx).await?;
                        }
                        Ok(())
                    })
                }
            })),
            Some(Box::new({
                let weak = weak.clone();
                move |ctx| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        if let Some(h) = weak.upgrade() {
                            h.run(ctx).await?;
                        }
                        Ok(())
                    })
                }
            })),
            Some(Box::new(move |_err| {
                let weak = weak.clone();
                Box::pin(async move {
                    if let Some(h) = weak.upgrade() {
                        h.stop().await?;
                    }
                    Ok(())
                })
            })),
        );
        let _ = handler.service.set(service);
        handler
    }

    pub fn store(&self) -> &Arc<TrackerStore> {
        &self.store
    }

    /// Registry for metrics owned by this handler's partition (the partition lifecycler's
    /// counters). It is exported with the `partition` label only while the handler runs.
    pub fn metrics_registry(&self) -> &Registry {
        &self.metrics_registry
    }

    pub fn state(&self) -> State {
        self.service.get().map(|s| s.state()).unwrap_or(State::New)
    }

    fn service(&self) -> &Arc<ManagedBasicService> {
        self.service
            .get()
            .unwrap_or_else(|| unreachable!("service initialized"))
    }

    pub async fn start_and_await_running(&self) -> Result<(), String> {
        start_and_await_running(ServiceContext::background(), self.service().as_ref())
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn stop_and_await_terminated(&self) {
        self.service().stop_async();
        let _ = self.service().await_terminated().await;
    }

    pub fn set_on_consume_event(&self, f: Arc<dyn Fn(&str) + Send + Sync>) {
        *self.on_consume_event.lock() = Some(f);
    }

    pub fn force_update_limits(&self) {
        self.force_update_limits.notify_one();
    }

    pub fn set_remove_owner_on_shutdown(&self, remove: bool) {
        if let Some(lifecycler) = self.lifecycler.lock().as_ref() {
            lifecycler.set_remove_owner_on_shutdown(remove);
        }
    }

    pub fn set_lifecycler(
        &self,
        lifecycler: Arc<mimir_ring::partition_ring::PartitionInstanceLifecycler>,
    ) {
        *self.lifecycler.lock() = Some(lifecycler);
    }

    /// A failed start never reaches the stopping hook, so every registration made on the way is
    /// rolled back here and nothing of a half-started handler stays scrapeable.
    async fn start(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        let res = self.start_inner(ctx).await;
        if res.is_err() {
            self.unregister_metrics();
        }
        res
    }

    async fn start_inner(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        self.register_collector()?;
        if let Err(err) = self.try_load_snapshot_and_events(ctx.clone()).await {
            self.snapshot_load_failed_at_startup.set(1.0);
            match err {
                StartupLoadError::Failed(err) => {
                    return Err(ServiceError::failure(format!(
                        "unable to load events in reasonable amount of time, if this prevents startup multiple times, consider setting -usage-tracker.skip-snapshot-loading-at-startup=true temporarily: {err}"
                    )));
                }
                StartupLoadError::TimedOut => {
                    error!("snapshot and events loading timed out at startup, starting with partial state");
                }
            }
        }
        self.store.update_limits();
        self.register_store_collector()?;
        let lifecycler = self.lifecycler.lock().clone();
        if let Some(lifecycler) = lifecycler {
            let svc = lifecycler.into_service();
            start_and_await_running(ServiceContext::background(), svc.as_ref())
                .await
                .map_err(|e| {
                    ServiceError::failure(format!("unable to start partition lifecycler: {e}"))
                })?;
        }
        Ok(())
    }

    async fn run(self: &Arc<Self>, ctx: ServiceContext) -> Result<(), ServiceError> {
        let mut cleanup = tokio::time::interval(Duration::from_secs(60));
        let mut limits = tokio::time::interval(Duration::from_secs(1));
        cleanup.tick().await;
        limits.tick().await;
        let handles = vec![
            tokio::spawn(Arc::clone(self).consume_events(ctx.clone())),
            tokio::spawn(Arc::clone(self).publish_created_events(ctx.clone())),
            tokio::spawn(Arc::clone(self).load_snapshots_from_events(ctx.clone())),
            tokio::spawn(Arc::clone(self).publish_snapshots(ctx.clone())),
        ];
        loop {
            tokio::select! {
                _ = ctx.canceled() => break,
                _ = cleanup.tick() => self.store.cleanup(SystemTime::now()),
                _ = limits.tick() => self.store.update_limits(),
                _ = self.force_update_limits.notified() => self.store.update_limits(),
            }
        }
        self.stopping.store(true, Ordering::Release);
        for handle in handles {
            let _ = handle.await;
        }
        Ok(())
    }

    fn store_collector(&self) -> Box<dyn prometheus::core::Collector> {
        Box::new(
            crate::tracker_store_collector::PartitionTrackerStoreCollector::for_partition(
                Arc::clone(&self.store),
                self.partition_id,
            ),
        )
    }

    /// Go `registerer.Register(p.collector)`: the partition's child registries as one collector.
    fn register_collector(&self) -> Result<(), ServiceError> {
        let Some(parent) = &self.registry else {
            return Ok(());
        };
        let mut children = vec![self.metrics_registry.clone()];
        children.extend(self.broker.metrics_registries());
        let partition = self.partition_id.to_string();
        let handle = register_labeled_children(
            parent,
            children,
            &[("partition", partition.as_str())],
            Some(crate::kafka_metrics::double_underscore),
        )
        .map_err(|e| {
            ServiceError::failure(format!(
                "unable to register partition handler collector as Prometheus collector: {e}"
            ))
        })?;
        *self.partition_collector.lock() = Some(handle);
        Ok(())
    }

    /// Go `partitionRegisterer.Register(p.store)`, done only after the snapshot and events were
    /// loaded so a scrape never sees a partially restored store.
    fn register_store_collector(&self) -> Result<(), ServiceError> {
        let Some(parent) = &self.registry else {
            return Ok(());
        };
        parent.register(self.store_collector()).map_err(|e| {
            ServiceError::failure(format!(
                "unable to register tracker store as Prometheus collector: {e}"
            ))
        })?;
        self.store_collector_registered
            .store(true, Ordering::Release);
        Ok(())
    }

    /// Removes only what this handler registered, so a replacement handler for the same
    /// partition is never affected.
    fn unregister_metrics(&self) {
        let Some(parent) = &self.registry else {
            return;
        };
        if self.store_collector_registered.swap(false, Ordering::AcqRel) {
            let _ = parent.unregister(self.store_collector());
        }
        if let Some(handle) = self.partition_collector.lock().take() {
            handle.unregister(parent);
        }
    }

    async fn stop(&self) -> Result<(), ServiceError> {
        self.unregister_metrics();
        self.stopping.store(true, Ordering::Release);
        let lifecycler = self.lifecycler.lock().clone();
        if let Some(lifecycler) = lifecycler {
            let svc = lifecycler.into_service();
            svc.stop_async();
            let _ = svc.await_terminated().await;
        }
        self.broker.close().await;
        Ok(())
    }

    async fn consume_events(self: Arc<Self>, ctx: ServiceContext) {
        while !ctx.is_canceled() {
            let offset = self.last_consumed_offset();
            let fetched = tokio::select! {
                _ = ctx.canceled() => break,
                res = self.broker.fetch_batch(
                    self.partition_id,
                    offset,
                    self.cfg.max_events_fetch_size as usize,
                    Duration::from_secs(1),
                ) => res,
            };
            let pause = match fetched {
                Ok(batch) => {
                    let progressed = !batch.records.is_empty() || batch.next_offset > offset;
                    for r in batch.records {
                        self.process_record(r).await;
                    }
                    self.consume_offset
                        .fetch_max(batch.next_offset, Ordering::AcqRel);
                    (!progressed).then_some(Duration::from_millis(10))
                }
                Err(e) => {
                    self.event_fetch_failures.inc();
                    debug!(err = %e, "failed to fetch event records");
                    Some(Duration::from_millis(100))
                }
            };
            if let Some(pause) = pause {
                tokio::select! {
                    _ = ctx.canceled() => break,
                    _ = tokio::time::sleep(pause) => {}
                }
            }
        }
    }

    async fn publish_created_events(self: Arc<Self>, ctx: ServiceContext) {
        let mut rx = self.pending_rx.lock().await;
        let mut batch_tick = tokio::time::interval(
            self.cfg
                .created_series_events_batch_ttl
                .max(Duration::from_millis(1)),
        );
        batch_tick.tick().await;
        let mut batch: Vec<Vec<u8>> = Vec::new();
        loop {
            tokio::select! {
                _ = ctx.canceled() => break,
                _ = batch_tick.tick() => self.flush_created_batch(&ctx, &mut batch).await,
                event = rx.recv() => match event {
                    Some(data) => {
                        batch.push(data);
                        if batch.len() >= 64 {
                            self.flush_created_batch(&ctx, &mut batch).await;
                        }
                    }
                    None => break,
                },
            }
        }
    }

    async fn load_snapshots_from_events(self: Arc<Self>, ctx: ServiceContext) {
        let mut rx = self.snapshots_rx.lock().await;
        let retry_every = self
            .cfg
            .snapshots_load_backoff
            .min_period
            .as_std()
            .unwrap_or_default()
            .max(Duration::from_millis(10));
        let mut retry_tick = tokio::time::interval(retry_every);
        retry_tick.tick().await;
        loop {
            tokio::select! {
                _ = ctx.canceled() => break,
                _ = retry_tick.tick() => self.retry_failed_snapshot_events(&ctx).await,
                event = rx.recv() => match event {
                    Some((offset, ev)) => {
                        let loaded = tokio::select! {
                            _ = ctx.canceled() => break,
                            res = self.load_snapshot_event(&ctx, ev.clone()) => res,
                        };
                        self.settle_snapshot_event(offset, ev, loaded);
                    }
                    None => break,
                },
            }
        }
    }

    /// Only a successful load (or an event too old to matter) lets the offset leave the pending
    /// set; a failure keeps it there so the checkpoint cannot skip the missing state.
    fn settle_snapshot_event(&self, offset: i64, ev: SnapshotEvent, loaded: Result<(), String>) {
        match loaded {
            Ok(()) => {
                self.failed_snapshot_events.lock().remove(&offset);
                self.pending_snapshot_offsets.lock().remove(&offset);
            }
            Err(err) => {
                error!(offset, err = %err, "failed to load shard snapshot event, will retry");
                self.failed_snapshot_events.lock().insert(offset, ev);
            }
        }
    }

    async fn retry_failed_snapshot_events(&self, ctx: &ServiceContext) {
        let due: Vec<(i64, SnapshotEvent)> = self
            .failed_snapshot_events
            .lock()
            .iter()
            .map(|(offset, ev)| (*offset, ev.clone()))
            .collect();
        for (offset, ev) in due {
            if self.snapshot_event_expired(&ev) {
                self.failed_snapshot_events.lock().remove(&offset);
                self.pending_snapshot_offsets.lock().remove(&offset);
                continue;
            }
            let loaded = tokio::select! {
                _ = ctx.canceled() => return,
                res = self.load_snapshot_event(ctx, ev.clone()) => res,
            };
            self.settle_snapshot_event(offset, ev, loaded);
        }
    }

    fn snapshot_event_expired(&self, ev: &SnapshotEvent) -> bool {
        let event_time = UNIX_EPOCH + Duration::from_millis(ev.timestamp.max(0) as u64);
        SystemTime::now()
            .duration_since(event_time)
            .unwrap_or_default()
            > self.cfg.idle_timeout
    }

    #[doc(hidden)]
    pub fn applied_event_offset_for_tests(&self) -> i64 {
        self.applied_event_offset()
    }

    async fn publish_snapshots(self: Arc<Self>, ctx: ServiceContext) {
        let mut snapshot_tick =
            tokio::time::interval(self.snapshot_interval().max(Duration::from_millis(1)));
        snapshot_tick.tick().await;
        loop {
            tokio::select! {
                _ = ctx.canceled() => break,
                _ = snapshot_tick.tick() => {
                    let res = tokio::select! {
                        _ = ctx.canceled() => break,
                        res = self.publish_snapshot() => res,
                    };
                    if let Err(e) = res {
                        self.snapshot_events_publish_failures.inc();
                        error!(err = %e, "failed to publish snapshot");
                    }
                }
            }
        }
    }

    fn last_consumed_offset(&self) -> i64 {
        self.consume_offset.load(Ordering::Acquire)
    }

    /// Highest event offset known to be reflected in the store: everything up to the consume
    /// cursor, except shard snapshots still queued for loading. Zero means no checkpoint.
    fn applied_event_offset(&self) -> i64 {
        let cursor = self.consume_offset.load(Ordering::Acquire);
        let next_unapplied = self
            .pending_snapshot_offsets
            .lock()
            .first()
            .map_or(cursor, |pending| (*pending).min(cursor));
        (next_unapplied - 1).max(0)
    }

    async fn process_record(&self, record: KafkaRecord) {
        if let Err(err) = self.process_record_inner(record, None).await {
            debug!(err = %err, "failed to process event record");
        }
    }

    async fn process_record_inner(
        &self,
        record: KafkaRecord,
        sync_ctx: Option<&ServiceContext>,
    ) -> Result<(), String> {
        let Some(event_type) = header(&record, EVENT_TYPE_RECORD_HEADER) else {
            self.consume_offset
                .store(record.offset + 1, Ordering::Release);
            return Ok(());
        };
        if sync_ctx.is_none() {
            if let Some(instance) = header(&record, INSTANCE_RECORD_HEADER) {
                if instance == self.instance_id {
                    self.consume_offset
                        .store(record.offset + 1, Ordering::Release);
                    return Ok(());
                }
            }
        }
        match event_type.as_str() {
            EVENT_TYPE_SERIES_CREATED => self.process_series_created_record(&record),
            EVENT_TYPE_SNAPSHOT => self.process_snapshot_record(&record, sync_ctx).await?,
            _ => {}
        }
        self.consume_offset
            .store(record.offset + 1, Ordering::Release);
        if let Some(cb) = self.on_consume_event.lock().as_ref() {
            cb(&event_type);
        }
        Ok(())
    }

    fn process_series_created_record(&self, record: &KafkaRecord) {
        self.series_created_events_received.inc();
        let mut ev = SeriesCreatedEvent::default();
        if ev.merge(record.value.as_slice()).is_err() {
            self.series_created_events_total_errors
                .with_label_values(&["unmarshal"])
                .inc();
            return;
        }
        let ts = UNIX_EPOCH + Duration::from_secs(ev.timestamp.max(0) as u64);
        self.store.process_created_series_event(
            &ev.user_id,
            &mut ev.series_hashes,
            ts,
            SystemTime::now(),
        );
    }

    async fn process_snapshot_record(
        &self,
        record: &KafkaRecord,
        sync_ctx: Option<&ServiceContext>,
    ) -> Result<(), String> {
        if record.offset <= self.ignore_snapshot_events_until.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut ev = SnapshotEvent::default();
        if ev.merge(record.value.as_slice()).is_err() {
            self.snapshot_events_total_errors
                .with_label_values(&["unmarshal_event"])
                .inc();
            return Ok(());
        }
        if self.snapshot_event_expired(&ev) {
            return Ok(());
        }
        match sync_ctx {
            Some(ctx) => self.load_snapshot_event(ctx, ev).await.map_err(|err| {
                format!(
                    "failed to load shard snapshot event at offset {}: {err}",
                    record.offset
                )
            }),
            None => {
                self.pending_snapshot_offsets.lock().insert(record.offset);
                if let Err(err) = self.snapshots_tx.try_send((record.offset, ev)) {
                    let (_, ev) = err.into_inner();
                    self.failed_snapshot_events.lock().insert(record.offset, ev);
                    debug!(offset = record.offset, "shard snapshot event queue is full, retrying it later");
                }
                Ok(())
            }
        }
    }

    async fn download_with_backoff(
        &self,
        ctx: &ServiceContext,
        filename: &str,
    ) -> Result<Bytes, String> {
        let cfg = &self.cfg.snapshots_load_backoff;
        let min = cfg.min_period.as_std().unwrap_or_default();
        let max = cfg.max_period.as_std().unwrap_or_default().max(min);
        let mut delay = min;
        let mut retries = 0i64;
        let mut last_err = String::new();
        while !ctx.is_canceled() && (cfg.max_retries <= 0 || retries < cfg.max_retries) {
            let downloaded = tokio::select! {
                _ = ctx.canceled() => break,
                res = self.bucket.download(filename) => res,
            };
            match downloaded {
                Ok(bytes) => return Ok(bytes),
                Err(e) => {
                    error!(filename, err = %e, retries, "failed to get snapshot file from bucket");
                    last_err = e.to_string();
                    retries += 1;
                    if cfg.max_retries > 0 && retries >= cfg.max_retries {
                        break;
                    }
                    tokio::select! {
                        _ = ctx.canceled() => break,
                        _ = tokio::time::sleep(delay) => {}
                    }
                    delay = (delay * 2).min(max);
                }
            }
        }
        Err(format!(
            "failed to get snapshot file {filename} from bucket ({retries} retries): {last_err}"
        ))
    }

    async fn load_snapshot_event(
        &self,
        ctx: &ServiceContext,
        ev: SnapshotEvent,
    ) -> Result<(), String> {
        self.snapshot_events_received.inc();
        let bytes = match self.download_with_backoff(ctx, &ev.filename).await {
            Ok(b) => b,
            Err(e) => {
                self.snapshot_events_total_errors
                    .with_label_values(&["download"])
                    .inc();
                return Err(e);
            }
        };
        let mut file = SnapshotFile::default();
        if file.merge(bytes.as_ref()).is_err() {
            self.snapshot_events_total_errors
                .with_label_values(&["unmarshal_file"])
                .inc();
            return Err("unmarshal snapshot file".to_string());
        }
        if let Err(e) = self.store.load_snapshots(&file.data, SystemTime::now()) {
            self.snapshot_events_total_errors
                .with_label_values(&["load"])
                .inc();
            return Err(e);
        }
        Ok(())
    }

    async fn flush_created_batch(&self, ctx: &ServiceContext, batch: &mut Vec<Vec<u8>>) {
        for data in batch.drain(..) {
            if ctx.is_canceled() {
                return;
            }
            let headers = vec![
                (
                    EVENT_TYPE_RECORD_HEADER.to_string(),
                    EVENT_TYPE_SERIES_CREATED.as_bytes().to_vec(),
                ),
                (
                    INSTANCE_RECORD_HEADER.to_string(),
                    self.instance_id.as_bytes().to_vec(),
                ),
            ];
            let produced = tokio::select! {
                _ = ctx.canceled() => return,
                res = self.broker.produce(self.partition_id, headers, data) => res,
            };
            match produced {
                Ok(offset) => self
                    .last_published_event_offset
                    .store(offset, Ordering::Release),
                Err(e) => {
                    self.series_created_events_publish_failures.inc();
                    error!(err = %e, "failed to publish series created event");
                }
            }
        }
    }

    pub fn snapshot_interval(&self) -> Duration {
        self.cfg.idle_timeout / 2
    }

    pub async fn publish_snapshot(&self) -> Result<(), String> {
        let mut filenames = Vec::new();
        let mut file = SnapshotFile::default();
        let mut file_data_len = 0usize;
        let t0 = SystemTime::now();
        // Go records the last series-created event this instance published
        // (partitionHandler.lastPublishedEventOffset) in the snapshot record, and a restoring peer
        // resumes right after it. Wait until every event up to that watermark is applied here, so the
        // snapshot covers it and the checkpoint can never skip an event the snapshot lacks.
        let first_snapshot_event_offset = self.last_published_event_offset.load(Ordering::Acquire);
        self.wait_for_events_applied(first_snapshot_event_offset)
            .await?;
        let mut last_snapshot_event_offset = 0i64;

        for s in 0..self.store.num_shards() {
            let shard_snapshot = self.store.snapshot(s as u8, SystemTime::now(), Vec::new());
            file_data_len += shard_snapshot.len();
            file.data.push(shard_snapshot);
            if file_data_len > self.cfg.target_snapshot_file_size_bytes.max(0) as usize {
                let (f, off) = self
                    .write_snapshot_file(&mut file, first_snapshot_event_offset)
                    .await?;
                filenames.extend(f);
                last_snapshot_event_offset = off;
                file_data_len = 0;
            }
        }
        if !file.data.is_empty() {
            let (f, off) = self
                .write_snapshot_file(&mut file, first_snapshot_event_offset)
                .await?;
            filenames.extend(f);
            last_snapshot_event_offset = off;
        }

        let record = SnapshotRecord {
            timestamp: millis(t0),
            filenames,
            last_event_offset_published_before_snapshot: first_snapshot_event_offset,
            last_snapshot_event_offset,
        };
        let data = record.encode_to_vec();
        self.broker
            .produce(-self.partition_id - 1, Vec::new(), data)
            .await?;
        Ok(())
    }

    async fn wait_for_events_applied(&self, watermark: i64) -> Result<(), String> {
        let started = std::time::Instant::now();
        while self.applied_event_offset() < watermark {
            if started.elapsed() >= SNAPSHOT_EVENTS_APPLIED_TIMEOUT {
                return Err(format!(
                    "events up to offset {watermark} were not applied within {SNAPSHOT_EVENTS_APPLIED_TIMEOUT:?} (applied up to {}), not publishing a snapshot that could skip them",
                    self.applied_event_offset()
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }

    async fn write_snapshot_file(
        &self,
        file: &mut SnapshotFile,
        _first_snapshot_event_offset: i64,
    ) -> Result<(Vec<String>, i64), String> {
        let data = file.encode_to_vec();
        // Upstream sleeps 1ms so snapshot file names (millisecond timestamp)
        // are unique across files of the same snapshot.
        tokio::time::sleep(Duration::from_millis(1)).await;
        let filename = crate::tracker::snapshot_filename(
            SystemTime::now(),
            &self.instance_id,
            self.partition_id,
        );
        self.bucket
            .upload(&filename, data)
            .await
            .map_err(|e| e.to_string())?;
        let event = SnapshotEvent {
            timestamp: millis(SystemTime::now()),
            filename: filename.clone(),
        };
        let event_data = event.encode_to_vec();
        let headers = vec![
            (
                EVENT_TYPE_RECORD_HEADER.to_string(),
                EVENT_TYPE_SNAPSHOT.as_bytes().to_vec(),
            ),
            (
                INSTANCE_RECORD_HEADER.to_string(),
                self.instance_id.as_bytes().to_vec(),
            ),
        ];
        let offset = self
            .broker
            .produce(self.partition_id, headers, event_data)
            .await?;
        file.data.clear();
        Ok((vec![filename], offset))
    }

    async fn try_load_snapshot_and_events(
        &self,
        ctx: ServiceContext,
    ) -> Result<(), StartupLoadError> {
        match tokio::time::timeout(
            self.snapshot_interval(),
            self.load_snapshot_and_events(&ctx),
        )
        .await
        {
            Ok(result) => result.map_err(StartupLoadError::Failed),
            Err(_) => Err(StartupLoadError::TimedOut),
        }
    }

    async fn load_snapshot_and_events(&self, ctx: &ServiceContext) -> Result<(), String> {
        let events_offset = self
            .load_last_snapshot_record_and_get_events_offset(ctx)
            .await?;
        self.load_events(ctx, events_offset).await
    }

    async fn load_last_snapshot_record_and_get_events_offset(
        &self,
        ctx: &ServiceContext,
    ) -> Result<i64, String> {
        if self.cfg.skip_snapshot_loading_at_startup {
            warn!("configured to skip snapshot loading at startup");
            return Ok(0);
        }
        let end = self
            .broker
            .snapshots_end_offset(self.partition_id)
            .await
            .map_err(|e| format!("failed to find end offset for snapshots topic: {e}"))?;
        if end <= 0 {
            return Ok(0);
        }
        let after_idle = self
            .broker
            .snapshots_first_offset_after(
                self.partition_id,
                millis(SystemTime::now() - self.cfg.idle_timeout),
            )
            .await
            .map_err(|e| {
                format!("failed to find first snapshot offset after idle timeout: {e}")
            })?;
        let after_idle = if after_idle < 0 { end } else { after_idle };
        if after_idle >= end {
            return Ok(0);
        }
        let records = self
            .broker
            .snapshots_fetch(self.partition_id, end - 1, 1, Duration::from_secs(1))
            .await
            .map_err(|e| format!("failed to retrieve last snapshot: {e}"))?;
        let Some(record) = records.into_iter().last() else {
            return Err("didn't get any snapshot records from the snapshots topic".to_string());
        };
        let snapshot = SnapshotRecord::decode(record.value.as_slice())
            .map_err(|e| format!("failed to unmarshal snapshot record: {e}"))?;
        let snapshot_time = UNIX_EPOCH + Duration::from_millis(snapshot.timestamp.max(0) as u64);
        if SystemTime::now()
            .duration_since(snapshot_time)
            .unwrap_or_default()
            > self.cfg.idle_timeout
        {
            return Ok(0);
        }
        for filename in &snapshot.filenames {
            let bytes = self.download_with_backoff(ctx, filename).await?;
            let file = SnapshotFile::decode(bytes.as_ref())
                .map_err(|e| format!("failed to unmarshal snapshot file {filename}: {e}"))?;
            self.store
                .load_snapshots(&file.data, SystemTime::now())
                .map_err(|e| format!("failed to load snapshot data from file {filename}: {e}"))?;
        }
        *self.loaded_last_snapshot_timestamp.lock() = Some(snapshot_time);
        self.ignore_snapshot_events_until
            .store(snapshot.last_snapshot_event_offset, Ordering::Release);
        Ok(snapshot.last_event_offset_published_before_snapshot)
    }

    async fn load_events(&self, ctx: &ServiceContext, events_offset: i64) -> Result<(), String> {
        let events_end = self
            .broker
            .end_offset(self.partition_id)
            .await
            .map_err(|e| format!("failed to find end offset for events topic: {e}"))?;
        if events_end <= 0 {
            return Ok(());
        }
        let last_expected_offset = events_end - 1;
        if self.cfg.skip_snapshot_loading_at_startup {
            self.ignore_snapshot_events_until
                .store(last_expected_offset, Ordering::Release);
        }
        if last_expected_offset < events_offset {
            error!(
                last_expected_offset,
                events_offset,
                "snapshot suggested to start consuming events at an offset greater than the last expected offset of the topic"
            );
            self.consume_offset.store(events_end, Ordering::Release);
            return Ok(());
        }
        if events_offset == 0 {
            let start = self
                .broker
                .first_offset_after(
                    self.partition_id,
                    millis(SystemTime::now() - self.cfg.idle_timeout),
                )
                .await
                .map_err(|e| format!("failed to find events offset after idle timeout: {e}"))?;
            let start = if start < 0 { events_end } else { start };
            if start >= events_end {
                self.consume_offset.store(events_end, Ordering::Release);
                return Ok(());
            }
            self.consume_offset.store(start, Ordering::Release);
        } else {
            let log_start = self
                .broker
                .events_start_offset(self.partition_id)
                .await
                .map_err(|e| format!("failed to find start offset for events topic: {e}"))?;
            let start = (events_offset + 1).max(log_start);
            if start >= events_end {
                self.consume_offset.store(events_end, Ordering::Release);
                return Ok(());
            }
            self.consume_offset.store(start, Ordering::Release);
        }
        loop {
            let cursor = self.consume_offset.load(Ordering::Acquire);
            if cursor >= events_end {
                return Ok(());
            }
            if ctx.is_canceled() {
                return Err("canceled while loading events".to_string());
            }
            let batch = self
                .broker
                .fetch_batch(
                    self.partition_id,
                    cursor,
                    self.cfg.max_events_fetch_size as usize,
                    Duration::from_secs(1),
                )
                .await?;
            let progressed = !batch.records.is_empty() || batch.next_offset > cursor;
            for r in batch.records {
                self.process_record_inner(r, Some(ctx)).await?;
            }
            self.consume_offset
                .fetch_max(batch.next_offset, Ordering::AcqRel);
            if !progressed {
                tokio::select! {
                    _ = ctx.canceled() => {}
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {}
                }
            }
        }
    }
}

enum StartupLoadError {
    TimedOut,
    Failed(String),
}

fn header(record: &KafkaRecord, name: &str) -> Option<String> {
    record
        .headers
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| String::from_utf8_lossy(v).into_owned())
}

fn millis(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

struct ChannelEvents {
    sender: Arc<tokio::sync::mpsc::UnboundedSender<Vec<u8>>>,
}

impl Events for ChannelEvents {
    fn publish_created_series(
        &self,
        tenant_id: &str,
        series: &mut Vec<u64>,
        timestamp: SystemTime,
    ) -> Result<(), String> {
        let ev = SeriesCreatedEvent {
            user_id: tenant_id.to_string(),
            timestamp: timestamp
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0),
            series_hashes: std::mem::take(series),
        };
        let data = ev.encode_to_vec();
        self.sender
            .send(data)
            .map_err(|_| "created series events channel is closed".to_string())
    }
}

struct PartitionMetrics {
    snapshot_load_failed_at_startup: Gauge,
    event_fetch_failures: Counter,
    series_created_events_received: Counter,
    series_created_events_total_errors: CounterVec,
    series_created_events_publish_failures: Counter,
    snapshot_events_received: Counter,
    snapshot_events_total_errors: CounterVec,
    snapshot_events_publish_failures: Counter,
}

impl PartitionMetrics {
    /// Registers into the handler's own registry; the `partition` label is added when that registry
    /// is exported, like Go's `WrapCollectorWith(partitionLabels, reg)`.
    fn new(reg: &Registry) -> Self {
        let counter = |name: &str, help: &str| {
            let c = Counter::new(name, help).unwrap_or_else(|_| {
                Counter::new("invalid_c", "invalid").expect("fallback")
            });
            let _ = reg.register(Box::new(c.clone()));
            c
        };
        let counter_vec = |name: &str, help: &str| {
            let c = CounterVec::new(Opts::new(name, help), &["error"]).unwrap_or_else(|_| {
                CounterVec::new(Opts::new("invalid_cv", "invalid"), &["error"]).expect("fallback")
            });
            let _ = reg.register(Box::new(c.clone()));
            c
        };
        let snapshot_load_failed_at_startup = Gauge::new(
            "cortex_usage_tracker_snapshot_load_failed_at_startup",
            "Set to 1 when the partition handler failed to load the snapshot and events within the snapshot interval at startup; reset to 0 after 10 minutes.",
        )
        .unwrap_or_else(|_| Gauge::new("invalid_g", "invalid").expect("fallback"));
        let _ = reg.register(Box::new(snapshot_load_failed_at_startup.clone()));
        Self {
            snapshot_load_failed_at_startup,
            event_fetch_failures: counter(
                "cortex_usage_tracker_event_fetch_failures_total",
                "Total number of failures while fetching events from Kafka.",
            ),
            series_created_events_received: counter(
                "cortex_usage_tracker_series_created_events_received_total",
                "Total number of series created events received from Kafka.",
            ),
            series_created_events_total_errors: counter_vec(
                "cortex_usage_tracker_series_created_events_errors_total",
                "Total number of errors while processing series created events from Kafka.",
            ),
            series_created_events_publish_failures: counter(
                "cortex_usage_tracker_series_created_events_publish_failures_total",
                "Total number of failures while publishing series created events to Kafka.",
            ),
            snapshot_events_received: counter(
                "cortex_usage_tracker_snapshot_events_received_total",
                "Total number of snapshot events received from Kafka.",
            ),
            snapshot_events_total_errors: counter_vec(
                "cortex_usage_tracker_snapshot_events_errors_total",
                "Total number of errors while processing snapshot events from Kafka.",
            ),
            snapshot_events_publish_failures: counter(
                "cortex_usage_tracker_snapshot_events_publish_failures_total",
                "Total number of failures while publishing snapshot events to Kafka.",
            ),
        }
    }
}

#[allow(dead_code)]
fn _assert_kafka_types(_k: KafkaClient, _r: KafkaReaderClient, _w: KafkaWriterClient) {}
