//! Block-builder service.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/blockbuilder.go

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime};

use mimir_common::services::{basic_service, Service, ServiceError};
use mimir_config::{GoDuration, Overrides};
use mimir_storage::ingest::{
    FetchedRecord, IngestKafkaClient, KafkaReaderClient, PreCommitNotifier, Pusher,
    PusherConsumer, PusherError,
};
use mimir_storage::{BucketClient, ShipperMetrics, TSDBMetrics};
use parking_lot::Mutex;
use prometheus::Registry;
use tracing::{error, info, warn};

use crate::blockbuilder::metrics::{
    new_block_builder_metrics, new_tsdb_builder_metrics, BlockBuilderMetrics, TsdbBuilderMetrics,
};
use crate::blockbuilder::multi_cluster_merge::{
    wait_for_cancel, KafkaClusterOffsetRange, KafkaClusterSource, RecordConsumer,
};
use crate::blockbuilder::tsdb::{new_tsdb_builder, TsdbBuilder};
use crate::config::BlockBuilderConfig;
use crate::schedulerpb::{JobKey, JobSpec, SchedulerClient};

pub struct ClusterResources {
    pub cluster_id: usize,
    pub cfg: mimir_config::KafkaConfig,
    pub client: Option<Arc<IngestKafkaClient>>,
    pub reader: Option<Arc<KafkaReaderClient>>,
}

#[async_trait::async_trait]
pub trait SchedulerClientTrait: Send + Sync {
    async fn run(&self, ctx: tokio::sync::watch::Receiver<bool>);
    async fn close(&self);
    async fn get_job(
        &self,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(JobKey, JobSpec), String>;
    async fn complete_job(&self, key: JobKey) -> Result<(), String>;
    async fn fail_job(&self, key: JobKey) -> Result<(), String>;
}

#[async_trait::async_trait]
impl<C: crate::schedulerpb::SchedulerServiceClient + Clone> SchedulerClientTrait
    for crate::schedulerpb::SchedulerClientImpl<C>
{
    async fn run(&self, ctx: tokio::sync::watch::Receiver<bool>) {
        SchedulerClient::run(self, ctx).await;
    }
    async fn close(&self) {
        SchedulerClient::close(self).await;
    }
    async fn get_job(
        &self,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(JobKey, JobSpec), String> {
        SchedulerClient::get_job(self, ctx).await
    }
    async fn complete_job(&self, key: JobKey) -> Result<(), String> {
        SchedulerClient::complete_job(self, key).await
    }
    async fn fail_job(&self, key: JobKey) -> Result<(), String> {
        SchedulerClient::fail_job(self, key).await
    }
}

/// How long an in-flight job may consume nothing after a shutdown request before it is cancelled
/// and failed. Upstream lets the job run unbounded; this bounds a job whose end offset is never
/// reached.
pub const DEFAULT_SHUTDOWN_NO_PROGRESS_TIMEOUT: Duration = Duration::from_secs(60);

/// Go `NewKafkaReaderClient`: `kgo.FetchMaxPartitionBytes(50_000_000)`; the block-builder reads a
/// single partition, so one poll never carries more than this.
pub const KAFKA_FETCH_MAX_PARTITION_BYTES: i32 = 50_000_000;

pub struct BlockBuilder {
    pub cfg: Arc<BlockBuilderConfig>,
    pub limits: Arc<Overrides>,
    pub bucket_client: BucketClient,
    pub scheduler_client: Arc<dyn SchedulerClientTrait>,
    pub clusters: Vec<ClusterResources>,
    pub block_builder_metrics: BlockBuilderMetrics,
    pub tsdb_builder_metrics: TsdbBuilderMetrics,
    pub tsdb_metrics: Arc<TSDBMetrics>,
    pub pusher_consumer_metrics: mimir_storage::ingest::PusherConsumerMetrics,
    pub service: Arc<dyn Service>,
    shutdown_no_progress_timeout: Duration,
    job_progress: Arc<AtomicU64>,
    fetch_max_bytes: Arc<AtomicI32>,
}

impl BlockBuilder {
    pub fn new(
        cfg: BlockBuilderConfig,
        limits: Arc<Overrides>,
        reg: Option<&Registry>,
    ) -> Result<Arc<Self>, String> {
        let scheduler = crate::schedulerpb::SchedulerClientImpl::new(
            cfg.instance_id.clone(),
            SchedulerRpcClient::from_config(&cfg.scheduler_config),
            duration_from_go(cfg.scheduler_config.update_interval),
            duration_from_go(cfg.scheduler_config.max_update_age),
        )
        .map_err(|e| format!("make scheduler client: {e}"))?;
        Self::new_with_scheduler_client(cfg, limits, reg, Arc::new(scheduler))
    }

    pub fn new_with_scheduler_client(
        cfg: BlockBuilderConfig,
        limits: Arc<Overrides>,
        reg: Option<&Registry>,
        scheduler_client: Arc<dyn SchedulerClientTrait>,
    ) -> Result<Arc<Self>, String> {
        Self::new_with_shutdown_no_progress_timeout(
            cfg,
            limits,
            reg,
            scheduler_client,
            DEFAULT_SHUTDOWN_NO_PROGRESS_TIMEOUT,
        )
    }

    pub fn new_with_shutdown_no_progress_timeout(
        cfg: BlockBuilderConfig,
        limits: Arc<Overrides>,
        reg: Option<&Registry>,
        scheduler_client: Arc<dyn SchedulerClientTrait>,
        shutdown_no_progress_timeout: Duration,
    ) -> Result<Arc<Self>, String> {
        let bucket_client =
            BucketClient::new_client(&cfg.blocks_storage.bucket, "block-builder", reg)
                .map_err(|e| format!("failed to create the bucket client: {e}"))?;
        let clusters = cfg
            .kafka_client_configs()
            .into_iter()
            .enumerate()
            .map(|(cluster_id, cfg)| ClusterResources {
                cluster_id,
                cfg,
                client: None,
                reader: None,
            })
            .collect();
        let tsdb_metrics = TSDBMetrics::new("cortex_blockbuilder_", reg);
        let builder: Arc<BlockBuilder> = Arc::new_cyclic(|weak: &Weak<BlockBuilder>| {
            let weak = weak.clone();
            let start = {
                let weak = weak.clone();
                move |_ctx: mimir_common::services::ServiceContext| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        let this = weak
                            .upgrade()
                            .ok_or_else(|| ServiceError::failure("block builder dropped"))?;
                        this.starting().await.map_err(ServiceError::failure)
                    })
                        as mimir_common::services::BoxFuture<'static, Result<(), ServiceError>>
                }
            };
            let run = {
                let weak = weak.clone();
                move |ctx: mimir_common::services::ServiceContext| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        let this = weak
                            .upgrade()
                            .ok_or_else(|| ServiceError::failure("block builder dropped"))?;
                        this.running(ctx).await
                    })
                        as mimir_common::services::BoxFuture<'static, Result<(), ServiceError>>
                }
            };
            let stop = {
                let weak = weak.clone();
                move |_failure: Option<ServiceError>| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        if let Some(this) = weak.upgrade() {
                            this.stopping().await;
                        }
                        Ok(())
                    })
                        as mimir_common::services::BoxFuture<'static, Result<(), ServiceError>>
                }
            };
            let service: Arc<dyn Service> = basic_service(
                Some(Box::new(start)),
                Some(Box::new(run)),
                Some(Box::new(stop)),
            )
            .with_name("block-builder");
            BlockBuilder {
                cfg: Arc::new(cfg),
                limits,
                bucket_client,
                scheduler_client,
                clusters,
                block_builder_metrics: new_block_builder_metrics(reg),
                tsdb_builder_metrics: new_tsdb_builder_metrics(reg),
                tsdb_metrics,
                pusher_consumer_metrics: mimir_storage::ingest::PusherConsumerMetrics::new(reg),
                service,
                shutdown_no_progress_timeout,
                job_progress: Arc::new(AtomicU64::new(0)),
                fetch_max_bytes: Arc::new(AtomicI32::new(KAFKA_FETCH_MAX_PARTITION_BYTES)),
            }
        });
        Ok(builder)
    }

    /// Lowers the per-fetch byte cap so tests can force a job to span many Kafka fetches. Records
    /// are still handed to the consumer in Go-sized polls, independent of this cap.
    pub fn set_fetch_max_bytes(&self, bytes: i32) {
        self.fetch_max_bytes.store(bytes, Ordering::Relaxed);
    }

    pub fn service(&self) -> Arc<dyn Service> {
        self.service.clone()
    }

    async fn starting(&self) -> Result<(), String> {
        if Path::new(&self.cfg.data_dir).exists() {
            std::fs::remove_dir_all(&self.cfg.data_dir)
                .map_err(|e| format!("removing data dir: {e}"))?;
        }
        std::fs::create_dir_all(&self.cfg.data_dir)
            .map_err(|e| format!("creating data dir: {e}"))?;
        Ok(())
    }

    async fn stopping(&self) {
        for cluster in &self.clusters {
            if let Some(reader) = &cluster.reader {
                reader.close().await;
            }
        }
        self.scheduler_client.close().await;
    }

    async fn running(
        &self,
        ctx: mimir_common::services::ServiceContext,
    ) -> Result<(), ServiceError> {
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let (job_cancel_tx, job_cancel_rx) = tokio::sync::watch::channel(false);
        let idle_cancel_rx = service_cancellation_channel(&ctx);
        let scheduler_client = self.scheduler_client.clone();
        let run_ctx = cancel_rx.clone();
        let run_handle = tokio::spawn(async move { scheduler_client.run(run_ctx).await });
        loop {
            if ctx.is_canceled() {
                let _ = cancel_tx.send(true);
                let _ = run_handle.await;
                return Ok(());
            }
            let job = self.scheduler_client.get_job(&idle_cancel_rx).await;
            match job {
                Ok((key, spec)) => {
                    let consume = self.consume_job_with_ctx(&key, &spec, &job_cancel_rx);
                    tokio::pin!(consume);
                    let consumed = tokio::select! {
                        result = &mut consume => result,
                        _ = self.cancel_job_without_progress_after_shutdown(&ctx, &job_cancel_tx) => {
                            consume.await
                        }
                    };
                    if let Err(err) = consumed {
                        error!(job_id = %key.id, epoch = key.epoch, %err, "failed to consume job");
                        if let Err(fail_err) = self.scheduler_client.fail_job(key.clone()).await {
                            error!(job_id = %key.id, epoch = key.epoch, %fail_err, "failed to fail job");
                        }
                        continue;
                    }
                    if let Err(err) = self.scheduler_client.complete_job(key.clone()).await {
                        error!(job_id = %key.id, epoch = key.epoch, %err, "failed to complete job");
                    }
                }
                Err(err) => {
                    if ctx.is_canceled() {
                        let _ = cancel_tx.send(true);
                        let _ = run_handle.await;
                        return Ok(());
                    }
                    error!(%err, "failed to get job");
                    continue;
                }
            }
        }
    }

    async fn cancel_job_without_progress_after_shutdown(
        &self,
        ctx: &mimir_common::services::ServiceContext,
        job_cancel_tx: &tokio::sync::watch::Sender<bool>,
    ) {
        ctx.canceled().await;
        let mut seen = self.job_progress.load(Ordering::Relaxed);
        loop {
            tokio::time::sleep(self.shutdown_no_progress_timeout).await;
            let now = self.job_progress.load(Ordering::Relaxed);
            if now == seen {
                warn!(
                    timeout = ?self.shutdown_no_progress_timeout,
                    "job made no progress since shutdown was requested; cancelling it"
                );
                let _ = job_cancel_tx.send(true);
                return;
            }
            seen = now;
        }
    }

    pub async fn consume_job(&self, key: &JobKey, spec: &JobSpec) -> Result<(), String> {
        let (_cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        self.consume_job_with_ctx(key, spec, &cancel_rx).await
    }

    async fn consume_job_with_ctx(
        &self,
        key: &JobKey,
        spec: &JobSpec,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        let start = std::time::Instant::now();
        let mut err_result = Ok(());
        if let Err(err) = spec.validate(
            self.cfg.compartments.enabled,
            self.cfg.compartments.num_write_compartments(),
        ) {
            err_result = Err(format!("invalid job spec: {err}"));
        }
        let mut builder: Option<Arc<TsdbBuilder>> = None;
        if err_result.is_ok() {
            let b = Arc::new(new_tsdb_builder(
                spec.partition,
                self.cfg.clone(),
                self.limits.clone(),
                self.tsdb_builder_metrics.clone(),
            ));
            err_result = self.consume_into_builder(&b, spec, ctx).await;
            builder = Some(b);
        }
        if err_result.is_ok() {
            if let Some(builder) = &builder {
                let bucket = self.bucket_client.clone();
                let limits = self.limits.clone();
                match builder
                    .compact_and_upload_async(|tenant, db_dir, metas| {
                        let bucket = bucket.clone();
                        let limits = limits.clone();
                        async move { upload_blocks(&bucket, &limits, &tenant, &db_dir, &metas).await }
                    })
                    .await
                {
                    Ok(metas) => {
                        info!(num_blocks = metas.len(), "done consuming job");
                    }
                    Err(err) => err_result = Err(err),
                }
            }
        }
        if let Some(builder) = builder {
            let _ = builder.close();
        }
        self.block_builder_metrics
            .consume_job_duration
            .with_label_values(&[if err_result.is_ok() { "true" } else { "false" }])
            .observe(start.elapsed().as_secs_f64());
        let _ = key;
        err_result
    }

    async fn consume_into_builder(
        &self,
        builder: &Arc<TsdbBuilder>,
        spec: &JobSpec,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        let active_ranges = self.active_ranges(spec)?;
        if active_ranges.is_empty() {
            return Ok(());
        }
        if self.cfg.compartments.enabled {
            self.consume_multi_cluster(builder, spec, &active_ranges, ctx)
                .await
        } else {
            let range = active_ranges[0].clone();
            self.consume_partition_section(
                builder,
                spec.topic.as_str(),
                spec.partition,
                range.range.start_offset,
                range.range.end_offset,
                0,
                ctx,
            )
            .await
        }
    }

    fn active_ranges(&self, spec: &JobSpec) -> Result<Vec<KafkaClusterOffsetRange>, String> {
        let mut active = Vec::new();
        for (cluster_id, range) in spec.ranges() {
            if cluster_id < 0 || cluster_id as usize >= self.clusters.len() {
                return Err(format!(
                    "job spec references kafka cluster {cluster_id}, but only {} clusters are configured",
                    self.clusters.len()
                ));
            }
            if range.start_offset >= range.end_offset {
                continue;
            }
            active.push(KafkaClusterOffsetRange { range, cluster_id });
        }
        Ok(active)
    }

    async fn consume_multi_cluster(
        &self,
        builder: &Arc<TsdbBuilder>,
        spec: &JobSpec,
        active_ranges: &[KafkaClusterOffsetRange],
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let mut outer = ctx.clone();
        let outer_cancel_tx = cancel_tx.clone();
        tokio::spawn(async move {
            while !*outer.borrow() {
                if outer.changed().await.is_err() {
                    return;
                }
            }
            let _ = outer_cancel_tx.send(true);
        });
        let mut handles = Vec::new();
        let mut sources = Vec::new();
        for range in active_ranges {
            let (source, tx, err_slot) = KafkaClusterSource::new(range.cluster_id, 1000);
            sources.push(source);
            let cluster_id = range.cluster_id;
            let cluster = self.clusters[cluster_id as usize].cfg.clone();
            let topic = spec.topic.clone();
            let partition = spec.partition;
            let start_offset = range.range.start_offset;
            let end_offset = range.range.end_offset;
            let consumer_ctx = cancel_rx.clone();
            let progress = self.job_progress.clone();
            let fetch_max_bytes = self.fetch_max_bytes.load(Ordering::Relaxed);
            let handle = tokio::spawn(async move {
                let keepalive = tx.clone();
                let consumer = ChannelConsumer { tx };
                let mut result = consume_range_with_client(
                    cluster,
                    topic,
                    partition,
                    start_offset,
                    end_offset,
                    consumer,
                    None,
                    false,
                    fetch_max_bytes,
                    &progress,
                    &consumer_ctx,
                )
                .await;
                if let Err(err) = &result {
                    result = Err(format!("consuming kafka cluster {cluster_id}: {err}"));
                }
                let err = result.as_ref().err().cloned();
                *err_slot.lock() = err.clone();
                // Close the channel only after final_err is visible, otherwise the merge
                // can observe a clean EOF and silently drop this cluster's failure.
                drop(keepalive);
                result
            });
            handles.push(handle);
        }
        let consumer = self.pusher_consumer(builder);
        let batch = Arc::new(tokio::sync::Mutex::new(Vec::<FetchedRecord>::new()));
        let merge_result =
            crate::blockbuilder::multi_cluster_merge::merge_sources_by_timestamp_async(
                &cancel_rx,
                &mut sources,
                |record| {
                    let batch = Arc::clone(&batch);
                    let consumer = Arc::clone(&consumer);
                    let builder = Arc::clone(builder);
                    async move {
                        let mut pending = batch.lock().await;
                        pending.push(record);
                        if pending.len() >= 1000 {
                            let records = std::mem::take(&mut *pending);
                            drop(pending);
                            consumer.consume(records).await?;
                            // Go multi_cluster_merge.go: the merge goroutine owns the builder and
                            // runs early head compaction at the batch-flush cadence.
                            if let Err(err) = builder.compact_to_reduce_in_memory_series() {
                                error!(%err, "failed to run early head compaction");
                            }
                        }
                        Ok(())
                    }
                },
            )
            .await;
        let batch = std::mem::take(&mut *batch.lock().await);
        // A producer failure (or merge failure) must unblock sibling producers
        // before joining them; they may be blocked sending into a full channel.
        if merge_result.is_err() {
            let _ = cancel_tx.send(true);
        }
        if merge_result.is_ok() && !batch.is_empty() {
            if let Err(err) = consumer.consume(batch).await {
                let _ = cancel_tx.send(true);
                for handle in handles {
                    let _ = handle.await;
                }
                return Err(err);
            }
        }
        let _ = cancel_tx.send(true);
        for handle in handles {
            let _ = handle.await;
        }
        merge_result
    }

    #[allow(clippy::too_many_arguments)]
    async fn consume_partition_section(
        &self,
        builder: &Arc<TsdbBuilder>,
        topic: &str,
        partition: i32,
        start_offset: i64,
        end_offset: i64,
        cluster_id: usize,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        if start_offset >= end_offset {
            info!("nothing to consume");
            return Ok(());
        }
        let cluster_cfg = self
            .clusters
            .get(cluster_id)
            .ok_or_else(|| format!("cluster {cluster_id} not configured"))?
            .cfg
            .clone();
        let consumer = BuilderConsumerPtr {
            consumer: self.pusher_consumer(builder),
        };
        consume_range_with_client(
            cluster_cfg,
            topic.to_string(),
            partition,
            start_offset,
            end_offset,
            consumer,
            Some(Arc::clone(builder)),
            true,
            self.fetch_max_bytes.load(Ordering::Relaxed),
            &self.job_progress,
            ctx,
        )
        .await
    }

    /// Go `ingest.NewPusherConsumer(builder, b.cfg.Kafka, ...)`: records are batched into shared
    /// appenders (`ingestion_concurrency_*`) instead of one appender per record.
    fn pusher_consumer(&self, builder: &Arc<TsdbBuilder>) -> Arc<PusherConsumer> {
        Arc::new(PusherConsumer::new(
            Arc::new(BuilderPusher {
                builder: Arc::clone(builder),
            }),
            self.cfg.kafka.clone(),
            self.pusher_consumer_metrics.clone(),
        ))
    }
}

struct BuilderPusher {
    builder: Arc<TsdbBuilder>,
}

impl PreCommitNotifier for BuilderPusher {
    fn notify_pre_commit(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async { self.builder.notify_pre_commit() })
    }
}

impl Pusher for BuilderPusher {
    fn push_to_storage_and_release_request(
        &self,
        tenant_id: &str,
        request: mimir_proto::cortexpb::WriteRequest,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), PusherError>> + Send + '_>>
    {
        let builder = Arc::clone(&self.builder);
        let tenant_id = tenant_id.to_string();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                builder.push_to_storage_and_release_request(&tenant_id, &request)
            })
            .await
            .map_err(|err| PusherError::server(format!("push to storage task failed: {err}")))?
            .map_err(PusherError::server)
        })
    }
}

struct ChannelConsumer {
    tx: tokio::sync::mpsc::Sender<FetchedRecord>,
}

#[async_trait::async_trait]
impl RecordConsumer for ChannelConsumer {
    async fn consume(
        &self,
        records: Vec<FetchedRecord>,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        for record in records {
            tokio::select! {
                result = self.tx.send(record) => {
                    result.map_err(|_| "context canceled".to_string())?;
                }
                _ = wait_for_cancel(ctx) => return Err("context canceled".into()),
            }
        }
        Ok(())
    }
}

struct BuilderConsumerPtr {
    consumer: Arc<PusherConsumer>,
}

#[async_trait::async_trait]
impl RecordConsumer for BuilderConsumerPtr {
    async fn consume(
        &self,
        records: Vec<FetchedRecord>,
        _ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        self.consumer.consume(records).await
    }
}

fn take_records_before_end(
    fetched: Vec<FetchedRecord>,
    end_offset: i64,
) -> (Vec<FetchedRecord>, bool) {
    let mut records = Vec::new();
    for record in fetched {
        if record.offset >= end_offset {
            return (records, true);
        }
        records.push(record);
    }
    (records, false)
}

fn service_cancellation_channel(
    ctx: &mimir_common::services::ServiceContext,
) -> tokio::sync::watch::Receiver<bool> {
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let service_ctx = ctx.clone();
    tokio::spawn(async move {
        service_ctx.canceled().await;
        let _ = cancel_tx.send(true);
    });
    cancel_rx
}

#[allow(clippy::too_many_arguments)]
async fn consume_range_with_client<C: RecordConsumer>(
    cfg: mimir_config::KafkaConfig,
    topic: String,
    partition: i32,
    start_offset: i64,
    end_offset: i64,
    consumer: C,
    builder: Option<Arc<TsdbBuilder>>,
    batch_across_fetches: bool,
    fetch_max_bytes: i32,
    progress: &AtomicU64,
    ctx: &tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    let client = IngestKafkaClient::from_config(&cfg, None).map_err(|e| e.to_string())?;
    let mut last_consumed_offset = start_offset - 1;
    let mut first_rec_offset = -1i64;
    let max_wait = Duration::from_nanos(cfg.fetch_max_wait.as_nanos().max(0) as u64);
    let mut pending: Vec<FetchedRecord> = Vec::new();
    let mut pending_bytes = 0usize;
    while last_consumed_offset < end_offset - 1 {
        if *ctx.borrow() {
            return Err("context canceled".into());
        }
        if let Some(builder) = &builder {
            if let Err(err) = builder.compact_to_reduce_in_memory_series() {
                error!(%err, "failed to run early head compaction");
            }
        }
        let fetch_fut = client.fetch(
            &topic,
            partition,
            last_consumed_offset + 1,
            max_wait,
            1,
            fetch_max_bytes,
        );
        tokio::pin!(fetch_fut);
        let fetch = tokio::select! {
            result = &mut fetch_fut => result.map_err(|e| format!("poll fetches: {e}"))?,
            _ = wait_for_cancel(ctx) => return Err("context canceled".into()),
        };
        let (records, reached_end) = take_records_before_end(fetch.records, end_offset);
        for record in &records {
            if first_rec_offset == -1 {
                first_rec_offset = record.offset;
            }
            last_consumed_offset = record.offset;
        }
        let was_empty = records.is_empty();
        if !was_empty {
            progress.fetch_add(1, Ordering::Relaxed);
        }
        if batch_across_fetches {
            // Go hands each poll (up to 50 MB) to a single `PusherConsumer.Consume`, i.e. one
            // appender. Keep feeding the same batch across our smaller fetches so a newer fetch
            // does not commit and push the head's min-time past older records of the same poll.
            pending_bytes += records
                .iter()
                .map(|r| r.key.len() + r.value.len())
                .sum::<usize>();
            pending.extend(records);
            let finished = reached_end || last_consumed_offset >= end_offset - 1;
            if !pending.is_empty()
                && (finished || was_empty || pending_bytes >= KAFKA_FETCH_MAX_PARTITION_BYTES as usize)
            {
                pending_bytes = 0;
                consumer.consume(std::mem::take(&mut pending), ctx).await?;
            }
        } else if !was_empty {
            consumer.consume(records, ctx).await?;
        }
        if reached_end {
            break;
        }
        if was_empty && !reached_end && last_consumed_offset < end_offset - 1 {
            // PollFetches can return a non-failed fetch with zero records. Keep
            // polling until the expected end offset or cancellation, matching
            // the upstream consume loop.
            tokio::select! {
                _ = tokio::task::yield_now() => {}
                _ = wait_for_cancel(ctx) => return Err("context canceled".into()),
            }
        }
    }
    if first_rec_offset == -1 {
        info!("no records were consumed");
    }
    Ok(())
}

async fn upload_blocks(
    bucket: &BucketClient,
    limits: &Arc<Overrides>,
    tenant_id: &str,
    db_dir: &str,
    metas: &[mimir_tsdb::block::BlockMeta],
) -> Result<(), String> {
    let user_bucket = bucket.for_user(tenant_id);
    let ooo_enabled = limits
        .for_tenant(tenant_id)
        .out_of_order_blocks_external_label_enabled;
    for m in metas {
        if m.stats.num_samples == 0 {
            info!(tenant = tenant_id, block = %m.ulid, "skip uploading empty block");
            return Ok(());
        }
        let block_dir = PathBuf::from(db_dir).join(m.ulid.to_string());
        let meta = crate::blockbuilder::tsdb::block_meta_for_upload(m, &block_dir, ooo_enabled);
        let mut backoff = Duration::from_millis(100);
        let mut last_err = None;
        for _ in 0..10 {
            match mimir_storage::upload_block(&user_bucket, &block_dir, Some(meta.clone())).await {
                Ok(_) => {
                    last_err = None;
                    break;
                }
                Err(err) => {
                    warn!(%err, block = %meta.ulid, tenant = tenant_id, "failed to upload block; will retry");
                    last_err = Some(err.to_string());
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                }
            }
        }
        if let Some(err) = last_err {
            return Err(format!(
                "upload block {} (tenant {tenant_id}): {err}",
                meta.ulid
            ));
        }
    }
    Ok(())
}

pub fn duration_from_go(d: GoDuration) -> Duration {
    Duration::from_nanos(d.as_nanos().max(0) as u64)
}

/// Scheduler RPC client wrapper used when connecting to a real scheduler.
impl Service for BlockBuilder {
    fn service_name(&self) -> String {
        self.service.service_name()
    }
    fn start_async(
        &self,
        parent_ctx: mimir_common::services::ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.start_async(parent_ctx)
    }
    fn await_running(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running()
    }
    fn await_running_ctx(
        &self,
        ctx: mimir_common::services::ServiceContext,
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
        ctx: mimir_common::services::ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated_ctx(ctx)
    }
    fn failure_case(&self) -> Option<ServiceError> {
        self.service.failure_case()
    }
    fn state(&self) -> mimir_common::services::State {
        self.service.state()
    }
    fn add_listener(
        &self,
        listener: Arc<dyn mimir_common::services::Listener>,
    ) -> mimir_common::services::ListenerHandle {
        self.service.add_listener(listener)
    }
}

type SchedulerChannel = mimir_common::grpc_compression::GrpcCompressionChannel;
type SchedulerGrpcClient = crate::schedulerpb::BlockBuilderSchedulerClient<SchedulerChannel>;

/// Converts the dskit `grpcclient.Config` of the block-builder scheduler client into channel
/// settings.
pub fn scheduler_client_settings(
    g: &mimir_config::GRPCClientConfig,
) -> mimir_common::grpc::GrpcClientSettings {
    mimir_common::grpc::GrpcClientSettings {
        max_recv_msg_size: g.max_recv_msg_size.max(0) as usize,
        max_send_msg_size: g.max_send_msg_size.max(0) as usize,
        grpc_compression: g.grpc_compression.clone(),
        initial_stream_window_size: g.initial_stream_window_size.0 as u32,
        initial_connection_window_size: g.initial_connection_window_size.0 as u32,
        tls_enabled: g.tls_enabled,
        tls_cert_path: g.tls_cert_path.clone(),
        tls_key_path: g.tls_key_path.clone(),
        tls_ca_path: g.tls_ca_path.clone(),
        tls_server_name: g.tls_server_name.clone(),
        tls_insecure_skip_verify: g.tls_insecure_skip_verify,
        tls_cipher_suites: g.tls_cipher_suites.clone(),
        tls_min_version: g.tls_min_version.clone(),
        connect_timeout: g.connect_timeout.as_std().unwrap_or(Duration::from_secs(5)),
        keepalive_time: g.keepalive_time.as_std().unwrap_or(Duration::from_secs(20)),
        keepalive_timeout: g
            .keepalive_timeout
            .as_std()
            .unwrap_or(Duration::from_secs(10)),
    }
}

pub struct SchedulerRpcClient {
    address: String,
    settings: mimir_common::grpc::GrpcClientSettings,
    cluster_label: String,
    client: Mutex<Option<SchedulerGrpcClient>>,
}

impl Clone for SchedulerRpcClient {
    fn clone(&self) -> Self {
        Self {
            address: self.address.clone(),
            settings: self.settings.clone(),
            cluster_label: self.cluster_label.clone(),
            client: Mutex::new(None),
        }
    }
}

impl SchedulerRpcClient {
    pub fn new(address: String) -> Self {
        Self::with_settings(address, mimir_common::grpc::GrpcClientSettings::default(), String::new())
    }

    pub fn from_config(cfg: &crate::config::BlockBuilderSchedulerClientConfig) -> Self {
        Self::with_settings(
            cfg.address.clone(),
            scheduler_client_settings(&cfg.grpc_client_config),
            cfg.grpc_client_config.cluster_validation.label.clone(),
        )
    }

    pub fn with_settings(
        address: String,
        settings: mimir_common::grpc::GrpcClientSettings,
        cluster_label: String,
    ) -> Self {
        Self {
            address,
            settings,
            cluster_label,
            client: Mutex::new(None),
        }
    }

    #[allow(clippy::result_large_err)]
    async fn connected(&self) -> Result<SchedulerGrpcClient, tonic::Status> {
        if let Some(c) = self.client.lock().clone() {
            return Ok(c);
        }
        let endpoint = self
            .settings
            .connect(&self.address)
            .map_err(tonic::Status::internal)?;
        let channel = endpoint
            .connect()
            .await
            .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
        let client = crate::schedulerpb::BlockBuilderSchedulerClient::new(
            self.settings.compression_channel(channel),
        )
        .with_max_message_sizes(
            self.settings.max_recv_msg_size,
            self.settings.max_send_msg_size,
        )
        .with_cluster_label(self.cluster_label.clone());
        *self.client.lock() = Some(client.clone());
        Ok(client)
    }
}

#[async_trait::async_trait]
impl crate::schedulerpb::SchedulerServiceClient for SchedulerRpcClient {
    async fn assign_job(
        &self,
        request: crate::schedulerpb::AssignJobRequest,
    ) -> Result<crate::schedulerpb::AssignJobResponse, tonic::Status> {
        self.connected().await?.assign_job(request).await
    }

    async fn update_job(
        &self,
        request: crate::schedulerpb::UpdateJobRequest,
    ) -> Result<crate::schedulerpb::UpdateJobResponse, tonic::Status> {
        self.connected().await?.update_job(request).await
    }
}

#[allow(dead_code)]
fn _assert_types(_: &ShipperMetrics, _: &SystemTime) {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    fn fetched(offset: i64) -> FetchedRecord {
        FetchedRecord {
            offset,
            timestamp_ms: offset,
            key: bytes::Bytes::new(),
            value: bytes::Bytes::new(),
            headers: Vec::new(),
        }
    }

    #[derive(Clone, Default)]
    struct IdleScheduler {
        get_job_called: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl SchedulerClientTrait for IdleScheduler {
        async fn run(&self, _ctx: tokio::sync::watch::Receiver<bool>) {}
        async fn close(&self) {}
        async fn get_job(
            &self,
            ctx: &tokio::sync::watch::Receiver<bool>,
        ) -> Result<(JobKey, JobSpec), String> {
            self.get_job_called.notify_one();
            let mut ctx = ctx.clone();
            while !*ctx.borrow() {
                if ctx.changed().await.is_err() {
                    break;
                }
            }
            Err("context canceled".into())
        }
        async fn complete_job(&self, _key: JobKey) -> Result<(), String> {
            Ok(())
        }
        async fn fail_job(&self, _key: JobKey) -> Result<(), String> {
            Ok(())
        }
    }

    #[test]
    fn consume_stops_when_first_fetched_offset_is_past_end() {
        let (records, reached_end) = take_records_before_end(vec![fetched(10)], 7);
        assert!(records.is_empty());
        assert!(reached_end);

        let (records, reached_end) = take_records_before_end(vec![fetched(5), fetched(7)], 7);
        assert_eq!(records.iter().map(|r| r.offset).collect::<Vec<_>>(), [5]);
        assert!(reached_end);
    }

    fn test_builder(
        scheduler: Arc<dyn SchedulerClientTrait>,
        kafka_addr: &str,
        no_progress_timeout: Duration,
    ) -> Arc<BlockBuilder> {
        let data_dir = tempfile::tempdir().unwrap();
        let bucket_dir = tempfile::tempdir().unwrap();
        let mut cfg = BlockBuilderConfig {
            data_dir: data_dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        };
        cfg.kafka.address = mimir_config::StringSliceCSV(vec![kafka_addr.into()]);
        cfg.blocks_storage.bucket.backend_cfg.backend = "filesystem".into();
        cfg.blocks_storage.bucket.backend_cfg.filesystem.dir =
            bucket_dir.path().to_string_lossy().into_owned();
        BlockBuilder::new_with_shutdown_no_progress_timeout(
            cfg,
            Arc::new(Overrides::new(mimir_config::LimitsConfig::default())),
            None,
            scheduler,
            no_progress_timeout,
        )
        .unwrap()
    }

    #[derive(Clone)]
    struct AssignedJobScheduler {
        job: Arc<parking_lot::Mutex<Option<(JobKey, JobSpec)>>>,
        assigned: Arc<tokio::sync::Notify>,
        service_ctx: Arc<parking_lot::Mutex<Option<tokio::sync::watch::Receiver<bool>>>>,
        fail_calls: Arc<std::sync::atomic::AtomicUsize>,
        complete_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl SchedulerClientTrait for AssignedJobScheduler {
        async fn run(&self, _ctx: tokio::sync::watch::Receiver<bool>) {}
        async fn close(&self) {}
        async fn get_job(
            &self,
            ctx: &tokio::sync::watch::Receiver<bool>,
        ) -> Result<(JobKey, JobSpec), String> {
            if let Some(job) = self.job.lock().take() {
                *self.service_ctx.lock() = Some(ctx.clone());
                self.assigned.notify_one();
                return Ok(job);
            }
            let mut ctx = ctx.clone();
            while !*ctx.borrow() {
                if ctx.changed().await.is_err() {
                    break;
                }
            }
            Err("context canceled".into())
        }
        async fn complete_job(&self, _key: JobKey) -> Result<(), String> {
            self.complete_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn fail_job(&self, _key: JobKey) -> Result<(), String> {
            self.fail_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn blackhole_addr() -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                std::mem::forget(stream.unwrap());
            }
        });
        addr
    }

    #[tokio::test]
    async fn job_stalled_in_fetch_at_shutdown_is_failed_after_no_progress_timeout() {
        let scheduler = Arc::new(AssignedJobScheduler {
            job: Arc::new(parking_lot::Mutex::new(Some((
                JobKey {
                    id: "job".into(),
                    epoch: 1,
                },
                JobSpec {
                    topic: "ingest".into(),
                    partition: 0,
                    start_offset: 0,
                    end_offset: 1,
                    offset_ranges: Default::default(),
                },
            )))),
            assigned: Arc::new(tokio::sync::Notify::new()),
            service_ctx: Arc::new(parking_lot::Mutex::new(None)),
            fail_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            complete_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        });
        let builder = test_builder(
            scheduler.clone(),
            &blackhole_addr(),
            Duration::from_millis(500),
        );
        let ctx = mimir_common::services::ServiceContext::background();
        mimir_common::services::start_and_await_running(ctx.clone(), builder.as_ref())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), scheduler.assigned.notified())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(scheduler.fail_calls.load(Ordering::SeqCst), 0);
        assert_eq!(scheduler.complete_calls.load(Ordering::SeqCst), 0);

        let stop = {
            let builder = builder.clone();
            tokio::spawn(async move {
                mimir_common::services::stop_and_await_terminated(ctx, builder.as_ref()).await
            })
        };
        let mut service_ctx = scheduler.service_ctx.lock().clone().unwrap();
        assert!(!*service_ctx.borrow());
        tokio::time::timeout(Duration::from_secs(5), service_ctx.wait_for(|canceled| *canceled))
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!stop.is_finished(), "the in-flight job gets a grace period");
        assert_eq!(scheduler.fail_calls.load(Ordering::SeqCst), 0);
        assert_eq!(scheduler.complete_calls.load(Ordering::SeqCst), 0);

        tokio::time::timeout(Duration::from_secs(10), stop)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(scheduler.fail_calls.load(Ordering::SeqCst), 1);
        assert_eq!(scheduler.complete_calls.load(Ordering::SeqCst), 0);
    }

    fn write_record(tenant: &str, name: &str, offset: i64) -> FetchedRecord {
        use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries, WriteRequest};
        use mimir_proto::prost::Message;
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![LabelPair::from_strs("__name__", name)],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp_ms: 2 * 3_600_000 + 100 + offset,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        FetchedRecord {
            offset,
            timestamp_ms: offset,
            key: bytes::Bytes::from(tenant.to_string()),
            value: bytes::Bytes::from(req.encode_to_vec()),
            headers: Vec::new(),
        }
    }

    fn series_record(tenant: &str, offset: i64, start_s: i64, count: i64) -> FetchedRecord {
        use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries, WriteRequest};
        use mimir_proto::prost::Message;
        const BASE_MS: i64 = 1_699_999_200_000;
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![LabelPair::from_strs("__name__", "ooo_series")],
                samples: (start_s..start_s + count)
                    .map(|s| Sample {
                        value: s as f64,
                        timestamp_ms: BASE_MS + s * 1000,
                    })
                    .collect(),
                ..Default::default()
            }],
            ..Default::default()
        };
        FetchedRecord {
            offset,
            timestamp_ms: offset,
            key: bytes::Bytes::from(tenant.to_string()),
            value: bytes::Bytes::from(req.encode_to_vec()),
            headers: Vec::new(),
        }
    }

    fn consume_newest_first(concurrency_max: i64) -> (f64, u64) {
        let dir = tempfile::tempdir().unwrap();
        let cfg = BlockBuilderConfig {
            data_dir: dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        };
        let limits = mimir_config::LimitsConfig {
            out_of_order_time_window: mimir_config::ModelDuration::from_mins(2),
            ..Default::default()
        };
        let metrics = TsdbBuilderMetrics::default();
        let builder = Arc::new(new_tsdb_builder(
            0,
            Arc::new(cfg),
            Arc::new(Overrides::new(limits)),
            metrics.clone(),
        ));
        let records = (0..6)
            .map(|i| series_record("tenant", i, (5 - i) * 60, 60))
            .collect::<Vec<_>>();
        let mut kafka = BlockBuilderConfig::default().kafka;
        kafka.ingestion_concurrency_max = concurrency_max;
        let consumer = PusherConsumer::new(
            Arc::new(BuilderPusher {
                builder: Arc::clone(&builder),
            }),
            kafka,
            mimir_storage::ingest::PusherConsumerMetrics::new(None),
        );
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(consumer.consume(records))
            .unwrap();
        let discarded = metrics
            .process_samples_discarded
            .with_label_values(&["0"])
            .get();
        let metas = builder.compact_and_upload(|_, _, _| Ok(())).unwrap();
        let samples = metas.iter().map(|m| m.stats.num_samples).sum();
        (discarded, samples)
    }

    /// Go feeds the records of a fetch through `ingest.NewPusherConsumer`, which batches series of
    /// several records into one appender. Appending them one record at a time (concurrency 0)
    /// makes every record after the newest one fall outside the out-of-order window and get dropped.
    #[test]
    fn newest_first_records_share_an_appender_and_are_not_dropped_as_out_of_order() {
        let sequential = consume_newest_first(0);
        let batched = consume_newest_first(8);
        assert!(batched.1 > sequential.1, "{sequential:?} vs {batched:?}");
        assert!(batched.0 < sequential.0, "{sequential:?} vs {batched:?}");
    }

    #[test]
    fn consume_records_skips_undecodable_record() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = BlockBuilderConfig {
            data_dir: dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        };
        let builder = Arc::new(new_tsdb_builder(
            0,
            Arc::new(cfg),
            Arc::new(Overrides::new(mimir_config::LimitsConfig::default())),
            TsdbBuilderMetrics::default(),
        ));
        let mut corrupt = write_record("tenant", "corrupt", 1);
        corrupt.headers.push((
            "Version".to_string(),
            bytes::Bytes::from(99u32.to_be_bytes().to_vec()),
        ));
        let records = vec![
            write_record("tenant", "before", 0),
            corrupt,
            write_record("tenant", "after", 2),
        ];
        let consumer = PusherConsumer::new(
            Arc::new(BuilderPusher {
                builder: Arc::clone(&builder),
            }),
            BlockBuilderConfig::default().kafka,
            mimir_storage::ingest::PusherConsumerMetrics::new(None),
        );
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(consumer.consume(records))
            .unwrap();
        let metas = builder.compact_and_upload(|_, _, _| Ok(())).unwrap();
        let samples: u64 = metas.iter().map(|m| m.stats.num_samples).sum();
        assert_eq!(samples, 2);
    }

    #[tokio::test]
    async fn idle_job_is_cancelled_by_service_shutdown() {
        let scheduler = Arc::new(IdleScheduler::default());
        let builder = test_builder(
            scheduler.clone(),
            "127.0.0.1:9",
            DEFAULT_SHUTDOWN_NO_PROGRESS_TIMEOUT,
        );
        let ctx = mimir_common::services::ServiceContext::background();
        mimir_common::services::start_and_await_running(ctx.clone(), builder.as_ref())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), scheduler.get_job_called.notified())
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(1),
            mimir_common::services::stop_and_await_terminated(ctx, builder.as_ref()),
        )
        .await
        .unwrap()
        .unwrap();
    }
}
