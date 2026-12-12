//! Block-builder service.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/blockbuilder.go

use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime};

use mimir_common::services::{basic_service, Service, ServiceError};
use mimir_config::{GoDuration, Overrides};
use mimir_proto::zerocopy::WriteRequestScratch;
use mimir_storage::ingest::{
    decode_fetched_record, FetchedRecord, IngestKafkaClient, KafkaReaderClient,
};
use mimir_storage::{BucketClient, ShipperMetrics, TSDBMetrics};
use parking_lot::Mutex;
use prometheus::Registry;
use tracing::{error, info, warn};

use crate::blockbuilder::metrics::{
    new_block_builder_metrics, new_tsdb_builder_metrics, BlockBuilderMetrics, TsdbBuilderMetrics,
};
use crate::blockbuilder::multi_cluster_merge::{
    KafkaClusterOffsetRange, KafkaClusterSource, RecordConsumer,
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
}

impl BlockBuilder {
    pub fn new(
        cfg: BlockBuilderConfig,
        limits: Arc<Overrides>,
        reg: Option<&Registry>,
    ) -> Result<Arc<Self>, String> {
        let scheduler = crate::schedulerpb::SchedulerClientImpl::new(
            cfg.instance_id.clone(),
            SchedulerRpcClient::new(cfg.scheduler_config.address.clone()),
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
                pusher_consumer_metrics: mimir_storage::ingest::PusherConsumerMetrics::new(None),
                service,
            }
        });
        Ok(builder)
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
        let scheduler_client = self.scheduler_client.clone();
        let run_ctx = cancel_rx.clone();
        let run_handle = tokio::spawn(async move { scheduler_client.run(run_ctx).await });
        loop {
            if ctx.is_canceled() {
                let _ = cancel_tx.send(true);
                let _ = run_handle.await;
                return Ok(());
            }
            let get_job = self.scheduler_client.get_job(&cancel_rx);
            tokio::pin!(get_job);
            let job = tokio::select! {
                res = &mut get_job => Some(res),
                _ = ctx.canceled() => None,
            };
            let Some(job) = job else {
                let _ = cancel_tx.send(true);
                let _ = run_handle.await;
                return Ok(());
            };
            match job {
                Ok((key, spec)) => {
                    if let Err(err) = self.consume_job(&key, &spec).await {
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

    pub async fn consume_job(&self, key: &JobKey, spec: &JobSpec) -> Result<(), String> {
        let start = std::time::Instant::now();
        let mut err_result = Ok(());
        if let Err(err) = spec.validate(
            self.cfg.compartments.enabled,
            self.cfg.compartments.num_write_compartments(),
        ) {
            err_result = Err(format!("invalid job spec: {err}"));
        }
        let mut builder: Option<TsdbBuilder> = None;
        if err_result.is_ok() {
            let b = new_tsdb_builder(
                spec.partition,
                self.cfg.clone(),
                self.limits.clone(),
                self.tsdb_builder_metrics.clone(),
            );
            err_result = self.consume_into_builder(&b, spec).await;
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
        builder: &TsdbBuilder,
        spec: &JobSpec,
    ) -> Result<(), String> {
        let active_ranges = self.active_ranges(spec)?;
        if active_ranges.is_empty() {
            return Ok(());
        }
        if self.cfg.compartments.enabled {
            self.consume_multi_cluster(builder, spec, &active_ranges)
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
        builder: &TsdbBuilder,
        spec: &JobSpec,
        active_ranges: &[KafkaClusterOffsetRange],
    ) -> Result<(), String> {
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
                    0,
                    false,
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
        let mut batch: Vec<FetchedRecord> = Vec::new();
        let builder_ptr = builder as *const TsdbBuilder as usize;
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let merge_result = crate::blockbuilder::multi_cluster_merge::merge_sources_by_timestamp(
            &rx,
            &mut sources,
            |record| {
                batch.push(record);
                if batch.len() >= 1000 {
                    let records = std::mem::take(&mut batch);
                    consume_records(builder_ptr, records)?;
                }
                Ok(())
            },
        )
        .await;
        if merge_result.is_ok() && !batch.is_empty() {
            consume_records(builder_ptr, batch)?;
        }
        for handle in handles {
            let _ = handle.await;
        }
        merge_result
    }

    async fn consume_partition_section(
        &self,
        builder: &TsdbBuilder,
        topic: &str,
        partition: i32,
        start_offset: i64,
        end_offset: i64,
        cluster_id: usize,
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
        let builder_ptr = builder as *const TsdbBuilder as usize;
        let consumer = BuilderConsumerPtr {
            builder: builder_ptr,
        };
        consume_range_with_client(
            cluster_cfg,
            topic.to_string(),
            partition,
            start_offset,
            end_offset,
            consumer,
            builder_ptr,
            true,
        )
        .await
    }
}

struct ChannelConsumer {
    tx: tokio::sync::mpsc::Sender<FetchedRecord>,
}

impl RecordConsumer for ChannelConsumer {
    fn consume(&self, records: Vec<FetchedRecord>) -> Result<(), String> {
        for record in records {
            if self.tx.try_send(record).is_err() {
                return Err("context canceled".into());
            }
        }
        Ok(())
    }
}

struct BuilderConsumerPtr {
    builder: usize,
}

impl RecordConsumer for BuilderConsumerPtr {
    fn consume(&self, records: Vec<FetchedRecord>) -> Result<(), String> {
        consume_records(self.builder, records)
    }
}

fn consume_records(builder_ptr: usize, records: Vec<FetchedRecord>) -> Result<(), String> {
    // SAFETY: the builder outlives all consumer tasks within consume_job.
    let builder = unsafe { &*(builder_ptr as *const TsdbBuilder) };
    let mut scratch = WriteRequestScratch::new();
    for record in records {
        let decoded = match decode_fetched_record(&record, &mut scratch) {
            Ok(d) => d,
            Err(err) => return Err(format!("decode record: {err}")),
        };
        let req = decoded.write_request.to_owned_write_request();
        builder.push_to_storage_and_release_request(decoded.tenant, &req)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn consume_range_with_client<C: RecordConsumer>(
    cfg: mimir_config::KafkaConfig,
    topic: String,
    partition: i32,
    start_offset: i64,
    end_offset: i64,
    consumer: C,
    builder_ptr: usize,
    compact: bool,
) -> Result<(), String> {
    let client = IngestKafkaClient::from_config(&cfg, None).map_err(|e| e.to_string())?;
    let mut last_consumed_offset = start_offset - 1;
    let mut first_rec_offset = -1i64;
    let max_wait = Duration::from_nanos(cfg.fetch_max_wait.as_nanos().max(0) as u64);
    let mut empty_polls_since = std::time::Instant::now();
    while last_consumed_offset < end_offset - 1 {
        if compact && builder_ptr != 0 {
            let builder = unsafe { &*(builder_ptr as *const TsdbBuilder) };
            if let Err(err) = builder.compact_to_reduce_in_memory_series() {
                error!(%err, "failed to run early head compaction");
            }
        }
        let fetch = client
            .fetch(
                &topic,
                partition,
                last_consumed_offset + 1,
                max_wait,
                1,
                1024 * 1024,
            )
            .await
            .map_err(|e| format!("poll fetches: {e}"))?;
        let mut records = Vec::new();
        for rec in &fetch.records {
            if rec.offset >= end_offset {
                break;
            }
            if first_rec_offset == -1 {
                first_rec_offset = rec.offset;
            }
            last_consumed_offset = rec.offset;
            records.push(rec.clone());
        }
        if !records.is_empty() {
            empty_polls_since = std::time::Instant::now();
            consumer.consume(records)?;
        }
        if fetch.records.is_empty() && last_consumed_offset < end_offset - 1 {
            // A fetch at/after the high watermark yields no records. If the requested
            // range extends past the log, surface OffsetOutOfRange (matching kgo) rather
            // than polling forever.
            if fetch.high_watermark >= 0 && last_consumed_offset + 1 >= fetch.high_watermark {
                return Err(format!(
                    "OffsetOutOfRange: requested offset {} is past the high watermark {} for partition {partition}",
                    last_consumed_offset + 1,
                    fetch.high_watermark
                ));
            }
            if empty_polls_since.elapsed() > Duration::from_secs(5) {
                return Err(format!(
                    "OffsetOutOfRange: requested offset {} is past the end of the log for partition {partition}",
                    last_consumed_offset + 1
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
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

pub struct SchedulerRpcClient {
    address: String,
    client:
        Mutex<Option<crate::schedulerpb::BlockBuilderSchedulerClient<tonic::transport::Channel>>>,
}

impl Clone for SchedulerRpcClient {
    fn clone(&self) -> Self {
        Self {
            address: self.address.clone(),
            client: Mutex::new(None),
        }
    }
}

impl SchedulerRpcClient {
    pub fn new(address: String) -> Self {
        Self {
            address,
            client: Mutex::new(None),
        }
    }
}

#[async_trait::async_trait]
impl crate::schedulerpb::SchedulerServiceClient for SchedulerRpcClient {
    async fn assign_job(
        &self,
        request: crate::schedulerpb::AssignJobRequest,
    ) -> Result<crate::schedulerpb::AssignJobResponse, tonic::Status> {
        let mut client = self.client.lock().clone();
        if client.is_none() {
            let endpoint = tonic::transport::Endpoint::from_shared(self.address.clone())
                .map_err(|e| tonic::Status::internal(e.to_string()))?;
            let channel = endpoint
                .connect()
                .await
                .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
            client = Some(crate::schedulerpb::BlockBuilderSchedulerClient::new(
                channel,
            ));
            *self.client.lock() = client.clone();
        }
        client
            .as_mut()
            .ok_or_else(|| tonic::Status::internal("scheduler client missing"))?
            .assign_job(request)
            .await
    }

    async fn update_job(
        &self,
        request: crate::schedulerpb::UpdateJobRequest,
    ) -> Result<crate::schedulerpb::UpdateJobResponse, tonic::Status> {
        let mut client = self.client.lock().clone();
        if client.is_none() {
            let endpoint = tonic::transport::Endpoint::from_shared(self.address.clone())
                .map_err(|e| tonic::Status::internal(e.to_string()))?;
            let channel = endpoint
                .connect()
                .await
                .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
            client = Some(crate::schedulerpb::BlockBuilderSchedulerClient::new(
                channel,
            ));
            *self.client.lock() = client.clone();
        }
        client
            .as_mut()
            .ok_or_else(|| tonic::Status::internal("scheduler client missing"))?
            .update_job(request)
            .await
    }
}

#[allow(dead_code)]
fn _assert_types(_: &ShipperMetrics, _: &SystemTime) {}
