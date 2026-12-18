//! Ported from github.com/grafana/mimir/pkg/compactor/executor.go

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::batch_caching_meta_fetcher::{BatchCachingMetaFetcher, BatchCachingMetaFetcherError};
use async_trait::async_trait;
use mimir_common::grpc::GrpcClientSettings;
use mimir_common::services::ServiceContext;
use mimir_proto::compactorschedulerpb::{
    JobKey, JobSpec, JobType, LaneRequest, LeaseJobRequest, LeaseJobResponse, PlannedCompactionJob,
    PlannedJobsRequest, UpdateCompactionJobRequest, UpdatePlanJobRequest, UpdateType,
};
use mimir_storage::shipper::BlockMeta;
use mimir_storage::tsdb_blocks::block::fetcher::{
    FetcherMetrics, MetaFetcher, MetaFetcherError, MetadataFilter,
};
use mimir_storage::tsdb_blocks::bucketcache::{
    CacheHandle as BucketCacheHandle, CacheResult as BucketCacheResult, RemoteCache,
};
use mimir_storage::{BucketClient, BucketError};
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::Registry;
use thiserror::Error;
use tokio::sync::Mutex;
use tokio::task::{JoinHandle, JoinSet};
use tracing::warn;
use ulid::Ulid;

use crate::bucket_compactor::{
    garbage_collect_blocks, has_non_zero_ulids, is_block_file_not_found_error, BucketCompactor,
    BucketSyncerMetrics, CompactorError, LabelRemoverFilter, ShardAwareDeduplicateFilter,
};
use crate::job::Job;

pub const JOB_TYPE_PLAN: &str = "plan";
pub const JOB_TYPE_COMPACTION: &str = "compaction";
pub const COMPACTION_TYPE_SPLIT: &str = "split";
pub const COMPACTION_TYPE_MERGE: &str = "merge";
pub const COMPACTION_IGNORED_LABELS: [&str; 2] = ["__org_id__", "__ingester_id__"];

#[derive(Debug, Error)]
pub enum ExecutorError {
    #[error("compaction job has no blocks")]
    CompactionJobHasNoBlocks,
    #[error("no block metadata provided")]
    NoBlockMetadataProvided,
    #[error("job canceled by scheduler")]
    JobCanceledByScheduler,
    #[error("final status grace period timed out")]
    FinalStatusGracePeriodTimeout,
    #[error("failed to parse block ID: {0}")]
    InvalidBlockId(String),
    #[error("invalid lane configuration: {0}")]
    InvalidLaneConfig(String),
    #[error("unsupported job type {0}, only COMPACTION and PLANNING are supported")]
    UnsupportedJobType(i32),
    #[error("bucket error: {0}")]
    Bucket(#[from] BucketError),
    #[error("meta fetch error: {0}")]
    MetaFetch(#[from] MetaFetcherError),
    #[error("batch meta fetch error: {0}")]
    BatchMetaFetch(#[from] BatchCachingMetaFetcherError),
    #[error("metrics error: {0}")]
    Metrics(#[from] prometheus::Error),
    #[error("compaction error: {0}")]
    Compaction(#[from] CompactorError),
    #[error("block {0} not found in retrieved metadata")]
    BlockNotInMetadata(Ulid),
    #[error("context canceled")]
    ContextCanceled,
    #[error("context deadline exceeded")]
    ContextDeadlineExceeded,
    #[error("scheduler error: {0}")]
    Scheduler(String),
    #[error("scheduler status {code:?}: {message}")]
    SchedulerStatus {
        code: mimir_proto::tonic::Code,
        message: String,
    },
    #[error("{0}")]
    Other(String),
}

impl From<String> for ExecutorError {
    fn from(value: String) -> Self {
        Self::Other(value)
    }
}

pub type ExecutorResult<T> = std::result::Result<T, ExecutorError>;

/// Go cache.Cache used by the scheduler metadata cache, adapted to the
/// bucket cache's synchronous read API.
struct SchedulerMetadataCache {
    inner: Arc<dyn mimir_storage::mimir_cache::Cache>,
    runtime: tokio::runtime::Handle,
}

impl SchedulerMetadataCache {
    fn new(inner: Arc<dyn mimir_storage::mimir_cache::Cache>) -> Self {
        Self {
            inner,
            runtime: metadata_cache_runtime(),
        }
    }
}

/// Runtime the metadata cache client was created on; cache I/O is always driven there.
/// Mirrors the store-gateway's cache_runtime(): the current multi-thread runtime when
/// called from one, otherwise a process-wide runtime that is never dropped from inside
/// an async context (which would panic in Tokio).
fn metadata_cache_runtime() -> tokio::runtime::Handle {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            handle
        }
        _ => RUNTIME
            .get_or_init(|| {
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .thread_name("compactor-metadata-cache")
                    .enable_all()
                    .build()
                    .unwrap_or_else(|err| {
                        tracing::error!(%err, "failed to create metadata cache runtime");
                        std::process::abort()
                    })
            })
            .handle()
            .clone(),
    }
}

/// Runs a cache operation from synchronous bucket-cache code. The operation runs as a
/// task on the cache runtime and the caller waits on a channel, so it works from worker
/// threads, from blocking threads nested in a Handle::block_on and from current-thread
/// runtimes (whose only thread must not be the one driving the memcached I/O).
fn block_on_metadata_cache<T: Send + 'static>(
    runtime: &tokio::runtime::Handle,
    future: impl Future<Output = T> + Send + 'static,
) -> Option<T> {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    runtime.spawn(async move {
        let _ = tx.send(future.await);
    });
    let on_multi_thread_worker = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if on_multi_thread_worker {
        tokio::task::block_in_place(|| rx.recv()).ok()
    } else {
        rx.recv().ok()
    }
}

#[async_trait]
impl RemoteCache for SchedulerMetadataCache {
    fn get_multi(&self, keys: &[String]) -> HashMap<String, Vec<u8>> {
        let inner = Arc::clone(&self.inner);
        let keys = keys.to_vec();
        block_on_metadata_cache(&self.runtime, async move {
            inner
                .get_multi(
                    &mimir_storage::mimir_cache::CacheContext::background(),
                    &keys,
                    &[],
                )
                .await
        })
        .unwrap_or_default()
    }

    fn get_multi_with_error(&self, keys: &[String]) -> BucketCacheResult<HashMap<String, Vec<u8>>> {
        let inner = Arc::clone(&self.inner);
        let keys = keys.to_vec();
        let Some((found, err)) = block_on_metadata_cache(&self.runtime, async move {
            inner
                .get_multi_with_error(
                    &mimir_storage::mimir_cache::CacheContext::background(),
                    &keys,
                    &[],
                )
                .await
        }) else {
            return Err(mimir_storage::tsdb_blocks::bucketcache::CacheError::Other(
                "metadata cache operation task dropped".to_string(),
            ));
        };
        match err {
            Some(err) => Err(mimir_storage::tsdb_blocks::bucketcache::CacheError::Other(
                err.to_string(),
            )),
            None => Ok(found),
        }
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.inner.set_async(key, value, ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        self.inner.set_multi_async(data, ttl);
    }

    async fn set(&self, key: String, value: Vec<u8>, ttl: Duration) -> BucketCacheResult<()> {
        self.inner
            .set(
                &mimir_storage::mimir_cache::CacheContext::background(),
                &key,
                value,
                ttl,
            )
            .await
            .map_err(|err| {
                mimir_storage::tsdb_blocks::bucketcache::CacheError::Other(err.to_string())
            })
    }

    async fn add(&self, key: String, value: Vec<u8>, ttl: Duration) -> BucketCacheResult<()> {
        self.inner
            .add(
                &mimir_storage::mimir_cache::CacheContext::background(),
                &key,
                value,
                ttl,
            )
            .await
            .map_err(|err| {
                mimir_storage::tsdb_blocks::bucketcache::CacheError::Other(err.to_string())
            })
    }

    async fn delete(&self, key: String) -> BucketCacheResult<()> {
        self.inner
            .delete(
                &mimir_storage::mimir_cache::CacheContext::background(),
                &key,
            )
            .await
            .map_err(|err| {
                mimir_storage::tsdb_blocks::bucketcache::CacheError::Other(err.to_string())
            })
    }

    fn stop(&self) {
        self.inner.stop();
    }

    fn name(&self) -> &str {
        "metadata-cache"
    }
}

/// Exposes a private registry through the caller's registry, matching the
/// wrapped registerer used by Go's scheduler executor.
struct SubRegistryCollector {
    registry: Registry,
    descs: Vec<Desc>,
}

impl SubRegistryCollector {
    fn new(registry: Registry) -> Result<Self, String> {
        let mut descs = Vec::new();
        for family in registry.gather() {
            let mut variable_labels = Vec::new();
            let mut const_labels = HashMap::new();
            if let Some(metric) = family.get_metric().first() {
                for label in metric.get_label() {
                    if label.get_name() == "component" {
                        const_labels
                            .insert(label.get_name().to_string(), label.get_value().to_string());
                    } else {
                        variable_labels.push(label.get_name().to_string());
                    }
                }
            }
            descs.push(
                Desc::new(
                    family.get_name().to_string(),
                    family.get_help().to_string(),
                    variable_labels,
                    const_labels,
                )
                .map_err(|err| err.to_string())?,
            );
        }
        Ok(Self { registry, descs })
    }
}

impl Collector for SubRegistryCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.registry.gather()
    }
}

/// Creates the scheduler metadata cache like Go's
/// cache.CreateClient("metadata-cache", ...), if a backend is configured.
pub fn create_scheduler_metadata_cache(
    cfg: &crate::config::MetadataCacheConfig,
    registry: Option<&Registry>,
) -> Result<Option<BucketCacheHandle>, String> {
    if cfg.backend.is_empty() {
        return Ok(None);
    }
    let backend = mimir_storage::mimir_cache::BackendConfig {
        backend: cfg.backend.clone(),
        memcached: mimir_storage::mimir_cache::MemcachedClientConfig::from_mimir_config(
            &cfg.memcached,
        ),
    };
    // Go wraps the cache registerer with the "thanos_" prefix and the
    // component="compactor" label. Registry::new_custom applies both to every
    // collector registered by the memcached client.
    let cache_registry = Registry::new_custom(
        Some("thanos".to_string()),
        Some(HashMap::from([(
            "component".to_string(),
            "compactor".to_string(),
        )])),
    )
    .map_err(|err| format!("failed to create metadata cache registry: {err}"))?;
    let cache = mimir_storage::mimir_cache::cache::create_client(
        "metadata-cache",
        &backend,
        mimir_storage::mimir_cache::CreateClientOptions {
            logger: None,
            registry: Some(cache_registry.clone()),
        },
    )
    .map_err(|err| format!("failed to create metadata cache: {err}"))?;
    if let Some(registry) = registry {
        registry
            .register(Box::new(SubRegistryCollector::new(cache_registry)?))
            .map_err(|err| format!("failed to register metadata cache metrics: {err}"))?;
    }
    Ok(cache.map(|cache| Arc::new(SchedulerMetadataCache::new(cache)) as BucketCacheHandle))
}

#[derive(Clone)]
pub struct BatchMetaFetcher {
    bucket: BucketClient,
    concurrency: usize,
    cache_dir: PathBuf,
    ttl: Duration,
}

impl BatchMetaFetcher {
    pub fn new(bucket: BucketClient, concurrency: usize, cache_dir: impl Into<PathBuf>) -> Self {
        Self {
            bucket,
            concurrency: concurrency.max(1),
            cache_dir: cache_dir.into(),
            ttl: Duration::from_secs(24 * 3600),
        }
    }

    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    pub async fn fetch_metas_from_ids(
        &self,
        ids: &[Ulid],
        filters: &[Arc<dyn MetadataFilter>],
    ) -> ExecutorResult<HashMap<Ulid, BlockMeta>> {
        let fetcher = MetaFetcher::new(
            self.bucket.clone(),
            self.concurrency,
            &self.cache_dir,
            None,
            filters.to_vec(),
            self.ttl,
        )?;
        let (metas, _) = fetcher.fetch().await?;
        let mut out = HashMap::new();
        for id in ids {
            let meta = metas.get(id).cloned().ok_or_else(|| {
                ExecutorError::Other(format!("block {id} not found in retrieved metadata"))
            })?;
            out.insert(*id, meta);
        }
        Ok(out)
    }

    pub async fn fetch_compactable_metas_from_listing(
        &self,
        filters: &[Arc<dyn MetadataFilter>],
    ) -> ExecutorResult<HashMap<Ulid, BlockMeta>> {
        let fetcher = MetaFetcher::new(
            self.bucket.clone(),
            self.concurrency,
            &self.cache_dir,
            None,
            filters.to_vec(),
            Duration::ZERO,
        )?;
        let (metas, _) = fetcher.fetch_without_marked_for_deletion().await?;
        Ok(metas)
    }
}

pub fn compaction_label_remover() -> Arc<dyn MetadataFilter> {
    Arc::new(LabelRemoverFilter::new(
        COMPACTION_IGNORED_LABELS
            .iter()
            .map(|s| (*s).to_string())
            .collect(),
    ))
}

pub fn empty_compaction_dir(dir: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            std::fs::remove_dir_all(path)?;
        } else {
            std::fs::remove_file(path)?;
        }
    }
    Ok(())
}

pub fn parse_lane_requests(lanes: &[String]) -> ExecutorResult<Vec<Vec<LaneRequest>>> {
    if lanes.is_empty() {
        return Err(ExecutorError::InvalidLaneConfig(
            "invalid empty lane configuration".to_string(),
        ));
    }
    let mut out = Vec::with_capacity(lanes.len());
    for worker_lane in lanes {
        if worker_lane.is_empty() {
            return Err(ExecutorError::InvalidLaneConfig(format!(
                "invalid lane configuration: {worker_lane:?}"
            )));
        }
        let mut requests = Vec::new();
        let mut seen = Vec::new();
        for lane in worker_lane.split('+') {
            if seen.contains(&lane) {
                return Err(ExecutorError::InvalidLaneConfig(format!(
                    "duplicate job type {lane:?} in lane configuration: {worker_lane:?}"
                )));
            }
            seen.push(lane);
            let job_type = match lane {
                "plan" => JobType::JOB_TYPE_PLANNING as i32,
                "compact" => JobType::JOB_TYPE_COMPACTION as i32,
                _ => {
                    return Err(ExecutorError::InvalidLaneConfig(format!(
                        "unknown job type in lane configuration: {lane:?}"
                    )))
                }
            };
            requests.push(LaneRequest { job_type });
        }
        out.push(requests);
    }
    Ok(out)
}

pub fn job_type_valid(job_type: JobType) -> bool {
    matches!(
        job_type,
        JobType::JOB_TYPE_COMPACTION | JobType::JOB_TYPE_PLANNING
    )
}

pub fn build_compaction_job_from_metas(
    user_id: &str,
    group_key: &str,
    metas: &[BlockMeta],
    spec: &JobSpec,
    split_num_shards: u32,
) -> ExecutorResult<Job> {
    let Some(first) = metas.first() else {
        return Err(ExecutorError::NoBlockMetadataProvided);
    };
    let mut range_start = i64::MAX;
    let mut range_end = i64::MIN;
    for meta in metas {
        range_start = range_start.min(meta.min_time);
        range_end = range_end.max(meta.max_time);
    }
    let split = spec.job.as_ref().is_some_and(|job| job.split);
    let stage = if split { "split" } else { "merge" };
    let shard_id = first
        .thanos
        .labels
        .get(crate::split_merge_job::COMPACTOR_SHARD_ID_LABEL)
        .cloned()
        .unwrap_or_default();
    let sharding_key = format!("{user_id}-{stage}-{range_start}-{range_end}-{shard_id}");
    let mut job = Job::new(
        user_id,
        group_key,
        first.thanos.labels.clone(),
        first.thanos.downsample.resolution,
        split,
        split_num_shards,
        sharding_key,
    );
    for meta in metas {
        job.append_meta(meta.clone()).map_err(|err| {
            ExecutorError::Other(format!("failed to append block metadata to job: {err}"))
        })?;
    }
    Ok(job)
}

pub fn serialize_block_ids(metas: &[BlockMeta]) -> Vec<Vec<u8>> {
    metas
        .iter()
        .map(|meta| meta.ulid.to_bytes().to_vec())
        .collect()
}

pub fn sum_block_bytes(metas: &[BlockMeta]) -> u64 {
    metas
        .iter()
        .map(|meta| meta.block_bytes().max(0) as u64)
        .sum()
}

pub async fn get_job_metas(
    metas: &HashMap<Ulid, BlockMeta>,
    block_ids: &[Ulid],
) -> ExecutorResult<Vec<BlockMeta>> {
    block_ids
        .iter()
        .map(|id| {
            metas.get(id).cloned().ok_or_else(|| {
                ExecutorError::Other(format!("block {id} not found in retrieved metadata"))
            })
        })
        .collect()
}

/// gRPC-backed scheduler client. The channel connects lazily so an unreachable scheduler
/// does not prevent the compactor from starting, matching Go grpc.Dial().
pub struct GrpcSchedulerClient {
    inner: Arc<
        tokio::sync::Mutex<
            mimir_proto::compactorschedulerpb::compactor_scheduler_client::CompactorSchedulerClient<
                mimir_common::grpc_compression::GrpcCompressionChannel,
            >,
        >,
    >,
    cluster_validation_label: String,
}

fn with_cluster_label<T>(message: T, label: &str) -> mimir_proto::tonic::Request<T> {
    let mut request = mimir_proto::tonic::Request::new(message);
    if !label.is_empty() {
        if let Ok(value) = label.parse() {
            request.metadata_mut().insert("x-cluster", value);
        }
    }
    request
}

impl GrpcSchedulerClient {
    pub fn new(cfg: &crate::config::SchedulerClientConfig) -> ExecutorResult<Self> {
        let settings = grpc_settings(&cfg.grpc_client_config);
        let endpoint = settings
            .connect(&cfg.scheduler_endpoint)
            .map_err(ExecutorError::Scheduler)?;
        let client = mimir_proto::compactorschedulerpb::compactor_scheduler_client::CompactorSchedulerClient::new(
            settings.compression_channel(endpoint.connect_lazy()),
        )
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX);
        Ok(Self {
            inner: Arc::new(tokio::sync::Mutex::new(client)),
            cluster_validation_label: cfg.grpc_client_config.cluster_validation.label.clone(),
        })
    }
}

fn grpc_settings(cfg: &mimir_config::GRPCClientConfig) -> GrpcClientSettings {
    GrpcClientSettings {
        max_recv_msg_size: cfg.max_recv_msg_size.max(0) as usize,
        max_send_msg_size: cfg.max_send_msg_size.max(0) as usize,
        grpc_compression: cfg.grpc_compression.clone(),
        initial_stream_window_size: cfg.initial_stream_window_size.0 as u32,
        initial_connection_window_size: cfg.initial_connection_window_size.0 as u32,
        tls_enabled: cfg.tls_enabled,
        tls_cert_path: cfg.tls_cert_path.clone(),
        tls_key_path: cfg.tls_key_path.clone(),
        tls_ca_path: cfg.tls_ca_path.clone(),
        tls_server_name: cfg.tls_server_name.clone(),
        tls_insecure_skip_verify: cfg.tls_insecure_skip_verify,
        tls_cipher_suites: cfg.tls_cipher_suites.clone(),
        tls_min_version: cfg.tls_min_version.clone(),
        connect_timeout: cfg
            .connect_timeout
            .as_std()
            .unwrap_or(Duration::from_secs(5)),
        keepalive_time: cfg
            .keepalive_time
            .as_std()
            .unwrap_or(Duration::from_secs(20)),
        keepalive_timeout: cfg
            .keepalive_timeout
            .as_std()
            .unwrap_or(Duration::from_secs(10)),
    }
}

fn scheduler_error_from_status(status: mimir_proto::tonic::Status) -> ExecutorError {
    ExecutorError::SchedulerStatus {
        code: status.code(),
        message: status.message().to_string(),
    }
}

#[async_trait]
impl SchedulerClient for GrpcSchedulerClient {
    async fn lease_job(&self, request: LeaseJobRequest) -> ExecutorResult<LeaseJobResponse> {
        let mut client = self.inner.lock().await;
        client
            .lease_job(with_cluster_label(request, &self.cluster_validation_label))
            .await
            .map(|response| response.into_inner())
            .map_err(scheduler_error_from_status)
    }

    async fn planned_jobs(&self, request: PlannedJobsRequest) -> ExecutorResult<()> {
        let mut client = self.inner.lock().await;
        client
            .planned_jobs(with_cluster_label(request, &self.cluster_validation_label))
            .await
            .map(|_| ())
            .map_err(scheduler_error_from_status)
    }

    async fn update_compaction_job(
        &self,
        request: UpdateCompactionJobRequest,
    ) -> ExecutorResult<()> {
        let mut client = self.inner.lock().await;
        client
            .update_compaction_job(with_cluster_label(request, &self.cluster_validation_label))
            .await
            .map(|_| ())
            .map_err(scheduler_error_from_status)
    }

    async fn update_plan_job(&self, request: UpdatePlanJobRequest) -> ExecutorResult<()> {
        let mut client = self.inner.lock().await;
        client
            .update_plan_job(with_cluster_label(request, &self.cluster_validation_label))
            .await
            .map(|_| ())
            .map_err(scheduler_error_from_status)
    }
}

#[async_trait]
pub trait SchedulerClient: Send + Sync {
    async fn lease_job(&self, request: LeaseJobRequest) -> ExecutorResult<LeaseJobResponse>;
    async fn planned_jobs(&self, request: PlannedJobsRequest) -> ExecutorResult<()>;
    async fn update_compaction_job(
        &self,
        request: UpdateCompactionJobRequest,
    ) -> ExecutorResult<()>;
    async fn update_plan_job(&self, request: UpdatePlanJobRequest) -> ExecutorResult<()>;
}

#[derive(Clone)]
pub struct SchedulerExecutor {
    pub lanes: Vec<Vec<LaneRequest>>,
    pub compaction_context: Option<CompactionExecutorContext>,
    pub update_interval: Duration,
    pub terminating_final_status_timeout: Duration,
    pub enable_interrupted_reassign: bool,
    pub update_min_backoff: Duration,
    pub update_max_backoff: Duration,
    pub scheduler_contact: Arc<Mutex<Option<Instant>>>,
    pub canceled: ServiceContext,
    pub leasing_min_backoff: Duration,
    pub leasing_max_backoff: Duration,
    pub compaction_dir_cleanup_interval: Duration,
    pub metadata_cache_ttl: Duration,
}

impl SchedulerExecutor {
    pub fn with_context(mut self, context: CompactionExecutorContext) -> Self {
        self.compaction_context = Some(context);
        self
    }

    pub fn new(cfg: &crate::config::SchedulerClientConfig) -> ExecutorResult<Self> {
        Ok(Self {
            lanes: parse_lane_requests(&cfg.lanes)?,
            update_interval: cfg
                .update_interval
                .as_std()
                .unwrap_or(Duration::from_secs(15)),
            terminating_final_status_timeout: cfg
                .terminating_final_status_timeout
                .as_std()
                .unwrap_or(Duration::from_secs(30)),
            enable_interrupted_reassign: cfg.enable_interrupted_reassign,
            update_min_backoff: cfg
                .update_min_backoff
                .as_std()
                .unwrap_or(Duration::from_secs(1)),
            update_max_backoff: cfg
                .update_max_backoff
                .as_std()
                .unwrap_or(Duration::from_secs(32)),
            scheduler_contact: Arc::new(Mutex::new(None)),
            canceled: ServiceContext::background(),
            compaction_context: None,
            leasing_min_backoff: cfg
                .leasing_min_backoff
                .as_std()
                .unwrap_or(Duration::from_millis(100)),
            leasing_max_backoff: cfg
                .leasing_max_backoff
                .as_std()
                .unwrap_or(Duration::from_secs(120)),
            compaction_dir_cleanup_interval: cfg
                .compaction_dir_cleanup_interval
                .as_std()
                .unwrap_or(Duration::from_secs(30 * 60)),
            metadata_cache_ttl: cfg
                .metadata_cache
                .metafile_content_ttl
                .as_std()
                .unwrap_or(Duration::from_secs(24 * 3600)),
        })
    }

    pub async fn update_job_status(
        &self,
        client: &dyn SchedulerClient,
        key: &JobKey,
        spec: &JobSpec,
        update: UpdateType,
    ) -> ExecutorResult<()> {
        match JobType::try_from(spec.job_type).unwrap_or(JobType::JOB_TYPE_UNKNOWN) {
            JobType::JOB_TYPE_COMPACTION => {
                client
                    .update_compaction_job(UpdateCompactionJobRequest {
                        key: Some(key.clone()),
                        tenant: spec.tenant.clone(),
                        update: update as i32,
                    })
                    .await
            }
            JobType::JOB_TYPE_PLANNING => {
                client
                    .update_plan_job(UpdatePlanJobRequest {
                        key: Some(key.clone()),
                        tenant: spec.tenant.clone(),
                        update: update as i32,
                    })
                    .await
            }
            _ => Err(ExecutorError::UnsupportedJobType(spec.job_type)),
        }
    }

    pub async fn send_final_job_status(
        &self,
        client: &dyn SchedulerClient,
        key: &JobKey,
        spec: &JobSpec,
        mut status: UpdateType,
        parent_canceled: bool,
    ) {
        if self.enable_interrupted_reassign
            && status == UpdateType::UPDATE_TYPE_REASSIGN
            && parent_canceled
        {
            status = UpdateType::UPDATE_TYPE_INTERRUPTED_REASSIGN;
        }
        let timeout = if parent_canceled {
            self.terminating_final_status_timeout
        } else {
            self.update_max_backoff * 2
        };
        let _ =
            tokio::time::timeout(timeout, self.update_job_status(client, key, spec, status)).await;
    }

    pub async fn send_planned_jobs(
        &self,
        client: &dyn SchedulerClient,
        key: &JobKey,
        spec: &JobSpec,
        jobs: Vec<PlannedCompactionJob>,
    ) -> ExecutorResult<()> {
        client
            .planned_jobs(PlannedJobsRequest {
                key: Some(key.clone()),
                tenant: spec.tenant.clone(),
                jobs,
            })
            .await
    }

    /// Leases one job and executes it, returning true when the scheduler had work.
    /// Mirrors Go schedulerExecutor.leaseAndExecuteJob.
    pub async fn lease_and_execute_job(
        self: &Arc<Self>,
        client: Arc<dyn SchedulerClient>,
        executor: Arc<dyn CompactionJobExecutor>,
        compact_dir: &std::path::Path,
        req: LeaseJobRequest,
        parent_canceled: bool,
    ) -> ExecutorResult<bool> {
        let resp = client.lease_job(req).await?;
        *self.scheduler_contact.lock().await = Some(Instant::now());
        let (Some(key), Some(spec)) = (resp.key, resp.spec) else {
            return Ok(false);
        };
        let job_type = JobType::try_from(spec.job_type).unwrap_or(JobType::JOB_TYPE_UNKNOWN);
        if !job_type_valid(job_type) {
            return Err(ExecutorError::UnsupportedJobType(spec.job_type));
        }

        let job_ctx = ServiceContext::background();
        let updater = JobUpdater::spawn(
            Arc::clone(self),
            Arc::clone(&client),
            key.clone(),
            spec.clone(),
            job_ctx.clone(),
        );
        match job_type {
            JobType::JOB_TYPE_COMPACTION => {
                let outcome = tokio::select! {
                    biased;
                    outcome = run_compaction_job(
                        executor.as_ref(),
                        &job_ctx,
                        compact_dir,
                        &key,
                        &spec,
                    ) => outcome,
                    // Aborting a job that never checks `job_ctx` drops it mid-flight; upload
                    // cleanup and marker writes run detached, so the drop cannot leave half
                    // of a block or of a local+global marker pair behind.
                    () = job_ctx.canceled() => Err(ExecutorError::ContextCanceled),
                };
                if updater.finish().await {
                    warn!(job_id = %key.id, tenant = %spec.tenant, "job canceled by scheduler, dropping its result");
                    return Err(ExecutorError::JobCanceledByScheduler);
                }
                let (status, failure) = match outcome {
                    Ok(res) => (res.status, None),
                    Err(err) => {
                        warn!(%err, "failed to execute job");
                        (UpdateType::UPDATE_TYPE_REASSIGN, Some(err))
                    }
                };
                self.send_final_job_status(client.as_ref(), &key, &spec, status, parent_canceled)
                    .await;
                // Like Go, only a COMPLETE job counts as work done: abandoned and
                // reassigned jobs are errors, so the worker keeps backing off.
                match (status, failure) {
                    (UpdateType::UPDATE_TYPE_COMPLETE, None) => Ok(true),
                    (_, Some(err)) => Err(err),
                    (status, None) => Err(ExecutorError::Other(format!(
                        "job finished with status {status:?}"
                    ))),
                }
            }
            JobType::JOB_TYPE_PLANNING => {
                let planned = executor
                    .execute_planning_job(&job_ctx, compact_dir, &spec.tenant)
                    .await;
                if updater.finish().await {
                    warn!(job_id = %key.id, tenant = %spec.tenant, "planning job canceled by scheduler, dropping its result");
                    return Err(ExecutorError::JobCanceledByScheduler);
                }
                match planned {
                    Ok(jobs) => self
                        .send_planned_jobs(client.as_ref(), &key, &spec, jobs)
                        .await
                        .map(|_| true),
                    Err(err) => {
                        if !scheduler_not_found(&err) {
                            self.send_final_job_status(
                                client.as_ref(),
                                &key,
                                &spec,
                                UpdateType::UPDATE_TYPE_REASSIGN,
                                parent_canceled,
                            )
                            .await;
                        }
                        Err(err)
                    }
                }
            }
            _ => unreachable!("job type was validated above"),
        }
    }

    /// Runs one leasing worker until the context is canceled, with the same backoff policy as
    /// Go schedulerExecutor.runWorker.
    pub async fn run_worker(
        self: Arc<Self>,
        ctx: ServiceContext,
        client: Arc<dyn SchedulerClient>,
        executor: Arc<dyn CompactionJobExecutor>,
        compact_dir: PathBuf,
        req: LeaseJobRequest,
    ) {
        use mimir_common::backoff::{Backoff, BackoffConfig};

        let mut backoff = Backoff::new(BackoffConfig {
            min_backoff: self.leasing_min_backoff,
            max_backoff: self.leasing_max_backoff,
            max_retries: 0,
        });
        let mut last_cleanup = Instant::now();
        loop {
            if !self.compaction_dir_cleanup_interval.is_zero()
                && last_cleanup.elapsed() >= self.compaction_dir_cleanup_interval
            {
                if let Err(err) = empty_compaction_dir(&compact_dir) {
                    warn!(%err, dir = %compact_dir.display(), "failed to cleanup compaction directory");
                } else {
                    last_cleanup = Instant::now();
                }
            }

            let lease = self
                .lease_and_execute_job(
                    Arc::clone(&client),
                    Arc::clone(&executor),
                    &compact_dir,
                    req.clone(),
                    ctx.is_canceled(),
                )
                .await;
            match lease {
                Ok(true) => backoff.reset(),
                Ok(false) => {}
                Err(err) => warn!(%err, "failed to lease or execute job"),
            }

            let delay = backoff.next_delay();
            tokio::select! {
                _ = ctx.canceled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }

    async fn run_worker_without_cleanup(
        self: Arc<Self>,
        ctx: ServiceContext,
        client: Arc<dyn SchedulerClient>,
        executor: Arc<dyn CompactionJobExecutor>,
        compact_dir: PathBuf,
        req: LeaseJobRequest,
    ) {
        use mimir_common::backoff::{Backoff, BackoffConfig};
        let mut backoff = Backoff::new(BackoffConfig {
            min_backoff: self.leasing_min_backoff,
            max_backoff: self.leasing_max_backoff,
            max_retries: 0,
        });
        loop {
            let lease = self
                .lease_and_execute_job(
                    Arc::clone(&client),
                    Arc::clone(&executor),
                    &compact_dir,
                    req.clone(),
                    ctx.is_canceled(),
                )
                .await;
            match lease {
                Ok(true) => backoff.reset(),
                Ok(false) => {}
                Err(err) => warn!(%err, "failed to lease or execute job"),
            }
            let delay = backoff.next_delay();
            tokio::select! {
                _ = ctx.canceled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }

    /// Runs all configured lane workers, like Go schedulerExecutor.run.
    pub async fn run_workers(
        self: Arc<Self>,
        ctx: ServiceContext,
        client: Arc<dyn SchedulerClient>,
        executor: Arc<dyn CompactionJobExecutor>,
        compact_dir: PathBuf,
        worker_id: String,
    ) -> ExecutorResult<()> {
        // Scheduler mode compactors work on arbitrary tenants, so no metadata is cached
        // locally; also remove leftovers from standalone mode.
        if let Err(err) = empty_compaction_dir(&compact_dir) {
            warn!(%err, path = %compact_dir.display(), "failed to clean up compaction directory on startup");
        }
        let mut workers = JoinSet::new();
        for (idx, lane) in self.lanes.iter().cloned().enumerate() {
            let worker_id = if self.lanes.len() > 1 {
                format!("{worker_id}-{idx}")
            } else {
                worker_id.clone()
            };
            let req = LeaseJobRequest {
                worker_id,
                lane_requests: lane.clone(),
            };
            let worker_dir = compact_dir.join(format!("compact-{idx}"));
            let _ = std::fs::create_dir_all(&worker_dir);
            let cleanup = lane
                .iter()
                .any(|request| request.job_type == JobType::JOB_TYPE_COMPACTION as i32);
            let this = Arc::clone(&self);
            let client = Arc::clone(&client);
            let executor = Arc::clone(&executor);
            let worker_ctx = ctx.child();
            workers.spawn(async move {
                if cleanup {
                    this.run_worker(worker_ctx, client, executor, worker_dir, req)
                        .await;
                } else {
                    this.run_worker_without_cleanup(worker_ctx, client, executor, worker_dir, req)
                        .await;
                }
            });
        }
        let result = tokio::select! {
            _ = ctx.canceled() => Ok(()),
            _ = self.canceled.canceled() => Ok(()),
            res = workers.join_next() => {
                match res {
                    Some(Ok(())) | None => Ok(()),
                    Some(Err(err)) if err.is_cancelled() => Ok(()),
                    Some(Err(err)) => Err(ExecutorError::Other(format!(
                        "scheduler worker panicked: {err}"
                    ))),
                }
            }
        };
        workers.abort_all();
        while workers.join_next().await.is_some() {}
        result
    }

    /// Sends IN_PROGRESS keep-alives until `stop` is canceled. Returns true when the
    /// scheduler reported the lease as gone; `job_ctx` is canceled in that case so the
    /// job stops touching the bucket. Cancellation is sticky and is also observed while a
    /// keep-alive RPC is in flight.
    pub async fn start_job_status_updater(
        &self,
        client: Arc<dyn SchedulerClient>,
        key: JobKey,
        spec: JobSpec,
        job_ctx: ServiceContext,
        stop: ServiceContext,
    ) -> bool {
        let mut ticker = tokio::time::interval(self.update_interval);
        ticker.tick().await;
        loop {
            tokio::select! {
                biased;
                _ = stop.canceled() => return false,
                _ = ticker.tick() => {}
            }
            let result = tokio::select! {
                biased;
                _ = stop.canceled() => return false,
                result = self.update_job_status(
                    client.as_ref(),
                    &key,
                    &spec,
                    UpdateType::UPDATE_TYPE_IN_PROGRESS,
                ) => result,
            };
            match result {
                Ok(()) => *self.scheduler_contact.lock().await = Some(Instant::now()),
                Err(err) if scheduler_not_found(&err) => {
                    job_ctx.cancel();
                    return true;
                }
                Err(err) => {
                    warn!(job_id = %key.id, tenant = %spec.tenant, %err, "failed to send keep-alive update");
                }
            }
        }
    }
}

/// Keep-alive task of one leased job. Dropping it aborts the task, so no lease
/// renewal outlives the job execution it belongs to.
struct JobUpdater {
    stop: ServiceContext,
    handle: Option<JoinHandle<bool>>,
}

impl JobUpdater {
    fn spawn(
        executor: Arc<SchedulerExecutor>,
        client: Arc<dyn SchedulerClient>,
        key: JobKey,
        spec: JobSpec,
        job_ctx: ServiceContext,
    ) -> Self {
        let stop = job_ctx.child();
        let task_stop = stop.clone();
        let handle = tokio::spawn(async move {
            executor
                .start_job_status_updater(client, key, spec, job_ctx, task_stop)
                .await
        });
        Self {
            stop,
            handle: Some(handle),
        }
    }

    /// Stops the keep-alives and reports whether the scheduler revoked the lease.
    async fn finish(mut self) -> bool {
        self.stop.cancel();
        match self.handle.take() {
            Some(handle) => handle.await.unwrap_or(false),
            None => false,
        }
    }
}

impl Drop for JobUpdater {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}

pub type CompactorForTenant = Arc<
    dyn Fn(&str, BucketClient, &Registry, &Path) -> Result<Arc<BucketCompactor>, CompactorError>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub struct CompactionExecutorContext {
    /// Per-tenant bucket client (Go: bucket.NewUserBucketClient).
    pub user_bucket: Arc<dyn Fn(&str) -> BucketClient + Send + Sync>,
    /// Builds the fully-configured bucket compactor for one tenant (Go: newBucketCompactor).
    pub compactor_for_tenant: CompactorForTenant,
    /// Compactions shard count for split jobs, per tenant.
    pub split_shards: Arc<dyn Fn(&str) -> u32 + Send + Sync>,
    /// Metadata lookback for planning, per tenant.
    pub max_lookback: Arc<dyn Fn(&str) -> Duration + Send + Sync>,
    pub meta_sync_concurrency: usize,
    pub metafile_content_ttl: Duration,
    pub cache_bucket_id: String,
    /// Go scheduler metadata cache, shared by all jobs of this executor.
    pub metadata_cache: Option<mimir_storage::tsdb_blocks::bucketcache::CacheHandle>,
}

impl CompactionExecutorContext {
    pub fn user_bucket(&self, tenant: &str) -> BucketClient {
        (self.user_bucket)(tenant)
    }

    pub fn tenant_bucket(&self, tenant: &str) -> BucketClient {
        self.user_bucket(tenant)
    }
}

#[async_trait]
impl CompactionJobExecutor for CompactionExecutorContext {
    async fn execute_compaction_job(
        &self,
        cancel: &ServiceContext,
        compact_dir: &Path,
        key: &JobKey,
        spec: &JobSpec,
    ) -> ExecutorResult<CompactionJobResult> {
        let (status, compacted_blocks) =
            execute_compaction_job(self, cancel, compact_dir, key, spec).await?;
        Ok(CompactionJobResult {
            status,
            compacted_blocks,
        })
    }

    async fn execute_planning_job(
        &self,
        cancel: &ServiceContext,
        compact_dir: &Path,
        tenant: &str,
    ) -> ExecutorResult<Vec<PlannedCompactionJob>> {
        execute_planning_job(self, cancel, compact_dir, tenant).await
    }
}

/// Executes one leased compaction job. `cancel` is canceled when the scheduler
/// revokes the lease; the job then stops before it uploads output blocks, marks
/// sources for deletion or reports a status.
pub async fn execute_compaction_job(
    context: &CompactionExecutorContext,
    cancel: &ServiceContext,
    compact_dir: &Path,
    key: &JobKey,
    spec: &JobSpec,
) -> ExecutorResult<(UpdateType, Vec<Ulid>)> {
    check_canceled(cancel)?;
    let Some(job) = &spec.job else {
        return Ok((UpdateType::UPDATE_TYPE_ABANDON, Vec::new()));
    };
    if job.block_ids.is_empty() {
        return Ok((UpdateType::UPDATE_TYPE_ABANDON, Vec::new()));
    }
    let mut block_ids = Vec::with_capacity(job.block_ids.len());
    for raw in &job.block_ids {
        let bytes: [u8; 16] = match raw.as_slice().try_into() {
            Ok(bytes) => bytes,
            Err(_) => {
                // Go returns ABANDON with "failed to parse block ID: ..." for a
                // malformed non-empty block ID; the scheduler must not retry it.
                warn!(tenant = %spec.tenant, "invalid block ID, abandoning job: {raw:?}");
                return Ok((UpdateType::UPDATE_TYPE_ABANDON, Vec::new()));
            }
        };
        block_ids.push(Ulid::from_bytes(bytes));
    }

    let user_bucket = context.user_bucket(&spec.tenant);
    let label_remover: Arc<dyn MetadataFilter> = Arc::new(LabelRemoverFilter::new(
        COMPACTION_IGNORED_LABELS
            .iter()
            .map(|s| (*s).to_string())
            .collect(),
    ));
    let fetcher = BatchCachingMetaFetcher::new(
        user_bucket,
        context.metadata_cache.clone(),
        spec.tenant.clone(),
        context.meta_sync_concurrency,
        context.metafile_content_ttl,
        context.cache_bucket_id.clone(),
    );
    let meta_map = match fetcher
        .fetch_metas_from_ids(&block_ids, &[label_remover])
        .await
    {
        Ok(metas) => metas,
        Err(err) if err.is_meta_not_found() || err.is_meta_corrupted() => {
            return Ok((UpdateType::UPDATE_TYPE_ABANDON, Vec::new()));
        }
        Err(err) => return Err(err.into()),
    };
    let job_metas = match get_job_metas(&meta_map, &block_ids).await {
        Ok(metas) => metas,
        Err(ExecutorError::BlockNotInMetadata(_)) => {
            return Ok((UpdateType::UPDATE_TYPE_ABANDON, Vec::new()));
        }
        Err(err) => return Err(err),
    };
    let split_num_shards = if job.split {
        (context.split_shards)(&spec.tenant)
    } else {
        0
    };
    let job =
        build_compaction_job_from_metas(&spec.tenant, &key.id, &job_metas, spec, split_num_shards)?;

    // Go passes the worker's per-lane compact dir into newBucketCompactor so job work dirs
    // land under <compact-dir>/compact-<worker>/<job-key> (executor.go:336-348).
    let compactor = (context.compactor_for_tenant)(
        &spec.tenant,
        user_bucket_for_compaction(context, &spec.tenant),
        &prometheus::Registry::new(),
        compact_dir,
    )
    .map_err(ExecutorError::Compaction)?;

    compactor.metrics.group_compaction_runs_started.inc();
    check_canceled(cancel)?;
    match compactor.run_compaction_job_with_cancel(&job, cancel).await {
        Ok((_, compacted)) => {
            compactor.metrics.group_compaction_runs_completed.inc();
            if has_non_zero_ulids(&compacted) {
                compactor.metrics.group_compactions.inc();
            }
            Ok((UpdateType::UPDATE_TYPE_COMPLETE, compacted))
        }
        Err(err) => {
            compactor.metrics.group_compaction_runs_failed.inc();
            check_canceled(cancel)?;
            if is_block_file_not_found_error(&err).is_some() {
                return Ok((UpdateType::UPDATE_TYPE_ABANDON, Vec::new()));
            }
            let handled = compactor
                .handle_known_compaction_errors_with_cancel(&job, &err, cancel)
                .await;
            check_canceled(cancel)?;
            if handled.is_ok() {
                return Ok((UpdateType::UPDATE_TYPE_COMPLETE, Vec::new()));
            }
            Ok((UpdateType::UPDATE_TYPE_REASSIGN, Vec::new()))
        }
    }
}

fn user_bucket_for_compaction(context: &CompactionExecutorContext, tenant: &str) -> BucketClient {
    context.user_bucket(tenant)
}

fn check_canceled(cancel: &ServiceContext) -> ExecutorResult<()> {
    if cancel.is_canceled() {
        return Err(ExecutorError::ContextCanceled);
    }
    Ok(())
}

pub async fn execute_planning_job(
    context: &CompactionExecutorContext,
    cancel: &ServiceContext,
    compact_dir: &Path,
    tenant: &str,
) -> ExecutorResult<Vec<PlannedCompactionJob>> {
    check_canceled(cancel)?;
    let user_bucket = context.user_bucket(tenant);
    let dedup = Arc::new(ShardAwareDeduplicateFilter::new());
    let label_remover: Arc<dyn MetadataFilter> = Arc::new(LabelRemoverFilter::new(
        COMPACTION_IGNORED_LABELS
            .iter()
            .map(|s| (*s).to_string())
            .collect(),
    ));
    let filters: Vec<Arc<dyn MetadataFilter>> = vec![label_remover, dedup.clone()];
    let metrics = FetcherMetrics::new(None)?;
    let fetcher = BatchCachingMetaFetcher::new(
        user_bucket.clone(),
        context.metadata_cache.clone(),
        tenant,
        context.meta_sync_concurrency,
        context.metafile_content_ttl,
        context.cache_bucket_id.clone(),
    );
    let mut metas = fetcher
        .fetch_compactable_metas_from_listing((context.max_lookback)(tenant), &filters, &metrics)
        .await?;
    check_canceled(cancel)?;

    let gc_metrics = BucketSyncerMetrics::new(counter_or_default(
        "cortex_compactor_blocks_marked_for_deletion_total",
        "Total number of blocks marked for deletion.",
    ));
    garbage_collect_blocks(
        &user_bucket,
        &dedup.duplicate_ids().await,
        &gc_metrics,
        &mut metas,
    )
    .await?;

    let compactor = (context.compactor_for_tenant)(
        tenant,
        user_bucket,
        &prometheus::Registry::new(),
        compact_dir,
    )
    .map_err(ExecutorError::Compaction)?;

    let map: BTreeMap<Ulid, BlockMeta> = metas.into_values().map(|m| (m.ulid, m)).collect();
    let Some(grouper) = compactor.grouper.clone() else {
        return Err(ExecutorError::Other(
            "bucket compactor has no grouper".to_string(),
        ));
    };
    let mut jobs = grouper.groups(&map).await?;
    if let Some(sort) = compactor.sort_jobs {
        jobs = sort(jobs);
    }
    if let Some(wait) = &compactor.wait_period {
        jobs = wait.filter(jobs).await?;
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    for delta in compactor.block_max_time_deltas(now, &jobs) {
        compactor.metrics.blocks_max_time_delta.observe(delta);
    }

    check_canceled(cancel)?;
    let mut planned = Vec::new();
    for job in jobs {
        check_canceled(cancel)?;
        let to_compact: Vec<BlockMeta> = match compactor.planner.plan(job.metas()).await {
            Ok(metas) => metas,
            Err(_) => continue,
        };
        if to_compact.is_empty() {
            continue;
        }
        planned.push(PlannedCompactionJob {
            id: job.key().to_string(),
            job: Some(mimir_proto::compactorschedulerpb::CompactionJob {
                split: job.use_splitting(),
                block_ids: serialize_block_ids(&to_compact),
                total_blocks_bytes: sum_block_bytes(&to_compact),
            }),
        });
    }
    check_canceled(cancel)?;
    Ok(planned)
}

fn counter_or_default(name: &str, help: &str) -> prometheus::Counter {
    prometheus::Counter::with_opts(prometheus::Opts::new(name, help)).unwrap_or_else(|_| {
        prometheus::Counter::with_opts(prometheus::Opts::new("invalid_metric", "invalid"))
            .unwrap_or_else(|_| unreachable!("static metric is valid"))
    })
}

pub struct CompactionJobResult {
    pub status: UpdateType,
    pub compacted_blocks: Vec<Ulid>,
}

/// Retry plan matching Go's dskit backoff.New(cfg) + compactUserWithRetries: the first
/// retry waits min, each subsequent wait doubles up to max.
pub fn retry_backoff(min: Duration, max: Duration, attempt: usize) -> Duration {
    if attempt == 0 {
        return Duration::ZERO;
    }
    let mut delay = min;
    for _ in 1..attempt {
        if delay >= max {
            return max;
        }
        delay = delay.saturating_mul(2).min(max);
    }
    delay.min(max)
}

/// Forwards a worker error unless the failure is context/scheduler cancellation.
pub fn scheduler_error(err: ExecutorError) -> ExecutorError {
    err
}

pub fn scheduler_not_found(err: &ExecutorError) -> bool {
    match err {
        ExecutorError::SchedulerStatus {
            code: mimir_proto::tonic::Code::NotFound,
            ..
        } => true,
        ExecutorError::Scheduler(message) => {
            message.contains("not found") || message.contains("NotFound")
        }
        _ => false,
    }
}

impl ExecutorError {
    pub fn is_context_canceled(&self) -> bool {
        match self {
            ExecutorError::JobCanceledByScheduler => true,
            ExecutorError::ContextCanceled | ExecutorError::ContextDeadlineExceeded => true,
            ExecutorError::MetaFetch(MetaFetcherError::Io(err))
            | ExecutorError::Bucket(BucketError::Io(err))
            | ExecutorError::Compaction(CompactorError::Io(err)) => {
                err.kind() == std::io::ErrorKind::Interrupted
                    || err.kind() == std::io::ErrorKind::TimedOut
            }
            _ => false,
        }
    }
}

#[async_trait]
pub trait CompactionJobExecutor: Send + Sync {
    async fn execute_compaction_job(
        &self,
        cancel: &ServiceContext,
        compact_dir: &Path,
        key: &JobKey,
        spec: &JobSpec,
    ) -> ExecutorResult<CompactionJobResult>;

    async fn execute_planning_job(
        &self,
        cancel: &ServiceContext,
        compact_dir: &Path,
        tenant: &str,
    ) -> ExecutorResult<Vec<PlannedCompactionJob>>;
}

pub async fn run_compaction_job<E: CompactionJobExecutor + ?Sized>(
    executor: &E,
    cancel: &ServiceContext,
    compact_dir: &Path,
    key: &JobKey,
    spec: &JobSpec,
) -> ExecutorResult<CompactionJobResult> {
    if spec.job.is_none()
        || spec
            .job
            .as_ref()
            .is_some_and(|job| job.block_ids.is_empty())
    {
        return Ok(CompactionJobResult {
            status: UpdateType::UPDATE_TYPE_ABANDON,
            compacted_blocks: Vec::new(),
        });
    }
    executor
        .execute_compaction_job(cancel, compact_dir, key, spec)
        .await
}

pub fn status_is_success(status: UpdateType) -> bool {
    status == UpdateType::UPDATE_TYPE_COMPLETE
}

pub fn status_is_abandoned(status: UpdateType) -> bool {
    status == UpdateType::UPDATE_TYPE_ABANDON
}

pub fn status_is_reassign(status: UpdateType) -> bool {
    matches!(
        status,
        UpdateType::UPDATE_TYPE_REASSIGN | UpdateType::UPDATE_TYPE_INTERRUPTED_REASSIGN
    )
}

pub fn map_compact_error(err: CompactorError) -> ExecutorError {
    ExecutorError::Compaction(err)
}
