//! Multitenant compactor orchestration.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/compactor.go.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::backoff::{Backoff, BackoffConfig};
use mimir_common::services::{
    basic_service, FailureWatcher, ManagedBasicService, RunningFn, Service, ServiceContext,
    ServiceError, StartingFn, StoppingFn,
};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_ring::kv::{inmemory::InMemoryKv, AsRegisterer, KvClient, Registerer};
use mimir_ring::lifecycler::{
    AutoForgetDelegate, BasicLifecycler, BasicLifecyclerConfig, BasicLifecyclerDelegate,
    InstanceRegisterDelegate, LeaveOnStoppingDelegate,
};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_ring::ring::replication_strategy::{ReplicationSet, WRITE_NO_EXTEND};
use mimir_ring::ring::util::{
    get_instance_addr, get_instance_port, join_host_port, wait_instance_state, wait_ring_stability,
};
use mimir_ring::ring::{Ring, RingSettings};
use mimir_ring::token_gen::RandomTokenGenerator;
use mimir_storage::tsdb_blocks::block::fetcher::{MetaFetcher, MetadataFilter};
use mimir_storage::{
    bucket::TenantConfigProvider, list_users, tenant_deletion_mark_exists, BucketClient,
};
use parking_lot::RwLock;
use prometheus::{Counter, Gauge, Registry};
use rand::seq::SliceRandom;
use tokio::sync::Mutex;
use tracing::{debug, error, info, warn};

use crate::blocks_cleaner::{BlocksCleaner, BlocksCleanerConfig, BlocksCleanerConfigProvider};
use crate::bucket_compactor::{
    BucketCompactor, BucketCompactorMetrics, CompactorError, Grouper, MetaSyncer,
    NoCompactionMarkFilter, Planner, ShardAwareDeduplicateFilter,
};
use crate::config::Config;
use crate::executor::{
    CompactionExecutorContext, CompactionJobExecutor, GrpcSchedulerClient, SchedulerClient,
    SchedulerExecutor,
};
use crate::job::Job;
use crate::job_sorting::{get_jobs_order_function, JobsOrderFunc};
use crate::job_wait_period_filter::JobWaitPeriodFilter;
use crate::label_remover_filter::LabelRemoverFilter;
use crate::split_merge_compactor::{
    split_and_merge_compactor_factory, split_and_merge_grouper_adapter,
};
use crate::split_merge_grouper::{CompactorConfigProvider, StaticConfigProvider};
use crate::syncer_metrics::{new_aggregated_syncer_metrics, AggregatedSyncerMetrics};

pub const RING_KEY: &str = "compactor";
pub const RING_NAME: &str = "compactor";
pub const RING_NUM_TOKENS: usize = 512;
const COMPACTOR_META_PREFIX: &str = "compactor-meta-";

/// Full per-tenant compactor limits used by the multitenant compactor.
pub trait MultitenantConfigProvider:
    CompactorConfigProvider + BlocksCleanerConfigProvider + Send + Sync + 'static
{
    fn compactor_tenant_shard_size(&self, _user_id: &str) -> i64 {
        0
    }

    fn compactor_max_per_block_upload_concurrency(&self, _user_id: &str) -> i64 {
        1
    }

    fn compactor_max_lookback(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }

    fn compactor_block_upload_enabled(&self, _user_id: &str) -> bool {
        false
    }

    fn compactor_block_upload_validation_enabled(&self, _user_id: &str) -> bool {
        false
    }

    fn compactor_block_upload_verify_chunks(&self, _user_id: &str) -> bool {
        false
    }

    fn compactor_block_upload_max_block_size_bytes(&self, _user_id: &str) -> i64 {
        0
    }

    fn float_chunk_encoding(&self, _user_id: &str) -> Option<String> {
        None
    }

    /// Go `bucket.TenantConfigProvider.S3SSEType`, used by `bucket.NewUserBucketClient`.
    fn s3_sse_type(&self, _user_id: &str) -> String {
        String::new()
    }

    /// Go `bucket.TenantConfigProvider.S3SSEKMSKeyID`.
    fn s3_sse_kms_key_id(&self, _user_id: &str) -> String {
        String::new()
    }

    /// Go `bucket.TenantConfigProvider.S3SSEKMSEncryptionContext`.
    fn s3_sse_kms_encryption_context(&self, _user_id: &str) -> String {
        String::new()
    }
}

/// Exposes a compactor config provider as the bucket's per-tenant SSE config provider, as Go passes
/// `c.cfgProvider` to `bucket.NewUserBucketClient`.
pub struct TenantSseConfigProvider(pub Arc<dyn MultitenantConfigProvider>);

impl TenantConfigProvider for TenantSseConfigProvider {
    fn s3_sse_type(&self, user_id: &str) -> String {
        self.0.s3_sse_type(user_id)
    }
    fn s3_sse_kms_key_id(&self, user_id: &str) -> String {
        self.0.s3_sse_kms_key_id(user_id)
    }
    fn s3_sse_kms_encryption_context(&self, user_id: &str) -> String {
        self.0.s3_sse_kms_encryption_context(user_id)
    }
}

/// Go `bucket.NewUserBucketClient(userID, bkt, cfgProvider)`.
pub fn new_user_bucket_client(
    bucket: &BucketClient,
    user_id: &str,
    cfg_provider: &Arc<dyn MultitenantConfigProvider>,
) -> BucketClient {
    bucket.for_user_with_config(
        user_id,
        Arc::new(TenantSseConfigProvider(Arc::clone(cfg_provider))),
    )
}

#[derive(Clone, Debug, Default)]
pub struct StaticMultitenantConfigProvider {
    pub split_and_merge_shards: HashMap<String, i64>,
    pub ooo_split_and_merge_shards: HashMap<String, i64>,
    pub split_groups: HashMap<String, i64>,
    pub retention_periods: HashMap<String, Duration>,
    pub partial_block_deletion_delays: HashMap<String, (Duration, bool)>,
    pub tenant_shard_sizes: HashMap<String, i64>,
    pub max_per_block_upload_concurrency: HashMap<String, i64>,
    pub max_lookback: HashMap<String, Duration>,
    pub block_upload_enabled: HashMap<String, bool>,
    pub float_chunk_encoding: HashMap<String, String>,
    /// Per-tenant (sse_type, kms_key_id, kms_encryption_context).
    pub s3_sse: HashMap<String, (String, String, String)>,
}

impl StaticMultitenantConfigProvider {
    pub fn set_tenant_shard_size(&mut self, user: &str, value: i64) {
        self.tenant_shard_sizes.insert(user.to_string(), value);
    }

    pub fn set_split_and_merge_shards(&mut self, user: &str, value: i64) {
        self.split_and_merge_shards.insert(user.to_string(), value);
    }

    pub fn set_split_groups(&mut self, user: &str, value: i64) {
        self.split_groups.insert(user.to_string(), value);
    }

    pub fn set_float_chunk_encoding(&mut self, user: &str, value: impl Into<String>) {
        self.float_chunk_encoding
            .insert(user.to_string(), value.into());
    }
}

impl CompactorConfigProvider for StaticMultitenantConfigProvider {
    fn compactor_split_and_merge_shards(&self, user_id: &str) -> i64 {
        self.split_and_merge_shards
            .get(user_id)
            .copied()
            .unwrap_or(0)
    }

    fn compactor_ooo_split_and_merge_shards(&self, user_id: &str) -> i64 {
        self.ooo_split_and_merge_shards
            .get(user_id)
            .copied()
            .unwrap_or_else(|| self.compactor_split_and_merge_shards(user_id))
    }

    fn compactor_split_groups(&self, user_id: &str) -> i64 {
        self.split_groups.get(user_id).copied().unwrap_or(0)
    }
}

impl BlocksCleanerConfigProvider for StaticMultitenantConfigProvider {
    fn compactor_blocks_retention_period(&self, user_id: &str) -> Duration {
        self.retention_periods
            .get(user_id)
            .copied()
            .unwrap_or(Duration::ZERO)
    }

    fn compactor_partial_block_deletion_delay(&self, user_id: &str) -> (Duration, bool) {
        self.partial_block_deletion_delays
            .get(user_id)
            .copied()
            .unwrap_or((Duration::ZERO, true))
    }
}

impl MultitenantConfigProvider for StaticMultitenantConfigProvider {
    fn compactor_tenant_shard_size(&self, user_id: &str) -> i64 {
        self.tenant_shard_sizes.get(user_id).copied().unwrap_or(0)
    }

    fn compactor_max_per_block_upload_concurrency(&self, user_id: &str) -> i64 {
        self.max_per_block_upload_concurrency
            .get(user_id)
            .copied()
            .unwrap_or(1)
    }

    fn compactor_max_lookback(&self, user_id: &str) -> Duration {
        self.max_lookback
            .get(user_id)
            .copied()
            .unwrap_or(Duration::ZERO)
    }

    fn compactor_block_upload_enabled(&self, user_id: &str) -> bool {
        self.block_upload_enabled
            .get(user_id)
            .copied()
            .unwrap_or(false)
    }

    fn float_chunk_encoding(&self, user_id: &str) -> Option<String> {
        self.float_chunk_encoding.get(user_id).cloned()
    }

    fn s3_sse_type(&self, user_id: &str) -> String {
        self.s3_sse
            .get(user_id)
            .map(|s| s.0.clone())
            .unwrap_or_default()
    }

    fn s3_sse_kms_key_id(&self, user_id: &str) -> String {
        self.s3_sse
            .get(user_id)
            .map(|s| s.1.clone())
            .unwrap_or_default()
    }

    fn s3_sse_kms_encryption_context(&self, user_id: &str) -> String {
        self.s3_sse
            .get(user_id)
            .map(|s| s.2.clone())
            .unwrap_or_default()
    }
}

impl<T: MultitenantConfigProvider + ?Sized> CompactorConfigProvider for Arc<T> {
    fn compactor_split_and_merge_shards(&self, user_id: &str) -> i64 {
        (**self).compactor_split_and_merge_shards(user_id)
    }

    fn compactor_ooo_split_and_merge_shards(&self, user_id: &str) -> i64 {
        (**self).compactor_ooo_split_and_merge_shards(user_id)
    }

    fn compactor_split_groups(&self, user_id: &str) -> i64 {
        (**self).compactor_split_groups(user_id)
    }
}

impl<T: MultitenantConfigProvider + ?Sized> BlocksCleanerConfigProvider for Arc<T> {
    fn compactor_blocks_retention_period(&self, user_id: &str) -> Duration {
        (**self).compactor_blocks_retention_period(user_id)
    }

    fn compactor_partial_block_deletion_delay(&self, user_id: &str) -> (Duration, bool) {
        (**self).compactor_partial_block_deletion_delay(user_id)
    }
}

impl<T: MultitenantConfigProvider + ?Sized> MultitenantConfigProvider for Arc<T> {
    fn compactor_tenant_shard_size(&self, user_id: &str) -> i64 {
        (**self).compactor_tenant_shard_size(user_id)
    }

    fn compactor_max_per_block_upload_concurrency(&self, user_id: &str) -> i64 {
        (**self).compactor_max_per_block_upload_concurrency(user_id)
    }

    fn compactor_max_lookback(&self, user_id: &str) -> Duration {
        (**self).compactor_max_lookback(user_id)
    }

    fn compactor_block_upload_enabled(&self, user_id: &str) -> bool {
        (**self).compactor_block_upload_enabled(user_id)
    }

    fn compactor_block_upload_validation_enabled(&self, user_id: &str) -> bool {
        (**self).compactor_block_upload_validation_enabled(user_id)
    }

    fn compactor_block_upload_verify_chunks(&self, user_id: &str) -> bool {
        (**self).compactor_block_upload_verify_chunks(user_id)
    }

    fn compactor_block_upload_max_block_size_bytes(&self, user_id: &str) -> i64 {
        (**self).compactor_block_upload_max_block_size_bytes(user_id)
    }

    fn float_chunk_encoding(&self, user_id: &str) -> Option<String> {
        (**self).float_chunk_encoding(user_id)
    }

    fn s3_sse_type(&self, user_id: &str) -> String {
        (**self).s3_sse_type(user_id)
    }

    fn s3_sse_kms_key_id(&self, user_id: &str) -> String {
        (**self).s3_sse_kms_key_id(user_id)
    }

    fn s3_sse_kms_encryption_context(&self, user_id: &str) -> String {
        (**self).s3_sse_kms_encryption_context(user_id)
    }
}

#[async_trait::async_trait]
pub trait CompactorOps: Send + Sync {
    async fn compact_user(&self, user_id: &str) -> Result<(), CompactorError>;
}

/// Bucket factory used to inject test buckets.
pub type BucketClientFactory = Arc<dyn Fn() -> Result<BucketClient, String> + Send + Sync>;

/// Planner/compactor provider injection, matching the Go test hooks.
pub type PlannerFactory = Arc<
    dyn Fn() -> (
            Arc<dyn Planner>,
            Arc<dyn crate::bucket_compactor::BlocksCompactor>,
        ) + Send
        + Sync,
>;

/// Runtime dependencies for the multitenant compactor.
pub struct MultitenantCompactorDeps {
    pub bucket_factory: BucketClientFactory,
    pub cfg_provider: Arc<dyn MultitenantConfigProvider>,
    pub planner_factory: Option<PlannerFactory>,
    pub sharding_kv: Option<Arc<dyn KvClient>>,
    pub compactors: Option<Arc<dyn CompactorOps>>,
}

impl MultitenantCompactorDeps {
    pub fn new(bucket: BucketClient, cfg_provider: Arc<dyn MultitenantConfigProvider>) -> Self {
        Self {
            bucket_factory: Arc::new(move || Ok(bucket.clone())),
            cfg_provider,
            planner_factory: None,
            sharding_kv: None,
            compactors: None,
        }
    }
}

struct AtomicGaugeCollector {
    desc: prometheus::core::Desc,
    value: Arc<std::sync::atomic::AtomicI64>,
}

impl prometheus::core::Collector for AtomicGaugeCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let mut gauge = prometheus::proto::Gauge::default();
        gauge.set_value(self.value.load(std::sync::atomic::Ordering::SeqCst) as f64);
        let mut metric = prometheus::proto::Metric::default();
        metric.set_gauge(gauge);
        let mut mf = prometheus::proto::MetricFamily::default();
        mf.set_name(self.desc.fq_name.clone());
        mf.set_help(self.desc.help.clone());
        mf.set_field_type(prometheus::proto::MetricType::GAUGE);
        mf.set_metric(vec![metric].into());
        vec![mf]
    }
}

pub struct MultitenantCompactorMetrics {
    pub runs_started: Counter,
    pub runs_completed: Counter,
    pub runs_failed: Counter,
    pub runs_shutdown: Counter,
    pub runs_last_success: Gauge,
    pub tenants_discovered: Gauge,
    pub tenants_skipped: Gauge,
    pub tenants_succeeded: Gauge,
    pub tenants_failed: Gauge,
    pub run_interval: Gauge,
    pub disk_out_of_space_errors: Gauge,
    pub blocks_marked_for_deletion: Counter,
    pub block_upload_blocks: prometheus::CounterVec,
    pub block_upload_bytes: prometheus::CounterVec,
    pub block_upload_files: prometheus::CounterVec,
    pub block_upload_validations: Arc<std::sync::atomic::AtomicI64>,
    pub bucket_compactor: BucketCompactorMetrics,
    pub syncer: AggregatedSyncerMetrics,
    pub info: Gauge,
}

impl MultitenantCompactorMetrics {
    pub fn register(reg: &Registry, cfg: &Config) -> Self {
        let block_upload_validations = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let block_upload =
            crate::block_upload::BlockUploadMetrics::new(Some(reg)).unwrap_or_else(|err| {
                tracing::error!(%err, "failed to create block upload metrics");
                std::process::abort()
            });
        let runs_failed = |reason: &str| {
            Counter::with_opts(
                prometheus::Opts::new(
                    "cortex_compactor_runs_failed_total",
                    "Total number of compaction runs failed.",
                )
                .const_label("reason", reason),
            )
            .unwrap_or_else(|err| {
                tracing::error!(%err, "failed to create compactor metric");
                std::process::abort()
            })
        };
        let metrics = Self {
            runs_started: counter(
                "cortex_compactor_runs_started_total",
                "Total number of compaction runs started.",
            ),
            runs_completed: counter(
                "cortex_compactor_runs_completed_total",
                "Total number of compaction runs successfully completed.",
            ),
            runs_failed: runs_failed("error"),
            runs_shutdown: runs_failed("shutdown"),
            runs_last_success: gauge(
                "cortex_compactor_last_successful_run_timestamp_seconds",
                "Unix timestamp of the last successful compaction run.",
            ),
            tenants_discovered: gauge(
                "cortex_compactor_tenants_discovered",
                "Number of tenants discovered during the current compaction run. Reset to 0 when compactor is idle.",
            ),
            tenants_skipped: gauge(
                "cortex_compactor_tenants_skipped",
                "Number of tenants skipped during the current compaction run. Reset to 0 when compactor is idle.",
            ),
            tenants_succeeded: gauge(
                "cortex_compactor_tenants_processing_succeeded",
                "Number of tenants successfully processed during the current compaction run. Reset to 0 when compactor is idle.",
            ),
            tenants_failed: gauge(
                "cortex_compactor_tenants_processing_failed",
                "Number of tenants failed processing during the current compaction run. Reset to 0 when compactor is idle.",
            ),
            run_interval: gauge(
                "cortex_compactor_compaction_interval_seconds",
                "The configured interval on which compaction is run in seconds.",
            ),
            disk_out_of_space_errors: gauge(
                "cortex_compactor_disk_out_of_space_errors_total",
                "Number of times a compaction failed because the compactor disk was out of space.",
            ),
            blocks_marked_for_deletion: Counter::with_opts(
                prometheus::Opts::new(
                    crate::blocks_cleaner::BLOCKS_MARKED_FOR_DELETION_NAME,
                    crate::blocks_cleaner::BLOCKS_MARKED_FOR_DELETION_HELP,
                )
                .const_label("reason", "compaction"),
            )
            .unwrap_or_else(|err| {
                tracing::error!(%err, "failed to create compactor metric");
                std::process::abort()
            }),
            block_upload_blocks: block_upload.blocks.clone(),
            block_upload_bytes: block_upload.bytes.clone(),
            block_upload_files: block_upload.files.clone(),
            block_upload_validations: Arc::clone(&block_upload_validations),
            bucket_compactor: BucketCompactorMetrics::new(
                Counter::with_opts(
                    prometheus::Opts::new(
                        crate::blocks_cleaner::BLOCKS_MARKED_FOR_DELETION_NAME,
                        crate::blocks_cleaner::BLOCKS_MARKED_FOR_DELETION_HELP,
                    )
                    .const_label("reason", "compaction"),
                )
                .unwrap_or_else(|err| {
                    tracing::error!(%err, "failed to create compactor metric");
                    std::process::abort()
                }),
                Some(reg),
            ),
            // Go: newAggregatedSyncerMetrics(registerer) is created unconditionally.
            syncer: new_aggregated_syncer_metrics(Some(reg)).unwrap_or_else(|err| {
                tracing::error!(%err, "failed to create compactor syncer metrics");
                std::process::abort()
            }),
            info: Gauge::with_opts(
                prometheus::Opts::new(
                    "cortex_compactor_info",
                    "Information about the compactor. The mode label indicates the compactor mode (standalone or scheduler).",
                )
                .const_label(
                    "mode",
                    if cfg.scheduler_client.enabled {
                        "scheduler"
                    } else {
                        "standalone"
                    },
                ),
            )
            .unwrap_or_else(|err| {
                tracing::error!(%err, "failed to create compactor info metric");
                std::process::abort()
            }),
        };
        for c in [
            Box::new(metrics.runs_started.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(metrics.runs_completed.clone()),
            Box::new(metrics.runs_failed.clone()),
            Box::new(metrics.runs_shutdown.clone()),
            Box::new(metrics.runs_last_success.clone()),
            Box::new(metrics.tenants_discovered.clone()),
            Box::new(metrics.tenants_skipped.clone()),
            Box::new(metrics.tenants_succeeded.clone()),
            Box::new(metrics.tenants_failed.clone()),
            Box::new(metrics.run_interval.clone()),
            Box::new(metrics.disk_out_of_space_errors.clone()),
            Box::new(metrics.blocks_marked_for_deletion.clone()),
            Box::new(AtomicGaugeCollector {
                desc: prometheus::core::Desc::new(
                    "cortex_block_upload_validations_in_progress".to_string(),
                    "Number of block upload validations currently running.".to_string(),
                    Vec::new(),
                    HashMap::new(),
                )
                .unwrap_or_else(|err| {
                    tracing::error!(%err, "failed to create block upload validations desc");
                    std::process::abort()
                }),
                value: Arc::clone(&block_upload_validations),
            }),
            Box::new(metrics.info.clone()),
        ] {
            let _ = reg.register(c);
        }
        metrics.info.set(1.0);
        metrics.run_interval.set(
            cfg.compaction_interval
                .as_std()
                .unwrap_or_default()
                .as_secs_f64(),
        );
        metrics
    }
}

fn counter(name: &str, help: &str) -> Counter {
    match Counter::with_opts(prometheus::Opts::new(name, help)) {
        Ok(metric) => metric,
        Err(err) => {
            tracing::error!(%err, name, "failed to create compactor counter");
            std::process::abort()
        }
    }
}

fn gauge(name: &str, help: &str) -> Gauge {
    match Gauge::with_opts(prometheus::Opts::new(name, help)) {
        Ok(metric) => metric,
        Err(err) => {
            tracing::error!(%err, name, "failed to create compactor gauge");
            std::process::abort()
        }
    }
}

pub type GrouperFactory =
    dyn Fn(&str, &Config, Arc<dyn MultitenantConfigProvider>) -> Arc<dyn Grouper> + Send + Sync;

pub struct MultitenantCompactor {
    pub cfg: Config,
    pub bucket: BucketClient,
    pub metrics: MultitenantCompactorMetrics,
    pub registry: Arc<Registry>,
    /// Go: MultitenantCompactor.syncerMetrics.
    pub syncer_metrics: AggregatedSyncerMetrics,
    pub sharding: RwLock<Option<Arc<ShardingStrategy>>>,
    pub blocks_cleaner: RwLock<Option<Arc<Mutex<BlocksCleaner>>>>,
    pub compactor_meta_root: PathBuf,
    pub scheduler_executor: RwLock<Option<Arc<SchedulerExecutor>>>,
    pub scheduler_client: RwLock<Option<Arc<dyn SchedulerClient>>>,
    pub scheduler_job_executor: RwLock<Option<Arc<dyn CompactionJobExecutor>>>,
    pub ring_subservices: RwLock<Vec<Arc<ManagedBasicService>>>,
    pub ring_subservices_watcher: RwLock<Option<Arc<FailureWatcher>>>,
    pub blocks_cleaner_service: RwLock<Option<Arc<ManagedBasicService>>>,
    cfg_provider: Arc<dyn MultitenantConfigProvider>,
    deps: MultitenantCompactorDeps,
    compact_dir: PathBuf,
    jobs_order: JobsOrderFunc,
    service: Arc<ManagedBasicService>,
    planner_factory: Option<PlannerFactory>,
    compactor_ops: Option<Arc<dyn CompactorOps>>,
    grouper_factory: Arc<GrouperFactory>,
    /// Go: c.blocksCompactorProvider, built once with the main registerer.
    blocks_compactor_provider: Arc<crate::split_merge_compactor::SplitAndMergeCompactorProvider>,
    /// Go: c.blocksPlanner.
    blocks_planner: Arc<dyn Planner>,
    run_ctx: RwLock<Option<ServiceContext>>,
    weak_self: std::sync::Weak<MultitenantCompactor>,
}

impl MultitenantCompactor {
    pub fn block_upload_validations(&self) -> Arc<std::sync::atomic::AtomicI64> {
        Arc::clone(&self.metrics.block_upload_validations)
    }

    pub fn build_block_upload_state(
        &self,
        cfg_provider: Arc<dyn crate::block_upload::BlockUploadConfigProvider>,
        settings: crate::block_upload::BlockUploadSettings,
    ) -> crate::block_upload::BlockUploadState {
        crate::block_upload::BlockUploadState::new(self.bucket.clone(), cfg_provider, settings)
            .with_metrics(crate::block_upload::BlockUploadMetrics {
                blocks: self.metrics.block_upload_blocks.clone(),
                bytes: self.metrics.block_upload_bytes.clone(),
                files: self.metrics.block_upload_files.clone(),
            })
            .with_active_validations(self.block_upload_validations())
    }

    pub fn new(
        cfg: Config,
        registry: Arc<Registry>,
        deps: MultitenantCompactorDeps,
    ) -> Result<Arc<Self>, String> {
        if get_jobs_order_function(&cfg.compaction_jobs_order).is_none() {
            return Err(format!(
                "unsupported compaction order (supported values: {})",
                crate::config::COMPACTION_ORDERS.join(", ")
            ));
        }
        let bucket = (deps.bucket_factory)()?;
        let metrics = MultitenantCompactorMetrics::register(&registry, &cfg);
        let (blocks_compactor_provider, blocks_planner) = split_and_merge_compactor_factory(
            &cfg,
            &StaticConfigProvider::default(),
            Some(registry.as_ref()),
        )
        .map_err(|e| format!("failed to initialize compactor dependencies: {e}"))?;
        let jobs_order = get_jobs_order_function(&cfg.compaction_jobs_order)
            .ok_or_else(|| "invalid compaction order".to_string())?;
        let compactor_meta_root = PathBuf::from(&cfg.data_dir);
        let compact_dir = compactor_meta_root.join("compact");
        let initial_planner_factory = deps.planner_factory.clone();
        let initial_compactor_ops = deps.compactors.clone();
        let this = Arc::new_cyclic(|weak: &std::sync::Weak<MultitenantCompactor>| {
            let weak = weak.clone();
            let start = {
                let weak = weak.clone();
                let f: StartingFn = Box::new(move |ctx: ServiceContext| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        if let Some(c) = weak.upgrade() {
                            c.starting(ctx).await.map_err(ServiceError::failure)?;
                        }
                        Ok(())
                    })
                });
                Some(f)
            };
            let run = {
                let weak = weak.clone();
                let f: RunningFn = Box::new(move |ctx: ServiceContext| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        let Some(c) = weak.upgrade() else {
                            return Ok(());
                        };
                        c.running(ctx).await.map_err(ServiceError::failure)
                    })
                });
                Some(f)
            };
            let stop = {
                let weak = weak.clone();
                let f: StoppingFn = Box::new(move |_err: Option<ServiceError>| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        if let Some(c) = weak.upgrade() {
                            c.stopping().await;
                        }
                        Ok(())
                    })
                });
                Some(f)
            };
            let service = basic_service(start, run, stop).with_name("compactor");
            let syncer_metrics = metrics.syncer.clone();
            Self {
                cfg,
                bucket,
                metrics,
                registry,
                sharding: RwLock::new(None),
                blocks_cleaner: RwLock::new(None),
                compactor_meta_root,
                scheduler_executor: RwLock::new(None),
                scheduler_client: RwLock::new(None),
                scheduler_job_executor: RwLock::new(None),
                ring_subservices: RwLock::new(Vec::new()),
                ring_subservices_watcher: RwLock::new(None),
                blocks_cleaner_service: RwLock::new(None),
                cfg_provider: deps.cfg_provider.clone(),
                deps: MultitenantCompactorDeps {
                    bucket_factory: deps.bucket_factory.clone(),
                    cfg_provider: deps.cfg_provider,
                    planner_factory: deps.planner_factory.clone(),
                    sharding_kv: deps.sharding_kv.clone(),
                    compactors: deps.compactors.clone(),
                },
                compact_dir,
                jobs_order,
                syncer_metrics,
                blocks_compactor_provider,
                blocks_planner,
                run_ctx: RwLock::new(None),
                weak_self: weak.clone(),
                service,
                planner_factory: initial_planner_factory.clone(),
                compactor_ops: initial_compactor_ops.clone(),
                grouper_factory: Arc::new(|user_id, cfg, provider| {
                    split_and_merge_grouper_adapter(
                        user_id,
                        cfg,
                        StaticConfigProvider {
                            split_and_merge_shards: HashMap::from([(
                                user_id.to_string(),
                                provider.compactor_split_and_merge_shards(user_id),
                            )]),
                            ooo_split_and_merge_shards: HashMap::from([(
                                user_id.to_string(),
                                provider.compactor_ooo_split_and_merge_shards(user_id),
                            )]),
                            split_groups: HashMap::from([(
                                user_id.to_string(),
                                provider.compactor_split_groups(user_id),
                            )]),
                        },
                    )
                }),
            }
        });
        Ok(this)
    }

    pub fn service(self: &Arc<Self>) -> Arc<ManagedBasicService> {
        self.service.clone()
    }

    pub fn ring_based_cleanup_disabled(&self) -> bool {
        self.cfg.scheduler_client.enabled && !self.cfg.scheduler_client.enable_ring_based_cleanup
    }

    pub fn meta_sync_dir_for_user(&self, user_id: &str) -> PathBuf {
        self.compactor_meta_root
            .join(format!("{COMPACTOR_META_PREFIX}{user_id}"))
    }

    pub fn base_compact_dir(&self) -> &Path {
        &self.compact_dir
    }

    pub fn list_tenants_with_meta_sync_directories(&self) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        let Ok(entries) = std::fs::read_dir(&self.compactor_meta_root) else {
            return out;
        };
        for entry in entries.flatten() {
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if let Some(user) = name.strip_prefix(COMPACTOR_META_PREFIX) {
                out.insert(user.to_string());
            }
        }
        out
    }

    pub fn delete_unowned_meta_sync_dirs(&self, owned_users: &BTreeSet<String>) {
        let Ok(entries) = std::fs::read_dir(&self.compactor_meta_root) else {
            return;
        };
        for entry in entries.flatten() {
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Some(user) = name.strip_prefix(COMPACTOR_META_PREFIX) else {
                continue;
            };
            if !owned_users.contains(user) {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }

    async fn starting(&self, ctx: ServiceContext) -> Result<(), String> {
        if self.cfg.scheduler_client.enabled {
            self.init_scheduler_executor()?;
        }
        if self.ring_based_cleanup_disabled() {
            warn!(
                "compactor will not run the blocks cleaner and will not join the ring, because -compactor.scheduler-client.enable-ring-based-cleanup is disabled."
            );
            // Go compactor.go:632-633: always clean up leftover upload-* validation dirs,
            // even when ring-based cleanup is disabled.
            crate::block_upload::cleanup_leftover_validation_directories(&self.cfg.data_dir);
            return Ok(());
        }
        self.start_ring(ctx.clone()).await?;
        let sharding = self.sharding.read().clone();
        if let Some(sharding) = sharding {
            let cleaner = BlocksCleaner::new(
                BlocksCleanerConfig {
                    deletion_delay: self.cfg.deletion_delay.as_std().unwrap_or_default(),
                    cleanup_interval: self.cfg.cleanup_interval.as_std().unwrap_or_default(),
                    cleanup_concurrency: self.cfg.cleanup_concurrency.max(1) as usize,
                    tenant_cleanup_delay: self
                        .cfg
                        .tenant_cleanup_delay
                        .as_std()
                        .unwrap_or_default(),
                    delete_blocks_concurrency:
                        crate::blocks_cleaner::DEFAULT_DELETE_BLOCKS_CONCURRENCY,
                    get_deletion_markers_concurrency:
                        crate::blocks_cleaner::DEFAULT_GET_DELETION_MARKERS_CONCURRENCY,
                    update_blocks_concurrency: self.cfg.update_blocks_concurrency.max(1) as usize,
                    compaction_block_ranges: self.cfg.block_ranges.to_milliseconds(),
                    estimate_compaction_jobs: !self.cfg.scheduler_client.enabled,
                },
                self.bucket.clone(),
                Arc::new({
                    let sharding = sharding.clone();
                    move |user| sharding.blocks_cleaner_owns_user(user)
                }),
                Arc::new(ArcMultitenantConfigProvider(self.cfg_provider.clone())),
                Some(self.registry.as_ref()),
            )
            .with_tenant_config_provider(Arc::new(TenantSseConfigProvider(
                self.cfg_provider.clone(),
            )));
            let cleaner = Arc::new(Mutex::new(cleaner));
            *self.blocks_cleaner.write() = Some(cleaner.clone());
            let cleanup_interval = self
                .cfg
                .cleanup_interval
                .as_std()
                .unwrap_or(Duration::from_secs(15 * 60));
            let cleaner_service =
                cleaner_service_for_periodic_cleanup(cleaner, cleanup_interval, ctx.clone());
            cleaner_service
                .start_async(ctx.clone())
                .await
                .map_err(|e| e.to_string())?;
            *self.blocks_cleaner_service.write() = Some(cleaner_service);
        }

        // Go compactor.go:632-633: remove validation directories left behind by block upload.
        crate::block_upload::cleanup_leftover_validation_directories(&self.cfg.data_dir);
        Ok(())
    }

    /// Go: newSchedulerExecutor, called before the ring decision in starting().
    /// Leases planning and compaction jobs from the compaction scheduler.
    fn init_scheduler_executor(&self) -> Result<(), String> {
        let client = GrpcSchedulerClient::new(&self.cfg.scheduler_client)
            .map_err(|err| format!("failed to create scheduler executor: {err}"))?;
        let provider = self.cfg_provider.clone();
        let bucket = self.bucket.clone();
        let weak = self.weak_self.clone();
        let metadata_cache = crate::executor::create_scheduler_metadata_cache(
            &self.cfg.scheduler_client.metadata_cache,
            Some(self.registry.as_ref()),
        )?;
        let context = CompactionExecutorContext {
            metadata_cache,
            user_bucket: Arc::new({
                let provider = provider.clone();
                move |tenant| new_user_bucket_client(&bucket, tenant, &provider)
            }),
            compactor_for_tenant: Arc::new(move |tenant, bucket, _registry, compact_dir| {
                let compactor = weak.upgrade().ok_or_else(|| {
                    CompactorError::other("compactor is no longer running".to_string())
                })?;
                compactor
                    .new_bucket_compactor_for_user(tenant, bucket, compact_dir)
                    .map(Arc::new)
            }),
            split_shards: Arc::new({
                let provider = provider.clone();
                move |tenant| provider.compactor_split_and_merge_shards(tenant).max(0) as u32
            }),
            max_lookback: Arc::new(move |tenant| {
                if provider.compactor_block_upload_enabled(tenant) {
                    Duration::ZERO
                } else {
                    provider.compactor_max_lookback(tenant)
                }
            }),
            meta_sync_concurrency: self.cfg.meta_sync_concurrency.max(1) as usize,
            metafile_content_ttl: self
                .cfg
                .scheduler_client
                .metadata_cache
                .metafile_content_ttl
                .as_std()
                .unwrap_or(Duration::from_secs(24 * 3600)),
            cache_bucket_id: self.cache_bucket_id(),
        };
        let executor = SchedulerExecutor::new(&self.cfg.scheduler_client)
            .map_err(|err| format!("failed to create scheduler executor: {err}"))?
            .with_context(context.clone());
        *self.scheduler_client.write() = Some(Arc::new(client));
        *self.scheduler_job_executor.write() = Some(Arc::new(context));
        *self.scheduler_executor.write() = Some(Arc::new(executor));
        Ok(())
    }

    /// Go: cacheBucketID. Must match the store-gateway's metadata-cache bucket ID.
    fn cache_bucket_id(&self) -> String {
        if self.cfg.compartments_enabled {
            mimir_common::compartments::with_read_compartment_suffix(
                "blocks",
                self.cfg.read_compartment_id.max(0) as usize,
            )
        } else {
            String::new()
        }
    }

    async fn start_ring(&self, ctx: ServiceContext) -> Result<(), String> {
        let name = if self.cfg.compartments_enabled {
            mimir_common::compartments::with_read_compartment_suffix(
                RING_NAME,
                self.cfg.read_compartment_id.max(0) as usize,
            )
        } else {
            RING_NAME.to_string()
        };
        let key = if self.cfg.compartments_enabled {
            mimir_common::compartments::with_read_compartment_suffix(
                RING_KEY,
                self.cfg.read_compartment_id.max(0) as usize,
            )
        } else {
            RING_KEY.to_string()
        };
        let kv = self
            .deps
            .sharding_kv
            .clone()
            .unwrap_or_else(|| Arc::new(InMemoryKv::new(ring_desc_codec())));
        let ring_reg = Registerer::new(&self.registry).wrap_with_prefix("cortex_");
        let lifecycler =
            new_ring_and_lifecycler(&self.cfg, &name, &key, kv.clone(), Some(&ring_reg))?;
        let ring = Ring::with_store_and_strategy(
            RingSettings {
                heartbeat_timeout: self
                    .cfg
                    .sharding_ring
                    .common
                    .heartbeat_timeout
                    .as_std()
                    .unwrap_or_default(),
                replication_factor: 1,
                zone_awareness_enabled: false,
                excluded_zones: Vec::new(),
                subring_cache_disabled: false,
            },
            &name,
            &key,
            kv,
            Arc::new(mimir_ring::ring::replication_strategy::DefaultReplicationStrategy),
            Some(&ring_reg as &dyn AsRegisterer),
        )
        .map_err(|e| e.to_string())?;
        let lifecycler_svc = lifecycler.clone().into_service();
        let ring_svc = ring.clone().into_service();
        let watcher = Arc::new(FailureWatcher::new());
        let lifecycler_dyn: Arc<dyn Service> = lifecycler_svc.clone();
        let ring_dyn: Arc<dyn Service> = ring_svc.clone();
        watcher.watch_service(&lifecycler_dyn);
        watcher.watch_service(&ring_dyn);
        let lifecycler_started = lifecycler_svc.start_async(ctx.clone()).await;
        let ring_started = ring_svc.start_async(ctx.clone()).await;
        if let Err(err) = lifecycler_started.and(ring_started) {
            watcher.close();
            stop_ring_services(&lifecycler_svc, &ring_svc).await;
            return Err(err.to_string());
        }
        let ring_failures = Some(Arc::clone(&watcher));
        let ready = async {
            let lifecycler_running = lifecycler_svc.await_running_ctx(ctx.clone()).await;
            let ring_running = ring_svc.await_running_ctx(ctx.clone()).await;
            lifecycler_running
                .and(ring_running)
                .map_err(|err| err.to_string())?;
            let wait_ctx = ctx.with_timeout(
                self.cfg
                    .sharding_ring
                    .wait_active_instance_timeout
                    .as_std()
                    .unwrap_or_default(),
            );
            info!("waiting until compactor is ACTIVE in the ring");
            let ring_ctx = ring_context_from_service(&wait_ctx);
            wait_instance_state(
                &ring_ctx,
                ring.as_ref(),
                lifecycler.instance_id(),
                InstanceState::Active,
            )
            .await
            .map_err(|e| format!("compactor failed to become ACTIVE in the ring: {e}"))?;
            info!("compactor is ACTIVE in the ring");
            let min_wait = self
                .cfg
                .sharding_ring
                .wait_stability_min_duration
                .as_std()
                .unwrap_or_default();
            if !min_wait.is_zero() {
                info!("waiting until compactor ring topology is stable");
                let max_wait = self
                    .cfg
                    .sharding_ring
                    .wait_stability_max_duration
                    .as_std()
                    .unwrap_or_default();
                let ring_ctx = ring_context_from_service(&ctx.with_timeout(max_wait));
                if wait_ring_stability(
                    &ring_ctx,
                    ring.as_ref(),
                    WRITE_NO_EXTEND,
                    min_wait,
                    max_wait,
                )
                .await
                .is_err()
                {
                    warn!("compactor ring topology is not stable after the max waiting time, proceeding anyway");
                } else {
                    info!("compactor ring topology is stable");
                }
            }
            Ok::<(), String>(())
        };
        let ready_res = tokio::select! {
            biased;
            msg = wait_ring_failure(&ring_failures) => {
                Err(format!("compactor subservice failed: {msg}"))
            }
            res = ready => res,
        };
        if let Err(err) = ready_res {
            watcher.close();
            stop_ring_services(&lifecycler_svc, &ring_svc).await;
            return Err(err);
        }
        *self.ring_subservices.write() = vec![lifecycler_svc, ring_svc];
        *self.ring_subservices_watcher.write() = Some(watcher);
        let sharding = Arc::new(ShardingStrategy::new(
            self.cfg.enabled_tenants.clone(),
            self.cfg.disabled_tenants.clone(),
            ring,
            lifecycler,
            self.cfg_provider.clone(),
        ));
        *self.sharding.write() = Some(sharding);
        Ok(())
    }

    async fn running(&self, ctx: ServiceContext) -> Result<(), String> {
        *self.run_ctx.write() = Some(ctx.clone());
        if self.cfg.scheduler_client.enabled {
            return self.run_scheduler_executor(ctx).await;
        }
        let ring_watcher = self.ring_subservices_watcher.read().clone();
        let mut ticker = tokio::time::interval(
            self.cfg
                .compaction_interval
                .as_std()
                .unwrap_or(Duration::from_secs(3600)),
        );
        ticker.tick().await;
        if ctx.is_canceled() {
            return Ok(());
        }
        self.run_compact_users_watching_ring(&ctx, &ring_watcher)
            .await?;
        loop {
            tokio::select! {
                biased;
                _ = ctx.canceled() => return Ok(()),
                msg = wait_ring_failure(&ring_watcher) => {
                    return Err(format!("compactor subservice failed: {msg}"));
                }
                _ = ticker.tick() => {
                    self.run_compact_users_watching_ring(&ctx, &ring_watcher)
                        .await?;
                }
            }
        }
    }

    async fn run_compact_users_watching_ring(
        &self,
        ctx: &ServiceContext,
        ring_watcher: &Option<Arc<FailureWatcher>>,
    ) -> Result<(), String> {
        let run_ctx = ctx.child();
        let compact = self.compact_users_with_ctx(&run_ctx);
        tokio::pin!(compact);
        tokio::select! {
            biased;
            msg = wait_ring_failure(ring_watcher) => {
                run_ctx.cancel();
                compact.await;
                Err(format!("compactor subservice failed: {msg}"))
            }
            _ = &mut compact => Ok(()),
        }
    }

    async fn run_scheduler_executor(&self, ctx: ServiceContext) -> Result<(), String> {
        let client = self
            .scheduler_client
            .read()
            .clone()
            .ok_or_else(|| "scheduler client was not initialized".to_string())?;
        let executor = self
            .scheduler_job_executor
            .read()
            .clone()
            .ok_or_else(|| "scheduler job executor was not initialized".to_string())?;
        let scheduler_executor = self
            .scheduler_executor
            .read()
            .clone()
            .ok_or_else(|| "scheduler executor was not initialized".to_string())?;
        let worker_id = self.scheduler_worker_id();
        info!(
            scheduler_endpoint = self.cfg.scheduler_client.scheduler_endpoint,
            worker_id, "compactor running in scheduler mode"
        );
        // Scheduler mode compactors work on arbitrary tenants, so no metadata is
        // cached locally; also remove meta sync directories left over from standalone mode.
        self.delete_unowned_meta_sync_dirs(&BTreeSet::new());
        let ring_watcher = self.ring_subservices_watcher.read().clone();
        let worker_ctx = ctx.child();
        let run = Arc::clone(&scheduler_executor).run_workers(
            worker_ctx.clone(),
            client,
            executor,
            self.base_compact_dir().to_path_buf(),
            worker_id,
        );
        tokio::pin!(run);
        tokio::select! {
            biased;
            msg = wait_ring_failure(&ring_watcher) => {
                worker_ctx.cancel();
                scheduler_executor.canceled.cancel();
                let _ = run.await;
                Err(format!("compactor subservice failed: {msg}"))
            }
            res = &mut run => res.map_err(|err| err.to_string()),
        }
    }

    /// Go: the ring instance ID, or os.Hostname() when the ring is not used.
    pub fn scheduler_worker_id(&self) -> String {
        self.ring_lifecycler()
            .map(|lifecycler| lifecycler.instance_id().to_string())
            .unwrap_or_else(mimir_config::ingester::default_hostname)
    }

    async fn stopping(&self) {
        if let Some(executor) = self.scheduler_executor.read().clone() {
            executor.canceled.cancel();
            if let Some(cache) = executor
                .compaction_context
                .as_ref()
                .and_then(|ctx| ctx.metadata_cache.as_ref())
            {
                cache.stop();
            }
        }
        let cleaner_service = self.blocks_cleaner_service.write().take();
        if let Some(cleaner_service) = cleaner_service {
            let _ = mimir_common::services::stop_and_await_terminated(
                ServiceContext::background(),
                cleaner_service.as_ref(),
            )
            .await;
        }
        if let Some(watcher) = self.ring_subservices_watcher.write().take() {
            watcher.close();
        }
        let subservices = {
            let mut services = self.ring_subservices.write();
            std::mem::take(&mut *services)
        };
        for svc in subservices {
            let _ = mimir_common::services::stop_and_await_terminated(
                ServiceContext::background(),
                svc.as_ref(),
            )
            .await;
        }
        self.sharding.write().take();
        self.blocks_cleaner.write().take();
        self.scheduler_executor.write().take();
        self.scheduler_client.write().take();
        self.scheduler_job_executor.write().take();
    }

    pub async fn compact_users(&self) {
        let ctx = self
            .run_ctx
            .read()
            .clone()
            .unwrap_or_else(ServiceContext::background);
        self.compact_users_with_ctx(&ctx).await;
    }

    pub async fn compact_users_with_ctx(&self, ctx: &ServiceContext) {
        let mut succeeded = false;
        let mut errors = 0usize;
        self.metrics.runs_started.inc();
        let result = self
            .compact_users_inner(ctx, &mut succeeded, &mut errors)
            .await;
        if let Err(err) = result {
            if !err.contains("canceled") {
                errors += 1;
                error!("failed to discover users from bucket: {err}");
            }
        }
        if succeeded && errors == 0 {
            self.metrics.runs_completed.inc();
            self.metrics.runs_last_success.set(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64(),
            );
        } else if errors == 0 {
            self.metrics.runs_shutdown.inc();
        } else {
            self.metrics.runs_failed.inc();
        }
        self.metrics.tenants_discovered.set(0.0);
        self.metrics.tenants_skipped.set(0.0);
        self.metrics.tenants_succeeded.set(0.0);
        self.metrics.tenants_failed.set(0.0);
    }

    async fn compact_users_inner(
        &self,
        ctx: &ServiceContext,
        succeeded: &mut bool,
        errors: &mut usize,
    ) -> Result<(), String> {
        if ctx.is_canceled() {
            return Ok(());
        }
        info!("discovering users from bucket");
        let users = self.discover_users_with_retries(ctx).await?;
        info!(users = users.len(), "discovered users from bucket");
        self.metrics.tenants_discovered.set(users.len() as f64);
        let mut users = users;
        users.shuffle(&mut rand::thread_rng());
        let mut owned_users = BTreeSet::new();
        let sharding = self.sharding.read().clone();
        for user_id in users {
            if ctx.is_canceled() {
                return Ok(());
            }
            if let Some(sharding) = &sharding {
                match sharding.compactor_owns_user(&user_id) {
                    Ok(true) => {}
                    Ok(false) => {
                        self.metrics.tenants_skipped.inc();
                        debug!(
                            user = user_id,
                            "skipping user because it is not owned by this shard"
                        );
                        continue;
                    }
                    Err(err) => {
                        self.metrics.tenants_skipped.inc();
                        warn!(user = user_id, err = %err, "unable to check if user is owned by this shard");
                        continue;
                    }
                }
            }
            owned_users.insert(user_id.clone());
            let marked = tokio::select! {
                biased;
                _ = ctx.canceled() => return Ok(()),
                marked = tenant_deletion_mark_exists(&self.bucket, &user_id) => marked,
            };
            match marked {
                Ok(true) => {
                    self.metrics.tenants_skipped.inc();
                    debug!(
                        user = user_id,
                        "skipping user because it is marked for deletion"
                    );
                    continue;
                }
                Ok(false) => {}
                Err(err) => {
                    self.metrics.tenants_skipped.inc();
                    warn!(user = user_id, err = %err, "unable to check if user is marked for deletion");
                    continue;
                }
            }
            info!(user = user_id, "starting compaction of user blocks");
            match self.compact_user_with_retries(ctx, &user_id).await {
                Ok(()) => {
                    self.metrics.tenants_succeeded.inc();
                    info!(user = user_id, "successfully compacted user blocks");
                }
                Err(err) if is_context_cancelled(&err) => {
                    info!(
                        user = user_id,
                        "compaction for user was interrupted by a shutdown"
                    );
                    return Ok(());
                }
                Err(err) => {
                    if err.is_out_of_space() {
                        self.metrics.disk_out_of_space_errors.inc();
                    }
                    self.metrics.tenants_failed.inc();
                    *errors += 1;
                    error!(user = user_id, err = %err, "failed to compact user blocks");
                }
            }
        }
        self.delete_unowned_meta_sync_dirs(&owned_users);
        *succeeded = true;
        Ok(())
    }

    /// Go: backoff.Config{MinBackoff: retryMinBackoff, MaxBackoff: retryMaxBackoff, MaxRetries: CompactionRetries}.
    fn retries_backoff(&self) -> Backoff {
        Backoff::new(BackoffConfig {
            min_backoff: self.cfg.retry_min_backoff.as_std().unwrap_or_default(),
            max_backoff: self.cfg.retry_max_backoff.as_std().unwrap_or_default(),
            max_retries: self.cfg.compaction_retries.max(0) as usize,
        })
    }

    /// Go `retries.Wait()`, interrupted by the service context. Returns false once canceled.
    async fn wait_retry(&self, ctx: &ServiceContext, retries: &mut Backoff) -> bool {
        if ctx.is_canceled() {
            return false;
        }
        tokio::select! {
            _ = retries.wait() => true,
            _ = ctx.canceled() => false,
        }
    }

    async fn discover_users_with_retries(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Vec<String>, String> {
        let mut last = Err("context canceled".to_string());
        let mut retries = self.retries_backoff();
        while retries.ongoing() {
            let listed = tokio::select! {
                biased;
                _ = ctx.canceled() => return Err("context canceled".to_string()),
                listed = list_users(&self.bucket) => listed,
            };
            match listed {
                Ok(users) => return Ok(users),
                Err(err) => last = Err(format!("failed to list users: {err}")),
            }
            if !self.wait_retry(ctx, &mut retries).await {
                break;
            }
        }
        last
    }

    async fn compact_user_with_retries(
        &self,
        ctx: &ServiceContext,
        user_id: &str,
    ) -> Result<(), CompactorError> {
        let mut last = None;
        let mut retries = self.retries_backoff();
        while retries.ongoing() {
            match self.compact_user_with_ctx(ctx, user_id).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    if is_context_cancelled(&err) {
                        return Err(err);
                    }
                    last = Some(err);
                }
            }
            if !self.wait_retry(ctx, &mut retries).await {
                break;
            }
        }
        Err(last.unwrap_or(CompactorError::ContextCanceled))
    }

    /// Go `bucket.NewUserBucketClient(userID, c.bucketClient, c.cfgProvider)`.
    pub fn user_bucket(&self, user_id: &str) -> BucketClient {
        new_user_bucket_client(&self.bucket, user_id, &self.cfg_provider)
    }

    pub async fn compact_user(&self, user_id: &str) -> Result<(), CompactorError> {
        let ctx = self
            .run_ctx
            .read()
            .clone()
            .unwrap_or_else(ServiceContext::background);
        self.compact_user_with_ctx(&ctx, user_id).await
    }

    pub async fn compact_user_with_ctx(
        &self,
        ctx: &ServiceContext,
        user_id: &str,
    ) -> Result<(), CompactorError> {
        if let Some(compactor) = &self.compactor_ops {
            if ctx.is_canceled() {
                return Err(CompactorError::ContextCanceled);
            }
            return tokio::select! {
                biased;
                _ = ctx.canceled() => Err(CompactorError::ContextCanceled),
                result = compactor.compact_user(user_id) => result,
            };
        }
        let user_bucket = self.user_bucket(user_id);
        let dedup = Arc::new(ShardAwareDeduplicateFilter::new());
        let mut filters: Vec<Arc<dyn MetadataFilter>> = vec![
            Arc::new(LabelRemoverFilter::new(vec![
                "__org_id__".to_string(),
                "__ingester_id__".to_string(),
            ])),
            dedup.clone(),
            Arc::new(NoCompactionMarkFilter::new(user_bucket.clone())),
        ];
        let lookback = if self.cfg_provider.compactor_block_upload_enabled(user_id) {
            Duration::ZERO
        } else {
            self.cfg_provider.compactor_max_lookback(user_id)
        };
        let registry = Arc::new(Registry::new());
        let fetcher = MetaFetcher::new(
            user_bucket.clone(),
            self.cfg.meta_sync_concurrency.max(1) as usize,
            self.meta_sync_dir_for_user(user_id),
            Some(registry.as_ref()),
            std::mem::take(&mut filters),
            lookback,
        )?;
        let syncer = MetaSyncer::new_with_registry(
            user_bucket.clone(),
            fetcher,
            dedup,
            self.metrics.blocks_marked_for_deletion.clone(),
            Some(registry.as_ref()),
        );
        let bc =
            self.new_bucket_compactor_for_user(user_id, user_bucket, self.base_compact_dir())?;
        // Go: defer c.syncerMetrics.gatherThanosSyncerMetrics(reg, userLogger) in compactUser.
        let result = bc
            .compact_with_cancel(
                &syncer,
                self.cfg.max_compaction_time.as_std().unwrap_or_default(),
                ctx,
            )
            .await;
        self.syncer_metrics.gather_thanos_syncer_metrics(&registry);
        result?;
        Ok(())
    }

    /// Go: newBucketCompactor, including the per-user grouper from blocksGrouperFactory.
    fn new_bucket_compactor_for_user(
        &self,
        user_id: &str,
        bucket: BucketClient,
        compact_dir: &Path,
    ) -> Result<BucketCompactor, CompactorError> {
        let mut bc = self.new_bucket_compactor(user_id, bucket, compact_dir)?;
        if let Some(planner_factory) = &self.planner_factory {
            let (planner, compactor) = planner_factory();
            bc.planner = planner;
            bc.compactor = compactor;
        }
        bc.grouper = Some((self.grouper_factory)(
            user_id,
            &self.cfg,
            self.cfg_provider.clone(),
        ));
        Ok(bc)
    }

    fn new_bucket_compactor(
        &self,
        user_id: &str,
        bucket: BucketClient,
        compact_dir: &Path,
    ) -> Result<BucketCompactor, CompactorError> {
        let planner = Arc::clone(&self.blocks_planner);
        let compactor = self.blocks_compactor_provider.for_user(
            user_id,
            self.cfg_provider.float_chunk_encoding(user_id).as_deref(),
        );
        let mut bc = BucketCompactor::new(
            compact_dir,
            bucket,
            compactor,
            planner,
            self.cfg.compaction_concurrency.max(1) as usize,
            true,
            self.cfg.block_symbol_table_size_threshold,
            self.cfg.block_sync_concurrency.max(1) as usize,
            self.cfg.block_health_validation_concurrency as usize,
            self.metrics.bucket_compactor.clone(),
            self.cfg.sparse_index_headers_sampling_rate.max(0) as usize,
            self.cfg_provider
                .compactor_max_per_block_upload_concurrency(user_id)
                .max(1) as usize,
        )?;
        if let Some(sharding) = self.sharding.read().clone() {
            bc = bc.with_own_job(move |job| sharding.own_job(job).map_err(CompactorError::other));
        }
        bc.sort_jobs = Some(self.jobs_order);
        bc.wait_period = Some(JobWaitPeriodFilter::from_durations(
            self.cfg
                .first_level_compaction_wait_period
                .as_std()
                .unwrap_or_default(),
            self.cfg
                .first_level_compaction_ooo_wait_period
                .as_std()
                .unwrap_or_default(),
            self.cfg.first_level_compaction_skip_future_max_time,
            self.cfg.meta_sync_concurrency.max(1) as usize,
            bc.bucket.clone(),
        ));
        Ok(bc)
    }

    pub fn set_planner_factory(&self, _planner: PlannerFactory) {}

    pub fn ring(&self) -> Option<Arc<Ring>> {
        self.sharding.read().as_ref().map(|s| s.ring.clone())
    }

    pub fn ring_lifecycler(&self) -> Option<Arc<BasicLifecycler>> {
        self.sharding.read().as_ref().map(|s| s.lifecycler.clone())
    }

    pub fn ring_lifecycler_addr(&self) -> Option<String> {
        self.ring_lifecycler()
            .map(|lifecycler| lifecycler.instance_addr().to_string())
    }

    pub fn cleanup_running(&self) -> bool {
        self.blocks_cleaner.read().is_some()
    }

    pub fn cleanup_last_success_metric_count(&self) -> usize {
        let mut count = 0;
        for family in self.registry.gather() {
            if family.get_name()
                == "cortex_compactor_block_cleanup_last_successful_run_timestamp_seconds"
            {
                count += 1;
            }
        }
        count
    }
}

impl MultitenantCompactor {
    /// Go `MultitenantCompactor.RingHandler`: `GET` renders the dskit ring page (JSON on
    /// `Accept: application/json`), `POST` handles `forget=<id>`.
    pub async fn ring_handler(&self, req: axum::extract::Request) -> axum::response::Response {
        use axum::response::IntoResponse;
        if self.service.state() != mimir_common::services::State::Running {
            return crate::http::ring_status_message_page("Compactor is not running yet.");
        }
        let Some(ring) = self.ring() else {
            return crate::http::ring_status_message_page("Compactor is not using a ring.");
        };
        let heartbeat_timeout = ring.heartbeat_timeout();
        let access: Arc<dyn mimir_ring::ring::http::RingAccess> = ring;
        let handler = mimir_ring::ring::http::RingPageHandler::new(
            access,
            heartbeat_timeout,
            mimir_ring::ring::http::StatusPageConfig::default(),
        );
        match *req.method() {
            axum::http::Method::POST => handler.handle_post(req).await,
            axum::http::Method::GET => {
                let query = req.uri().query().map(str::to_owned);
                handler.handle_get(req.headers(), query.as_deref()).await
            }
            _ => axum::http::StatusCode::METHOD_NOT_ALLOWED.into_response(),
        }
    }
}

#[async_trait::async_trait]
impl crate::http::CompactorRingStatus for MultitenantCompactor {
    fn render(&self) -> String {
        if self.service.state() != mimir_common::services::State::Running {
            return "Compactor is not running yet.".to_string();
        }
        let Some(ring) = self.ring() else {
            return "Compactor is not using a ring.".to_string();
        };
        let heartbeat_timeout = ring.heartbeat_timeout();
        let access: Arc<dyn mimir_ring::ring::http::RingAccess> = ring;
        let handler = mimir_ring::ring::http::RingPageHandler::new(
            access,
            heartbeat_timeout,
            mimir_ring::ring::http::StatusPageConfig::default(),
        );
        let headers = axum::http::HeaderMap::new();
        let response = futures::executor::block_on(handler.handle_get(&headers, None));
        let body =
            futures::executor::block_on(axum::body::to_bytes(response.into_body(), usize::MAX))
                .unwrap_or_default();
        String::from_utf8_lossy(&body).into_owned()
    }

    async fn serve(&self, req: axum::extract::Request) -> axum::response::Response {
        self.ring_handler(req).await
    }
}

fn is_context_cancelled(err: &CompactorError) -> bool {
    fn io_canceled(err: &std::io::Error) -> bool {
        matches!(
            err.kind(),
            std::io::ErrorKind::Interrupted | std::io::ErrorKind::TimedOut
        ) || err
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<ServiceError>())
            .is_some_and(|e| matches!(e, ServiceError::Canceled | ServiceError::DeadlineExceeded))
    }
    err.any_cause(&|err| match err {
        CompactorError::Io(err) => io_canceled(err),
        CompactorError::ContextCanceled | CompactorError::ContextDeadlineExceeded => true,
        CompactorError::Compact(mimir_tsdb::compact::CompactError::Cancelled) => true,
        CompactorError::BucketIndex(
            mimir_storage::tsdb_blocks::bucketindex::BucketIndexError::ContextCanceled
            | mimir_storage::tsdb_blocks::bucketindex::BucketIndexError::ContextDeadlineExceeded,
        ) => true,
        _ => false,
    })
}

pub struct ShardingStrategy {
    pub ring: Arc<Ring>,
    pub lifecycler: Arc<BasicLifecycler>,
    pub allowed_tenants: BTreeSet<String>,
    pub disabled_tenants: BTreeSet<String>,
    pub cfg_provider: Arc<dyn MultitenantConfigProvider>,
}

impl ShardingStrategy {
    pub fn new(
        enabled: Vec<String>,
        disabled: Vec<String>,
        ring: Arc<Ring>,
        lifecycler: Arc<BasicLifecycler>,
        cfg_provider: Arc<dyn MultitenantConfigProvider>,
    ) -> Self {
        Self {
            ring,
            lifecycler,
            allowed_tenants: enabled.into_iter().collect(),
            disabled_tenants: disabled.into_iter().collect(),
            cfg_provider,
        }
    }

    fn is_allowed(&self, user_id: &str) -> bool {
        (self.allowed_tenants.is_empty() || self.allowed_tenants.contains(user_id))
            && !self.disabled_tenants.contains(user_id)
    }

    pub fn compactor_owns_user(&self, user_id: &str) -> Result<bool, String> {
        if !self.is_allowed(user_id) {
            return Ok(false);
        }
        let shard = self.shard_for(user_id);
        Ok(shard.has_instance(self.lifecycler.instance_id()))
    }

    pub fn blocks_cleaner_owns_user(&self, user_id: &str) -> Result<bool, String> {
        if !self.is_allowed(user_id) {
            return Ok(false);
        }
        let shard = self.shard_for(user_id);
        instance_owns_token(&shard, self.lifecycler.instance_addr(), user_id)
    }

    pub fn own_job(&self, job: &Job) -> Result<bool, String> {
        if !self.compactor_owns_user(job.user_id())? {
            return Ok(false);
        }
        let shard = self.shard_for(job.user_id());
        instance_owns_token(&shard, self.lifecycler.instance_addr(), job.sharding_key())
    }

    pub fn instance_owning_job(&self, job: &Job) -> Result<InstanceDesc, String> {
        let shard = self.shard_for(job.user_id());
        let set = instances_for_key(&shard, job.sharding_key())?;
        if set.instances.len() != 1 {
            return Err(format!(
                "unexpected number of compactors in the shard (expected 1, got {})",
                set.instances.len()
            ));
        }
        Ok(set.instances[0].clone())
    }

    fn shard_for(&self, user_id: &str) -> Arc<Ring> {
        self.ring.shuffle_shard(
            user_id,
            self.cfg_provider
                .compactor_tenant_shard_size(user_id)
                .max(0) as usize,
        )
    }
}

fn instances_for_key(ring: &Ring, key: &str) -> Result<ReplicationSet, String> {
    let hash = fnv1a32(key.as_bytes());
    ring.get(hash, WRITE_NO_EXTEND).map_err(|e| e.to_string())
}

fn instance_owns_token(ring: &Ring, addr: &str, key: &str) -> Result<bool, String> {
    let set = instances_for_key(ring, key)?;
    if set.instances.len() != 1 {
        return Err(format!(
            "unexpected number of compactors in the shard (expected 1, got {})",
            set.instances.len()
        ));
    }
    Ok(set.instances[0].addr == addr)
}

pub fn fnv1a32(data: &[u8]) -> u32 {
    let mut hash = 2166136261u32;
    for &b in data {
        hash ^= b as u32;
        hash = hash.wrapping_mul(16777619);
    }
    hash
}

/// Go `RingConfig.ToBasicLifecyclerConfig` (pkg/compactor/compactor_ring.go).
pub fn to_basic_lifecycler_config(
    ring_cfg: &crate::config::RingConfig,
) -> Result<BasicLifecyclerConfig, String> {
    let common = &ring_cfg.common;
    let instance_addr = get_instance_addr(
        &common.instance_addr,
        &common.instance_interface_names,
        common.instance_enable_ipv6,
    )
    .map_err(|e| e.to_string())?;
    let instance_port = get_instance_port(common.instance_port, i64::from(ring_cfg.listen_port));
    Ok(BasicLifecyclerConfig {
        id: common.instance_id.clone(),
        addr: join_host_port(&instance_addr, &instance_port.to_string()),
        zone: String::new(),
        heartbeat_period: common.heartbeat_period.as_std().unwrap_or_default(),
        heartbeat_timeout: common.heartbeat_timeout.as_std().unwrap_or_default(),
        tokens_observe_period: ring_cfg.observe_period.as_std().unwrap_or_default(),
        num_tokens: RING_NUM_TOKENS,
        keep_instance_in_the_ring_on_shutdown: false,
        token_generator: Some(Arc::new(RandomTokenGenerator::new())),
        versions: HashMap::new(),
    })
}

fn new_ring_and_lifecycler(
    cfg: &Config,
    name: &str,
    key: &str,
    kv: Arc<dyn KvClient>,
    reg: Option<&Registerer>,
) -> Result<Arc<BasicLifecycler>, String> {
    let lc_cfg = to_basic_lifecycler_config(&cfg.sharding_ring)
        .map_err(|e| format!("failed to build compactors' lifecycler config: {e}"))?;
    let mut delegate: Arc<dyn BasicLifecyclerDelegate> = Arc::new(InstanceRegisterDelegate::new(
        InstanceState::Active,
        RING_NUM_TOKENS,
    ));
    delegate = Arc::new(LeaveOnStoppingDelegate::new(delegate));
    if cfg.sharding_ring.auto_forget_unhealthy_periods > 0 {
        delegate = Arc::new(AutoForgetDelegate::new(
            lc_cfg.heartbeat_timeout * cfg.sharding_ring.auto_forget_unhealthy_periods as u32,
            delegate,
        ));
    }
    Ok(BasicLifecycler::new(
        lc_cfg,
        name,
        key,
        kv,
        delegate,
        reg.map(|r| r as &dyn AsRegisterer),
    ))
}

async fn wait_ring_failure(watcher: &Option<Arc<FailureWatcher>>) -> String {
    if let Some(w) = watcher {
        if let Some(failure) = w.recv().await {
            return failure.to_string();
        }
    }
    std::future::pending().await
}

async fn stop_ring_services(
    lifecycler: &Arc<ManagedBasicService>,
    ring: &Arc<ManagedBasicService>,
) {
    for svc in [lifecycler, ring] {
        let _ = mimir_common::services::stop_and_await_terminated(
            ServiceContext::background(),
            svc.as_ref(),
        )
        .await;
    }
}

fn ring_context_from_service(
    ctx: &ServiceContext,
) -> mimir_ring::ring::replication_set_tracker::RingContext {
    let ring_ctx = mimir_ring::ring::replication_set_tracker::RingContext::background();
    let (child, cancel) = ring_ctx.with_cancel();
    let service_ctx = ctx.clone();
    tokio::spawn(async move {
        service_ctx.canceled().await;
        cancel.cancel(None);
    });
    child
}

struct ArcMultitenantConfigProvider(Arc<dyn MultitenantConfigProvider>);

impl CompactorConfigProvider for ArcMultitenantConfigProvider {
    fn compactor_split_and_merge_shards(&self, user_id: &str) -> i64 {
        self.0.compactor_split_and_merge_shards(user_id)
    }
    fn compactor_ooo_split_and_merge_shards(&self, user_id: &str) -> i64 {
        self.0.compactor_ooo_split_and_merge_shards(user_id)
    }
    fn compactor_split_groups(&self, user_id: &str) -> i64 {
        self.0.compactor_split_groups(user_id)
    }
}

impl BlocksCleanerConfigProvider for ArcMultitenantConfigProvider {
    fn compactor_blocks_retention_period(&self, user_id: &str) -> Duration {
        self.0.compactor_blocks_retention_period(user_id)
    }
    fn compactor_partial_block_deletion_delay(&self, user_id: &str) -> (Duration, bool) {
        self.0.compactor_partial_block_deletion_delay(user_id)
    }
}

fn cleaner_service_for_periodic_cleanup(
    cleaner: Arc<Mutex<BlocksCleaner>>,
    interval: Duration,
    parent: ServiceContext,
) -> Arc<ManagedBasicService> {
    let start_cleaner = cleaner.clone();
    let start: StartingFn = Box::new(move |ctx| {
        let cleaner = start_cleaner.clone();
        Box::pin(async move {
            let mut cleaner = cleaner.lock().await;
            let _ = cleaner.run_cleanup_with_ctx(&ctx).await;
            Ok(())
        })
    });
    let run_cleaner = cleaner;
    let run: RunningFn = Box::new(move |ctx| {
        let cleaner = run_cleaner.clone();
        Box::pin(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = ctx.canceled() => return Ok(()),
                    _ = ticker.tick() => {
                        let mut cleaner = cleaner.lock().await;
                        let _ = cleaner.run_cleanup_with_ctx(&ctx).await;
                    }
                }
            }
        })
    });
    let service = basic_service(Some(start), Some(run), None).with_name("compactor-blocks-cleaner");
    let child = parent.child();
    let watcher = service.clone();
    tokio::spawn(async move {
        child.canceled().await;
        watcher.stop_async();
    });
    service
}

#[cfg(test)]
mod cancel_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct BlockingOps {
        calls: Arc<AtomicUsize>,
        entered: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl CompactorOps for BlockingOps {
        async fn compact_user(&self, _: &str) -> Result<(), CompactorError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            std::future::pending::<()>().await;
            Ok(())
        }
    }

    #[tokio::test]
    async fn service_stops_promptly_mid_compact_users() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = BucketClient::new_in_memory("test");
        for user in ["user-1", "user-2", "user-3"] {
            bucket
                .upload(
                    &format!("{user}/01AAAAAAAAAAAAAAAAAAAAAAAA/meta.json"),
                    "{}",
                )
                .await
                .unwrap();
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let mut cfg = Config {
            data_dir: dir.path().join("data").to_string_lossy().into_owned(),
            ..Config::default()
        };
        cfg.sharding_ring.common.instance_id = "compactor-1".into();
        cfg.sharding_ring.common.instance_addr = "1.2.3.4".into();
        cfg.sharding_ring.listen_port = 9095;
        let mut deps = MultitenantCompactorDeps::new(
            bucket,
            Arc::new(StaticMultitenantConfigProvider::default()),
        );
        deps.compactors = Some(Arc::new(BlockingOps {
            calls: calls.clone(),
            entered: entered.clone(),
        }));
        let c = MultitenantCompactor::new(cfg, Arc::new(Registry::new()), deps).unwrap();
        let svc = c.service();
        svc.start_async(ServiceContext::background()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), entered.notified())
            .await
            .expect("compaction should have started");

        let start = std::time::Instant::now();
        svc.stop_async();
        tokio::time::timeout(
            Duration::from_secs(1),
            svc.await_terminated_ctx(ServiceContext::background()),
        )
        .await
        .expect("service must stop promptly")
        .unwrap();
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(c.metrics.runs_shutdown.get(), 1.0);
        assert_eq!(c.metrics.runs_failed.get(), 0.0);
    }
}
