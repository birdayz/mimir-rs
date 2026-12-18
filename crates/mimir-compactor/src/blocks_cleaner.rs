//! Blocks cleaner: retention, deletion marks, partial blocks and tenant cleanup.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/blocks_cleaner.go

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::RwLock;

use mimir_common::services::ServiceContext;
use mimir_storage::bucket::TenantConfigProvider;
use mimir_storage::shipper::{
    is_block_dir, BlockMeta, DeletionMark, DELETION_MARK_FILENAME, DELETION_MARK_VERSION_1,
    META_FILENAME,
};
use mimir_storage::tsdb_blocks::block::markers::{
    deletion_mark_filepath, no_compact_mark_filepath,
};
use mimir_storage::tsdb_blocks::block::validation::{
    COMPACTOR_SHARD_ID_EXTERNAL_LABEL, DEPRECATED_INGESTER_ID_EXTERNAL_LABEL,
    DEPRECATED_TENANT_ID_EXTERNAL_LABEL,
};
use mimir_storage::tsdb_blocks::bucketindex::{
    delete_index, read_index, write_index, write_index_with_config, BlockDeletionMark,
    BucketIndexError, Index, Updater, INDEX_VERSION_2,
};
use mimir_storage::{
    read_tenant_deletion_mark, write_tenant_deletion_mark, BucketClient, BucketError, UsersScanner,
};
use prometheus::{Counter, Gauge, GaugeVec, Opts, Registry};
use rand::seq::SliceRandom;
use tracing::{error, info, warn};
use ulid::Ulid;

use crate::job::Job;
use crate::split_merge_grouper::{CompactorConfigProvider, SplitAndMergeGrouper};

pub const DEFAULT_DELETE_BLOCKS_CONCURRENCY: usize = 16;
pub const DEFAULT_GET_DELETION_MARKERS_CONCURRENCY: usize = 16;
pub const DEFAULT_UPDATE_BLOCKS_CONCURRENCY: usize = 1;
pub const DEBUG_METAS: &str = "debug/metas";
pub const MARKERS_PATHNAME: &str = "markers";

pub const BLOCKS_MARKED_FOR_DELETION_NAME: &str =
    "cortex_compactor_blocks_marked_for_deletion_total";
pub const BLOCKS_MARKED_FOR_DELETION_HELP: &str =
    "Total number of blocks marked for deletion in compactor.";

pub const CLEAN_USERS_SERVICE_STARTING: &str = "clean_up_users_during_startup";
pub const CLEAN_USERS_SERVICE_TICK: &str = "clean_up_users";

#[derive(Clone, Debug)]
pub struct BlocksCleanerConfig {
    pub deletion_delay: Duration,
    pub cleanup_interval: Duration,
    pub cleanup_concurrency: usize,
    pub tenant_cleanup_delay: Duration,
    pub delete_blocks_concurrency: usize,
    pub get_deletion_markers_concurrency: usize,
    pub update_blocks_concurrency: usize,
    pub compaction_block_ranges: Vec<i64>,
    pub estimate_compaction_jobs: bool,
}

impl Default for BlocksCleanerConfig {
    fn default() -> Self {
        Self {
            deletion_delay: Duration::from_secs(12 * 3600),
            cleanup_interval: Duration::from_secs(15 * 60),
            cleanup_concurrency: 20,
            tenant_cleanup_delay: Duration::from_secs(6 * 3600),
            delete_blocks_concurrency: DEFAULT_DELETE_BLOCKS_CONCURRENCY,
            get_deletion_markers_concurrency: DEFAULT_GET_DELETION_MARKERS_CONCURRENCY,
            update_blocks_concurrency: DEFAULT_UPDATE_BLOCKS_CONCURRENCY,
            compaction_block_ranges: Vec::new(),
            estimate_compaction_jobs: false,
        }
    }
}

pub trait BlocksCleanerConfigProvider: CompactorConfigProvider + Send + Sync {
    fn compactor_blocks_retention_period(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }

    fn compactor_partial_block_deletion_delay(&self, _user_id: &str) -> (Duration, bool) {
        (Duration::ZERO, true)
    }
}

pub struct CleanerCompactorConfigProvider(pub Arc<dyn BlocksCleanerConfigProvider>);

impl CompactorConfigProvider for CleanerCompactorConfigProvider {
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

#[derive(Clone, Debug, Default)]
pub struct StaticCleanerConfigProvider {
    pub split_and_merge_shards: Arc<RwLock<HashMap<String, i64>>>,
    pub ooo_split_and_merge_shards: Arc<RwLock<HashMap<String, i64>>>,
    pub split_groups: Arc<RwLock<HashMap<String, i64>>>,
    pub retention_periods: Arc<RwLock<HashMap<String, Duration>>>,
    pub partial_block_deletion_delays: Arc<RwLock<HashMap<String, (Duration, bool)>>>,
}

impl StaticCleanerConfigProvider {
    pub fn set_split_and_merge_shards(&self, user: &str, value: i64) {
        self.split_and_merge_shards
            .write()
            .insert(user.to_string(), value);
    }
    pub fn set_ooo_split_and_merge_shards(&self, user: &str, value: i64) {
        self.ooo_split_and_merge_shards
            .write()
            .insert(user.to_string(), value);
    }
    pub fn set_split_groups(&self, user: &str, value: i64) {
        self.split_groups.write().insert(user.to_string(), value);
    }
    pub fn set_retention_period(&self, user: &str, value: Duration) {
        self.retention_periods
            .write()
            .insert(user.to_string(), value);
    }
    pub fn set_partial_block_deletion_delay(&self, user: &str, value: Duration, valid: bool) {
        self.partial_block_deletion_delays
            .write()
            .insert(user.to_string(), (value, valid));
    }
}

impl CompactorConfigProvider for StaticCleanerConfigProvider {
    fn compactor_split_and_merge_shards(&self, user_id: &str) -> i64 {
        self.split_and_merge_shards
            .read()
            .get(user_id)
            .copied()
            .unwrap_or(0)
    }

    fn compactor_ooo_split_and_merge_shards(&self, user_id: &str) -> i64 {
        self.ooo_split_and_merge_shards
            .read()
            .get(user_id)
            .copied()
            .unwrap_or_else(|| self.compactor_split_and_merge_shards(user_id))
    }

    fn compactor_split_groups(&self, user_id: &str) -> i64 {
        self.split_groups.read().get(user_id).copied().unwrap_or(0)
    }
}

impl BlocksCleanerConfigProvider for StaticCleanerConfigProvider {
    fn compactor_blocks_retention_period(&self, user_id: &str) -> Duration {
        self.retention_periods
            .read()
            .get(user_id)
            .copied()
            .unwrap_or(Duration::ZERO)
    }

    fn compactor_partial_block_deletion_delay(&self, user_id: &str) -> (Duration, bool) {
        self.partial_block_deletion_delays
            .read()
            .get(user_id)
            .copied()
            .unwrap_or((Duration::ZERO, true))
    }
}

const CONTEXT_CANCELED: &str = "context canceled";

fn is_concurrent_block_delete(err: &BucketIndexError) -> bool {
    matches!(err, BucketIndexError::Other(message) if message.starts_with("read meta file attributes:") && message.contains("object not found"))
}

fn counter(name: &str, help: &str) -> Result<Counter, prometheus::Error> {
    Counter::with_opts(Opts::new(name, help))
}

fn gauge(name: &str, help: &str) -> Result<Gauge, prometheus::Error> {
    Gauge::with_opts(Opts::new(name, help))
}

fn gauge_vec(name: &str, help: &str, labels: &[&str]) -> Result<GaugeVec, prometheus::Error> {
    GaugeVec::new(Opts::new(name, help), labels)
}

#[derive(Clone)]
pub struct BlocksCleanerMetrics {
    pub runs_started: Counter,
    pub runs_completed: Counter,
    pub runs_failed: Counter,
    pub runs_last_success: Gauge,
    pub blocks_cleaned_total: Counter,
    pub blocks_failed_total: Counter,
    pub blocks_marked_for_deletion: Counter,
    pub partial_blocks_marked_for_deletion: Counter,
    pub tenant_blocks: GaugeVec,
    pub tenant_marked_blocks: GaugeVec,
    pub tenant_partial_blocks: GaugeVec,
    pub tenant_bucket_index_last_update: GaugeVec,
    pub bucket_index_compaction_jobs: Option<GaugeVec>,
    pub bucket_index_compaction_planning_errors: Option<Counter>,
}
impl BlocksCleanerMetrics {
    pub fn register(
        registry: Option<&Registry>,
        estimate_compaction_jobs: bool,
    ) -> Result<Self, prometheus::Error> {
        let marked = |reason: &str| {
            Counter::with_opts(
                Opts::new(
                    BLOCKS_MARKED_FOR_DELETION_NAME,
                    BLOCKS_MARKED_FOR_DELETION_HELP,
                )
                .const_label("reason", reason),
            )
        };
        let m = Self {
            runs_started: counter(
                "cortex_compactor_block_cleanup_started_total",
                "Total number of blocks cleanup runs started.",
            )?,
            runs_completed: counter(
                "cortex_compactor_block_cleanup_completed_total",
                "Total number of blocks cleanup runs successfully completed.",
            )?,
            runs_failed: counter(
                "cortex_compactor_block_cleanup_failed_total",
                "Total number of blocks cleanup runs failed.",
            )?,
            runs_last_success: gauge(
                "cortex_compactor_block_cleanup_last_successful_run_timestamp_seconds",
                "Unix timestamp of the last successful blocks cleanup run.",
            )?,
            blocks_cleaned_total: counter(
                "cortex_compactor_blocks_cleaned_total",
                "Total number of blocks deleted.",
            )?,
            blocks_failed_total: counter(
                "cortex_compactor_block_cleanup_failures_total",
                "Total number of blocks failed to be deleted.",
            )?,
            blocks_marked_for_deletion: marked("retention")?,
            partial_blocks_marked_for_deletion: marked("partial")?,
            tenant_blocks: gauge_vec(
                "cortex_bucket_blocks_count",
                "Total number of blocks in the bucket. Includes blocks marked for deletion, but not partial blocks.",
                &["user"],
            )?,
            tenant_marked_blocks: gauge_vec(
                "cortex_bucket_blocks_marked_for_deletion_count",
                "Total number of blocks marked for deletion in the bucket.",
                &["user"],
            )?,
            tenant_partial_blocks: gauge_vec(
                "cortex_bucket_blocks_partials_count",
                "Total number of partial blocks.",
                &["user"],
            )?,
            tenant_bucket_index_last_update: gauge_vec(
                "cortex_bucket_index_last_successful_update_timestamp_seconds",
                "Timestamp of the last successful update of a tenant's bucket index.",
                &["user"],
            )?,
            bucket_index_compaction_jobs: match estimate_compaction_jobs {
                true => Some(gauge_vec(
                    "cortex_bucket_index_estimated_compaction_jobs",
                    "Estimated number of compaction jobs based on latest version of bucket index.",
                    &["user", "type"],
                )?),
                false => None,
            },
            bucket_index_compaction_planning_errors: match estimate_compaction_jobs {
                true => Some(counter(
                    "cortex_bucket_index_estimated_compaction_jobs_errors_total",
                    "Total number of failed executions of compaction job estimation based on latest version of bucket index.",
                )?),
                false => None,
            },
        };
        if let Some(reg) = registry {
            let _ = reg.register(Box::new(m.runs_started.clone()));
            let _ = reg.register(Box::new(m.runs_completed.clone()));
            let _ = reg.register(Box::new(m.runs_failed.clone()));
            let _ = reg.register(Box::new(m.runs_last_success.clone()));
            let _ = reg.register(Box::new(m.blocks_cleaned_total.clone()));
            let _ = reg.register(Box::new(m.blocks_failed_total.clone()));
            let _ = reg.register(Box::new(m.blocks_marked_for_deletion.clone()));
            let _ = reg.register(Box::new(m.partial_blocks_marked_for_deletion.clone()));
            let _ = reg.register(Box::new(m.tenant_blocks.clone()));
            let _ = reg.register(Box::new(m.tenant_marked_blocks.clone()));
            let _ = reg.register(Box::new(m.tenant_partial_blocks.clone()));
            let _ = reg.register(Box::new(m.tenant_bucket_index_last_update.clone()));
            if let Some(g) = &m.bucket_index_compaction_jobs {
                let _ = reg.register(Box::new(g.clone()));
            }
            if let Some(c) = &m.bucket_index_compaction_planning_errors {
                let _ = reg.register(Box::new(c.clone()));
            }
        }
        Ok(m)
    }
}

pub struct OwnedUsers {
    pub all: Vec<String>,
    pub deleted: HashSet<String>,
}

pub type OwnUserFn = dyn Fn(&str) -> Result<bool, String> + Send + Sync;

pub struct BlocksCleaner {
    pub cfg: BlocksCleanerConfig,
    pub cfg_provider: Arc<dyn BlocksCleanerConfigProvider>,
    pub bucket: BucketClient,
    pub users_scanner: UsersScanner,
    pub metrics: BlocksCleanerMetrics,
    pub last_owned_users: Vec<String>,
    pub supports_updated_at_iter: bool,
    pub own_user: Arc<OwnUserFn>,
    /// Test/embedding hook: return true to simulate a delete failure for the object.
    pub delete_failure: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    /// Go: the `cfgProvider` passed to `bucket.NewUserBucketClient` (per-tenant S3 SSE).
    pub tenant_config_provider: Option<Arc<dyn TenantConfigProvider>>,
    /// Go: `concurrency.LimitedConcurrencySingleFlight` in-flight tenants.
    inflight_users: Arc<parking_lot::Mutex<HashSet<String>>>,
}

impl BlocksCleaner {
    pub fn new(
        cfg: BlocksCleanerConfig,
        bucket: BucketClient,
        own_user: Arc<OwnUserFn>,
        cfg_provider: Arc<dyn BlocksCleanerConfigProvider>,
        registry: Option<&Registry>,
    ) -> Self {
        let supports_updated_at_iter = bucket.provider() == "FILESYSTEM"
            || bucket.provider() == "INMEMORY"
            || bucket.provider() == "S3"
            || bucket.provider() == "GCS"
            || bucket.provider() == "AZURE";
        let metrics = match BlocksCleanerMetrics::register(registry, cfg.estimate_compaction_jobs) {
            Ok(metrics) => metrics,
            Err(err) => {
                tracing::error!(%err, "failed to create blocks cleaner metrics");
                std::process::abort()
            }
        };
        Self {
            users_scanner: UsersScanner::new(bucket.clone(), {
                let own_user = Arc::clone(&own_user);
                move |u| own_user(u)
            }),
            cfg,
            cfg_provider,
            bucket,
            metrics,
            last_owned_users: Vec::new(),
            supports_updated_at_iter,
            own_user,
            delete_failure: Arc::new(|_| false),
            tenant_config_provider: None,
            inflight_users: Arc::new(parking_lot::Mutex::new(HashSet::new())),
        }
    }

    pub fn with_tenant_config_provider(mut self, provider: Arc<dyn TenantConfigProvider>) -> Self {
        self.tenant_config_provider = Some(provider);
        self
    }

    /// Go `bucket.NewUserBucketClient(userID, c.bucketClient, c.cfgProvider)`.
    pub fn user_bucket(&self, user_id: &str) -> BucketClient {
        match &self.tenant_config_provider {
            Some(provider) => self
                .bucket
                .for_user_with_config(user_id, Arc::clone(provider)),
            None => self.bucket.for_user(user_id),
        }
    }

    pub fn update_ownership(&mut self, own_user: Arc<OwnUserFn>) {
        self.own_user = Arc::clone(&own_user);
        self.users_scanner = UsersScanner::new(self.bucket.clone(), move |u| own_user(u));
    }

    pub async fn run_cleanup(&mut self) -> Result<(), String> {
        self.run_cleanup_with_ctx(&ServiceContext::background())
            .await
    }

    pub async fn run_cleanup_with_ctx(&mut self, ctx: &ServiceContext) -> Result<(), String> {
        self.instrument_started_cleanup_run();
        let result = if ctx.is_canceled() {
            Err(CONTEXT_CANCELED.to_string())
        } else {
            match self.refresh_owned_users_with_ctx(ctx).await {
                Ok(users) => self.clean_users_with_ctx(ctx, &users).await,
                Err(err) => Err(err),
            }
        };
        self.instrument_finished_cleanup_run(result.as_ref().err().map(String::as_str));
        result
    }

    pub fn instrument_started_cleanup_run(&self) {
        info!("started blocks cleanup and maintenance");
        self.metrics.runs_started.inc();
    }

    pub fn instrument_finished_cleanup_run(&self, err: Option<&str>) {
        match err {
            None => {
                info!("successfully completed blocks cleanup and maintenance");
                self.metrics.runs_completed.inc();
                self.metrics.runs_last_success.set(unix_secs() as f64);
            }
            Some(e) if e.contains("canceled") => {
                info!("canceled blocks cleanup and maintenance");
            }
            Some(e) => {
                error!("failed to run blocks cleanup and maintenance: {e}");
                self.metrics.runs_failed.inc();
            }
        }
    }

    pub async fn instrument_bucket_index_update(&self, users: &[String]) {
        for user_id in users {
            match read_index(&self.user_bucket(user_id), "").await {
                Ok(idx) => self
                    .metrics
                    .tenant_bucket_index_last_update
                    .with_label_values(&[user_id])
                    .set(idx.updated_at as f64),
                Err(err) => {
                    error!("failed to read bucket index for user {user_id}: {err}");
                    return;
                }
            }
        }
    }

    pub async fn refresh_owned_users(&mut self) -> Result<OwnedUsers, String> {
        self.refresh_owned_users_with_ctx(&ServiceContext::background())
            .await
    }

    pub async fn refresh_owned_users_with_ctx(
        &mut self,
        ctx: &ServiceContext,
    ) -> Result<OwnedUsers, String> {
        let scanned = tokio::select! {
            biased;
            _ = ctx.canceled() => return Err(CONTEXT_CANCELED.to_string()),
            scanned = self.users_scanner.scan_users() => scanned,
        };
        let (mut users, deleted) =
            scanned.map_err(|e| format!("failed to discover users from bucket: {e}"))?;
        let mut rng = rand::thread_rng();
        users.shuffle(&mut rng);
        let active_set: HashSet<String> = users.iter().cloned().collect();
        let deleted_set: HashSet<String> = deleted.iter().cloned().collect();
        let all: Vec<String> = users.iter().chain(deleted.iter()).cloned().collect();

        for user_id in &self.last_owned_users {
            if !active_set.contains(user_id) && !deleted_set.contains(user_id) {
                self.delete_tenant_metrics(user_id);
            }
        }
        self.last_owned_users = all.clone();
        Ok(OwnedUsers {
            all,
            deleted: deleted_set,
        })
    }

    fn delete_tenant_metrics(&self, user_id: &str) {
        let _ = self.metrics.tenant_blocks.remove_label_values(&[user_id]);
        let _ = self
            .metrics
            .tenant_marked_blocks
            .remove_label_values(&[user_id]);
        let _ = self
            .metrics
            .tenant_partial_blocks
            .remove_label_values(&[user_id]);
        let _ = self
            .metrics
            .tenant_bucket_index_last_update
            .remove_label_values(&[user_id]);
        if let Some(g) = &self.metrics.bucket_index_compaction_jobs {
            let _ = g.remove_label_values(&[user_id, "split"]);
            let _ = g.remove_label_values(&[user_id, "merge"]);
        }
    }

    /// Go `cleanUsers`: runs tenants not already in flight with up to `cleanup_concurrency`
    /// concurrent workers and returns every failure as a multierror.
    pub async fn clean_users(&self, users: &OwnedUsers) -> Result<(), String> {
        self.clean_users_with_ctx(&ServiceContext::background(), users)
            .await
    }

    pub async fn clean_users_with_ctx(
        &self,
        ctx: &ServiceContext,
        users: &OwnedUsers,
    ) -> Result<(), String> {
        use futures::StreamExt;
        let tokens: Vec<String> = {
            let mut inflight = self.inflight_users.lock();
            users
                .all
                .iter()
                .filter(|u| inflight.insert((*u).clone()))
                .cloned()
                .collect()
        };
        let errs: Vec<String> = futures::stream::iter(tokens)
            .map(|user_id| async move {
                struct InflightGuard<'a> {
                    set: &'a parking_lot::Mutex<HashSet<String>>,
                    user_id: &'a str,
                }
                impl Drop for InflightGuard<'_> {
                    fn drop(&mut self) {
                        self.set.lock().remove(self.user_id);
                    }
                }
                let _guard = InflightGuard {
                    set: &self.inflight_users,
                    user_id: &user_id,
                };
                let result = if ctx.is_canceled() {
                    Ok(())
                } else {
                    let work = async {
                        if users.deleted.contains(&user_id) {
                            self.delete_user_marked_for_deletion(&user_id)
                                .await
                                .map_err(|e| {
                                    format!(
                                        "failed to delete user {user_id} marked for deletion: {e}"
                                    )
                                })
                        } else {
                            self.clean_user(&user_id).await.map_err(|e| {
                                format!("failed to delete blocks for user {user_id}: {e}")
                            })
                        }
                    };
                    tokio::select! {
                        biased;
                        _ = ctx.canceled() => Ok(()),
                        result = work => result,
                    }
                };
                result.err()
            })
            .buffer_unordered(self.cfg.cleanup_concurrency.max(1))
            .filter_map(|e| async move { e })
            .collect()
            .await;
        if ctx.is_canceled() && errs.is_empty() {
            return Err(CONTEXT_CANCELED.to_string());
        }
        match errs.len() {
            0 => Ok(()),
            1 => Err(errs.into_iter().next().unwrap_or_default()),
            n => Err(format!("{n} errors: {}", errs.join("; "))),
        }
    }
}

impl BlocksCleaner {
    pub async fn delete_user_marked_for_deletion(&self, user_id: &str) -> Result<(), String> {
        let user_bucket = self.user_bucket(user_id);
        info!(
            user = user_id,
            "deleting blocks for tenant marked for deletion"
        );

        // Immediately delete the bucket index to signal "no blocks".
        delete_index(&user_bucket, "")
            .await
            .map_err(|e| e.to_string())?;
        let _ = self
            .metrics
            .tenant_bucket_index_last_update
            .remove_label_values(&[user_id]);

        let mut deleted_blocks = 0usize;
        let mut failed = 0usize;
        for name in user_bucket
            .iter_dir("")
            .await
            .map_err(|e| format!("list tenant blocks: {e}"))?
        {
            let (id, ok) = is_block_dir(name.trim_end_matches('/'));
            if !ok {
                continue;
            }
            let id_str = id.to_string();
            if (self.delete_failure)(&format!("{user_id}/{id_str}")) {
                failed += 1;
                self.metrics.blocks_failed_total.inc();
                continue;
            }
            match delete_block_with_markers(&user_bucket, id).await {
                Ok(()) => {
                    deleted_blocks += 1;
                    self.metrics.blocks_cleaned_total.inc();
                    info!(user = user_id, block = %id, "deleted block");
                }
                Err(err) => {
                    failed += 1;
                    self.metrics.blocks_failed_total.inc();
                    warn!(user = user_id, block = %id, "failed to delete block: {err}");
                }
            }
        }

        if failed > 0 {
            self.metrics
                .tenant_blocks
                .with_label_values(&[user_id])
                .set(failed as f64);
            self.metrics
                .tenant_marked_blocks
                .with_label_values(&[user_id])
                .set(failed as f64);
            self.metrics
                .tenant_partial_blocks
                .with_label_values(&[user_id])
                .set(0.0);
            return Err(format!("failed to delete {failed} blocks"));
        }

        self.delete_tenant_metrics(user_id);
        if deleted_blocks > 0 {
            info!(
                user = user_id,
                deleted_blocks, "deleted blocks for tenant marked for deletion"
            );
        }

        let mark = read_tenant_deletion_mark(&self.bucket, user_id)
            .await
            .map_err(|e| format!("failed to read tenant deletion mark: {e}"))?;
        let Some(mut mark) = mark else {
            return Err("cannot find tenant deletion mark anymore".to_string());
        };

        if deleted_blocks > 0 || mark.finished_time == 0 {
            info!(
                user = user_id,
                "updating finished time in tenant deletion mark"
            );
            mark.finished_time = unix_secs();
            write_tenant_deletion_mark(&user_bucket, "", &mark)
                .await
                .map_err(|e| format!("failed to update tenant deletion mark: {e}"))?;
            return Ok(());
        }

        let finished =
            SystemTime::UNIX_EPOCH + Duration::from_secs(mark.finished_time.max(0) as u64);
        if SystemTime::now()
            .duration_since(finished)
            .unwrap_or(Duration::ZERO)
            < self.cfg.tenant_cleanup_delay
        {
            return Ok(());
        }

        info!(
            user = user_id,
            "cleaning up remaining blocks data for tenant marked for deletion"
        );
        self.delete_prefix_logged(&user_bucket, DEBUG_METAS, "debug metas")
            .await?;
        self.delete_prefix_logged(&user_bucket, MARKERS_PATHNAME, "marker files")
            .await?;
        Ok(())
    }

    async fn delete_prefix_logged(
        &self,
        user_bucket: &BucketClient,
        prefix: &str,
        what: &str,
    ) -> Result<(), String> {
        let deleted = user_bucket
            .delete_prefix(prefix)
            .await
            .map_err(|e| format!("failed to delete {what}: {e}"))?;
        if deleted > 0 {
            info!(
                count = deleted,
                "deleted {what} for tenant marked for deletion"
            );
        }
        Ok(())
    }

    pub async fn delete_remaining_data(&self, user_id: &str) -> Result<(), String> {
        let user_bucket = self.user_bucket(user_id);
        delete_index(&user_bucket, "")
            .await
            .map_err(|e| format!("failed to delete bucket index file: {e}"))?;
        info!(
            user = user_id,
            "deleted bucket index for tenant with no blocks remaining"
        );
        self.delete_prefix_logged(&user_bucket, MARKERS_PATHNAME, "marker files")
            .await?;
        self.delete_prefix_logged(&user_bucket, DEBUG_METAS, "debug metas")
            .await?;
        Ok(())
    }

    pub async fn clean_user(&self, user_id: &str) -> Result<(), String> {
        let user_bucket = self.user_bucket(user_id);
        info!(user = user_id, "started blocks cleanup and maintenance");

        let old_idx = match read_index(&user_bucket, "").await {
            Ok(idx) => Some(idx),
            Err(BucketIndexError::IndexCorrupted(msg)) => {
                warn!(
                    user = user_id,
                    "found a corrupted bucket index, recreating it: {msg}"
                );
                None
            }
            Err(BucketIndexError::IndexNotFound) => None,
            Err(err) => return Err(err.to_string()),
        };
        info!(user = user_id, "fetched existing bucket index");

        if let Some(idx) = &old_idx {
            let retention = self.cfg_provider.compactor_blocks_retention_period(user_id);
            self.apply_user_retention_period(idx, retention, &user_bucket, user_id)
                .await;
        }

        let updater = Updater::new(
            &user_bucket,
            "",
            self.cfg.get_deletion_markers_concurrency.max(1),
            self.cfg.update_blocks_concurrency.max(1),
        );
        let (idx, mut partials) = match updater.update_index(old_idx.as_ref()).await {
            Ok(result) => result,
            Err(err) if is_concurrent_block_delete(&err) => updater
                .update_index(old_idx.as_ref())
                .await
                .map_err(|e| e.to_string())?,
            Err(err) => return Err(err.to_string()),
        };

        let mut idx = idx;
        self.delete_blocks_marked_for_deletion(&mut idx, &user_bucket, user_id)
            .await;

        if !partials.is_empty() {
            let (delay, valid) = self
                .cfg_provider
                .compactor_partial_block_deletion_delay(user_id);
            let mut cutoff = None;
            if valid && delay > Duration::ZERO {
                cutoff = Some(SystemTime::now() - delay);
            } else if !valid {
                warn!(
                    user = user_id,
                    "partial blocks deletion has been disabled for tenant because the delay has been set lower than the minimum value allowed"
                );
            }
            self.clean_user_partial_blocks(&mut partials, &mut idx, cutoff, &user_bucket, user_id)
                .await;
            info!(
                user = user_id,
                partials = partials.len(),
                "cleaned up partial blocks"
            );
        }

        if idx.blocks.is_empty() {
            self.delete_remaining_data(user_id).await?;
        } else {
            match &self.tenant_config_provider {
                Some(provider) => {
                    write_index_with_config(&self.bucket, user_id, Arc::clone(provider), &idx).await
                }
                None => write_index(&user_bucket, "", &idx).await,
            }
            .map_err(|e| e.to_string())?;
        }

        self.metrics
            .tenant_blocks
            .with_label_values(&[user_id])
            .set(idx.blocks.len() as f64);
        self.metrics
            .tenant_marked_blocks
            .with_label_values(&[user_id])
            .set(idx.block_deletion_marks.len() as f64);
        self.metrics
            .tenant_partial_blocks
            .with_label_values(&[user_id])
            .set(partials.len() as f64);
        self.metrics
            .tenant_bucket_index_last_update
            .with_label_values(&[user_id])
            .set(idx.updated_at as f64);

        if self.cfg.estimate_compaction_jobs {
            match estimate_compaction_jobs_from_bucket_index(
                &user_bucket,
                user_id,
                &idx,
                &self.cfg.compaction_block_ranges,
                Arc::new(CleanerCompactorConfigProvider(Arc::clone(
                    &self.cfg_provider,
                ))),
            )
            .await
            {
                Ok(jobs) => {
                    let (split, merge) = compute_split_and_merge_jobs(&jobs);
                    if let Some(g) = &self.metrics.bucket_index_compaction_jobs {
                        g.with_label_values(&[user_id, "split"]).set(split as f64);
                        g.with_label_values(&[user_id, "merge"]).set(merge as f64);
                    }
                }
                Err(err) => {
                    error!(
                        user = user_id,
                        "failed to compute compaction jobs from bucket index for user: {err}"
                    );
                    if let Some(c) = &self.metrics.bucket_index_compaction_planning_errors {
                        c.inc();
                    }
                    if let Some(g) = &self.metrics.bucket_index_compaction_jobs {
                        let _ = g.remove_label_values(&[user_id, "split"]);
                        let _ = g.remove_label_values(&[user_id, "merge"]);
                    }
                }
            }
        }

        info!(user = user_id, "completed blocks cleanup and maintenance");
        Ok(())
    }

    pub async fn delete_blocks_marked_for_deletion(
        &self,
        idx: &mut Index,
        user_bucket: &BucketClient,
        user_id: &str,
    ) {
        use futures::StreamExt;
        let now = SystemTime::now();
        let ids: Vec<Ulid> = idx
            .block_deletion_marks
            .iter()
            .filter(|m| deletion_delay_elapsed(now, m.deletion_time, self.cfg.deletion_delay))
            .map(|m| m.id)
            .collect();

        let deleted: Vec<Ulid> = futures::stream::iter(ids)
            .map(|id| async move {
                if (self.delete_failure)(&format!("{user_id}/{id}")) {
                    self.metrics.blocks_failed_total.inc();
                    return None;
                }
                match delete_block_with_markers(user_bucket, id).await {
                    Ok(()) => {
                        self.metrics.blocks_cleaned_total.inc();
                        info!(user = user_id, block = %id, "deleted block marked for deletion");
                        Some(id)
                    }
                    Err(err) => {
                        self.metrics.blocks_failed_total.inc();
                        warn!(user = user_id, block = %id, "failed to delete block marked for deletion: {err}");
                        None
                    }
                }
            })
            .buffer_unordered(self.cfg.delete_blocks_concurrency.max(1))
            .filter_map(|id| async move { id })
            .collect()
            .await;
        for id in deleted {
            idx.remove_block(id);
        }
    }

    pub async fn clean_user_partial_blocks(
        &self,
        partials: &mut HashMap<Ulid, BucketIndexError>,
        idx: &mut Index,
        partial_deletion_cutoff: Option<SystemTime>,
        user_bucket: &BucketClient,
        user_id: &str,
    ) {
        let candidates: Vec<Ulid> = partials
            .iter()
            .filter(|(_, e)| e.is_block_meta_not_found() || e.is_block_deletion_mark_not_found())
            .map(|(id, _)| *id)
            .collect();
        enum PartialOutcome {
            Deleted(Ulid),
            WithoutMarker(Ulid),
            Kept,
        }
        use futures::StreamExt;
        let outcomes: Vec<PartialOutcome> = futures::stream::iter(candidates)
            .map(|id| async move {
                match read_block_deletion_mark(user_bucket, id).await {
                    Ok(Some(_)) => match delete_block_with_markers(user_bucket, id).await {
                        Ok(()) => {
                            self.metrics.blocks_cleaned_total.inc();
                            info!(user = user_id, block = %id, "deleted partial block marked for deletion");
                            PartialOutcome::Deleted(id)
                        }
                        Err(err) => {
                            self.metrics.blocks_failed_total.inc();
                            warn!(user = user_id, block = %id, "error deleting partial block marked for deletion: {err}");
                            PartialOutcome::Kept
                        }
                    },
                    Ok(None) => PartialOutcome::WithoutMarker(id),
                    Err(err) => {
                        warn!(user = user_id, block = %id, "error reading partial block deletion mark: {err}");
                        PartialOutcome::Kept
                    }
                }
            })
            .buffer_unordered(self.cfg.delete_blocks_concurrency.max(1))
            .collect()
            .await;
        let mut without_marker = Vec::new();
        for outcome in outcomes {
            match outcome {
                PartialOutcome::Deleted(id) => {
                    idx.remove_block(id);
                    partials.remove(&id);
                }
                PartialOutcome::WithoutMarker(id) => without_marker.push(id),
                PartialOutcome::Kept => {}
            }
        }

        let Some(cutoff) = partial_deletion_cutoff else {
            return;
        };
        for id in without_marker {
            match self
                .stale_partial_block_last_modified_time(id, user_bucket, cutoff)
                .await
            {
                Ok(Some(last_modified)) => {
                    info!(user = user_id, block = %id, "stale partial block found: marking block for deletion");
                    if let Err(err) = mark_for_deletion_with_markers(
                        user_bucket,
                        id,
                        "stale partial block",
                        Some(&self.metrics.partial_blocks_marked_for_deletion),
                    )
                    .await
                    {
                        warn!(user = user_id, block = %id, "failed to mark partial block for deletion: {err}");
                    }
                    let _ = last_modified;
                }
                Ok(None) => {}
                Err(err) => {
                    warn!(user = user_id, block = %id, "failed while determining if partial block should be marked for deletion: {err}");
                }
            }
        }
    }

    pub async fn apply_user_retention_period(
        &self,
        idx: &Index,
        retention: Duration,
        user_bucket: &BucketClient,
        user_id: &str,
    ) {
        if retention <= Duration::ZERO {
            return;
        }
        let threshold = SystemTime::now()
            .checked_sub(retention)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let blocks = list_blocks_outside_retention_period(idx, threshold);
        for b in &blocks {
            info!(user = user_id, block = %b.id, max_time = b.max_time, "applied retention: marking block for deletion");
            let details = format!(
                "block exceeding retention of {}",
                mimir_config::duration::format_go_duration(retention.as_nanos() as i64)
            );
            if let Err(err) = mark_for_deletion_with_markers(
                user_bucket,
                b.id,
                &details,
                Some(&self.metrics.blocks_marked_for_deletion),
            )
            .await
            {
                warn!(user = user_id, block = %b.id, "failed to mark block for deletion: {err}");
            }
        }
        info!(
            user = user_id,
            num_blocks = blocks.len(),
            "marked blocks for deletion"
        );
    }

    pub async fn stale_partial_block_last_modified_time(
        &self,
        block_id: Ulid,
        user_bucket: &BucketClient,
        cutoff: SystemTime,
    ) -> Result<Option<SystemTime>, String> {
        let mut last_modified: Option<SystemTime> = None;
        let prefix = block_id.to_string();
        if self.supports_updated_at_iter {
            let entries = user_bucket
                .iter_with_attributes(
                    &prefix,
                    mimir_storage::bucket::IterOptions::recursive().with_updated_at(true),
                )
                .await
                .map_err(|e| e.to_string())?;
            for entry in entries {
                if entry.name.ends_with('/') {
                    continue;
                }
                let Some(modified) = entry.last_modified else {
                    continue;
                };
                if modified > cutoff {
                    return Ok(None);
                }
                if last_modified.is_none_or(|cur| modified > cur) {
                    last_modified = Some(modified);
                }
            }
        } else {
            let entries = user_bucket
                .list_all(&prefix)
                .await
                .map_err(|e| e.to_string())?;
            for name in entries {
                if name.ends_with('/') {
                    continue;
                }
                let attrs = user_bucket
                    .attributes(&name)
                    .await
                    .map_err(|e| format!("failed to get attributes for {name}: {e}"))?;
                let modified = SystemTime::UNIX_EPOCH
                    + Duration::from_secs(attrs.last_modified_unix_secs.max(0) as u64);
                if modified > cutoff {
                    return Ok(None);
                }
                if last_modified.is_none_or(|cur| modified > cur) {
                    last_modified = Some(modified);
                }
            }
        }
        Ok(last_modified)
    }
}

/// Go `block.Delete` on the compactor's `BucketWithGlobalMarkers` bucket.
pub async fn delete_block_with_markers(bucket: &BucketClient, id: Ulid) -> Result<(), BucketError> {
    crate::global_markers::delete_block(bucket, id).await
}

/// Go `block.MarkForDeletion` on the compactor's `BucketWithGlobalMarkers` bucket.
pub async fn mark_for_deletion_with_markers(
    bucket: &BucketClient,
    id: Ulid,
    details: &str,
    counter: Option<&Counter>,
) -> Result<(), mimir_storage::shipper::ShipperError> {
    crate::global_markers::mark_for_deletion(bucket, id, details, counter).await
}

/// Go: `time.Since(mark.GetDeletionTime()).Seconds() <= DeletionDelay.Seconds()` skips the block.
pub fn deletion_delay_elapsed(now: SystemTime, deletion_time_secs: i64, delay: Duration) -> bool {
    let marked = if deletion_time_secs >= 0 {
        UNIX_EPOCH + Duration::from_secs(deletion_time_secs as u64)
    } else {
        UNIX_EPOCH - Duration::from_secs(deletion_time_secs.unsigned_abs())
    };
    match now.duration_since(marked) {
        Ok(elapsed) => elapsed.as_secs_f64() > delay.as_secs_f64(),
        Err(_) => false,
    }
}

pub fn unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub async fn read_block_deletion_mark(
    user_bucket: &BucketClient,
    id: Ulid,
) -> Result<Option<DeletionMark>, String> {
    let path = format!("{id}/{DELETION_MARK_FILENAME}");
    match user_bucket.download(&path).await {
        Ok(data) => {
            let mark: DeletionMark = serde_json::from_slice(&data)
                .map_err(|e| format!("unmarshal deletion mark: {e}"))?;
            // Go block.ReadMarker rejects unsupported versions; the cleaner must
            // preserve such blocks instead of treating the mark as valid.
            if mark.version != DELETION_MARK_VERSION_1 {
                return Err(format!(
                    "unexpected deletion-mark file version {}, expected {DELETION_MARK_VERSION_1}",
                    mark.version
                ));
            }
            Ok(Some(mark))
        }
        Err(e) if e.is_not_found() => Ok(None),
        Err(e) => Err(e.to_string()),
    }
}

/// Blocks whose max time is strictly before the threshold and that are not already marked.
pub fn list_blocks_outside_retention_period(
    idx: &Index,
    threshold: SystemTime,
) -> Vec<mimir_storage::tsdb_blocks::bucketindex::Block> {
    let threshold_ms = threshold
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let marked: HashSet<Ulid> = idx.block_deletion_marks.iter().map(|m| m.id).collect();
    idx.blocks
        .iter()
        .filter(|b| b.max_time < threshold_ms && !marked.contains(&b.id))
        .cloned()
        .collect()
}

pub fn convert_bucket_index_to_metas_for_compaction_job_planning(
    idx: &Index,
) -> HashMap<Ulid, BlockMeta> {
    let deleted: HashSet<Ulid> = idx.block_deletion_marks.get_ulids().into_iter().collect();
    let mut metas = HashMap::new();
    for b in idx.blocks.iter() {
        if deleted.contains(&b.id) {
            continue;
        }
        let mut meta = b.thanos_meta();
        if meta.thanos.labels.is_empty() {
            meta.thanos.labels = Default::default();
        }
        if !b.compactor_shard_id.is_empty()
            && !meta
                .thanos
                .labels
                .contains_key(COMPACTOR_SHARD_ID_EXTERNAL_LABEL)
        {
            meta.thanos.labels.insert(
                COMPACTOR_SHARD_ID_EXTERNAL_LABEL.to_string(),
                b.compactor_shard_id.clone(),
            );
        }
        metas.insert(b.id, meta);
    }
    metas
}

pub fn compute_split_and_merge_jobs(jobs: &[Job]) -> (usize, usize) {
    let mut split = 0;
    let mut merge = 0;
    for job in jobs {
        if job.use_splitting() {
            split += 1;
        } else {
            merge += 1;
        }
    }
    (split, merge)
}

fn remove_ignored_labels(metas: &mut HashMap<Ulid, BlockMeta>) {
    for label in [
        DEPRECATED_INGESTER_ID_EXTERNAL_LABEL,
        DEPRECATED_TENANT_ID_EXTERNAL_LABEL,
    ] {
        for meta in metas.values_mut() {
            meta.thanos.labels.remove(label);
        }
    }
}

fn remove_no_compact_marked(metas: &mut HashMap<Ulid, BlockMeta>, entries: &[String]) {
    for name in entries {
        let base = name.rsplit('/').next().unwrap_or("");
        let (id, ok) =
            mimir_storage::tsdb_blocks::block::markers::is_no_compact_mark_filename(base);
        if ok {
            metas.remove(&id);
        }
    }
}

pub async fn estimate_compaction_jobs_from_bucket_index(
    user_bucket: &BucketClient,
    user_id: &str,
    idx: &Index,
    ranges: &[i64],
    cfg_provider: Arc<dyn CompactorConfigProvider + Send + Sync>,
) -> Result<Vec<Job>, String> {
    let mut metas = convert_bucket_index_to_metas_for_compaction_job_planning(idx);
    remove_ignored_labels(&mut metas);
    let entries = user_bucket
        .iter_dir(&format!("{MARKERS_PATHNAME}/"))
        .await
        .map_err(|e| e.to_string())?;
    remove_no_compact_marked(&mut metas, &entries);
    let grouper = SplitAndMergeGrouper::new(user_id, ranges.to_vec(), &*cfg_provider);
    grouper.groups(&metas.into_iter().collect())
}

pub fn estimate_compaction_jobs_from_bucket_index_sync(
    user_id: &str,
    idx: &Index,
    ranges: &[i64],
    cfg_provider: &dyn CompactorConfigProvider,
) -> Result<Vec<Job>, String> {
    let mut metas = convert_bucket_index_to_metas_for_compaction_job_planning(idx);
    remove_ignored_labels(&mut metas);
    let grouper = SplitAndMergeGrouper::new(user_id, ranges.to_vec(), cfg_provider);
    grouper.groups(&metas.into_iter().collect())
}

pub const BUCKET_INDEX_VERSION: i32 = INDEX_VERSION_2;
pub const BLOCK_META_FILENAME: &str = META_FILENAME;
pub const BLOCK_DELETION_MARK_FILENAME: &str = DELETION_MARK_FILENAME;
pub const BLOCK_DELETION_MARK_PATH: fn(Ulid) -> String = deletion_mark_filepath;
pub const BLOCK_NO_COMPACT_MARK_PATH: fn(Ulid) -> String = no_compact_mark_filepath;

#[allow(dead_code)]
fn _assert_mark_imports(_: BlockDeletionMark, _: BucketError) {}

pub fn tempdir_in(dir: &str, prefix: &str) -> Result<std::path::PathBuf, std::io::Error> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let path = std::path::Path::new(dir).join(format!("{prefix}{}-{seq}", std::process::id()));
    std::fs::create_dir_all(&path)?;
    Ok(path)
}

#[cfg(test)]
mod cancel_tests {
    use super::*;

    #[tokio::test]
    async fn run_cleanup_with_ctx_aborts_when_canceled_without_failing() {
        let bucket = BucketClient::new_in_memory("test");
        for user in ["user-1", "user-2"] {
            bucket
                .upload(
                    &format!("{user}/01AAAAAAAAAAAAAAAAAAAAAAAA/meta.json"),
                    "{}",
                )
                .await
                .unwrap();
        }
        let mut cleaner = BlocksCleaner::new(
            BlocksCleanerConfig {
                cleanup_concurrency: 1,
                ..Default::default()
            },
            bucket,
            Arc::new(|_| Ok(true)),
            Arc::new(StaticCleanerConfigProvider::default()),
            None,
        );
        let ctx = ServiceContext::background();
        ctx.cancel();
        let res = tokio::time::timeout(Duration::from_secs(1), cleaner.run_cleanup_with_ctx(&ctx))
            .await
            .expect("cleanup must abort promptly");
        assert_eq!(res, Err("context canceled".to_string()));
        assert_eq!(cleaner.metrics.runs_failed.get(), 0.0);
        assert_eq!(cleaner.metrics.runs_completed.get(), 0.0);
        assert!(cleaner.last_owned_users.is_empty());
    }
}
