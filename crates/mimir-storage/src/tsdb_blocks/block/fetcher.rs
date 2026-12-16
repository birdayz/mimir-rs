//! Block metadata synchronization from object storage and optional on-disk cache.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/tsdb/block/fetcher.go
//! - github.com/grafana/mimir/pkg/storage/tsdb/block/global_markers.go

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use parking_lot::Mutex;
use prometheus::{Counter, GaugeVec, Histogram, HistogramOpts, Opts, Registry};
use thiserror::Error;
use tracing::{debug, warn};
use ulid::Ulid;

use crate::bucket::{BucketClient, BucketError};
use crate::shipper::{
    BlockMeta, DeletionMark, DELETION_MARK_FILENAME, META_FILENAME, TSDB_VERSION_1,
};

pub const CORRUPTED_META: &str = "corrupted-meta-json";
pub const NO_META: &str = "no-meta-json";
pub const LOADED_META: &str = "loaded";
pub const FAILED_META: &str = "failed";
pub const LABEL_EXCLUDED_META: &str = "label-excluded";
pub const TIME_EXCLUDED_META: &str = "time-excluded";
pub const DUPLICATE_META: &str = "duplicate";
pub const MARKED_FOR_DELETION_META: &str = "marked-for-deletion";
pub const MARKED_FOR_NO_COMPACTION_META: &str = "marked-for-no-compact";
pub const LOOKBACK_EXCLUDED_META: &str = "lookback-excluded";

pub const MARKERS_PATHNAME: &str = "markers";

#[derive(Debug, Error)]
pub enum MetaFetcherError {
    #[error("{0}")]
    Bucket(#[from] BucketError),
    #[error("meta.json not found")]
    MetaNotFound,
    #[error("meta.json corrupted")]
    MetaCorrupted,
    #[error("unexpected meta file: {path} version: {version}")]
    UnexpectedVersion { path: String, version: i32 },
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("metrics error: {0}")]
    Metrics(#[from] prometheus::Error),
    #[error("filter metas: {0}")]
    Filter(String),
    #[error("incomplete view: {0}")]
    Incomplete(String),
}

impl MetaFetcherError {
    pub fn is_meta_not_found(&self) -> bool {
        matches!(self, Self::MetaNotFound)
    }

    pub fn is_meta_corrupted(&self) -> bool {
        matches!(self, Self::MetaCorrupted)
    }
}

/// Ported from NewFetcherMetrics in pkg/storage/tsdb/block/fetcher.go.
pub struct FetcherMetrics {
    pub syncs: Counter,
    pub sync_failures: Counter,
    pub sync_duration: Histogram,
    pub synced: GaugeVec,
    pub loads: Counter,
    pub cached_loads: Counter,
    pub disk_loads: Counter,
}

impl FetcherMetrics {
    pub fn new(registry: Option<&Registry>) -> Result<Self, prometheus::Error> {
        let syncs = Counter::with_opts(Opts::new(
            "blocks_meta_syncs_total",
            "Total blocks metadata synchronization attempts",
        ))?;
        let sync_failures = Counter::with_opts(Opts::new(
            "blocks_meta_sync_failures_total",
            "Total blocks metadata synchronization failures",
        ))?;
        let sync_duration = Histogram::with_opts(
            HistogramOpts::new(
                "blocks_meta_sync_duration_seconds",
                "Duration of the blocks metadata synchronization in seconds",
            )
            .buckets(vec![
                0.01, 1.0, 10.0, 100.0, 300.0, 600.0, 1200.0, 2400.0, 3600.0, 7200.0, 14400.0,
                21600.0,
            ]),
        )?;
        let synced = GaugeVec::new(
            Opts::new("blocks_meta_synced", "Number of block metadata synced"),
            &["state"],
        )?;
        let loads = Counter::with_opts(Opts::new(
            "blocks_meta_loads_total",
            "Total number of block metadata load attempts",
        ))?;
        let cached_loads = Counter::with_opts(Opts::new(
            "blocks_meta_cached_loads",
            "Block metadata loads served from in-memory cache",
        ))?;
        let disk_loads = Counter::with_opts(Opts::new(
            "blocks_meta_disk_loads",
            "Block metadata loads served from local disk",
        ))?;

        if let Some(reg) = registry {
            reg.register(Box::new(syncs.clone()))?;
            reg.register(Box::new(sync_failures.clone()))?;
            reg.register(Box::new(sync_duration.clone()))?;
            reg.register(Box::new(synced.clone()))?;
            reg.register(Box::new(loads.clone()))?;
            reg.register(Box::new(cached_loads.clone()))?;
            reg.register(Box::new(disk_loads.clone()))?;
        }

        for state in [
            CORRUPTED_META,
            NO_META,
            LOADED_META,
            FAILED_META,
            LABEL_EXCLUDED_META,
            TIME_EXCLUDED_META,
            DUPLICATE_META,
            MARKED_FOR_DELETION_META,
            MARKED_FOR_NO_COMPACTION_META,
            LOOKBACK_EXCLUDED_META,
        ] {
            synced.with_label_values(&[state]).set(0.0);
        }

        Ok(Self {
            syncs,
            sync_failures,
            sync_duration,
            synced,
            loads,
            cached_loads,
            disk_loads,
        })
    }
}

/// A metadata filter modifies the fetched map (Thanos MetadataFilter).
#[async_trait]
pub trait MetadataFilter: Send + Sync {
    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError>;
}

struct FetchResponse {
    metas: HashMap<Ulid, BlockMeta>,
    partials: HashMap<Ulid, MetaFetcherError>,
    meta_errors: Vec<String>,
    no_metas_count: f64,
    corrupted_metas_count: f64,
    marked_for_deletion_count: f64,
    exceeded_lookback_count: f64,
}

/// Ported from MetaFetcher in pkg/storage/tsdb/block/fetcher.go.
pub struct MetaFetcher {
    bucket: BucketClient,
    /// Go `ReaderWithExpectedErrs(IsObjNotFoundErr)` for `meta.json`: a 404 is not a failure.
    meta_bucket: BucketClient,
    concurrency: usize,
    cache_dir: PathBuf,
    metrics: FetcherMetrics,
    filters: Vec<Arc<dyn MetadataFilter>>,
    max_lookback: Duration,
    cached: Mutex<HashMap<Ulid, BlockMeta>>,
    fetch_lock: tokio::sync::Mutex<()>,
}

impl MetaFetcher {
    pub fn new(
        bucket: BucketClient,
        concurrency: usize,
        cache_dir: impl AsRef<Path>,
        registry: Option<&Registry>,
        filters: Vec<Arc<dyn MetadataFilter>>,
        max_lookback: Duration,
    ) -> Result<Self, MetaFetcherError> {
        let cache_dir = if cache_dir.as_ref().as_os_str().is_empty() {
            PathBuf::new()
        } else {
            cache_dir.as_ref().join("meta-syncer")
        };
        if !cache_dir.as_os_str().is_empty() {
            fs::create_dir_all(&cache_dir)?;
        }
        Ok(Self {
            meta_bucket: bucket.with_expected_not_found(),
            bucket,
            concurrency: concurrency.max(1),
            cache_dir,
            metrics: FetcherMetrics::new(registry)?,
            filters,
            max_lookback,
            cached: Mutex::new(HashMap::new()),
            fetch_lock: tokio::sync::Mutex::new(()),
        })
    }

    pub fn metrics(&self) -> &FetcherMetrics {
        &self.metrics
    }

    pub fn count_cached(&self) -> usize {
        self.cached.lock().len()
    }

    /// Fetch includes blocks marked for deletion.
    pub async fn fetch(
        &self,
    ) -> Result<(HashMap<Ulid, BlockMeta>, HashMap<Ulid, MetaFetcherError>), MetaFetcherError> {
        self.fetch_inner(false).await
    }

    /// FetchWithoutMarkedForDeletion excludes blocks whose global deletion marker exists.
    pub async fn fetch_without_marked_for_deletion(
        &self,
    ) -> Result<(HashMap<Ulid, BlockMeta>, HashMap<Ulid, MetaFetcherError>), MetaFetcherError> {
        self.fetch_inner(true).await
    }

    async fn fetch_inner(
        &self,
        exclude_marked_for_deletion: bool,
    ) -> Result<(HashMap<Ulid, BlockMeta>, HashMap<Ulid, MetaFetcherError>), MetaFetcherError> {
        let start = Instant::now();
        self.metrics.syncs.inc();
        let _guard = self.fetch_lock.lock().await;

        let result = self.fetch_metadata(exclude_marked_for_deletion).await;
        self.metrics
            .sync_duration
            .observe(start.elapsed().as_secs_f64());

        let resp = match result {
            Ok(resp) => resp,
            Err(err) => {
                self.metrics.sync_failures.inc();
                return Err(err);
            }
        };

        let mut metas = resp.metas;
        self.metrics
            .synced
            .with_label_values(&[FAILED_META])
            .set(resp.meta_errors.len() as f64);
        self.metrics
            .synced
            .with_label_values(&[NO_META])
            .set(resp.no_metas_count);
        self.metrics
            .synced
            .with_label_values(&[CORRUPTED_META])
            .set(resp.corrupted_metas_count);
        self.metrics
            .synced
            .with_label_values(&[LOOKBACK_EXCLUDED_META])
            .set(resp.exceeded_lookback_count);
        if exclude_marked_for_deletion {
            self.metrics
                .synced
                .with_label_values(&[MARKED_FOR_DELETION_META])
                .set(resp.marked_for_deletion_count);
        }

        for filter in &self.filters {
            filter.filter(&mut metas, &self.metrics.synced).await?;
        }
        self.metrics
            .synced
            .with_label_values(&[LOADED_META])
            .set(metas.len() as f64);

        if !resp.meta_errors.is_empty() {
            return Err(MetaFetcherError::Incomplete(resp.meta_errors.join("; ")));
        }
        Ok((metas, resp.partials))
    }

    async fn fetch_metadata(
        &self,
        exclude_marked_for_deletion: bool,
    ) -> Result<FetchResponse, MetaFetcherError> {
        let mut resp = FetchResponse {
            metas: HashMap::new(),
            partials: HashMap::new(),
            meta_errors: Vec::new(),
            no_metas_count: 0.0,
            corrupted_metas_count: 0.0,
            marked_for_deletion_count: 0.0,
            exceeded_lookback_count: 0.0,
        };

        let min_allowed = if self.max_lookback.is_zero() {
            None
        } else {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let lookback_ms = self.max_lookback.as_millis() as u64;
            Some(Ulid::from_parts(now.saturating_sub(lookback_ms), 0))
        };

        let marked = if exclude_marked_for_deletion {
            list_block_deletion_marks(&self.bucket).await?
        } else {
            HashSet::new()
        };

        let discovered = self.discover().await?;
        let mut ids = Vec::new();
        for id in discovered {
            if exclude_marked_for_deletion && marked.contains(&id) {
                resp.marked_for_deletion_count += 1.0;
                continue;
            }
            if let Some(min_id) = &min_allowed {
                if id < *min_id {
                    resp.exceeded_lookback_count += 1.0;
                    continue;
                }
            }
            ids.push(id);
        }

        // Sequential loading keeps metrics deterministic; concurrency is validated at
        // construction for API parity with the Go implementation.
        let _ = self.concurrency;
        for id in ids {
            match self.load_meta(id).await {
                Ok(meta) => {
                    resp.metas.insert(id, meta);
                }
                Err(MetaFetcherError::MetaNotFound) => {
                    resp.no_metas_count += 1.0;
                    resp.partials.insert(id, MetaFetcherError::MetaNotFound);
                }
                Err(MetaFetcherError::MetaCorrupted) => {
                    resp.corrupted_metas_count += 1.0;
                    resp.partials.insert(id, MetaFetcherError::MetaCorrupted);
                }
                Err(err) => resp.meta_errors.push(err.to_string()),
            }
        }

        if resp.meta_errors.is_empty() {
            let mut cached = HashMap::with_capacity(resp.metas.len());
            for (id, m) in &resp.metas {
                cached.insert(*id, m.clone());
            }
            *self.cached.lock() = cached;

            if !self.cache_dir.as_os_str().is_empty() {
                self.cleanup_disk_cache(&resp.metas);
            }
        }

        Ok(resp)
    }

    async fn discover(&self) -> Result<Vec<Ulid>, MetaFetcherError> {
        let entries = self.bucket.iter_dir("").await?;
        let mut ids = Vec::new();
        for entry in entries {
            let name = entry.trim_end_matches('/');
            if let Ok(id) = Ulid::from_string(name) {
                ids.push(id);
            }
        }
        Ok(ids)
    }

    async fn load_meta(&self, id: Ulid) -> Result<BlockMeta, MetaFetcherError> {
        self.metrics.loads.inc();

        if let Some(m) = self.cached.lock().get(&id).cloned() {
            self.metrics.cached_loads.inc();
            return Ok(m);
        }

        let cached_block_dir = self.cache_dir.join(id.to_string());
        if !self.cache_dir.as_os_str().is_empty() {
            match BlockMeta::read_from_dir(&cached_block_dir) {
                Ok(m) => {
                    self.metrics.disk_loads.inc();
                    return Ok(m);
                }
                Err(err) if !is_not_found(&err) => {
                    warn!(dir = %cached_block_dir.display(), %err, "best effort read of the local meta.json failed; removing cached block dir");
                    let _ = fs::remove_dir_all(&cached_block_dir);
                }
                Err(_) => {}
            }
        }

        let meta_file = format!("{id}/{META_FILENAME}");
        let content = match self.meta_bucket.download(&meta_file).await {
            Ok(b) => b,
            Err(err) if err.is_not_found() => return Err(MetaFetcherError::MetaNotFound),
            Err(err) => return Err(MetaFetcherError::Bucket(err)),
        };
        let meta: BlockMeta = match serde_json::from_slice(&content) {
            Ok(m) => m,
            Err(_) => return Err(MetaFetcherError::MetaCorrupted),
        };
        if meta.version != TSDB_VERSION_1 {
            return Err(MetaFetcherError::UnexpectedVersion {
                path: meta_file,
                version: meta.version,
            });
        }

        if !self.cache_dir.as_os_str().is_empty() {
            if let Err(err) = fs::create_dir_all(&cached_block_dir) {
                warn!(dir = %cached_block_dir.display(), %err, "best effort mkdir of the meta.json block dir failed; ignoring");
            } else if let Err(err) = meta.write_to_dir(&cached_block_dir) {
                warn!(dir = %cached_block_dir.display(), %err, "best effort save of the meta.json to local dir failed; ignoring");
            }
        }
        Ok(meta)
    }

    fn cleanup_disk_cache(&self, metas: &HashMap<Ulid, BlockMeta>) {
        let Ok(entries) = fs::read_dir(&self.cache_dir) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Ok(id) = Ulid::from_string(name) else {
                continue;
            };
            if metas.contains_key(&id) {
                continue;
            }
            if let Err(err) = fs::remove_dir_all(entry.path()) {
                warn!(dir = %entry.path().display(), %err, "best effort remove of not needed cached dir failed; ignoring");
            }
        }
    }
}

fn is_not_found(err: &crate::shipper::ShipperError) -> bool {
    matches!(err, crate::shipper::ShipperError::Io(e) if e.kind() == std::io::ErrorKind::NotFound)
}

/// Global marker paths (block.DeletionMarkFilepath).
pub fn deletion_mark_filepath(block_id: Ulid) -> String {
    format!("{MARKERS_PATHNAME}/{block_id}-{DELETION_MARK_FILENAME}")
}

/// Ported from block.IsDeletionMarkFilename.
pub fn is_deletion_mark_filename(name: &str) -> (Ulid, bool) {
    let Some((id, suffix)) = name.split_once('-') else {
        return (Ulid::nil(), false);
    };
    if suffix != DELETION_MARK_FILENAME {
        return (Ulid::nil(), false);
    }
    match Ulid::from_string(id) {
        Ok(id) => (id, true),
        Err(_) => (Ulid::nil(), false),
    }
}

pub fn no_compact_mark_filepath(block_id: Ulid) -> String {
    format!("{MARKERS_PATHNAME}/{block_id}-no-compact-mark.json")
}

/// Ported from block.ListBlockDeletionMarks.
pub async fn list_block_deletion_marks(
    bucket: &BucketClient,
) -> Result<HashSet<Ulid>, MetaFetcherError> {
    let mut discovered = HashSet::new();
    let entries = bucket.iter_dir(&format!("{MARKERS_PATHNAME}/")).await?;
    for entry in entries {
        let base = entry.rsplit('/').next().unwrap_or(&entry);
        if let (id, true) = is_deletion_mark_filename(base) {
            discovered.insert(id);
        }
    }
    Ok(discovered)
}

/// Ported from IgnoreDeletionMarkFilter in pkg/storage/tsdb/block/fetcher.go.
pub struct IgnoreDeletionMarkFilter {
    bucket: BucketClient,
    delay: Duration,
    deletion_mark_map: Mutex<HashMap<Ulid, DeletionMark>>,
}

impl IgnoreDeletionMarkFilter {
    pub fn new(bucket: BucketClient, delay: Duration, _concurrency: usize) -> Self {
        Self {
            bucket,
            delay,
            deletion_mark_map: Mutex::new(HashMap::new()),
        }
    }

    pub fn deletion_mark_blocks(&self) -> HashMap<Ulid, DeletionMark> {
        self.deletion_mark_map.lock().clone()
    }

    async fn read_marker(&self, id: Ulid) -> Result<Option<DeletionMark>, MetaFetcherError> {
        let keys = [
            format!("{id}/{DELETION_MARK_FILENAME}"),
            deletion_mark_filepath(id),
        ];
        for key in keys {
            match self.bucket.download(&key).await {
                Ok(bytes) => match serde_json::from_slice::<DeletionMark>(&bytes) {
                    Ok(mark) => return Ok(Some(mark)),
                    Err(_) => return Ok(None),
                },
                Err(err) if err.is_not_found() => continue,
                Err(err) => return Err(MetaFetcherError::Bucket(err)),
            }
        }
        Ok(None)
    }
}

#[async_trait]
impl MetadataFilter for IgnoreDeletionMarkFilter {
    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError> {
        let mut deletion_mark_map = HashMap::new();
        let ids: Vec<Ulid> = metas.keys().copied().collect();
        for id in ids {
            let Some(mark) = self.read_marker(id).await? else {
                continue;
            };
            let deletion_time = mark.deletion_time;
            deletion_mark_map.insert(id, mark);
            let age = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64
                - deletion_time;
            if age > self.delay.as_secs() as i64 {
                synced.with_label_values(&[MARKED_FOR_DELETION_META]).inc();
                metas.remove(&id);
            }
        }
        *self.deletion_mark_map.lock() = deletion_mark_map;
        Ok(())
    }
}

/// Convenience helper for tests: write a mocked block meta and index into the bucket.
pub async fn mock_storage_block(
    bucket: &BucketClient,
    user_id: &str,
    min_time: i64,
    max_time: i64,
    labels: BTreeMap<String, String>,
) -> Result<BlockMeta, MetaFetcherError> {
    let id = Ulid::from_parts(max_time.max(0) as u64, rand::random());
    let meta = BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: crate::shipper::BlockMetaCompaction {
            level: 1,
            sources: vec![id],
            ..Default::default()
        },
        version: TSDB_VERSION_1,
        out_of_order: false,
        thanos: crate::shipper::ThanosMeta {
            version: 1,
            labels,
            source: crate::shipper::SourceType::Test,
            ..Default::default()
        },
    };
    let content = serde_json::to_vec(&meta)?;
    bucket
        .upload(&format!("{user_id}/{id}/{META_FILENAME}"), content)
        .await?;
    bucket
        .upload(&format!("{user_id}/{id}/index"), Vec::new())
        .await?;
    Ok(meta)
}

/// Convenience helper for tests: write a block deletion mark both in-block and global.
pub async fn mock_storage_deletion_mark(
    bucket: &BucketClient,
    user_id: &str,
    block: &BlockMeta,
) -> Result<DeletionMark, MetaFetcherError> {
    let mark = DeletionMark {
        id: block.ulid,
        version: crate::shipper::DELETION_MARK_VERSION_1,
        details: String::new(),
        deletion_time: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64
            - 60,
    };
    let content = serde_json::to_vec(&mark)?;
    bucket
        .upload(
            &format!("{user_id}/{}/{DELETION_MARK_FILENAME}", block.ulid),
            content.clone(),
        )
        .await?;
    bucket
        .upload(
            &format!("{user_id}/{}", deletion_mark_filepath(block.ulid)),
            content,
        )
        .await?;
    Ok(mark)
}

/// Used by tests to observe bucket metric counters for specific operation names.
pub fn bucket_metric_value(registry: &Registry, metric: &str, labels: &[(&str, &str)]) -> f64 {
    for family in registry.gather() {
        if family.get_name() != metric {
            continue;
        }
        for m in family.get_metric() {
            let mut ok = true;
            for (k, v) in labels {
                if !m
                    .get_label()
                    .iter()
                    .any(|lp| lp.get_name() == *k && lp.get_value() == *v)
                {
                    ok = false;
                    break;
                }
            }
            if ok {
                return m.get_counter().get_value();
            }
        }
    }
    0.0
}

pub fn debug_log(args: std::fmt::Arguments<'_>) {
    debug!("{args}");
}
