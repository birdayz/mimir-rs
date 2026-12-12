//! Lazy loading and background refresh of tenant bucket indexes.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/bucketindex/loader.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use prometheus::{Histogram, HistogramOpts, PullingGauge, Registry};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::bucket::BucketClient;

use super::index::Index;
use super::storage::read_index_with_bucket;
use super::{BucketIndexError, BucketIndexStore, IntoBucketIndexStore};

pub const LOADS_METRIC: &str = "cortex_bucket_index_loads_total";
pub const LOAD_FAILURES_METRIC: &str = "cortex_bucket_index_load_failures_total";
pub const LOADED_METRIC: &str = "cortex_bucket_index_loaded";
pub const LOAD_DURATION_METRIC: &str = "cortex_bucket_index_load_duration_seconds";

#[derive(Debug, Clone, Copy)]
pub struct LoaderConfig {
    pub check_interval: Duration,
    pub update_on_stale_interval: Duration,
    pub update_on_error_interval: Duration,
    pub idle_timeout: Duration,
}

impl Default for LoaderConfig {
    fn default() -> Self {
        Self {
            check_interval: Duration::from_secs(60),
            update_on_stale_interval: Duration::from_secs(15 * 60),
            update_on_error_interval: Duration::from_secs(60),
            idle_timeout: Duration::from_secs(60 * 60),
        }
    }
}

#[derive(Clone)]
pub struct LoaderMetrics {
    pub loads: prometheus::Counter,
    pub load_failures: prometheus::Counter,
    pub load_duration: Histogram,
    pub loaded: Arc<PullingGauge>,
}

impl LoaderMetrics {
    fn register(
        registry: Option<&Registry>,
        loaded: Arc<PullingGauge>,
    ) -> Result<Self, BucketIndexError> {
        let loads = prometheus::Counter::new(
            LOADS_METRIC,
            "Total number of bucket index loading attempts.",
        )
        .map_err(|err| BucketIndexError::Metrics(err.to_string()))?;
        let load_failures = prometheus::Counter::new(
            LOAD_FAILURES_METRIC,
            "Total number of bucket index loading failures.",
        )
        .map_err(|err| BucketIndexError::Metrics(err.to_string()))?;
        let load_duration = Histogram::with_opts(
            HistogramOpts::new(
                LOAD_DURATION_METRIC,
                "Duration of the a single bucket index loading operation in seconds.",
            )
            .buckets(vec![0.01, 0.02, 0.05, 0.1, 0.2, 0.3, 1.0, 10.0]),
        )
        .map_err(|err| BucketIndexError::Metrics(err.to_string()))?;

        if let Some(registry) = registry {
            registry
                .register(Box::new(loads.clone()))
                .map_err(|err| BucketIndexError::Metrics(err.to_string()))?;
            registry
                .register(Box::new(load_failures.clone()))
                .map_err(|err| BucketIndexError::Metrics(err.to_string()))?;
            registry
                .register(Box::new(load_duration.clone()))
                .map_err(|err| BucketIndexError::Metrics(err.to_string()))?;
            registry
                .register(Box::new((*loaded).clone()))
                .map_err(|err| BucketIndexError::Metrics(err.to_string()))?;
        }

        Ok(Self {
            loads,
            load_failures,
            load_duration,
            loaded,
        })
    }
}

/// Loader is responsible to lazy load bucket indexes and, once loaded for the first time,
/// keep them updated in background. Loaded indexes are automatically offloaded once the
/// idle timeout expires.
pub struct Loader {
    cfg: LoaderConfig,
    bkt: Arc<dyn BucketIndexStore>,
    indexes: Arc<RwLock<HashMap<String, Arc<CachedIndex>>>>,
    metrics: LoaderMetrics,
    running: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    task: parking_lot::Mutex<Option<JoinHandle<()>>>,
}

struct CachedIndex {
    index: Option<Index>,
    err: Option<BucketIndexError>,
    updated_at: AtomicI64,
    requested_at: AtomicI64,
}

impl CachedIndex {
    fn new(index: Option<Index>, err: Option<BucketIndexError>, now: i64) -> Self {
        Self {
            index,
            err,
            updated_at: AtomicI64::new(now),
            requested_at: AtomicI64::new(now),
        }
    }

    fn updated_at(&self) -> i64 {
        self.updated_at.load(Ordering::Relaxed)
    }

    fn requested_at(&self) -> i64 {
        self.requested_at.load(Ordering::Relaxed)
    }
}

fn now_secs() -> i64 {
    super::now_unix_secs()
}

impl Loader {
    pub fn new(
        cfg: LoaderConfig,
        bucket_client: impl IntoBucketIndexStore,
        registry: Option<&Registry>,
    ) -> Result<Self, BucketIndexError> {
        let bucket_client = bucket_client.into_bucket_index_store();
        let indexes: Arc<RwLock<HashMap<String, Arc<CachedIndex>>>> =
            Arc::new(RwLock::new(HashMap::new()));

        let loaded = {
            let indexes = Arc::clone(&indexes);
            Arc::new(
                PullingGauge::new(
                    LOADED_METRIC,
                    "Number of bucket indexes currently loaded in-memory.",
                    Box::new(move || {
                        indexes
                            .read()
                            .values()
                            .filter(|entry| entry.index.is_some())
                            .count() as f64
                    }),
                )
                .map_err(|err| BucketIndexError::Metrics(err.to_string()))?,
            )
        };

        let metrics = LoaderMetrics::register(registry, loaded)?;

        Ok(Self {
            cfg,
            bkt: bucket_client,
            indexes,
            metrics,
            running: Arc::new(AtomicBool::new(false)),
            stop_notify: Arc::new(Notify::new()),
            task: parking_lot::Mutex::new(None),
        })
    }

    pub fn for_bucket(
        cfg: LoaderConfig,
        bucket_client: &BucketClient,
        registry: Option<&Registry>,
    ) -> Result<Self, BucketIndexError> {
        Self::new(cfg, Arc::new(bucket_client.clone()), registry)
    }

    pub fn metrics(&self) -> &LoaderMetrics {
        &self.metrics
    }

    pub fn load_attempts(&self) -> u64 {
        self.metrics.loads.get() as u64
    }

    pub fn load_failures(&self) -> u64 {
        self.metrics.load_failures.get() as u64
    }

    pub fn loaded(&self) -> f64 {
        self.indexes
            .read()
            .values()
            .filter(|entry| entry.index.is_some())
            .count() as f64
    }

    /// Starts the background refresh loop.
    pub fn start(&self) {
        if self.running.swap(true, Ordering::SeqCst) {
            return;
        }
        let this = self.shared();
        let handle = tokio::spawn(async move { this.run().await });
        *self.task.lock() = Some(handle);
    }

    /// Stops the background refresh loop.
    pub async fn stop(&self) {
        if !self.running.swap(false, Ordering::SeqCst) {
            return;
        }
        self.stop_notify.notify_waiters();
        let handle = self.task.lock().take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
    }

    fn shared(&self) -> Arc<LoaderState> {
        Arc::new(LoaderState {
            cfg: self.cfg,
            bkt: Arc::clone(&self.bkt),
            indexes: Arc::clone(&self.indexes),
            metrics: self.metrics.clone(),
            running: Arc::clone(&self.running),
            stop_notify: Arc::clone(&self.stop_notify),
        })
    }

    /// GetIndex returns the bucket index for the given user. It returns the in-memory cached
    /// index if available, or load it from the bucket otherwise.
    pub async fn get_index(&self, user_id: &str) -> Result<Index, BucketIndexError> {
        if let Some(entry) = self.indexes.read().get(user_id).cloned() {
            entry.requested_at.store(now_secs(), Ordering::Relaxed);
            return match (&entry.index, &entry.err) {
                (Some(idx), _) => Ok(idx.clone()),
                (None, Some(err)) => Err(err.clone()),
                (None, None) => Err(BucketIndexError::Other(
                    "cached bucket index has neither index nor error".to_string(),
                )),
            };
        }

        let start = std::time::Instant::now();
        self.metrics.loads.inc();
        let result = read_index_with_bucket(Arc::clone(&self.bkt), user_id).await;
        match &result {
            Ok(idx) => {
                self.cache_index(user_id, Some(idx.clone()), None);
                self.metrics
                    .load_duration
                    .observe(start.elapsed().as_secs_f64());
                Ok(idx.clone())
            }
            Err(err) => {
                if !err.is_context_canceled() {
                    // Cache the error, to avoid hammering the object store in case of persistent
                    // issues. Don't cache context.Canceled errors.
                    self.cache_index(user_id, None, Some(err.clone()));
                }

                if !err.is_index_not_found() {
                    self.metrics.load_failures.inc();
                }
                Err(err.clone())
            }
        }
    }

    fn cache_index(&self, user_id: &str, idx: Option<Index>, err: Option<BucketIndexError>) {
        cache_index(&self.indexes, user_id, idx, err);
    }

    /// Runs one check of all cached indexes: offload idle ones and refresh stale/error ones.
    pub async fn check_cached_indexes(&self) {
        let state = self.shared();
        let (to_update, to_delete) = state.check_cached_indexes_to_update_and_delete();
        for user_id in to_delete {
            state.delete_cached_index(&user_id);
        }
        for user_id in to_update {
            state.update_cached_index(&user_id).await;
        }
    }
}

fn cache_index(
    indexes: &RwLock<HashMap<String, Arc<CachedIndex>>>,
    user_id: &str,
    idx: Option<Index>,
    err: Option<BucketIndexError>,
) {
    indexes.write().insert(
        user_id.to_string(),
        Arc::new(CachedIndex::new(idx, err, now_secs())),
    );
}

struct LoaderState {
    cfg: LoaderConfig,
    bkt: Arc<dyn BucketIndexStore>,
    indexes: Arc<RwLock<HashMap<String, Arc<CachedIndex>>>>,
    metrics: LoaderMetrics,
    running: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
}

impl LoaderState {
    async fn run(&self) {
        let check_interval = duration_with_jitter(self.cfg.check_interval, 0.2);
        let mut ticker = tokio::time::interval(check_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // First tick fires immediately; skip it like services.NewTimerService's first wait.
        ticker.tick().await;
        while self.running.load(Ordering::SeqCst) {
            tokio::select! {
                _ = ticker.tick() => {
                    if !self.running.load(Ordering::SeqCst) {
                        break;
                    }
                    let (to_update, to_delete) = self.check_cached_indexes_to_update_and_delete();
                    for user_id in to_delete {
                        self.delete_cached_index(&user_id);
                    }
                    for user_id in to_update {
                        self.update_cached_index(&user_id).await;
                    }
                }
                _ = self.stop_notify.notified() => break,
            }
        }
    }

    fn check_cached_indexes_to_update_and_delete(&self) -> (Vec<String>, Vec<String>) {
        let now = now_secs();
        let mut to_update = Vec::new();
        let mut to_delete = Vec::new();

        for (user_id, entry) in self.indexes.read().iter() {
            // ErrIndexNotFound is a legit case: refresh once stale, not on error interval.
            let is_error = entry
                .err
                .as_ref()
                .map(|err| !err.is_index_not_found())
                .unwrap_or(false);

            let idle_elapsed = now.saturating_sub(entry.requested_at());
            let updated_elapsed = now.saturating_sub(entry.updated_at());
            if idle_elapsed >= self.cfg.idle_timeout.as_secs() as i64 {
                to_delete.push(user_id.clone());
            } else if is_error {
                if updated_elapsed >= self.cfg.update_on_error_interval.as_secs() as i64 {
                    to_update.push(user_id.clone());
                }
            } else if updated_elapsed >= self.cfg.update_on_stale_interval.as_secs() as i64 {
                to_update.push(user_id.clone());
            }
        }
        (to_update, to_delete)
    }

    async fn update_cached_index(&self, user_id: &str) {
        self.metrics.loads.inc();
        let start = std::time::Instant::now();
        let result = read_index_with_bucket(Arc::clone(&self.bkt), user_id).await;
        if let Err(err) = &result {
            if !err.is_index_not_found() {
                self.metrics.load_failures.inc();
                return;
            }
        }
        self.metrics
            .load_duration
            .observe(start.elapsed().as_secs_f64());

        // We cache it either it was successfully refreshed or wasn't found.
        let now = now_secs();
        let mut indexes = self.indexes.write();
        let previous = indexes.get(user_id);
        let requested_at = previous.map(|e| e.requested_at()).unwrap_or(now);
        let entry = match &result {
            Ok(idx) => CachedIndex::new(Some(idx.clone()), None, now),
            Err(err) => CachedIndex::new(None, Some(err.clone()), now),
        };
        entry.requested_at.store(requested_at, Ordering::Relaxed);
        indexes.insert(user_id.to_string(), Arc::new(entry));
    }

    fn delete_cached_index(&self, user_id: &str) {
        self.indexes.write().remove(user_id);
    }
}

fn duration_with_jitter(input: Duration, variance_perc: f64) -> Duration {
    let variance = (input.as_nanos() as f64 * variance_perc) as i128;
    if variance <= 0 {
        return input;
    }
    // Deterministic-ish spread over [input-variance, input+variance) without a rand dependency.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as i128)
        .unwrap_or(0);
    let jitter = (nanos.rem_euclid(variance * 2)) - variance;
    let result = input.as_nanos() as i128 + jitter;
    Duration::from_nanos(result.max(1) as u64)
}
