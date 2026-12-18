//! Pool of lazy/stream index-header readers.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/reader_pool.go.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use parking_lot::Mutex;
use prometheus::{GaugeVec, Opts, Registry};
use tokio::task::JoinHandle;
use ulid::Ulid;

use super::block_dir;
use super::encoding::BucketRead;
use super::header::{Config, LabelFilter, Range, Reader, Result, SymbolsReader};
use super::index::PostingListOffset;
use super::lazy_binary_reader::{
    LazyBinaryReader, LazyBinaryReaderMetrics, LazyLoadingGate, OnClosed, ReaderFactory,
    ERR_NOT_IDLE,
};
use super::stream_binary_reader::{StreamBinaryReader, StreamBinaryReaderMetrics};
use super::versions::index_headers_on_disk;

/// Go: ReaderPoolMetrics.
#[derive(Clone, Debug)]
pub struct ReaderPoolMetrics {
    pub lazy_reader: Arc<LazyBinaryReaderMetrics>,
    pub stream_reader: Arc<StreamBinaryReaderMetrics>,
    pub on_disk_version: OnDiskVersionMetrics,
}

impl ReaderPoolMetrics {
    pub fn new(registry: Option<&Registry>) -> Self {
        Self::new_with_prefix(registry, "")
    }

    /// Go: NewReaderPoolMetrics(prometheus.WrapRegistererWithPrefix(prefix, reg)).
    pub fn new_with_prefix(registry: Option<&Registry>, prefix: &str) -> Self {
        Self {
            lazy_reader: Arc::new(LazyBinaryReaderMetrics::new_with_prefix(registry, prefix)),
            stream_reader: Arc::new(StreamBinaryReaderMetrics::new_with_prefix(registry, prefix)),
            on_disk_version: OnDiskVersionMetrics::new_with_prefix(registry, prefix),
        }
    }

    pub fn with_stream_reader(mut self, stream_reader: Arc<StreamBinaryReaderMetrics>) -> Self {
        self.stream_reader = stream_reader;
        self
    }
}

impl Default for ReaderPoolMetrics {
    fn default() -> Self {
        Self::new(None)
    }
}

#[derive(Clone, Debug)]
pub struct OnDiskVersionMetrics {
    gauge: Option<GaugeVec>,
    values: Arc<Mutex<HashMap<i32, i64>>>,
}

impl OnDiskVersionMetrics {
    pub fn new(registry: Option<&Registry>) -> Self {
        Self::new_with_prefix(registry, "")
    }

    pub fn new_with_prefix(registry: Option<&Registry>, prefix: &str) -> Self {
        let gauge = GaugeVec::new(
            Opts::new(
                format!("{prefix}indexheader_on_disk"),
                "Number of index-header files present on local disk, by on-disk format version.",
            ),
            &["version"],
        )
        .ok();
        if let (Some(registry), Some(gauge)) = (registry, &gauge) {
            let _ = registry.register(Box::new(gauge.clone()));
        }
        Self {
            gauge,
            values: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn inc(&self, version: i32) {
        *self.values.lock().entry(version).or_insert(0) += 1;
        if let Some(gauge) = &self.gauge {
            gauge.with_label_values(&[&version.to_string()]).inc();
        }
    }

    pub fn dec(&self, version: i32) {
        *self.values.lock().entry(version).or_insert(0) -= 1;
        if let Some(gauge) = &self.gauge {
            gauge.with_label_values(&[&version.to_string()]).dec();
        }
    }

    pub fn get(&self, version: i32) -> i64 {
        self.values.lock().get(&version).copied().unwrap_or(0)
    }

    pub fn set_for_test(&self, version: i32, value: i64) {
        self.values.lock().insert(version, value);
        if let Some(gauge) = &self.gauge {
            gauge
                .with_label_values(&[&version.to_string()])
                .set(value as f64);
        }
    }
}

impl Default for OnDiskVersionMetrics {
    fn default() -> Self {
        Self::new(None)
    }
}

#[derive(Clone)]
pub enum ReaderHandle {
    Lazy(Arc<LazyBinaryReader>),
    Direct(Arc<dyn Reader>),
}

impl std::fmt::Debug for ReaderHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Lazy(reader) => f.debug_tuple("Lazy").field(reader).finish(),
            Self::Direct(_) => f.write_str("Direct(..)"),
        }
    }
}

impl ReaderHandle {
    pub fn as_lazy(&self) -> Option<&Arc<LazyBinaryReader>> {
        match self {
            Self::Lazy(reader) => Some(reader),
            Self::Direct(_) => None,
        }
    }

    pub fn into_lazy(self) -> Option<Arc<LazyBinaryReader>> {
        match self {
            Self::Lazy(reader) => Some(reader),
            Self::Direct(_) => None,
        }
    }

    pub fn into_reader(self) -> Arc<dyn Reader> {
        match self {
            Self::Lazy(reader) => reader,
            Self::Direct(reader) => reader,
        }
    }
}

#[async_trait]
impl Reader for ReaderHandle {
    async fn close(&self) -> Result<()> {
        match self {
            Self::Lazy(reader) => reader.close().await,
            Self::Direct(reader) => reader.close().await,
        }
    }

    async fn index_version(&self) -> Result<i32> {
        match self {
            Self::Lazy(reader) => reader.index_version().await,
            Self::Direct(reader) => reader.index_version().await,
        }
    }

    async fn postings_offset(&self, name: &str, value: &str) -> Result<Range> {
        match self {
            Self::Lazy(reader) => reader.postings_offset(name, value).await,
            Self::Direct(reader) => reader.postings_offset(name, value).await,
        }
    }

    async fn lookup_symbol(&self, offset: u32) -> Result<String> {
        match self {
            Self::Lazy(reader) => reader.lookup_symbol(offset).await,
            Self::Direct(reader) => reader.lookup_symbol(offset).await,
        }
    }

    async fn symbols_reader(&self) -> Result<Arc<dyn SymbolsReader>> {
        match self {
            Self::Lazy(reader) => reader.symbols_reader().await,
            Self::Direct(reader) => reader.symbols_reader().await,
        }
    }

    async fn label_values_offsets(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<Arc<dyn LabelFilter>>,
    ) -> Result<Vec<PostingListOffset>> {
        match self {
            Self::Lazy(reader) => reader.label_values_offsets(name, prefix, filter).await,
            Self::Direct(reader) => reader.label_values_offsets(name, prefix, filter).await,
        }
    }

    async fn label_names(&self) -> Result<Vec<String>> {
        match self {
            Self::Lazy(reader) => reader.label_names().await,
            Self::Direct(reader) => reader.label_names().await,
        }
    }
}

/// Go: ReaderPool.
pub struct ReaderPool {
    lazy_reader_enabled: bool,
    lazy_reader_idle_timeout: Duration,
    metrics: Arc<ReaderPoolMetrics>,
    lazy_loading_gate: LazyLoadingGate,
    lazy_readers: Mutex<HashMap<u64, Arc<LazyBinaryReader>>>,
    service_running: AtomicBool,
    service_task: Mutex<Option<JoinHandle<()>>>,
    shutdown: Arc<tokio::sync::Notify>,
    weak_self: Weak<ReaderPool>,
}

impl std::fmt::Debug for ReaderPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReaderPool")
            .field("lazy_reader_enabled", &self.lazy_reader_enabled)
            .field("lazy_reader_idle_timeout", &self.lazy_reader_idle_timeout)
            .field("tracked", &self.lazy_readers.lock().len())
            .field(
                "service_running",
                &self.service_running.load(Ordering::SeqCst),
            )
            .finish()
    }
}

pub struct ReaderPoolRequest {
    pub config: Config,
    pub block_id: Ulid,
    pub reader_factory: Arc<dyn ReaderFactory>,
    pub local_dir: Option<PathBuf>,
    pub bkt: Option<Arc<dyn BucketRead>>,
}

impl ReaderPoolRequest {
    pub fn new(
        config: Config,
        block_id: Ulid,
        reader_factory: Arc<dyn ReaderFactory>,
        local_dir: Option<PathBuf>,
        bkt: Option<Arc<dyn BucketRead>>,
    ) -> Self {
        Self {
            config,
            block_id,
            reader_factory,
            local_dir,
            bkt,
        }
    }
}

impl ReaderPool {
    /// Go: NewReaderPool. Starts the idle-unload timer when lazy loading and a
    /// positive idle timeout are configured.
    pub fn new(
        config: &Config,
        lazy_loading_gate: LazyLoadingGate,
        metrics: Arc<ReaderPoolMetrics>,
    ) -> Arc<Self> {
        let pool = Self::new_reader_pool(config, lazy_loading_gate, metrics);
        pool.start_service();
        pool
    }

    /// Go: newReaderPool, without starting a background service.
    pub fn new_reader_pool(
        config: &Config,
        lazy_loading_gate: LazyLoadingGate,
        metrics: Arc<ReaderPoolMetrics>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            lazy_reader_enabled: config.lazy_loading_enabled,
            lazy_reader_idle_timeout: config.lazy_loading_idle_timeout,
            metrics,
            lazy_loading_gate,
            lazy_readers: Mutex::new(HashMap::new()),
            service_running: AtomicBool::new(false),
            service_task: Mutex::new(None),
            shutdown: Arc::new(tokio::sync::Notify::new()),
            weak_self: weak.clone(),
        })
    }

    pub fn lazy_reader_enabled(&self) -> bool {
        self.lazy_reader_enabled
    }

    pub fn lazy_reader_idle_timeout(&self) -> Duration {
        self.lazy_reader_idle_timeout
    }

    pub fn metrics(&self) -> &Arc<ReaderPoolMetrics> {
        &self.metrics
    }

    pub fn start_service(self: &Arc<Self>) {
        if !self.lazy_reader_enabled || self.lazy_reader_idle_timeout.is_zero() {
            return;
        }
        if self.service_running.swap(true, Ordering::SeqCst) {
            return;
        }
        let weak = Arc::downgrade(self);
        let shutdown = Arc::clone(&self.shutdown);
        let interval = self.lazy_reader_idle_timeout / 10;
        let run = async move {
            loop {
                tokio::select! {
                    _ = shutdown.notified() => break,
                    _ = tokio::time::sleep(interval) => {
                        let Some(pool) = weak.upgrade() else { break };
                        let _ = pool.unload_idle_readers().await;
                    }
                }
            }
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            *self.service_task.lock() = Some(handle.spawn(run));
            return;
        }
        let _ = std::thread::Builder::new()
            .name("indexheader-reader-pool".to_string())
            .spawn(move || {
                if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    runtime.block_on(run);
                }
            });
    }

    pub fn stop_service(&self) {
        self.service_running.store(false, Ordering::SeqCst);
        self.shutdown.notify_waiters();
        if let Some(task) = self.service_task.lock().take() {
            task.abort();
        }
    }

    /// Creates the stream reader with this pool's registered metrics, including on lazy reload.
    pub async fn new_block_reader(
        self: &Arc<Self>,
        config: Config,
        block_id: Ulid,
        bkt: Arc<dyn BucketRead>,
        dir: PathBuf,
        sampling: usize,
    ) -> Result<ReaderHandle> {
        let metrics = Arc::clone(&self.metrics.stream_reader);
        let factory = {
            let config = config.clone();
            let dir = dir.clone();
            let bkt = Arc::clone(&bkt);
            move || {
                let (config, dir, bkt, metrics) =
                    (config.clone(), dir.clone(), bkt.clone(), metrics.clone());
                async move {
                    let reader =
                        StreamBinaryReader::new(block_id, bkt, dir, config, sampling, metrics)
                            .await?;
                    Ok(Arc::new(reader) as Arc<dyn Reader>)
                }
            }
        };
        self.new_binary_reader(ReaderPoolRequest::new(
            config,
            block_id,
            Arc::new(factory),
            Some(dir),
            Some(bkt),
        ))
        .await
    }

    /// Go: NewBinaryReader.
    pub async fn new_binary_reader(
        self: &Arc<Self>,
        request: ReaderPoolRequest,
    ) -> Result<ReaderHandle> {
        request.config.validate()?;
        let on_closed: Option<OnClosed> = {
            let weak = self.weak_self.clone();
            Some(Arc::new(move |reader: &LazyBinaryReader| {
                if let Some(pool) = weak.upgrade() {
                    pool.on_lazy_reader_closed(reader);
                }
            }))
        };

        let handle = if self.lazy_reader_enabled {
            let reader = LazyBinaryReader::new(
                request.config.clone(),
                request.reader_factory,
                request.bkt,
                request.local_dir.clone(),
                request.block_id,
                Arc::clone(&self.metrics.lazy_reader),
                on_closed,
                self.lazy_loading_gate.clone(),
            )
            .await?;
            if self.lazy_reader_idle_timeout > Duration::ZERO {
                self.lazy_readers
                    .lock()
                    .insert(reader.id(), Arc::clone(&reader));
            }
            ReaderHandle::Lazy(reader)
        } else {
            ReaderHandle::Direct(request.reader_factory.create().await?)
        };

        if let Some(dir) = &request.local_dir {
            let block_dir = block_dir(dir, request.block_id);
            match index_headers_on_disk(&block_dir) {
                Ok(headers) => {
                    for header in headers {
                        self.metrics.on_disk_version.inc(header.version);
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        %err,
                        block = %request.block_id,
                        "failed to list index-header files on disk"
                    );
                }
            }
        }

        Ok(handle)
    }

    /// Go: RecordOnDiskIndexHeaderRemoval.
    pub fn record_on_disk_index_header_removal(&self, block_dir: impl AsRef<Path>) {
        match index_headers_on_disk(block_dir) {
            Ok(headers) => {
                for header in headers {
                    self.metrics.on_disk_version.dec(header.version);
                }
            }
            Err(err) => {
                tracing::warn!(
                    %err,
                    "failed to list index-header files on disk before removal"
                );
            }
        }
    }

    /// Go: unloadIdleReaders. Always succeeds; individual failures are logged.
    pub async fn unload_idle_readers(&self) -> Result<()> {
        let idle_timeout_ago = unix_nanos_now().saturating_sub(
            self.lazy_reader_idle_timeout
                .as_nanos()
                .min(i64::MAX as u128) as i64,
        );
        for reader in self.get_idle_readers_since(idle_timeout_ago) {
            if let Err(err) = reader.unload_if_idle_since(idle_timeout_ago).await {
                if err.to_string() != ERR_NOT_IDLE {
                    tracing::warn!(%err, "failed to close idle index-header reader");
                }
            }
        }
        Ok(())
    }

    /// Go: getIdleReadersSince.
    pub fn get_idle_readers_since(&self, ts: i64) -> Vec<Arc<LazyBinaryReader>> {
        self.lazy_readers
            .lock()
            .values()
            .filter(|reader| reader.is_idle_since(ts))
            .cloned()
            .collect()
    }

    /// Go: isTracking.
    pub fn is_tracking(&self, reader: &LazyBinaryReader) -> bool {
        self.lazy_readers.lock().contains_key(&reader.id())
    }

    /// Snapshot of all lazy readers currently tracked by the pool (test helper).
    #[doc(hidden)]
    pub fn tracked_readers(&self) -> Vec<Arc<LazyBinaryReader>> {
        self.lazy_readers.lock().values().cloned().collect()
    }

    /// Go: onLazyReaderClosed.
    pub fn on_lazy_reader_closed(&self, reader: &LazyBinaryReader) {
        self.lazy_readers.lock().remove(&reader.id());
    }

    #[doc(hidden)]
    pub fn track_for_test(&self, reader: &Arc<LazyBinaryReader>) {
        self.lazy_readers
            .lock()
            .insert(reader.id(), Arc::clone(reader));
    }

    /// Go: LoadedBlocks.
    pub fn loaded_blocks(&self) -> Vec<Ulid> {
        self.lazy_readers
            .lock()
            .values()
            .filter(|reader| reader.loaded_last_use() != 0)
            .map(|reader| reader.block_id())
            .collect()
    }
}

impl Drop for ReaderPool {
    fn drop(&mut self) {
        self.service_running.store(false, Ordering::SeqCst);
        self.shutdown.notify_waiters();
        if let Some(task) = self.service_task.lock().take() {
            task.abort();
        }
    }
}

fn unix_nanos_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

pub fn record_on_disk_versions(metrics: &OnDiskVersionMetrics, versions: &[i32]) {
    for version in versions {
        metrics.inc(*version);
    }
}
