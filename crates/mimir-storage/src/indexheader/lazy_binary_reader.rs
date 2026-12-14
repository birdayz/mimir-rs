//! Lazy index-header reader and lazy loading metrics.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/lazy_binary_reader.go.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use parking_lot::Mutex;
use prometheus::{Counter, Histogram, Opts, Registry};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
use ulid::Ulid;

use super::encoding::{BucketRead, DecbufFactory, FilePoolDecbufFactory};
use super::header::{Config, IndexHeaderError, LabelFilter, Range, Reader, Result, SymbolsReader};
use super::index::PostingListOffset;
use super::versions::{index_header_path, index_headers_on_disk, remove_index_headers};
use super::{block_dir, stream_binary_reader::toc_from_index_header, OnDiskIndexHeader};

pub const UNLOADING_BIT: u64 = 1 << 62;
pub const ERR_NOT_IDLE: &str = "the reader is not idle";
pub const ERR_UNLOADED_WHILE_LOADING: &str = "the index-header has been concurrently unloaded";
pub const ERR_CLOSED: &str = "lazy reader is closed; this shouldn't happen";

#[derive(Clone, Debug)]
pub struct LazyCounter {
    value: Arc<AtomicU64>,
    prometheus: Option<Counter>,
}

impl LazyCounter {
    fn new(name: &str, help: &str, registry: Option<&Registry>) -> Self {
        let prometheus = Counter::with_opts(Opts::new(name, help)).ok();
        if let (Some(registry), Some(counter)) = (registry, &prometheus) {
            let _ = registry.register(Box::new(counter.clone()));
        }
        Self {
            value: Arc::new(AtomicU64::new(0)),
            prometheus,
        }
    }

    pub fn inc(&self) {
        self.value.fetch_add(1, Ordering::Relaxed);
        if let Some(counter) = &self.prometheus {
            counter.inc();
        }
    }

    pub fn get(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }

    pub fn value(&self) -> u64 {
        self.get()
    }
}

#[derive(Clone, Debug)]
pub struct LazyHistogram {
    count: Arc<AtomicU64>,
    sum_micros: Arc<AtomicU64>,
    prometheus: Option<Histogram>,
}

impl LazyHistogram {
    fn new(name: &str, help: &str, buckets: Vec<f64>, registry: Option<&Registry>) -> Self {
        let opts = prometheus::HistogramOpts::new(name, help).buckets(buckets);
        let prometheus = Histogram::with_opts(opts).ok();
        if let (Some(registry), Some(histogram)) = (registry, &prometheus) {
            let _ = registry.register(Box::new(histogram.clone()));
        }
        Self {
            count: Arc::new(AtomicU64::new(0)),
            sum_micros: Arc::new(AtomicU64::new(0)),
            prometheus,
        }
    }

    pub fn observe(&self, duration: Duration) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_micros.fetch_add(
            duration.as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        if let Some(histogram) = &self.prometheus {
            histogram.observe(duration.as_secs_f64());
        }
    }

    pub fn sample_count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    pub fn sample_sum_seconds(&self) -> f64 {
        self.sum_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0
    }
}

/// Go: LazyBinaryReaderMetrics.
#[derive(Clone, Debug)]
pub struct LazyBinaryReaderMetrics {
    pub load_count: LazyCounter,
    pub load_failed_count: LazyCounter,
    pub unload_count: LazyCounter,
    pub unload_failed_count: LazyCounter,
    pub load_duration: LazyHistogram,
}

impl LazyBinaryReaderMetrics {
    pub fn new(registry: Option<&Registry>) -> Self {
        Self::new_with_prefix(registry, "")
    }

    /// Go registers these through prometheus.WrapRegistererWithPrefix.
    pub fn new_with_prefix(registry: Option<&Registry>, prefix: &str) -> Self {
        Self {
            load_count: LazyCounter::new(
                &format!("{prefix}indexheader_lazy_load_total"),
                "Total number of index-header lazy load operations.",
                registry,
            ),
            load_failed_count: LazyCounter::new(
                &format!("{prefix}indexheader_lazy_load_failed_total"),
                "Total number of failed index-header lazy load operations.",
                registry,
            ),
            unload_count: LazyCounter::new(
                &format!("{prefix}indexheader_lazy_unload_total"),
                "Total number of index-header lazy unload operations.",
                registry,
            ),
            unload_failed_count: LazyCounter::new(
                &format!("{prefix}indexheader_lazy_unload_failed_total"),
                "Total number of failed index-header lazy unload operations.",
                registry,
            ),
            load_duration: LazyHistogram::new(
                &format!("{prefix}indexheader_lazy_load_duration_seconds"),
                "Duration of the index-header lazy loading in seconds.",
                vec![
                    0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 15.0, 30.0, 60.0, 120.0, 300.0,
                ],
                registry,
            ),
        }
    }
}

impl Default for LazyBinaryReaderMetrics {
    fn default() -> Self {
        Self::new(None)
    }
}

pub type BoxReaderFuture = Pin<Box<dyn Future<Output = Result<Arc<dyn Reader>>> + Send + 'static>>;

/// Creates the expensive reader on the first lazy-load request.
pub trait ReaderFactory: Send + Sync {
    fn create(&self) -> BoxReaderFuture;
}

impl<F, Fut> ReaderFactory for F
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<Arc<dyn Reader>>> + Send + 'static,
{
    fn create(&self) -> BoxReaderFuture {
        Box::pin(self())
    }
}

pub type BoxPrepareFuture = Pin<Box<dyn Future<Output = Result<()>> + Send + 'static>>;
pub type PrepareFn = Arc<dyn Fn() -> BoxPrepareFuture + Send + Sync>;
pub type OnClosed = Arc<dyn Fn(&LazyBinaryReader) + Send + Sync>;

#[async_trait]
pub trait LazyGateDelegate: Send + Sync {
    /// Dropping the acquired guard releases the gateway's instrumented gate.
    async fn acquire(&self) -> Result<Box<dyn Send + Sync>>;
}

#[derive(Clone)]
pub struct LazyLoadingGate {
    delegate: Option<Arc<dyn LazyGateDelegate>>,
    semaphore: Option<Arc<Semaphore>>,
    queue_timeout: Duration,
}

impl std::fmt::Debug for LazyLoadingGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazyLoadingGate")
            .field(
                "limited",
                &(self.semaphore.is_some() || self.delegate.is_some()),
            )
            .field("queue_timeout", &self.queue_timeout)
            .finish()
    }
}

impl LazyLoadingGate {
    pub fn new(concurrency: usize, queue_timeout: Duration) -> Self {
        Self {
            delegate: None,
            semaphore: (concurrency > 0).then(|| Arc::new(Semaphore::new(concurrency))),
            queue_timeout,
        }
    }

    pub fn with_delegate(delegate: Arc<dyn LazyGateDelegate>) -> Self {
        Self {
            delegate: Some(delegate),
            ..Self::noop()
        }
    }

    pub fn noop() -> Self {
        Self::new(0, Duration::ZERO)
    }

    pub fn from_config(config: &Config) -> Self {
        Self::new(
            config.lazy_loading_concurrency.max(0) as usize,
            config.lazy_loading_concurrency_queue_timeout,
        )
    }

    pub async fn acquire(&self) -> Result<LazyLoadingPermit> {
        if let Some(delegate) = &self.delegate {
            return Ok(LazyLoadingPermit {
                _permit: None,
                _delegate: Some(delegate.acquire().await?),
            });
        }
        let Some(semaphore) = &self.semaphore else {
            return Ok(LazyLoadingPermit {
                _permit: None,
                _delegate: None,
            });
        };
        let acquire = Arc::clone(semaphore).acquire_owned();
        let permit = if self.queue_timeout.is_zero() {
            acquire.await
        } else {
            match tokio::time::timeout(self.queue_timeout, acquire).await {
                Ok(result) => result,
                Err(_) => return Err(IndexHeaderError::GateTimeout),
            }
        };
        match permit {
            Ok(permit) => Ok(LazyLoadingPermit {
                _permit: Some(permit),
                _delegate: None,
            }),
            Err(_) => Err(IndexHeaderError::Other(
                "lazy loading gate closed".to_string(),
            )),
        }
    }
}

pub struct LazyLoadingPermit {
    _delegate: Option<Box<dyn Send + Sync>>,
    _permit: Option<OwnedSemaphorePermit>,
}

#[derive(Clone)]
pub struct SharedReader {
    reader: Arc<dyn Reader>,
    refs: Arc<AtomicU64>,
    drained: Arc<tokio::sync::Notify>,
}

impl std::fmt::Debug for SharedReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedReader")
            .field("refs", &self.refs.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

pub fn new_shared_reader(reader: Arc<dyn Reader>) -> Arc<SharedReader> {
    Arc::new(SharedReader {
        reader,
        refs: Arc::new(AtomicU64::new(0)),
        drained: Arc::new(tokio::sync::Notify::new()),
    })
}

impl SharedReader {
    pub fn reader(&self) -> &Arc<dyn Reader> {
        &self.reader
    }

    pub fn refs(&self) -> u64 {
        self.refs.load(Ordering::SeqCst)
    }

    pub fn is_unloading(&self) -> bool {
        self.refs.load(Ordering::SeqCst) & UNLOADING_BIT != 0
    }

    pub fn try_acquire(&self) -> bool {
        let mut refs = self.refs.load(Ordering::SeqCst);
        loop {
            if refs & UNLOADING_BIT != 0 {
                return false;
            }
            match self.refs.compare_exchange_weak(
                refs,
                refs + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(actual) => refs = actual,
            }
        }
    }

    pub fn release(&self) {
        let previous = self.refs.fetch_sub(1, Ordering::SeqCst);
        debug_assert!(previous & (UNLOADING_BIT - 1) > 0, "unbalanced release");
        if previous == UNLOADING_BIT | 1 {
            self.drained.notify_waiters();
            // Store a permit too so a waiter that races with this notification
            // cannot miss it between checking the refcount and awaiting.
            self.drained.notify_one();
        }
    }

    /// Go: startUnloading. Must be called at most once.
    pub fn start_unloading(self: &Arc<Self>) -> SharedReaderDrain {
        let previous = self.refs.fetch_add(UNLOADING_BIT, Ordering::SeqCst);
        debug_assert_eq!(previous & UNLOADING_BIT, 0, "start_unloading called twice");
        let drain = SharedReaderDrain {
            shared: Arc::clone(self),
        };
        if previous == 0 {
            self.drained.notify_waiters();
            self.drained.notify_one();
        }
        drain
    }
}

pub struct SharedReaderDrain {
    shared: Arc<SharedReader>,
}

impl SharedReaderDrain {
    pub fn is_drained(&self) -> bool {
        let refs = self.shared.refs.load(Ordering::SeqCst);
        refs & UNLOADING_BIT != 0 && refs & (UNLOADING_BIT - 1) == 0
    }

    pub fn is_closed(&self) -> bool {
        self.is_drained()
    }

    pub async fn wait(self) {
        loop {
            if self.is_drained() {
                return;
            }
            let notified = self.shared.drained.notified();
            if self.is_drained() {
                return;
            }
            notified.await;
        }
    }
}

pub struct ReaderGuard {
    shared: Arc<SharedReader>,
}

impl ReaderGuard {
    fn new(shared: Arc<SharedReader>) -> Self {
        Self { shared }
    }

    pub fn reader(&self) -> &Arc<dyn Reader> {
        &self.shared.reader
    }

    pub fn shared(&self) -> &Arc<SharedReader> {
        &self.shared
    }
}

impl Drop for ReaderGuard {
    fn drop(&mut self) {
        self.shared.release();
    }
}

#[derive(Clone)]
pub struct LazySymbolsReader {
    inner: Arc<dyn SymbolsReader>,
    guard: Arc<Mutex<Option<ReaderGuard>>>,
}

impl std::fmt::Debug for LazySymbolsReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazySymbolsReader").finish_non_exhaustive()
    }
}

impl LazySymbolsReader {
    fn new(inner: Arc<dyn SymbolsReader>, guard: ReaderGuard) -> Self {
        Self {
            inner,
            guard: Arc::new(Mutex::new(Some(guard))),
        }
    }

    pub fn close_async(&self) -> Result<()> {
        let result = self.inner.close();
        if let Some(guard) = self.guard.lock().take() {
            drop(guard);
        }
        result
    }
}

#[async_trait]
impl SymbolsReader for LazySymbolsReader {
    fn read(&self, offset: u32) -> Result<String> {
        self.inner.read(offset)
    }

    fn read_batch(
        &self,
        offsets: &[u32],
        out_data: &mut String,
        out_bounds: &mut Vec<usize>,
    ) -> Result<()> {
        self.inner.read_batch(offsets, out_data, out_bounds)
    }

    fn close(&self) -> Result<()> {
        self.close_async()
    }
}

pub type LoadResult = std::result::Result<ReaderGuard, IndexHeaderError>;
type LoadRequest = oneshot::Sender<LoadResult>;

pub struct UnloadRequest {
    pub response: oneshot::Sender<Result<()>>,
    pub idle_since_nanos: i64,
}

enum ControlRequest {
    Load(LoadRequest),
    Unload(UnloadRequest),
    Close(oneshot::Sender<Result<()>>),
}

pub struct LazyState {
    config: Config,
    filepath: PathBuf,
    block_id: Ulid,
    id: u64,
    metrics: Arc<LazyBinaryReaderMetrics>,
    on_closed: Option<OnClosed>,
    reader_factory: Arc<dyn ReaderFactory>,
    gate: LazyLoadingGate,
    control_tx: mpsc::UnboundedSender<ControlRequest>,
    current: Mutex<Option<Arc<SharedReader>>>,
    used_at: AtomicI64,
    closed: AtomicBool,
    control_done: Arc<tokio::sync::Notify>,
    control_finished: Arc<AtomicBool>,
}

static NEXT_READER_ID: AtomicU64 = AtomicU64::new(1);

/// Go: LazyBinaryReader.
#[derive(Clone)]
pub struct LazyBinaryReader {
    state: Arc<LazyState>,
}

impl std::fmt::Debug for LazyBinaryReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazyBinaryReader")
            .field("id", &self.id())
            .field("block_id", &self.block_id())
            .field("filepath", &self.filepath())
            .field("loaded", &self.is_loaded())
            .field("loaded_last_use", &self.loaded_last_use())
            .finish()
    }
}

pub struct LazyBinaryReaderOptions {
    pub config: Config,
    pub reader_factory: Arc<dyn ReaderFactory>,
    pub filepath: PathBuf,
    pub block_id: Ulid,
    pub metrics: Arc<LazyBinaryReaderMetrics>,
    pub on_closed: Option<OnClosed>,
    pub lazy_loading_gate: LazyLoadingGate,
    pub prepare: Option<PrepareFn>,
}

impl LazyBinaryReaderOptions {
    pub fn new(
        config: Config,
        reader_factory: Arc<dyn ReaderFactory>,
        filepath: impl Into<PathBuf>,
        block_id: Ulid,
        metrics: Arc<LazyBinaryReaderMetrics>,
    ) -> Self {
        Self {
            config,
            reader_factory,
            filepath: filepath.into(),
            block_id,
            metrics,
            on_closed: None,
            lazy_loading_gate: LazyLoadingGate::noop(),
            prepare: None,
        }
    }
}

impl LazyBinaryReader {
    /// Go: NewLazyBinaryReader.
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        config: Config,
        reader_factory: Arc<dyn ReaderFactory>,
        bkt: Option<Arc<dyn BucketRead>>,
        local_dir: Option<PathBuf>,
        block_id: Ulid,
        metrics: Arc<LazyBinaryReaderMetrics>,
        on_closed: Option<OnClosed>,
        lazy_loading_gate: LazyLoadingGate,
    ) -> Result<Arc<Self>> {
        let filepath = local_dir
            .as_ref()
            .map(|dir| index_header_path(block_dir(dir, block_id), config.version))
            .unwrap_or_default();
        let prepare_bkt = bkt.clone();
        let prepare_config = config.clone();
        let prepare: Option<PrepareFn> = local_dir.clone().map(|dir| {
            let bkt = prepare_bkt.clone();
            let config = prepare_config.clone();
            Arc::new(move || {
                let bkt = bkt.clone();
                let dir = dir.clone();
                let config = config.clone();
                Box::pin(async move {
                    let block_dir = block_dir(&dir, block_id);
                    std::fs::create_dir_all(&block_dir).map_err(|err| {
                        IndexHeaderError::Io(format!(
                            "cannot create index-header dir {}: {err}",
                            block_dir.display()
                        ))
                    })?;
                    if let Some(bkt) = bkt {
                        let (header, sparse) = tokio::join!(
                            ensure_index_header_on_disk(block_id, bkt.clone(), &dir, &config),
                            download_sparse_header_to_disk(block_id, bkt, &dir),
                        );
                        if let Err(err) = sparse {
                            tracing::info!(
                                %err,
                                block = %block_id,
                                "could not download sparse index-header from bucket; will reconstruct when the block is queried"
                            );
                        }
                        header?;
                    }
                    Ok(())
                }) as BoxPrepareFuture
            }) as PrepareFn
        });
        Self::new_with_prepare(
            config,
            reader_factory,
            filepath,
            block_id,
            metrics,
            on_closed,
            lazy_loading_gate,
            prepare,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_prepare(
        config: Config,
        reader_factory: Arc<dyn ReaderFactory>,
        filepath: impl Into<PathBuf>,
        block_id: Ulid,
        metrics: Arc<LazyBinaryReaderMetrics>,
        on_closed: Option<OnClosed>,
        lazy_loading_gate: LazyLoadingGate,
        prepare: Option<PrepareFn>,
    ) -> Result<Arc<Self>> {
        config.validate()?;
        if let Some(prepare) = prepare {
            prepare().await?;
        }
        let (control_tx, control_rx) = mpsc::unbounded_channel();
        let state = Arc::new(LazyState {
            config,
            filepath: filepath.into(),
            block_id,
            id: NEXT_READER_ID.fetch_add(1, Ordering::Relaxed),
            metrics,
            on_closed,
            reader_factory,
            gate: lazy_loading_gate,
            control_tx,
            current: Mutex::new(None),
            used_at: AtomicI64::new(0),
            closed: AtomicBool::new(false),
            control_done: Arc::new(tokio::sync::Notify::new()),
            control_finished: Arc::new(AtomicBool::new(false)),
        });
        let reader = Arc::new(Self {
            state: Arc::clone(&state),
        });
        spawn_control_loop(state, control_rx);
        Ok(reader)
    }

    pub fn id(&self) -> u64 {
        self.state.id
    }

    pub fn block_id(&self) -> Ulid {
        self.state.block_id
    }

    pub fn filepath(&self) -> &Path {
        &self.state.filepath
    }

    pub fn metrics(&self) -> &Arc<LazyBinaryReaderMetrics> {
        &self.state.metrics
    }

    pub fn config(&self) -> &Config {
        &self.state.config
    }

    pub fn is_loaded(&self) -> bool {
        self.state.current.lock().is_some()
    }

    pub fn current(&self) -> Option<Arc<SharedReader>> {
        self.state.current.lock().clone()
    }

    pub fn set_used_at_for_test(&self, ts: i64) {
        self.state.used_at.store(ts, Ordering::SeqCst);
    }

    /// Go: LoadedLastUse.
    pub fn loaded_last_use(&self) -> i64 {
        self.state.used_at.load(Ordering::SeqCst)
    }

    /// Go: IsIdleSince.
    pub fn is_idle_since(&self, ts: i64) -> bool {
        let last_use = self.loaded_last_use();
        last_use != 0 && last_use <= ts
    }

    pub fn is_closed(&self) -> bool {
        self.state.closed.load(Ordering::SeqCst)
    }

    fn closed_error() -> IndexHeaderError {
        IndexHeaderError::Other(ERR_CLOSED.to_string())
    }

    fn not_idle_error() -> IndexHeaderError {
        IndexHeaderError::Other(ERR_NOT_IDLE.to_string())
    }

    fn now_nanos() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64)
            .unwrap_or(0)
    }

    fn try_acquire_current(&self) -> Option<ReaderGuard> {
        let shared = self.state.current.lock().clone()?;
        if shared.try_acquire() {
            self.state
                .used_at
                .store(Self::now_nanos(), Ordering::SeqCst);
            Some(ReaderGuard::new(shared))
        } else {
            None
        }
    }

    fn ensure_open(&self) -> Result<()> {
        if self.state.closed.load(Ordering::SeqCst) {
            return Err(Self::closed_error());
        }
        Ok(())
    }

    /// Go: getOrLoadReader.
    pub async fn get_or_load_reader(self: &Arc<Self>) -> Result<ReaderGuard> {
        self.get_or_load_reader_with_context(None).await
    }

    pub async fn get_or_load_reader_with_context(
        self: &Arc<Self>,
        is_cancelled: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    ) -> Result<ReaderGuard> {
        if let Some(guard) = self.try_acquire_current() {
            return Ok(guard);
        }
        self.ensure_open()?;
        let (response_tx, response_rx) = oneshot::channel();
        self.state
            .control_tx
            .send(ControlRequest::Load(response_tx))
            .map_err(|_| Self::closed_error())?;

        let Some(is_cancelled) = is_cancelled else {
            return Self::await_load_response(self, response_rx).await;
        };

        let mut response_rx = response_rx;
        let mut tick = tokio::time::interval(Duration::from_millis(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if is_cancelled() {
                return Err(IndexHeaderError::Canceled);
            }
            tokio::select! {
                result = &mut response_rx => {
                    return Self::finish_load_response(self, result);
                }
                _ = tick.tick() => {}
            }
        }
    }

    async fn await_load_response(
        self: &Arc<Self>,
        response: oneshot::Receiver<LoadResult>,
    ) -> Result<ReaderGuard> {
        Self::finish_load_response(self, response.await)
    }

    fn finish_load_response(
        &self,
        response: std::result::Result<LoadResult, oneshot::error::RecvError>,
    ) -> Result<ReaderGuard> {
        match response {
            Ok(Ok(guard)) => {
                self.state
                    .used_at
                    .store(Self::now_nanos(), Ordering::SeqCst);
                Ok(guard)
            }
            Ok(Err(err)) => Err(err),
            Err(_) => {
                self.ensure_open()?;
                Err(IndexHeaderError::Other(
                    ERR_UNLOADED_WHILE_LOADING.to_string(),
                ))
            }
        }
    }

    /// Go: loadReader.
    pub async fn load_reader(&self) -> Result<Arc<dyn Reader>> {
        load_reader_for(&self.state).await
    }

    /// Go: unloadIfIdleSince. A zero timestamp skips the idle check.
    pub async fn unload_if_idle_since(&self, ts_nanos: i64) -> Result<()> {
        if self.state.closed.load(Ordering::SeqCst) {
            return Ok(());
        }
        let (response, rx) = oneshot::channel();
        self.state
            .control_tx
            .send(ControlRequest::Unload(UnloadRequest {
                response,
                idle_since_nanos: ts_nanos,
            }))
            .map_err(|_| Self::closed_error())?;
        match rx.await {
            Ok(result) => result,
            Err(_) => Ok(()),
        }
    }

    /// Go: Close.
    pub async fn close(&self) -> Result<()> {
        if self.state.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let (response, rx) = oneshot::channel();
        let _ = self.state.control_tx.send(ControlRequest::Close(response));
        let result = match rx.await {
            Ok(result) => result,
            Err(_) => Ok(()),
        };
        self.wait_for_control_done().await;
        result
    }

    async fn wait_for_control_done(&self) {
        loop {
            if self.state.control_finished.load(Ordering::SeqCst) {
                return;
            }
            let notified = self.state.control_done.notified();
            if self.state.control_finished.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

async fn load_reader_inner(state: &Arc<LazyState>) -> Result<Arc<dyn Reader>> {
    state.metrics.load_count.inc();
    let start = Instant::now();
    let reader = match state.reader_factory.create().await {
        Ok(reader) => reader,
        Err(err) => {
            state.metrics.load_failed_count.inc();
            return Err(IndexHeaderError::Other(format!(
                "lazy load index-header file at {}: {err}",
                state.filepath.display()
            )));
        }
    };
    state.metrics.load_duration.observe(start.elapsed());
    Ok(reader)
}

async fn unload_loaded_reader(
    state: &Arc<LazyState>,
    shared: &mut Option<Arc<SharedReader>>,
) -> Result<()> {
    *state.current.lock() = None;
    let Some(current) = shared.take() else {
        state.used_at.store(0, Ordering::SeqCst);
        return Ok(());
    };
    let drain = current.start_unloading();
    drain.wait().await;
    let close_result = current.reader.close().await;
    state.used_at.store(0, Ordering::SeqCst);
    state.metrics.unload_count.inc();
    if let Err(err) = close_result {
        state.metrics.unload_failed_count.inc();
        return Err(IndexHeaderError::Other(format!(
            "closing binary reader: {err}"
        )));
    }
    Ok(())
}

fn spawn_control_loop(state: Arc<LazyState>, mut rx: mpsc::UnboundedReceiver<ControlRequest>) {
    let run = async move {
        let mut shared: Option<Arc<SharedReader>> = None;
        while let Some(request) = rx.recv().await {
            match request {
                ControlRequest::Load(response) => {
                    if state.closed.load(Ordering::SeqCst) {
                        let _ = response.send(Err(LazyBinaryReader::closed_error()));
                        continue;
                    }
                    if shared.is_none() {
                        match load_reader_for(&state).await {
                            Ok(reader) => {
                                let new_shared = new_shared_reader(reader);
                                *state.current.lock() = Some(Arc::clone(&new_shared));
                                shared = Some(new_shared);
                            }
                            Err(err) => {
                                let _ = response.send(Err(err));
                                continue;
                            }
                        }
                    }
                    let Some(current) = shared.as_ref() else {
                        let _ = response.send(Err(IndexHeaderError::Other(
                            ERR_UNLOADED_WHILE_LOADING.to_string(),
                        )));
                        continue;
                    };
                    if current.try_acquire() {
                        state
                            .used_at
                            .store(LazyBinaryReader::now_nanos(), Ordering::SeqCst);
                        let _ = response.send(Ok(ReaderGuard::new(Arc::clone(current))));
                    } else {
                        let _ = response.send(Err(IndexHeaderError::Other(
                            ERR_UNLOADED_WHILE_LOADING.to_string(),
                        )));
                    }
                }
                ControlRequest::Unload(request) => {
                    if shared.is_none() {
                        let _ = request.response.send(Ok(()));
                        continue;
                    }
                    if request.idle_since_nanos > 0
                        && state.used_at.load(Ordering::SeqCst) > request.idle_since_nanos
                    {
                        let _ = request
                            .response
                            .send(Err(LazyBinaryReader::not_idle_error()));
                        continue;
                    }

                    let result = unload_loaded_reader(&state, &mut shared).await;
                    let _ = request.response.send(result);
                }
                ControlRequest::Close(response) => {
                    let reader = LazyBinaryReader {
                        state: Arc::clone(&state),
                    };
                    if let Some(on_closed) = &state.on_closed {
                        on_closed(&reader);
                    }
                    let result = unload_loaded_reader(&state, &mut shared)
                        .await
                        .map_err(|err| {
                            IndexHeaderError::Other(format!("unload index-header: {err}"))
                        });
                    let _ = response.send(result);
                    break;
                }
            }
        }
        state.closed.store(true, Ordering::SeqCst);
        state.control_finished.store(true, Ordering::SeqCst);
        state.control_done.notify_waiters();
        state.control_done.notify_one();
    };

    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            handle.spawn(run);
        }
        // A current-thread runtime may be a short-lived block_on helper; the control loop must
        // outlive it, so it runs on the shared background runtime instead.
        _ => {
            if let Some(runtime) = control_loop_runtime() {
                runtime.spawn(run);
            }
        }
    }
}

fn control_loop_runtime() -> Option<&'static tokio::runtime::Runtime> {
    static RUNTIME: std::sync::OnceLock<Option<tokio::runtime::Runtime>> = std::sync::OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("indexheader-lazy-reader")
                .enable_all()
                .build()
                .ok()
        })
        .as_ref()
}

async fn load_reader_for(state: &Arc<LazyState>) -> Result<Arc<dyn Reader>> {
    let _permit = state.gate.acquire().await.map_err(|err| match err {
        IndexHeaderError::GateTimeout => err,
        other => IndexHeaderError::Other(format!("failed to wait for turn: {other}")),
    })?;
    load_reader_inner(state).await
}

impl LazyBinaryReader {
    #[doc(hidden)]
    pub fn new_for_test(block_id: Ulid, used_at_nanos: i64) -> Arc<Self> {
        let (control_tx, control_rx) = mpsc::unbounded_channel();
        let state = Arc::new(LazyState {
            config: Config::default(),
            filepath: PathBuf::new(),
            block_id,
            id: NEXT_READER_ID.fetch_add(1, Ordering::Relaxed),
            metrics: Arc::new(LazyBinaryReaderMetrics::new(None)),
            on_closed: None,
            reader_factory: Arc::new(|| {
                Box::pin(async { Err(IndexHeaderError::Other("unused test factory".into())) })
            }),
            gate: LazyLoadingGate::noop(),
            control_tx,
            current: Mutex::new(None),
            used_at: AtomicI64::new(used_at_nanos),
            closed: AtomicBool::new(false),
            control_done: Arc::new(tokio::sync::Notify::new()),
            control_finished: Arc::new(AtomicBool::new(false)),
        });
        spawn_control_loop(Arc::clone(&state), control_rx);
        Arc::new(Self { state })
    }

    pub async fn index_version_with_context(
        &self,
        is_cancelled: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    ) -> Result<i32> {
        let reader = self
            .as_arc()
            .get_or_load_reader_with_context(is_cancelled)
            .await?;
        reader.reader().index_version().await
    }
}

#[async_trait]
impl Reader for LazyBinaryReader {
    async fn close(&self) -> Result<()> {
        LazyBinaryReader::close(self).await
    }

    async fn index_version(&self) -> Result<i32> {
        let reader = self.as_arc().get_or_load_reader().await?;
        reader.reader().index_version().await
    }

    async fn postings_offset(&self, name: &str, value: &str) -> Result<Range> {
        let reader = self.as_arc().get_or_load_reader().await?;
        reader.reader().postings_offset(name, value).await
    }

    async fn lookup_symbol(&self, offset: u32) -> Result<String> {
        let reader = self.as_arc().get_or_load_reader().await?;
        reader.reader().lookup_symbol(offset).await
    }

    async fn symbols_reader(&self) -> Result<Arc<dyn SymbolsReader>> {
        let reader = self.as_arc().get_or_load_reader().await?;
        match reader.reader().symbols_reader().await {
            Ok(symbols) => Ok(Arc::new(LazySymbolsReader::new(symbols, reader))),
            Err(err) => Err(err),
        }
    }

    async fn label_values_offsets(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<Arc<dyn LabelFilter>>,
    ) -> Result<Vec<PostingListOffset>> {
        let reader = self.as_arc().get_or_load_reader().await?;
        reader
            .reader()
            .label_values_offsets(name, prefix, filter)
            .await
    }

    async fn label_names(&self) -> Result<Vec<String>> {
        let reader = self.as_arc().get_or_load_reader().await?;
        reader.reader().label_names().await
    }
}

impl LazyBinaryReader {
    fn as_arc(&self) -> Arc<LazyBinaryReader> {
        Arc::new(LazyBinaryReader {
            state: Arc::clone(&self.state),
        })
    }
}

/// Go: ensureIndexHeaderOnDisk.
pub async fn ensure_index_header_on_disk(
    block_id: Ulid,
    bkt: Arc<dyn BucketRead>,
    dir: impl AsRef<Path>,
    config: &Config,
) -> Result<()> {
    let local_block_dir = block_dir(dir, block_id);
    let mut headers = match index_headers_on_disk(&local_block_dir) {
        Ok(headers) => headers,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(err) => {
            return Err(IndexHeaderError::Io(format!(
                "list index-headers on disk: {err}"
            )))
        }
    };

    if let Some(index) = headers
        .iter()
        .position(|header| header.version == config.version)
    {
        headers.remove(index);
        return remove_index_headers(&local_block_dir, &headers);
    }

    if config.version == 2 {
        if let Some(v1) = headers.iter().find(|header| header.version == 1) {
            let v1_path = v1.path.clone();
            let factory = FilePoolDecbufFactory::new(
                &v1_path,
                1,
                Arc::new(super::encoding::FilePoolMetrics::default()),
            );
            let usable = toc_from_index_header(&factory)
                .ok()
                .filter(|(_, version)| *version == 1);
            let close_result = factory.close();
            if close_result.is_ok() {
                if let Some((toc, _)) = usable {
                    if super::binary_writer::build_v2_from_v1(&v1_path, &local_block_dir, &toc)
                        .is_ok()
                    {
                        return remove_index_headers(&local_block_dir, &headers);
                    }
                }
            }
        }
    }

    super::binary_writer::write_binary(bkt.as_ref(), block_id, &local_block_dir, config.version)
        .await?;
    remove_index_headers(&local_block_dir, &headers)
}

/// Go: downloadSparseHeaderToDisk.
pub async fn download_sparse_header_to_disk(
    block_id: Ulid,
    bkt: Arc<dyn BucketRead>,
    dir: impl AsRef<Path>,
) -> Result<()> {
    let local_block_dir = block_dir(dir, block_id);
    let path = local_block_dir.join(super::SPARSE_INDEX_HEADER_FILENAME);
    if path.exists() {
        return Ok(());
    }
    std::fs::create_dir_all(&local_block_dir)?;
    let object = format!("{block_id}/{}", super::SPARSE_INDEX_HEADER_FILENAME);
    let bytes = bkt
        .with_expected_not_found()
        .get(&object)
        .await
        .map_err(|err| {
            IndexHeaderError::Io(format!("download sparse index-header {object}: {err}"))
        })?;
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    std::fs::write(&tmp, &bytes)?;
    std::fs::rename(&tmp, &path)?;
    Ok(())
}

pub fn observed_versions(headers: &[OnDiskIndexHeader]) -> Vec<i32> {
    let mut versions: Vec<i32> = headers.iter().map(|header| header.version).collect();
    versions.sort_unstable();
    versions
}

/// Keeps a weak registry of lazily created readers to avoid cycles in tests.
pub struct LazyReaderRegistry {
    readers: Mutex<HashMap<u64, std::sync::Weak<LazyBinaryReader>>>,
}

impl Default for LazyReaderRegistry {
    fn default() -> Self {
        Self {
            readers: Mutex::new(HashMap::new()),
        }
    }
}

impl LazyReaderRegistry {
    pub fn insert(&self, reader: &Arc<LazyBinaryReader>) {
        self.readers
            .lock()
            .insert(reader.id(), Arc::downgrade(reader));
    }

    pub fn get(&self, id: u64) -> Option<Arc<LazyBinaryReader>> {
        self.readers
            .lock()
            .get(&id)
            .and_then(std::sync::Weak::upgrade)
    }

    pub fn remove(&self, id: u64) {
        self.readers.lock().remove(&id);
    }
}
