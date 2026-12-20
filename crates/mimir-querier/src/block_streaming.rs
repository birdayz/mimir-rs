//! Store-gateway chunk streaming for block queries.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/block_streaming.go

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::thread;
use std::time::Duration;

use mimir_common::errors::{go_is_context, ContextError, WrappedError};
use mimir_common::logging::{LogLevel, Logger};
use mimir_config::CompartmentsConfig;
use mimir_proto::client::streaming::{
    LimitError, MemoryConsumptionSource, MemoryConsumptionTracker, QueryLimiter,
};
use mimir_proto::storepb::{AggrChunk, SeriesResponse};
use mimir_proto::storepb_dec::{RawSeriesResponse, RawSeriesResult, RawStreamingChunks};
use mimir_storage::series::{
    new_err_iterator, Annotations, Labels, Series, SeriesIterator, SeriesSet,
};
use prometheus::{Counter, Registry};

use crate::block::new_block_querier_series_iterator;
use crate::stats::SafeStats;

pub const NO_CHUNKS_ERROR: &str = "no chunks";
pub const DEADLINE_EXCEEDED: &str = "context deadline exceeded";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamErrorKind {
    Canceled,
    Limit,
    Other,
}

/// Store-gateway stream error carrying the typed source chain.
///
/// Ported from the error handling in pkg/querier/block_streaming.go.
#[derive(Clone, Debug)]
pub struct StreamError {
    message: String,
    kind: StreamErrorKind,
    source: Option<Arc<dyn std::error::Error + Send + Sync>>,
}

impl StreamError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: StreamErrorKind::Other,
            source: None,
        }
    }

    pub fn from_error(err: Arc<dyn std::error::Error + Send + Sync>) -> Self {
        let kind = if go_is_context(err.as_ref(), ContextError::Canceled) {
            StreamErrorKind::Canceled
        } else if mimir_common::errors::go_find::<LimitError>(err.as_ref()).is_some()
            || mimir_common::errors::go_find::<mimir_proto::client::streaming::LimitError>(
                err.as_ref(),
            )
            .is_some()
        {
            StreamErrorKind::Limit
        } else {
            StreamErrorKind::Other
        };
        Self {
            message: err.to_string(),
            kind,
            source: Some(err),
        }
    }

    pub fn canceled(cause: impl Into<String>) -> Self {
        Self {
            message: cause.into(),
            kind: StreamErrorKind::Canceled,
            source: Some(Arc::new(ContextError::Canceled)),
        }
    }

    pub fn is_limit(&self) -> bool {
        self.kind == StreamErrorKind::Limit
    }
    pub fn is_canceled(&self) -> bool {
        go_is_context(self, ContextError::Canceled)
    }
    pub fn message(&self) -> &str {
        &self.message
    }
    pub fn source_error(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        self.source.clone()
    }
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for StreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|source| source as &(dyn std::error::Error + 'static))
    }
}

impl From<LimitError> for StreamError {
    fn from(value: LimitError) -> Self {
        Self {
            message: value.to_string(),
            kind: StreamErrorKind::Limit,
            source: Some(Arc::new(value)),
        }
    }
}

/// Returns the current monotonic instant using Tokio's clock when running inside a Tokio
/// runtime (so paused-clock tests advance deadlines deterministically) and `std::time::Instant::now()`
/// outside a Tokio runtime.
pub fn now_instant() -> std::time::Instant {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::time::Instant::now().into_std()
    } else {
        std::time::Instant::now()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndReason {
    Canceled,
    Deadline,
}

#[derive(Default)]
struct ContextState {
    /// First end wins (Go context cancellation is latched).
    end: Option<EndReason>,
    cause: Option<String>,
    cause_err: Option<Arc<dyn std::error::Error + Send + Sync>>,
    cancel_origin: u8,
    deadline: Option<std::time::Instant>,
    deadline_cause: Option<String>,
    deadline_cause_err: Option<Arc<dyn std::error::Error + Send + Sync>>,
    deadline_origin: u8,
    deadline_timer: Option<tokio::task::AbortHandle>,
    deadline_runtime: Option<tokio::runtime::Handle>,
}

impl ContextState {
    fn end_reason(&self) -> Option<EndReason> {
        self.end
    }

    fn is_done(&self) -> bool {
        self.end_reason().is_some()
    }

    fn err(&self) -> Option<mimir_common::errors::ContextError> {
        match self.end_reason()? {
            EndReason::Canceled => Some(mimir_common::errors::ContextError::Canceled),
            EndReason::Deadline => Some(mimir_common::errors::ContextError::DeadlineExceeded),
        }
    }

    fn effective_cause_error(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        if let Some(cause) = &self.cause_err {
            return Some(Arc::clone(cause));
        }
        match self.end_reason()? {
            EndReason::Canceled => Some(Arc::new(mimir_common::errors::ContextError::Canceled)),
            EndReason::Deadline => Some(Arc::new(
                mimir_common::errors::ContextError::DeadlineExceeded,
            )),
        }
    }
}

struct ContextShared {
    state: Mutex<ContextState>,
    condvar: std::sync::Condvar,
    notify: tokio::sync::Notify,
    children: Mutex<Vec<Weak<ContextShared>>>,
    wakers: Mutex<Vec<Weak<dyn QueueWake>>>,
    /// Keeps ancestors alive: parents only hold weak references to their children, so a
    /// derived context must own the contexts that cancel it.
    parents: Mutex<Vec<Arc<ContextShared>>>,
}

impl ContextShared {
    fn new() -> Self {
        Self {
            state: Mutex::new(ContextState::default()),
            condvar: std::sync::Condvar::new(),
            notify: tokio::sync::Notify::new(),
            children: Mutex::new(Vec::new()),
            wakers: Mutex::new(Vec::new()),
            parents: Mutex::new(Vec::new()),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, ContextState> {
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }

    fn check_deadline(&self) {
        let committed = {
            let mut state = self.lock_state();
            if !state.is_done() && state.deadline.is_some_and(|dl| now_instant() >= dl) {
                let cause = state
                    .deadline_cause
                    .clone()
                    .unwrap_or_else(|| DEADLINE_EXCEEDED.to_string());
                let cause_err = state.deadline_cause_err.clone().unwrap_or_else(|| {
                    Arc::new(mimir_common::errors::ContextError::DeadlineExceeded)
                });
                let origin = state.deadline_origin;
                state.cause = Some(cause.clone());
                state.cause_err = Some(Arc::clone(&cause_err));
                state.cancel_origin = origin;
                state.end = Some(EndReason::Deadline);
                state.deadline_runtime = None;
                Some((cause, cause_err, origin, state.deadline_timer.take()))
            } else {
                None
            }
        };
        if let Some((cause, cause_err, origin, timer)) = committed {
            self.finish_cancel(true, cause, cause_err, EndReason::Deadline, origin, timer);
        }
    }

    fn cancel(&self, cause: Arc<dyn std::error::Error + Send + Sync>, reason: EndReason) {
        self.cancel_inner(cause, reason, 0);
    }

    fn cancel_inner(
        &self,
        cause_err: Arc<dyn std::error::Error + Send + Sync>,
        reason: EndReason,
        origin: u8,
    ) {
        self.cancel_inner_with_display(cause_err.to_string(), cause_err, reason, origin);
    }

    fn cancel_inner_with_display(
        &self,
        cause: String,
        cause_err: Arc<dyn std::error::Error + Send + Sync>,
        reason: EndReason,
        origin: u8,
    ) {
        let (first, timer) = {
            let mut state = self.lock_state();
            let first = !state.is_done();
            if first {
                state.cause = Some(cause.clone());
                state.cause_err = Some(Arc::clone(&cause_err));
                state.cancel_origin = origin;
                state.end = Some(reason);
                state.deadline_runtime = None;
            }
            (first, state.deadline_timer.take())
        };
        self.finish_cancel(first, cause, cause_err, reason, origin, timer);
    }

    fn finish_cancel(
        &self,
        first: bool,
        _cause: String,
        cause_err: Arc<dyn std::error::Error + Send + Sync>,
        reason: EndReason,
        origin: u8,
        timer: Option<tokio::task::AbortHandle>,
    ) {
        if let Some(timer) = timer {
            timer.abort();
        }
        self.condvar.notify_all();
        self.notify.notify_waiters();
        if first {
            let wakers =
                std::mem::take(&mut *self.wakers.lock().unwrap_or_else(|err| err.into_inner()));
            for waker in wakers.iter().filter_map(Weak::upgrade) {
                waker.wake();
            }
            let children =
                std::mem::take(&mut *self.children.lock().unwrap_or_else(|err| err.into_inner()));
            for child in children.iter().filter_map(Weak::upgrade) {
                child.cancel_inner(Arc::clone(&cause_err), reason, origin);
            }
        }
    }
}

impl Drop for ContextShared {
    fn drop(&mut self) {
        if let Some(timer) = self.lock_state().deadline_timer.take() {
            timer.abort();
        }
    }
}

/// Minimal equivalent of Go's context.Context used by the stream reader.
#[derive(Clone)]
pub struct StreamContext {
    inner: Arc<ContextShared>,
}

impl Default for StreamContext {
    fn default() -> Self {
        Self {
            inner: Arc::new(ContextShared::new()),
        }
    }
}

impl fmt::Debug for StreamContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamContext")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

struct NopLogger;
impl Logger for NopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}

pub enum StreamedChunks {
    Raw(Vec<mimir_proto::storepb_dec::RawAggrChunk>),
    Owned(Vec<AggrChunk>),
}

pub trait ChunkStreamReader: Send + Sync {
    fn get_chunks(&self, series_index: u64) -> Result<Vec<AggrChunk>, StreamError>;

    fn get_streamed_chunks(&self, series_index: u64) -> Result<StreamedChunks, StreamError> {
        self.get_chunks(series_index).map(StreamedChunks::Owned)
    }
}

/// Go `slices.SortFunc(allChunks, func(a, b) { return cmp.Compare(a.MinTime, b.MinTime) })`
/// from `blockStreamingQuerierSeries.Iterator`. The strict-increasing check is only an
/// identity fast path; non-strict input must use Go's pdqsort because it may permute ties.
pub fn sort_aggr_chunks_by_min_time(chunks: &mut [AggrChunk]) {
    if chunks.windows(2).all(|w| w[0].min_time < w[1].min_time) {
        return;
    }
    mimir_common::gosort::sort_by(chunks, |a, b| a.min_time < b.min_time);
}

fn sort_raw_aggr_chunks_by_min_time(chunks: &mut [mimir_proto::storepb_dec::RawAggrChunk]) {
    if chunks.windows(2).all(|w| w[0].min_time < w[1].min_time) {
        return;
    }
    mimir_common::gosort::sort_by(chunks, |a, b| a.min_time < b.min_time);
}

pub struct BlockStreamingQuerierSeries {
    labels: Labels,
    series_idx_start: usize,
    series_idx_end: usize,
    stream_reader: Arc<dyn ChunkStreamReader>,
}

impl BlockStreamingQuerierSeries {
    pub fn new(
        labels: Labels,
        series_idx_start: usize,
        series_idx_end: usize,
        stream_reader: Arc<dyn ChunkStreamReader>,
    ) -> Self {
        Self {
            labels,
            series_idx_start,
            series_idx_end,
            stream_reader,
        }
    }

    pub fn labels(&self) -> Labels {
        self.labels.clone()
    }
    fn iterator_inner(&self) -> Box<dyn SeriesIterator> {
        let first = match self
            .stream_reader
            .get_streamed_chunks(self.series_idx_start as u64)
        {
            Ok(chunks) => chunks,
            Err(err) => {
                return new_err_iterator(mimir_storage::series::StorageError::new(err));
            }
        };
        match first {
            StreamedChunks::Raw(mut all_raw) if self.series_idx_start == self.series_idx_end => {
                if all_raw.is_empty() {
                    return new_err_iterator(NO_CHUNKS_ERROR);
                }
                sort_raw_aggr_chunks_by_min_time(&mut all_raw);
                crate::block::new_block_querier_series_iterator_from_raw(
                    self.labels.clone(),
                    all_raw,
                )
            }
            StreamedChunks::Raw(mut all_raw) => {
                let mut mixed_owned: Option<Vec<AggrChunk>> = None;
                for idx in self.series_idx_start + 1..=self.series_idx_end {
                    match self.stream_reader.get_streamed_chunks(idx as u64) {
                        Ok(StreamedChunks::Raw(chunks)) => {
                            if let Some(owned) = mixed_owned.as_mut() {
                                owned.reserve(chunks.len());
                                owned.extend(chunks.into_iter().map(raw_into_aggr_chunk));
                            } else {
                                all_raw.reserve(chunks.len());
                                all_raw.extend(chunks);
                            }
                        }
                        Ok(StreamedChunks::Owned(chunks)) => {
                            let owned = mixed_owned.get_or_insert_with(|| {
                                std::mem::take(&mut all_raw)
                                    .into_iter()
                                    .map(raw_into_aggr_chunk)
                                    .collect()
                            });
                            owned.reserve(chunks.len());
                            owned.extend(chunks);
                        }
                        Err(err) => {
                            return new_err_iterator(mimir_storage::series::StorageError::new(err))
                        }
                    }
                }
                if let Some(mut all_chunks) = mixed_owned {
                    if all_chunks.is_empty() {
                        return new_err_iterator(NO_CHUNKS_ERROR);
                    }
                    sort_aggr_chunks_by_min_time(&mut all_chunks);
                    new_block_querier_series_iterator(None, self.labels.clone(), all_chunks)
                } else {
                    if all_raw.is_empty() {
                        return new_err_iterator(NO_CHUNKS_ERROR);
                    }
                    sort_raw_aggr_chunks_by_min_time(&mut all_raw);
                    crate::block::new_block_querier_series_iterator_from_raw(
                        self.labels.clone(),
                        all_raw,
                    )
                }
            }
            StreamedChunks::Owned(mut all_chunks) => {
                for idx in self.series_idx_start + 1..=self.series_idx_end {
                    match self.stream_reader.get_streamed_chunks(idx as u64) {
                        Ok(StreamedChunks::Owned(chunks)) => {
                            all_chunks.reserve(chunks.len());
                            all_chunks.extend(chunks);
                        }
                        Ok(StreamedChunks::Raw(chunks)) => {
                            all_chunks.reserve(chunks.len());
                            all_chunks.extend(chunks.into_iter().map(raw_into_aggr_chunk));
                        }
                        Err(err) => {
                            return new_err_iterator(mimir_storage::series::StorageError::new(err))
                        }
                    }
                }
                if all_chunks.is_empty() {
                    return new_err_iterator(NO_CHUNKS_ERROR);
                }
                sort_aggr_chunks_by_min_time(&mut all_chunks);
                new_block_querier_series_iterator(None, self.labels.clone(), all_chunks)
            }
        }
    }
}

impl Series for BlockStreamingQuerierSeries {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }
    fn iterator(&self) -> Box<dyn SeriesIterator> {
        self.iterator_inner()
    }
}

pub struct BlocksStoreQueryableMetrics {
    pub chunks_total: Counter,
}

impl BlocksStoreQueryableMetrics {
    pub fn new(_compartments: CompartmentsConfig, registry: Option<&Registry>) -> Self {
        let chunks_total = match Counter::new(
            "cortex_querier_query_storegateway_chunks_total",
            "Number of chunks received from store gateways at query time.",
        ) {
            Ok(counter) => counter,
            Err(err) => {
                panic!("invalid metric cortex_querier_query_storegateway_chunks_total: {err}")
            }
        };
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(chunks_total.clone()));
        }
        Self { chunks_total }
    }
}

pub trait StoreGatewayStreamClient: Send {
    /// Returns the next response, or None on EOF.
    fn recv(&mut self) -> Result<Option<SeriesResponse>, StreamError>;

    /// Like recv, but implementations should return promptly once ctx is cancelled.
    fn recv_with_cancel(
        &mut self,
        ctx: &StreamContext,
    ) -> Result<Option<SeriesResponse>, StreamError> {
        if ctx.is_cancelled() {
            return Err(stream_cancelled_error(ctx));
        }
        self.recv()
    }

    /// Raw-frame fast path used by production gRPC clients.
    fn recv_raw(&mut self) -> Result<Option<RawSeriesResponse>, StreamError> {
        match self.recv()? {
            Some(msg) => Ok(Some(RawSeriesResponse::from_decoded(msg))),
            None => Ok(None),
        }
    }

    fn recv_raw_with_cancel(
        &mut self,
        ctx: &StreamContext,
    ) -> Result<Option<RawSeriesResponse>, StreamError> {
        if ctx.is_cancelled() {
            return Err(stream_cancelled_error(ctx));
        }
        match self.recv_with_cancel(ctx)? {
            Some(msg) => Ok(Some(RawSeriesResponse::from_decoded(msg))),
            None => Ok(None),
        }
    }

    fn close_send(&mut self) -> Result<(), StreamError> {
        Ok(())
    }
}

#[derive(Default)]
struct BatchState {
    aborted: bool,
    last_message_bytes: u64,
    chunks_batch: VecDeque<PendingSeriesChunks>,
}

enum PendingSeriesChunks {
    Raw(RawStreamingChunks),
    Owned(mimir_proto::storepb::StreamingChunks),
}

impl PendingSeriesChunks {
    fn series_index(&self) -> u64 {
        match self {
            Self::Raw(chunks) => chunks.series_index,
            Self::Owned(chunks) => chunks.series_index,
        }
    }
}

pub struct StoreGatewayStreamReader {
    ctx: StreamContext,
    client: Mutex<Option<Box<dyn StoreGatewayStreamClient>>>,
    expected_series_count: usize,
    query_limiter: Arc<QueryLimiter>,
    memory_tracker: Arc<MemoryConsumptionTracker>,
    stats: Arc<SafeStats>,
    metrics: Arc<BlocksStoreQueryableMetrics>,
    log: Arc<dyn Logger>,
    started: AtomicBool,
    estimate_tx: Mutex<Option<QueueSender<u64>>>,
    estimate_rx: Mutex<Option<QueueReceiver<u64>>>,
    series_tx: Mutex<Option<QueueSender<RawSeriesResponse>>>,
    series_rx: Mutex<Option<QueueReceiver<RawSeriesResponse>>>,
    error_tx: Mutex<Option<QueueSender<StreamError>>>,
    error_rx: Mutex<Option<QueueReceiver<StreamError>>>,
    batch_state: Mutex<BatchState>,
    refill_lock: Mutex<()>,
    err: Mutex<Option<StreamError>>,
}

impl StoreGatewayStreamReader {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ctx: StreamContext,
        client: Box<dyn StoreGatewayStreamClient>,
        expected_series_count: usize,
        query_limiter: Arc<QueryLimiter>,
        memory_tracker: Arc<MemoryConsumptionTracker>,
        stats: Arc<SafeStats>,
        metrics: Arc<BlocksStoreQueryableMetrics>,
        log: Option<Arc<dyn Logger>>,
    ) -> Arc<Self> {
        let (estimate_tx, estimate_rx) = cancelable_queue(&ctx, 1);
        let (series_tx, series_rx) = cancelable_queue(&ctx, SERIES_QUEUE_CAPACITY);
        let (error_tx, error_rx) = cancelable_queue(&ctx, 1);
        Arc::new(Self {
            ctx,
            client: Mutex::new(Some(client)),
            expected_series_count,
            query_limiter,
            memory_tracker,
            stats,
            metrics,
            log: log.unwrap_or_else(|| Arc::new(NopLogger)),
            started: AtomicBool::new(false),
            estimate_tx: Mutex::new(Some(estimate_tx)),
            estimate_rx: Mutex::new(Some(estimate_rx)),
            series_tx: Mutex::new(Some(series_tx)),
            series_rx: Mutex::new(Some(series_rx)),
            error_tx: Mutex::new(Some(error_tx)),
            error_rx: Mutex::new(Some(error_rx)),
            batch_state: Mutex::new(BatchState::default()),
            refill_lock: Mutex::new(()),
            err: Mutex::new(None),
        })
    }

    pub fn close(&self) {
        let client = self.client.lock().ok().and_then(|mut client| client.take());
        if let Some(mut client) = client {
            if let Err(err) = client.close_send() {
                self.log.log(
                    LogLevel::Warn,
                    &[
                        ("msg", "closing store-gateway client stream failed"),
                        ("err", &err.to_string()),
                    ],
                );
            }
        }
    }

    fn lock_batch(&self) -> Result<MutexGuard<'_, BatchState>, StreamError> {
        self.batch_state
            .lock()
            .map_err(|_| StreamError::new("stream lock poisoned"))
    }

    fn release_charge(&self, bytes: u64) {
        if bytes > 0 {
            self.memory_tracker.decrease_memory_consumption_by_source(
                bytes,
                MemoryConsumptionSource::StoreGatewayChunks,
            );
        }
    }

    pub fn abort(&self) {
        self.ctx.cancel();
        let bytes = {
            let mut state = self
                .batch_state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.aborted = true;
            state.chunks_batch.clear();
            std::mem::take(&mut state.last_message_bytes)
        };
        self.release_charge(bytes);
        self.estimate_tx.lock().ok().and_then(|mut tx| tx.take());
        self.series_tx.lock().ok().and_then(|mut tx| tx.take());
        self.error_tx.lock().ok().and_then(|mut tx| tx.take());
        // A reader blocked in recv() holds the receiver lock; the cancelled worker exits and
        // drops its senders, which wakes that reader up.
        if let Ok(mut rx) = self.estimate_rx.try_lock() {
            rx.take();
        }
        if let Ok(mut rx) = self.series_rx.try_lock() {
            rx.take();
        }
        if let Ok(mut rx) = self.error_rx.try_lock() {
            rx.take();
        }
        self.close();
    }

    pub fn free_buffer(&self) {
        let bytes = {
            let mut state = self
                .batch_state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut state.last_message_bytes)
        };
        self.release_charge(bytes);
    }

    /// Starts the background reader. The spawned thread owns the client and the sending halves
    /// of the channels but not the reader itself, so dropping the reader aborts the stream.
    pub fn start_buffering(&self) {
        if self
            .started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let client = self.client.lock().ok().and_then(|mut client| client.take());
        let estimate_tx = self.estimate_tx.lock().ok().and_then(|mut tx| tx.take());
        let series_tx = self.series_tx.lock().ok().and_then(|mut tx| tx.take());
        let error_tx = self.error_tx.lock().ok().and_then(|mut tx| tx.take());
        let Some(client) = client else {
            return;
        };
        let worker = StreamWorker {
            ctx: self.ctx.clone(),
            client,
            expected_series_count: self.expected_series_count,
            query_limiter: Arc::clone(&self.query_limiter),
            stats: Arc::clone(&self.stats),
            metrics: Arc::clone(&self.metrics),
            log: Arc::clone(&self.log),
            estimate_tx,
            series_tx,
            error_tx,
        };
        // The worker blocks on async gRPC reads; entering the caller's runtime lets it drive
        // them on that runtime instead of building one per frame.
        let runtime = tokio::runtime::Handle::try_current().ok();
        thread::spawn(move || {
            let _entered = runtime.as_ref().map(|runtime| runtime.enter());
            worker.run()
        });
    }

    pub fn estimate_chunk_count(&self) -> usize {
        let guard = self.estimate_rx.lock();
        let Ok(guard) = guard else {
            return 0;
        };
        match guard.as_ref().map(|rx| rx.recv()) {
            Some(RecvOutcome::Value(estimate)) => estimate as usize,
            _ => 0,
        }
    }

    fn cancelled_error(&self) -> StreamError {
        stream_cancelled_error(&self.ctx)
    }

    pub fn get_chunks(&self, series_index: u64) -> Result<Vec<AggrChunk>, StreamError> {
        match self.get_pending_chunks(series_index)? {
            PendingSeriesChunks::Raw(chunks) => {
                Ok(chunks.chunks.into_iter().map(raw_into_aggr_chunk).collect())
            }
            PendingSeriesChunks::Owned(chunks) => Ok(chunks.chunks),
        }
    }

    pub fn get_streamed_chunks(&self, series_index: u64) -> Result<StreamedChunks, StreamError> {
        match self.get_pending_chunks(series_index)? {
            PendingSeriesChunks::Raw(chunks) => Ok(StreamedChunks::Raw(chunks.chunks)),
            PendingSeriesChunks::Owned(chunks) => Ok(StreamedChunks::Owned(chunks.chunks)),
        }
    }

    fn get_pending_chunks(&self, series_index: u64) -> Result<PendingSeriesChunks, StreamError> {
        if let Some(err) = self.err.lock().ok().and_then(|err| err.clone()) {
            return Err(wrap_stream_error(
                format!("attempted to read series at index {series_index} from store-gateway chunks stream, but the stream previously failed and returned an error"),
                err,
            ));
        }
        let result = self.get_pending_chunks_inner(series_index);
        if let Ok(mut stored) = self.err.lock() {
            *stored = result.as_ref().err().cloned();
        }
        result
    }

    fn get_pending_chunks_inner(
        &self,
        series_index: u64,
    ) -> Result<PendingSeriesChunks, StreamError> {
        let chunks = loop {
            let mut state = self.lock_batch()?;
            if state.aborted {
                return Err(self.cancelled_error());
            }
            if let Some(chunks) = state.chunks_batch.pop_front() {
                break chunks;
            }
            drop(state);
            let _refill = self
                .refill_lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let state = self.lock_batch()?;
            if state.aborted {
                return Err(self.cancelled_error());
            }
            let still_empty = state.chunks_batch.is_empty();
            drop(state);
            if still_empty {
                self.read_next_batch(series_index)?;
            }
        };
        let actual_series_index = chunks.series_index();
        if actual_series_index != series_index {
            return Err(StreamError::new(format!(
                "attempted to read series at index {series_index} from store-gateway chunks stream, but the stream has series with index {actual_series_index}"
            )));
        }
        if series_index as usize == self.expected_series_count.saturating_sub(1) {
            let result = match self.error_rx.lock() {
                Ok(rx) => match rx.as_ref().map(|rx| rx.recv()) {
                    Some(RecvOutcome::Value(err)) => Some(err),
                    Some(RecvOutcome::Cancelled) => return Err(self.cancelled_error()),
                    _ => None,
                },
                Err(_) => None,
            };
            if let Some(err) = result {
                return Err(wrap_stream_error(
                    format!("attempted to read series at index {series_index} from store-gateway chunks stream, but the stream has failed"),
                    err,
                ));
            }
        }
        Ok(chunks)
    }

    fn read_next_batch(&self, series_index: u64) -> Result<(), StreamError> {
        self.free_buffer();
        let message = match self.series_rx.lock() {
            Ok(rx) => match rx.as_ref().map(|rx| rx.recv()) {
                Some(RecvOutcome::Value(message)) => Some(message),
                Some(RecvOutcome::Cancelled) => return Err(self.cancelled_error()),
                _ => None,
            },
            Err(_) => None,
        };
        let Some(message) = message else {
            let err = self
                .error_rx
                .lock()
                .ok()
                .and_then(|rx| rx.as_ref().and_then(|rx| rx.try_recv()));
            if let Some(err) = err {
                if err.is_limit() {
                    return Err(err);
                }
                return Err(wrap_stream_error(
                    format!("attempted to read series at index {series_index} from store-gateway chunks stream, but the stream has failed"),
                    err,
                ));
            }
            return Err(StreamError::new(format!(
                "attempted to read series at index {series_index} from store-gateway chunks stream, but the stream has already been exhausted (was expecting {} series)",
                self.expected_series_count
            )));
        };
        let bytes = message.encoded_len() as u64;
        let mut message = message;
        let compat = message.take_compat();
        let mut state = self.lock_batch()?;
        if state.aborted || self.ctx.is_cancelled() {
            return Err(self.cancelled_error());
        }
        self.release_charge(std::mem::take(&mut state.last_message_bytes));
        self.memory_tracker
            .increase_memory_consumption_by_source(
                bytes,
                MemoryConsumptionSource::StoreGatewayChunks,
            )
            .map_err(StreamError::from)?;
        state.last_message_bytes = bytes;
        if let Some(compat) = compat {
            if let Some(mimir_proto::storepb::series_response::Result::StreamingChunks(batch)) =
                compat.result
            {
                state.chunks_batch = batch
                    .series
                    .into_iter()
                    .map(PendingSeriesChunks::Owned)
                    .collect();
            }
        } else if let Some(RawSeriesResult::StreamingChunks(batch)) = message.take_result() {
            state.chunks_batch = batch.into_iter().map(PendingSeriesChunks::Raw).collect();
        }
        Ok(())
    }
}

impl ChunkStreamReader for StoreGatewayStreamReader {
    fn get_chunks(&self, series_index: u64) -> Result<Vec<AggrChunk>, StreamError> {
        StoreGatewayStreamReader::get_chunks(self, series_index)
    }

    fn get_streamed_chunks(&self, series_index: u64) -> Result<StreamedChunks, StreamError> {
        StoreGatewayStreamReader::get_streamed_chunks(self, series_index)
    }
}

impl Drop for StoreGatewayStreamReader {
    fn drop(&mut self) {
        self.abort();
    }
}

struct StreamWorker {
    ctx: StreamContext,
    client: Box<dyn StoreGatewayStreamClient>,
    expected_series_count: usize,
    query_limiter: Arc<QueryLimiter>,
    stats: Arc<SafeStats>,
    metrics: Arc<BlocksStoreQueryableMetrics>,
    log: Arc<dyn Logger>,
    estimate_tx: Option<QueueSender<u64>>,
    series_tx: Option<QueueSender<RawSeriesResponse>>,
    error_tx: Option<QueueSender<StreamError>>,
}

impl StreamWorker {
    fn run(mut self) {
        let result = self.read_stream();
        if let Err(err) = self.client.close_send() {
            self.log.log(
                LogLevel::Warn,
                &[
                    ("msg", "closing store-gateway client stream failed"),
                    ("err", &err.to_string()),
                ],
            );
        }
        let Self {
            client,
            estimate_tx,
            series_tx,
            error_tx,
            ..
        } = self;
        drop(client);
        drop(estimate_tx);
        match result {
            Err(err) => {
                if let Some(tx) = error_tx {
                    tx.send_ignoring_cancel(err);
                }
            }
            Ok(()) => drop(error_tx),
        }
        drop(series_tx);
    }

    fn read_stream(&mut self) -> Result<(), StreamError> {
        let mut total_series = 0usize;
        let mut total_chunks = 0usize;
        let result = self.read_stream_inner(&mut total_series, &mut total_chunks);
        if !matches!(&result, Err(err) if err.is_canceled()) {
            self.metrics.chunks_total.inc_by(total_chunks as f64);
        }
        result
    }

    fn read_stream_inner(
        &mut self,
        total_series: &mut usize,
        total_chunks: &mut usize,
    ) -> Result<(), StreamError> {
        let Some(message) = self.recv_message(*total_series)? else {
            return Ok(());
        };
        let estimate = match message.result() {
            Some(RawSeriesResult::StreamingChunksEstimate(estimate)) => {
                estimate.estimated_chunk_count
            }
            _ => {
                return Err(StreamError::new(format!(
                    "expected to receive chunks estimate, but got message of type {}",
                    raw_message_type(message.result())
                )))
            }
        };
        self.send_estimate(estimate)?;
        loop {
            let Some(message) = self.recv_message(*total_series)? else {
                return Ok(());
            };
            let batch = match message.result() {
                Some(RawSeriesResult::StreamingChunks(batch)) => batch,
                _ => {
                    return Err(StreamError::new(format!(
                        "expected to receive streaming chunks, but got message of type {}",
                        raw_message_type(message.result())
                    )))
                }
            };
            if batch.is_empty() {
                continue;
            }
            *total_series += batch.len();
            if *total_series > self.expected_series_count {
                return Err(StreamError::new(format!(
                    "expected to receive only {} series, but received at least {} series",
                    self.expected_series_count, *total_series
                )));
            }
            let mut chunk_bytes = 0usize;
            let mut num_chunks = 0usize;
            for series in batch {
                num_chunks += series.chunks.len();
                for chunk in &series.chunks {
                    chunk_bytes += mimir_proto::storepb_dec::raw_aggr_chunk_encoded_len(chunk);
                }
            }
            *total_chunks += num_chunks;
            self.query_limiter
                .add_chunks(num_chunks)
                .map_err(StreamError::from)?;
            self.query_limiter
                .add_chunk_bytes(chunk_bytes)
                .map_err(StreamError::from)?;
            self.stats.add_fetched_chunks(num_chunks as u64);
            self.stats.add_fetched_chunk_bytes(chunk_bytes as u64);
            self.send_batch(message)?;
        }
    }

    fn recv_message(
        &mut self,
        total_series: usize,
    ) -> Result<Option<RawSeriesResponse>, StreamError> {
        if self.ctx.is_cancelled() {
            return Err(self.cancelled_error());
        }
        match self.client.recv_raw_with_cancel(&self.ctx) {
            Ok(Some(message)) => Ok(Some(message)),
            Ok(None) => {
                if total_series < self.expected_series_count {
                    Err(StreamError::new(format!(
                        "expected to receive {} series, but got EOF after receiving {} series",
                        self.expected_series_count, total_series
                    )))
                } else {
                    Ok(None)
                }
            }
            Err(err)
                if go_is_context(
                    err.source_error().as_deref().unwrap_or(&err),
                    ContextError::Canceled,
                ) =>
            {
                Err(self.cancelled_error())
            }
            Err(err) => Err(err),
        }
    }

    fn send_estimate(&mut self, estimate: u64) -> Result<(), StreamError> {
        let Some(tx) = self.estimate_tx.take() else {
            return Err(StreamError::new("estimate channel closed"));
        };
        tx.send(estimate).map_err(|_| self.cancelled_error())
    }

    fn send_batch(&self, message: RawSeriesResponse) -> Result<(), StreamError> {
        if self.ctx.is_cancelled() {
            return Err(self.cancelled_error());
        }
        let tx = self
            .series_tx
            .as_ref()
            .ok_or_else(|| StreamError::new("series channel closed"))?;
        tx.send(message).map_err(|_| self.cancelled_error())
    }

    fn cancelled_error(&self) -> StreamError {
        stream_cancelled_error(&self.ctx)
    }
}
fn stream_cancelled_error(ctx: &StreamContext) -> StreamError {
    let source = ctx
        .cause_error()
        .unwrap_or_else(|| Arc::new(ContextError::Canceled));
    StreamError::from_error(Arc::new(WrappedError::from_arc(
        "aborted stream because query was cancelled",
        source,
    )))
}

fn wrap_stream_error(prefix: String, err: StreamError) -> StreamError {
    let source: Arc<dyn std::error::Error + Send + Sync> = Arc::new(err);
    StreamError::from_error(Arc::new(WrappedError::from_arc(prefix, source)))
}

fn raw_message_type(message: Option<&RawSeriesResult>) -> &'static str {
    match message {
        Some(RawSeriesResult::Warning(_)) => "*storepb.SeriesResponse_Warning",
        Some(RawSeriesResult::Stats(_)) => "*storepb.SeriesResponse_Stats",
        Some(RawSeriesResult::StreamingSeries { .. }) => "*storepb.SeriesResponse_StreamingSeries",
        Some(RawSeriesResult::StreamingChunks(_)) => "*storepb.SeriesResponse_StreamingChunks",
        Some(RawSeriesResult::StreamingChunksEstimate(_)) => {
            "*storepb.SeriesResponse_StreamingChunksEstimate"
        }
        Some(RawSeriesResult::ResponseHints(_)) => "*storepb.SeriesResponse_Hints",
        None => "<nil>",
    }
}

fn raw_into_aggr_chunk(chunk: mimir_proto::storepb_dec::RawAggrChunk) -> AggrChunk {
    AggrChunk {
        min_time: chunk.min_time,
        max_time: chunk.max_time,
        raw: mimir_proto::storepb::Chunk {
            r#type: chunk.raw_type,
            data: chunk.data,
        },
    }
}

enum RecvOutcome<T> {
    Value(T),
    Closed,
    Cancelled,
}

const SERIES_QUEUE_CAPACITY: usize = 1;

trait QueueWake: Send + Sync {
    fn wake(&self);
}

struct QueueState<T> {
    items: VecDeque<T>,
    tx_closed: bool,
    rx_closed: bool,
}

struct QueueShared<T> {
    ctx: StreamContext,
    capacity: usize,
    state: Mutex<QueueState<T>>,
    condvar: Condvar,
}

impl<T> QueueShared<T> {
    fn lock(&self) -> MutexGuard<'_, QueueState<T>> {
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }

    fn wait<'a>(&self, guard: MutexGuard<'a, QueueState<T>>) -> MutexGuard<'a, QueueState<T>> {
        self.condvar
            .wait(guard)
            .unwrap_or_else(|err| err.into_inner())
    }
}

impl<T: Send> QueueWake for QueueShared<T> {
    fn wake(&self) {
        // Taking the lock orders this wake after any waiter that already checked the
        // cancellation flag and is about to park.
        drop(self.lock());
        self.condvar.notify_all();
    }
}

struct QueueSender<T> {
    shared: Arc<QueueShared<T>>,
}

struct QueueReceiver<T> {
    shared: Arc<QueueShared<T>>,
}

/// Bounded queue whose blocked senders and receivers wake immediately on close or on
/// cancellation of `ctx`.
fn cancelable_queue<T: Send + 'static>(
    ctx: &StreamContext,
    capacity: usize,
) -> (QueueSender<T>, QueueReceiver<T>) {
    let shared = Arc::new(QueueShared {
        ctx: ctx.clone(),
        capacity,
        state: Mutex::new(QueueState {
            items: VecDeque::new(),
            tx_closed: false,
            rx_closed: false,
        }),
        condvar: Condvar::new(),
    });
    let waker: Arc<dyn QueueWake> = shared.clone();
    {
        let mut wakers = ctx
            .inner
            .wakers
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        wakers.retain(|waker| waker.strong_count() > 0);
        wakers.push(Arc::downgrade(&waker));
    }
    (
        QueueSender {
            shared: Arc::clone(&shared),
        },
        QueueReceiver { shared },
    )
}

impl<T> QueueSender<T> {
    fn push(&self, value: T, cancelable: bool) -> Result<(), T> {
        let shared = &self.shared;
        let mut state = shared.lock();
        loop {
            if (cancelable && shared.ctx.is_cancelled()) || state.rx_closed {
                return Err(value);
            }
            if state.items.len() < shared.capacity {
                state.items.push_back(value);
                drop(state);
                shared.condvar.notify_all();
                return Ok(());
            }
            state = shared.wait(state);
        }
    }

    /// Fails with the value if the context is cancelled or the receiver is gone.
    fn send(&self, value: T) -> Result<(), T> {
        self.push(value, true)
    }

    fn send_ignoring_cancel(&self, value: T) {
        let _ = self.push(value, false);
    }
}

impl<T> Drop for QueueSender<T> {
    fn drop(&mut self) {
        self.shared.lock().tx_closed = true;
        self.shared.condvar.notify_all();
    }
}

impl<T> QueueReceiver<T> {
    fn recv(&self) -> RecvOutcome<T> {
        let shared = &self.shared;
        let mut state = shared.lock();
        loop {
            if let Some(value) = state.items.pop_front() {
                drop(state);
                shared.condvar.notify_all();
                return RecvOutcome::Value(value);
            }
            if state.tx_closed {
                return RecvOutcome::Closed;
            }
            if shared.ctx.is_cancelled() {
                return RecvOutcome::Cancelled;
            }
            state = shared.wait(state);
        }
    }

    fn try_recv(&self) -> Option<T> {
        let value = self.shared.lock().items.pop_front();
        if value.is_some() {
            self.shared.condvar.notify_all();
        }
        value
    }
}

impl<T> Drop for QueueReceiver<T> {
    fn drop(&mut self) {
        let items = {
            let mut state = self.shared.lock();
            state.rx_closed = true;
            std::mem::take(&mut state.items)
        };
        self.shared.condvar.notify_all();
        drop(items);
    }
}

pub struct BlockStreamingQuerierSeriesSet {
    series: Vec<Labels>,
    stream_reader: Arc<dyn ChunkStreamReader>,
    next_series_index: usize,
    current: Option<Arc<dyn Series>>,
    remote_address: String,
}

impl BlockStreamingQuerierSeriesSet {
    pub fn new(series: Vec<Labels>, stream_reader: Arc<dyn ChunkStreamReader>) -> Self {
        Self {
            series,
            stream_reader,
            next_series_index: 0,
            current: None,
            remote_address: String::new(),
        }
    }
    pub fn with_remote_address(mut self, remote_address: impl Into<String>) -> Self {
        self.remote_address = remote_address.into();
        self
    }
}

impl SeriesSet for BlockStreamingQuerierSeriesSet {
    fn next(&mut self) -> bool {
        self.current = None;
        if self.next_series_index >= self.series.len() {
            return false;
        }
        let labels = self.series[self.next_series_index].clone();
        let start = self.next_series_index;
        self.next_series_index += 1;
        while self.next_series_index < self.series.len()
            && self.series[self.next_series_index] == labels
        {
            self.next_series_index += 1;
        }
        self.current = Some(Arc::new(BlockStreamingQuerierSeries {
            labels,
            series_idx_start: start,
            series_idx_end: self.next_series_index - 1,
            stream_reader: Arc::clone(&self.stream_reader),
        }));
        true
    }
    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.current.clone()
    }
    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        None
    }
    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

impl StreamContext {
    pub fn background() -> Self {
        Self::default()
    }

    /// Creates a context that is cancelled when this one is (immediately if it already is).
    pub fn child(&self) -> Self {
        let child = Self::default();
        self.attach_child(&child);
        child
    }

    /// Creates a context cancelled by either `a` or `b`.
    pub fn linked(a: &StreamContext, b: &StreamContext) -> Self {
        let child = a.child();
        b.attach_child(&child);
        child
    }

    /// Tightens this context's deadline to the earliest of its current deadline and `deadline`,
    /// arming expiration for waiters.
    pub fn set_deadline(&self, deadline: std::time::Instant) {
        self.set_deadline_inner(deadline, None, None, 0);
    }

    pub fn set_deadline_with_cause(&self, deadline: std::time::Instant, cause: impl Into<String>) {
        let cause = cause.into();
        self.set_deadline_inner(
            deadline,
            Some(cause.clone()),
            Some(Arc::new(mimir_common::errors::PlainError::new(cause))),
            0,
        );
    }

    pub fn set_deadline_with_cause_and_origin(
        &self,
        deadline: std::time::Instant,
        cause: impl Into<String>,
        origin: u8,
    ) {
        let cause = cause.into();
        self.set_deadline_inner(
            deadline,
            Some(cause.clone()),
            Some(Arc::new(mimir_common::errors::PlainError::new(cause))),
            origin,
        );
    }

    pub fn set_deadline_error(
        &self,
        deadline: std::time::Instant,
        cause: Arc<dyn std::error::Error + Send + Sync>,
        origin: u8,
    ) {
        self.set_deadline_inner(deadline, Some(cause.to_string()), Some(cause), origin);
    }

    fn set_deadline_inner(
        &self,
        deadline: std::time::Instant,
        cause: Option<String>,
        cause_err: Option<Arc<dyn std::error::Error + Send + Sync>>,
        origin: u8,
    ) {
        let mut expired_now = None;
        let mut arm_dl = None;
        {
            let mut state = self.inner.lock_state();
            let tightened = match state.deadline {
                Some(existing) if existing < deadline => false,
                Some(existing) if existing == deadline => {
                    if state.deadline_cause.is_none() && cause.is_some() {
                        state.deadline_cause = cause;
                        state.deadline_cause_err = cause_err;
                        state.deadline_origin = origin;
                    }
                    false
                }
                _ => {
                    state.deadline = Some(deadline);
                    state.deadline_cause = cause;
                    state.deadline_cause_err = cause_err;
                    state.deadline_origin = origin;
                    true
                }
            };
            if !state.is_done() && tightened {
                if now_instant() >= deadline {
                    expired_now = Some((
                        state
                            .deadline_cause
                            .clone()
                            .unwrap_or_else(|| DEADLINE_EXCEEDED.to_string()),
                        state.deadline_cause_err.clone().unwrap_or_else(|| {
                            Arc::new(mimir_common::errors::ContextError::DeadlineExceeded)
                        }),
                        state.deadline_origin,
                    ));
                } else {
                    arm_dl = Some(deadline);
                }
            }
        }
        if let Some((cause, cause_err, origin)) = expired_now {
            self.inner
                .cancel_inner_with_display(cause, cause_err, EndReason::Deadline, origin);
            return;
        }
        if let Some(dl) = arm_dl {
            self.arm_deadline_timer(dl);
            self.inner.notify.notify_waiters();
        }
    }

    fn arm_deadline_timer(&self, deadline: std::time::Instant) {
        let handle = match tokio::runtime::Handle::try_current() {
            Ok(h) => {
                let mut state = self.inner.lock_state();
                if !state.is_done() {
                    state.deadline_runtime = Some(h.clone());
                }
                Some(h)
            }
            Err(_) => self.inner.lock_state().deadline_runtime.clone(),
        };
        if let Some(handle) = handle {
            let weak = Arc::downgrade(&self.inner);
            let jh = handle.spawn(async move {
                if weak
                    .upgrade()
                    .is_none_or(|inner| inner.lock_state().is_done())
                {
                    return;
                }
                tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
                if let Some(inner) = weak.upgrade() {
                    inner.check_deadline();
                }
            });
            let abort = jh.abort_handle();
            let mut state = self.inner.lock_state();
            if state.is_done() || state.deadline != Some(deadline) {
                drop(state);
                abort.abort();
            } else {
                let prev = state.deadline_timer.replace(abort);
                drop(state);
                if let Some(prev) = prev {
                    prev.abort();
                }
            }
        }
    }

    /// Returns a derived context carrying `deadline` (earliest of parent and `deadline`).
    pub fn with_deadline(&self, deadline: std::time::Instant) -> Self {
        let child = self.child();
        child.set_deadline(deadline);
        child
    }

    pub fn with_timeout(&self, timeout: Duration) -> Self {
        self.with_deadline(now_instant() + timeout)
    }

    pub fn deadline(&self) -> Option<std::time::Instant> {
        self.inner.lock_state().deadline
    }

    pub fn deadline_with_cause(&self) -> Option<(std::time::Instant, Option<String>)> {
        let state = self.inner.lock_state();
        state.deadline.map(|dl| (dl, state.deadline_cause.clone()))
    }

    /// Typed form of `deadline_with_cause` (Go `context.Cause` for the deadline).
    pub fn deadline_cause_error(
        &self,
    ) -> Option<(
        std::time::Instant,
        Option<Arc<dyn std::error::Error + Send + Sync>>,
    )> {
        let state = self.inner.lock_state();
        state
            .deadline
            .map(|dl| (dl, state.deadline_cause_err.clone()))
    }

    pub fn remaining_timeout(&self) -> Option<Duration> {
        self.deadline()
            .map(|dl| dl.saturating_duration_since(now_instant()))
    }

    pub fn attach_child(&self, child: &StreamContext) {
        let parent_deadline = {
            let state = self.inner.lock_state();
            state.deadline.map(|dl| {
                (
                    dl,
                    state.deadline_cause.clone(),
                    state.deadline_cause_err.clone(),
                    state.deadline_origin,
                )
            })
        };
        if let Some((parent_dl, parent_cause, parent_cause_err, parent_origin)) = parent_deadline {
            child.set_deadline_inner(parent_dl, parent_cause, parent_cause_err, parent_origin);
        }
        {
            let mut children = self
                .inner
                .children
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            children.retain(|child| child.strong_count() > 0);
            children.push(Arc::downgrade(&child.inner));
        }
        child
            .inner
            .parents
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push(Arc::clone(&self.inner));
        // Checked after registering: a concurrent cancel either sees the child in its list or
        // has already set the flag.
        if self.is_cancelled() {
            let (cause_err, reason, origin) = {
                let state = self.inner.lock_state();
                (
                    state
                        .effective_cause_error()
                        .unwrap_or_else(|| Arc::new(mimir_common::errors::ContextError::Canceled)),
                    state.end_reason().unwrap_or(EndReason::Canceled),
                    state.cancel_origin,
                )
            };
            child.inner.cancel_inner(cause_err, reason, origin);
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.check_deadline();
        self.inner.lock_state().is_done()
    }

    pub fn err(&self) -> Option<mimir_common::errors::ContextError> {
        self.inner.check_deadline();
        self.inner.lock_state().err()
    }

    pub fn cause_error(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        self.inner.check_deadline();
        self.inner.lock_state().effective_cause_error()
    }

    pub fn cause(&self) -> Option<String> {
        self.cause_error().map(|err| err.to_string())
    }

    pub fn cancel_origin(&self) -> Option<u8> {
        self.inner.check_deadline();
        let state = self.inner.lock_state();
        state.is_done().then_some(state.cancel_origin)
    }

    pub fn cancel(&self) {
        self.inner.cancel(
            Arc::new(mimir_common::errors::ContextError::Canceled),
            EndReason::Canceled,
        );
    }

    /// Go `context.WithCancelCause` cancellation with `cancellation.NewErrorf(msg)`.
    pub fn cancel_with(&self, cause: impl Into<String>) {
        self.inner.cancel(
            Arc::new(mimir_common::errors::CancellationError::msg(cause)),
            EndReason::Canceled,
        );
    }

    pub fn cancel_with_error(
        &self,
        cause: Arc<dyn std::error::Error + Send + Sync>,
        reason: EndReason,
    ) {
        self.inner.cancel(cause, reason);
    }

    pub fn cancel_with_origin(&self, cause: impl Into<String>, origin: u8) {
        self.inner.cancel_inner(
            Arc::new(mimir_common::errors::CancellationError::msg(cause)),
            EndReason::Canceled,
            origin,
        );
    }

    /// Completes once the context is cancelled or its deadline expires.
    pub async fn cancelled(&self) {
        loop {
            let notified = self.inner.notify.notified();
            let mut notified = std::pin::pin!(notified);
            notified.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            if let Some(dl) = self.deadline() {
                tokio::select! {
                    _ = notified => {}
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(dl)) => {
                        self.inner.check_deadline();
                        if self.is_cancelled() {
                            return;
                        }
                    }
                }
            } else {
                notified.await;
            }
        }
    }

    pub fn wait_timeout(&self, dur: Duration) -> bool {
        self.inner.check_deadline();
        let guard = self.inner.lock_state();
        if guard.is_done() {
            return true;
        }
        let wait_dur = match guard.deadline {
            Some(dl) => dur.min(dl.saturating_duration_since(now_instant())),
            None => dur,
        };
        if wait_dur.is_zero() && guard.deadline.is_some() {
            drop(guard);
            self.inner.check_deadline();
            return self.is_cancelled();
        }
        let result = self
            .inner
            .condvar
            .wait_timeout_while(guard, wait_dur, |s| !s.is_done());
        drop(result);
        self.is_cancelled()
    }
}

#[cfg(test)]
mod stream_context_deadline_tests {
    use super::*;

    #[tokio::test]
    async fn stream_context_deadline_wakes_cancelled_and_blocking_waiters() {
        let parent = StreamContext::background();
        let child = parent.with_timeout(Duration::from_millis(30));
        let grandchild = child.child();
        assert!(!child.is_cancelled());
        assert!(!parent.is_cancelled());

        tokio::time::timeout(Duration::from_secs(2), grandchild.cancelled())
            .await
            .expect("deadline expiry must wake idle child cancelled() future");
        assert!(grandchild.is_cancelled());
        assert!(child.is_cancelled());
        assert_eq!(
            grandchild.cause().as_deref(),
            Some("context deadline exceeded")
        );
        // Parent was NOT cancelled by child's deadline.
        assert!(!parent.is_cancelled());
        // Later parent cancellation must NOT overwrite the latched deadline cause.
        parent.cancel_with("parent canceled later");
        assert_eq!(
            grandchild.cause().as_deref(),
            Some("context deadline exceeded")
        );

        // Blocking wait_timeout with a much longer timeout wakes at the context deadline.
        let blocking = StreamContext::background().with_timeout(Duration::from_millis(25));
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let canceled = blocking.wait_timeout(Duration::from_secs(30));
            let _ = tx.send((canceled, blocking.cause()));
        });
        let (canceled, cause) = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("blocking wait_timeout must wake on deadline expiry");
        handle.join().unwrap();
        assert!(canceled);
        assert_eq!(cause.as_deref(), Some("context deadline exceeded"));
    }

    #[tokio::test]
    async fn deadline_timer_is_disarmed_on_cancel_drop_and_not_rearmed_for_looser_deadlines() {
        let ctx = StreamContext::background();
        let dl1 = now_instant() + Duration::from_secs(3600);
        ctx.set_deadline(dl1);
        let timer1 = ctx
            .inner
            .lock_state()
            .deadline_timer
            .clone()
            .expect("timer armed for initial deadline");
        assert!(!timer1.is_finished());

        // Looser or equal deadline must NOT replace or spawn a second timer.
        ctx.set_deadline(dl1 + Duration::from_secs(600));
        ctx.set_deadline(dl1);
        assert!(
            !timer1.is_finished(),
            "unchanged effective deadline must keep existing timer"
        );

        // Tighter deadline replaces and aborts the old timer.
        let dl2 = now_instant() + Duration::from_secs(1800);
        ctx.set_deadline(dl2);
        tokio::task::yield_now().await;
        assert!(
            timer1.is_finished(),
            "tightening deadline must abort old timer"
        );
        let timer2 = ctx
            .inner
            .lock_state()
            .deadline_timer
            .clone()
            .expect("new timer armed for tighter deadline");
        assert!(!timer2.is_finished());

        // Canceling aborts the active timer immediately.
        ctx.cancel();
        tokio::task::yield_now().await;
        assert!(
            timer2.is_finished(),
            "cancel must abort active deadline timer"
        );
        assert!(ctx.inner.lock_state().deadline_timer.is_none());

        // Dropping the last handle to a bounded context aborts its timer immediately.
        let timer_drop = {
            let scoped = StreamContext::background();
            scoped.set_deadline(now_instant() + Duration::from_secs(3600));
            let handle = scoped
                .inner
                .lock_state()
                .deadline_timer
                .clone()
                .expect("timer armed");
            handle
        };
        tokio::task::yield_now().await;
        assert!(
            timer_drop.is_finished(),
            "dropping StreamContext must abort its timer"
        );
    }

    #[test]
    fn child_inherits_and_observes_custom_deadline_cause_without_tokio_runtime() {
        // Run completely outside any Tokio runtime so only synchronous check_deadline observes expiry.
        let parent = StreamContext::background();
        let soon = std::time::Instant::now() + Duration::from_millis(25);
        parent.set_deadline_with_cause_and_origin(
            soon,
            "context deadline exceeded: query timed out",
            1,
        );

        let child = parent.child();
        // Applying a looser deadline to the child must preserve the parent's winning cause & origin.
        child.set_deadline(soon + Duration::from_secs(10));
        assert_eq!(child.deadline(), Some(soon));

        // Let the child observe expiry BEFORE parent.is_cancelled() is ever polled.
        std::thread::sleep(Duration::from_millis(40));
        assert!(child.is_cancelled());
        assert_eq!(
            child.cause().as_deref(),
            Some("context deadline exceeded: query timed out")
        );
        assert_eq!(child.cancel_origin(), Some(1));

        // Applying a tighter deadline with a different cause replaces the winning cause.
        let parent2 = StreamContext::background();
        let far = std::time::Instant::now() + Duration::from_secs(60);
        parent2.set_deadline_with_cause_and_origin(far, "parent custom cause", 2);
        let child2 = parent2.child();
        let tight = std::time::Instant::now() + Duration::from_millis(20);
        child2.set_deadline_with_cause_and_origin(tight, "child tighter cause", 3);
        assert_eq!(child2.deadline(), Some(tight));
        std::thread::sleep(Duration::from_millis(35));
        assert!(child2.is_cancelled());
        assert_eq!(child2.cause().as_deref(), Some("child tighter cause"));
        assert_eq!(child2.cancel_origin(), Some(3));
    }

    #[tokio::test]
    async fn tightening_deadline_off_runtime_still_wakes_parked_waiter() {
        // Case 1: Initially unbounded waiter parked on Notify -> deadline armed on-runtime ->
        // tightened to an earlier deadline from a plain OS thread (no Tokio runtime).
        let ctx = StreamContext::background();
        let waiter_ctx = ctx.clone();
        let waiter = tokio::spawn(async move {
            waiter_ctx.cancelled().await;
        });
        tokio::task::yield_now().await;

        ctx.set_deadline(now_instant() + Duration::from_secs(60));
        let off_rt_ctx = ctx.clone();
        std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            off_rt_ctx.set_deadline(std::time::Instant::now() + Duration::from_millis(25));
        })
        .join()
        .unwrap();

        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("parked waiter must wake at tightened off-runtime deadline")
            .unwrap();
        assert!(ctx.is_cancelled());
        assert_eq!(ctx.cause().as_deref(), Some(DEADLINE_EXCEEDED));

        // Case 2: Unbounded waiter parked on Notify -> deadline set directly from plain OS thread
        // with no prior runtime handle captured.
        let ctx2 = StreamContext::background();
        let waiter_ctx2 = ctx2.clone();
        let waiter2 = tokio::spawn(async move {
            waiter_ctx2.cancelled().await;
        });
        tokio::task::yield_now().await;

        let off_rt_ctx2 = ctx2.clone();
        std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            off_rt_ctx2.set_deadline(std::time::Instant::now() + Duration::from_millis(25));
        })
        .join()
        .unwrap();

        tokio::time::timeout(Duration::from_secs(2), waiter2)
            .await
            .expect("parked waiter must re-arm when deadline is set off-runtime")
            .unwrap();
        assert!(ctx2.is_cancelled());
        assert_eq!(ctx2.cause().as_deref(), Some(DEADLINE_EXCEEDED));
    }
}
