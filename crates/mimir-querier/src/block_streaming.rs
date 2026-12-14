//! Store-gateway chunk streaming for block queries.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/block_streaming.go

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::thread;
use std::time::Duration;

use mimir_common::logging::{LogLevel, Logger};
use mimir_config::CompartmentsConfig;
use mimir_proto::client::streaming::{
    LimitError, MemoryConsumptionSource, MemoryConsumptionTracker, QueryLimiter,
};
use mimir_proto::storepb::{series_response, AggrChunk, SeriesResponse};
use mimir_storage::series::{
    new_err_iterator, Annotations, Labels, Series, SeriesIterator, SeriesSet,
};
use prometheus::{Counter, Registry};
use prost::Message as _;

use crate::block::new_block_querier_series_iterator;
use crate::stats::SafeStats;

pub const NO_CHUNKS_ERROR: &str = "no chunks";
const CANCELLED: &str = "context canceled";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamErrorKind {
    Canceled,
    Limit,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamError {
    message: String,
    kind: StreamErrorKind,
}

impl StreamError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: StreamErrorKind::Other,
        }
    }
    pub fn canceled(cause: impl Into<String>) -> Self {
        Self {
            message: cause.into(),
            kind: StreamErrorKind::Canceled,
        }
    }
    pub fn is_limit(&self) -> bool {
        self.kind == StreamErrorKind::Limit
    }
    pub fn is_canceled(&self) -> bool {
        self.kind == StreamErrorKind::Canceled
    }
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for StreamError {}

impl From<LimitError> for StreamError {
    fn from(value: LimitError) -> Self {
        Self {
            message: value.to_string(),
            kind: StreamErrorKind::Limit,
        }
    }
}

#[derive(Default)]
struct ContextState {
    canceled: bool,
    cause: Option<String>,
}

struct ContextShared {
    state: Mutex<ContextState>,
    condvar: std::sync::Condvar,
    notify: tokio::sync::Notify,
    children: Mutex<Vec<Weak<ContextShared>>>,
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
            parents: Mutex::new(Vec::new()),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, ContextState> {
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }

    fn cancel(&self, cause: String) {
        let first = {
            let mut state = self.lock_state();
            let first = !state.canceled;
            if first {
                state.cause = Some(cause.clone());
                state.canceled = true;
            }
            first
        };
        self.condvar.notify_all();
        self.notify.notify_waiters();
        if first {
            let children = std::mem::take(
                &mut *self.children.lock().unwrap_or_else(|err| err.into_inner()),
            );
            for child in children.iter().filter_map(Weak::upgrade) {
                child.cancel(cause.clone());
            }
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

pub trait ChunkStreamReader: Send + Sync {
    fn get_chunks(&self, series_index: u64) -> Result<Vec<AggrChunk>, StreamError>;
}

pub struct BlockStreamingQuerierSeries {
    labels: Labels,
    series_idx_start: usize,
    series_idx_end: usize,
    stream_reader: Arc<dyn ChunkStreamReader>,
}

impl BlockStreamingQuerierSeries {
    pub fn labels(&self) -> Labels {
        self.labels.clone()
    }
    fn iterator_inner(&self) -> Box<dyn SeriesIterator> {
        let mut all_chunks = Vec::new();
        for idx in self.series_idx_start..=self.series_idx_end {
            match self.stream_reader.get_chunks(idx as u64) {
                Ok(chunks) => all_chunks.extend(chunks),
                Err(err) => return new_err_iterator(err.to_string()),
            }
        }
        if all_chunks.is_empty() {
            return new_err_iterator(NO_CHUNKS_ERROR);
        }
        all_chunks.sort_by_key(|chunk| chunk.min_time);
        new_block_querier_series_iterator(None, self.labels.clone(), all_chunks)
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
    /// Like `recv`, but implementations should return promptly once `ctx` is cancelled.
    /// The default only checks for cancellation before blocking in `recv`.
    fn recv_with_cancel(
        &mut self,
        ctx: &StreamContext,
    ) -> Result<Option<SeriesResponse>, StreamError> {
        if ctx.is_cancelled() {
            return Err(StreamError::canceled(format!(
                "aborted stream because query was cancelled: {}",
                ctx.cause().unwrap_or_else(|| CANCELLED.to_string())
            )));
        }
        self.recv()
    }
    fn close_send(&mut self) -> Result<(), StreamError> {
        Ok(())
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
    estimate_tx: Mutex<Option<std::sync::mpsc::SyncSender<u64>>>,
    estimate_rx: Mutex<Option<std::sync::mpsc::Receiver<u64>>>,
    series_tx: Mutex<Option<std::sync::mpsc::SyncSender<SeriesResponse>>>,
    series_rx: Mutex<Option<std::sync::mpsc::Receiver<SeriesResponse>>>,
    error_tx: Mutex<Option<std::sync::mpsc::SyncSender<StreamError>>>,
    error_rx: Mutex<Option<std::sync::mpsc::Receiver<StreamError>>>,
    last_message: Mutex<Option<SeriesResponse>>,
    chunks_batch: Mutex<VecDeque<mimir_proto::storepb::StreamingChunks>>,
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
        let (estimate_tx, estimate_rx) = std::sync::mpsc::sync_channel(1);
        let (series_tx, series_rx) = std::sync::mpsc::sync_channel(1);
        let (error_tx, error_rx) = std::sync::mpsc::sync_channel(1);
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
            last_message: Mutex::new(None),
            chunks_batch: Mutex::new(VecDeque::new()),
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

    pub fn abort(&self) {
        self.ctx.cancel();
        self.free_buffer();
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
        let message = self
            .last_message
            .lock()
            .ok()
            .and_then(|mut message| message.take());
        if let Some(message) = message {
            self.memory_tracker.decrease_memory_consumption_by_source(
                message.encoded_len() as u64,
                MemoryConsumptionSource::StoreGatewayChunks,
            );
        }
    }

    fn set_last_message(&self, message: SeriesResponse) -> Result<(), StreamError> {
        let mut last = self
            .last_message
            .lock()
            .map_err(|_| StreamError::new("stream lock poisoned"))?;
        if last.is_some() {
            return Err(StreamError::new(
                "must call FreeBuffer() before storing the next message - this indicates a bug",
            ));
        }
        let bytes = message.encoded_len() as u64;
        self.memory_tracker
            .increase_memory_consumption_by_source(
                bytes,
                MemoryConsumptionSource::StoreGatewayChunks,
            )
            .map_err(StreamError::from)?;
        *last = Some(message);
        Ok(())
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
        match guard
            .as_ref()
            .map(|rx| recv_with_cancel(rx, &self.ctx))
        {
            Some(RecvOutcome::Value(estimate)) => estimate as usize,
            _ => 0,
        }
    }

    fn cancelled_error(&self) -> StreamError {
        StreamError::canceled(format!(
            "aborted stream because query was cancelled: {}",
            self.ctx.cause().unwrap_or_else(|| CANCELLED.to_string())
        ))
    }

    pub fn get_chunks(&self, series_index: u64) -> Result<Vec<AggrChunk>, StreamError> {
        if let Some(err) = self.err.lock().ok().and_then(|err| err.clone()) {
            return Err(StreamError {
                message: format!("attempted to read series at index {series_index} from store-gateway chunks stream, but the stream previously failed and returned an error: {err}"),
                kind: err.kind,
            });
        }
        let result = self.get_chunks_inner(series_index);
        if let Ok(mut stored) = self.err.lock() {
            *stored = result.as_ref().err().cloned();
        }
        result
    }

    fn get_chunks_inner(&self, series_index: u64) -> Result<Vec<AggrChunk>, StreamError> {
        let mut batch = self
            .chunks_batch
            .lock()
            .map_err(|_| StreamError::new("stream lock poisoned"))?;
        if batch.is_empty() {
            drop(batch);
            self.read_next_batch(series_index)?;
            batch = self
                .chunks_batch
                .lock()
                .map_err(|_| StreamError::new("stream lock poisoned"))?;
        }
        let chunks = batch.pop_front().unwrap_or_default();
        drop(batch);
        if chunks.series_index != series_index {
            return Err(StreamError::new(format!(
                "attempted to read series at index {series_index} from store-gateway chunks stream, but the stream has series with index {}",
                chunks.series_index
            )));
        }
        if series_index as usize == self.expected_series_count.saturating_sub(1) {
            let result = match self.error_rx.lock() {
                Ok(rx) => match rx.as_ref().map(|rx| recv_with_cancel(rx, &self.ctx)) {
                    Some(RecvOutcome::Value(err)) => Some(err),
                    Some(RecvOutcome::Cancelled) => return Err(self.cancelled_error()),
                    _ => None,
                },
                Err(_) => None,
            };
            if let Some(err) = result {
                return Err(StreamError {
                    message: format!("attempted to read series at index {series_index} from store-gateway chunks stream, but the stream has failed: {err}"),
                    kind: err.kind,
                });
            }
        }
        Ok(chunks.chunks)
    }

    fn read_next_batch(&self, series_index: u64) -> Result<(), StreamError> {
        self.free_buffer();
        let message = match self.series_rx.lock() {
            Ok(rx) => match rx.as_ref().map(|rx| recv_with_cancel(rx, &self.ctx)) {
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
                .and_then(|rx| rx.as_ref().and_then(|rx| rx.try_recv().ok()));
            if let Some(err) = err {
                if err.is_limit() {
                    return Err(err);
                }
                return Err(StreamError {
                    message: format!("attempted to read series at index {series_index} from store-gateway chunks stream, but the stream has failed: {err}"),
                    kind: err.kind,
                });
            }
            return Err(StreamError::new(format!(
                "attempted to read series at index {series_index} from store-gateway chunks stream, but the stream has already been exhausted (was expecting {} series)",
                self.expected_series_count
            )));
        };
        self.set_last_message(message)?;
        let mut batch = self
            .chunks_batch
            .lock()
            .map_err(|_| StreamError::new("stream lock poisoned"))?;
        let last = self
            .last_message
            .lock()
            .map_err(|_| StreamError::new("stream lock poisoned"))?;
        if let Some(series) = last.as_ref().and_then(|message| match &message.result {
            Some(series_response::Result::StreamingChunks(batch)) => Some(batch.series.clone()),
            _ => None,
        }) {
            *batch = series.into();
        }
        Ok(())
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
    estimate_tx: Option<std::sync::mpsc::SyncSender<u64>>,
    series_tx: Option<std::sync::mpsc::SyncSender<SeriesResponse>>,
    error_tx: Option<std::sync::mpsc::SyncSender<StreamError>>,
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
                    let _ = tx.send(err);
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
        let estimate = match &message.result {
            Some(series_response::Result::StreamingChunksEstimate(estimate)) => {
                estimate.estimated_chunk_count
            }
            _ => {
                return Err(StreamError::new(format!(
                    "expected to receive chunks estimate, but got message of type {}",
                    message_type(&message)
                )))
            }
        };
        self.send_estimate(estimate)?;
        loop {
            let Some(message) = self.recv_message(*total_series)? else {
                return Ok(());
            };
            let batch = match &message.result {
                Some(series_response::Result::StreamingChunks(batch)) => batch.clone(),
                _ => {
                    return Err(StreamError::new(format!(
                        "expected to receive streaming chunks, but got message of type {}",
                        message_type(&message)
                    )))
                }
            };
            if batch.series.is_empty() {
                continue;
            }
            *total_series += batch.series.len();
            if *total_series > self.expected_series_count {
                return Err(StreamError::new(format!(
                    "expected to receive only {} series, but received at least {} series",
                    self.expected_series_count, *total_series
                )));
            }
            let mut chunk_bytes = 0usize;
            let mut num_chunks = 0usize;
            for series in &batch.series {
                num_chunks += series.chunks.len();
                for chunk in &series.chunks {
                    chunk_bytes += chunk.encoded_len();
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
    ) -> Result<Option<SeriesResponse>, StreamError> {
        if self.ctx.is_cancelled() {
            return Err(self.cancelled_error());
        }
        match self.client.recv_with_cancel(&self.ctx) {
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
            Err(err) if err.is_canceled() => Err(StreamError {
                message: format!(
                    "aborted stream because query was cancelled: {}",
                    self.ctx.cause().unwrap_or_else(|| CANCELLED.to_string())
                ),
                kind: StreamErrorKind::Canceled,
            }),
            Err(err) => Err(err),
        }
    }

    fn send_estimate(&mut self, estimate: u64) -> Result<(), StreamError> {
        let Some(tx) = self.estimate_tx.take() else {
            return Err(StreamError::new("estimate channel closed"));
        };
        send_with_cancel(&tx, &self.ctx, estimate).map_err(|_| {
            StreamError::canceled(format!(
                "aborted stream because query was cancelled: {}",
                self.ctx.cause().unwrap_or_else(|| CANCELLED.to_string())
            ))
        })
    }

    fn send_batch(&self, message: SeriesResponse) -> Result<(), StreamError> {
        if self.ctx.is_cancelled() {
            return Err(self.cancelled_error());
        }
        let tx = self
            .series_tx
            .as_ref()
            .ok_or_else(|| StreamError::new("series channel closed"))?;
        send_with_cancel(tx, &self.ctx, message).map_err(|_| self.cancelled_error())
    }

    fn cancelled_error(&self) -> StreamError {
        StreamError::canceled(format!(
            "aborted stream because query was cancelled: {}",
            self.ctx.cause().unwrap_or_else(|| CANCELLED.to_string())
        ))
    }
}
fn message_type(message: &SeriesResponse) -> &'static str {
    match message.result {
        Some(series_response::Result::Warning(_)) => "*storepb.SeriesResponse_Warning",
        Some(series_response::Result::Stats(_)) => "*storepb.SeriesResponse_Stats",
        Some(series_response::Result::StreamingSeries(_)) => {
            "*storepb.SeriesResponse_StreamingSeries"
        }
        Some(series_response::Result::StreamingChunks(_)) => {
            "*storepb.SeriesResponse_StreamingChunks"
        }
        Some(series_response::Result::StreamingChunksEstimate(_)) => {
            "*storepb.SeriesResponse_StreamingChunksEstimate"
        }
        Some(series_response::Result::ResponseHints(_)) => "*storepb.SeriesResponse_Hints",
        None => "<nil>",
    }
}

enum RecvOutcome<T> {
    Value(T),
    Closed,
    Cancelled,
}

const RECV_CANCEL_POLL: Duration = Duration::from_millis(20);

/// Blocks on `rx` but wakes up every tick to notice a cancelled query.
fn recv_with_cancel<T>(rx: &std::sync::mpsc::Receiver<T>, ctx: &StreamContext) -> RecvOutcome<T> {
    loop {
        match rx.recv_timeout(RECV_CANCEL_POLL) {
            Ok(value) => return RecvOutcome::Value(value),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return RecvOutcome::Closed,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                if ctx.is_cancelled() {
                    return RecvOutcome::Cancelled;
                }
            }
        }
    }
}

fn send_with_cancel<T>(
    tx: &std::sync::mpsc::SyncSender<T>,
    ctx: &StreamContext,
    mut value: T,
) -> Result<(), T> {
    loop {
        if ctx.is_cancelled() {
            return Err(value);
        }
        match tx.try_send(value) {
            Ok(()) => return Ok(()),
            Err(std::sync::mpsc::TrySendError::Full(returned)) => {
                value = returned;
                if ctx.wait_timeout(Duration::from_millis(1)) {
                    return Err(value);
                }
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(returned)) => return Err(returned),
        }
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
    fn err(&self) -> Option<String> {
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

    /// Makes `child` cancelled whenever this context is cancelled.
    pub fn attach_child(&self, child: &StreamContext) {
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
            child.cancel_with(self.cause().unwrap_or_else(|| CANCELLED.to_string()));
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.lock_state().canceled
    }

    pub fn cause(&self) -> Option<String> {
        let state = self.inner.lock_state();
        state
            .cause
            .clone()
            .or_else(|| state.canceled.then(|| CANCELLED.to_string()))
    }

    pub fn cancel(&self) {
        self.cancel_with(CANCELLED);
    }

    pub fn cancel_with(&self, cause: impl Into<String>) {
        self.inner.cancel(cause.into());
    }

    /// Completes once the context is cancelled.
    pub async fn cancelled(&self) {
        loop {
            let notified = self.inner.notify.notified();
            let mut notified = std::pin::pin!(notified);
            notified.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }

    pub fn wait_timeout(&self, dur: Duration) -> bool {
        let guard = self.inner.lock_state();
        if guard.canceled {
            return true;
        }
        match self
            .inner
            .condvar
            .wait_timeout_while(guard, dur, |s| !s.canceled)
        {
            Ok((state, _)) => state.canceled,
            Err(_) => true,
        }
    }
}
