//! Kafka ingest_storage integration for the ingester.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/ingester/ingester.go (ingest_storage init)
//! - github.com/grafana/mimir/pkg/storage/ingest/util.go (IngesterPartitionID)

use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use mimir_common::native_histogram::Histogram as NativeHistogram;
use mimir_common::thread_pool::ScopedWorkerPool;
use mimir_config::KafkaConfig;
use mimir_proto::cortexpb::{self, ErrorCause};
use mimir_proto::ringpb::PartitionRingDesc;
use mimir_proto::zerocopy::{
    decode_rw2_stream_with_limit, BorrowedMetadata, DecodeError, DecodeOptions, Rw2ResolvedScratch,
    WriteRequestScratch, DEFAULT_MAX_RW2_LABEL_BYTES,
};
use mimir_ring::partition_ring::PartitionRingWatcherDelegate;
use mimir_storage::ingest::version::{deserialize_record_content, parse_record_version};
use mimir_storage::ingest::{
    write_compartment_configs, ErrorSampler as StorageErrorSampler, FetchedRecord, LogPolicy,
    MultiClusterPartitionReader, PartitionOffsets, PreCommitNotifier, PushErrorHandler,
    PusherConsumerMetrics, PusherError, ReaderError, ReaderState, RecordBatchConsumer,
    SingleClusterPartitionReader, READ_COMPARTMENT_ID_PLACEHOLDER,
};
use mimir_tsdb::labels::append_stringlabel_pair;
use parking_lot::Mutex;
use smallvec::SmallVec;
use tracing::{error, info};
use xxhash_rust::xxh64::xxh64;

use crate::errors::IngesterError;
use crate::ingester::Ingester;
use crate::push::{
    convert_borrowed_exemplar, convert_borrowed_histogram, fast_utf8_str, ConvertedHistogram,
    PrehashedSeriesItem,
};

/// Parses the numeric partition ID suffix from `ingester_id` (e.g. `"ingester-zone-a-2"` -> `2`).
pub use mimir_storage::ingest::ingester_partition_id as ingester_partition_id_from_instance_id;

pub enum IngestReaderHandle {
    Single(Arc<SingleClusterPartitionReader>),
    Multi(Arc<MultiClusterPartitionReader>),
}

impl IngestReaderHandle {
    pub fn last_seen_offsets(&self) -> PartitionOffsets {
        match self {
            Self::Single(r) => r.last_seen_offsets(),
            Self::Multi(r) => r.last_seen_offsets(),
        }
    }

    pub async fn wait_read_consistency_until_offsets(
        &self,
        offsets: &PartitionOffsets,
        timeout: Duration,
    ) -> Result<(), ReaderError> {
        match self {
            Self::Single(r) => {
                r.wait_read_consistency_until_offsets(offsets, timeout)
                    .await
            }
            Self::Multi(r) => {
                r.wait_read_consistency_until_offsets(offsets, timeout)
                    .await
            }
        }
    }

    pub async fn wait_read_consistency_until_last_produced_offset(
        &self,
        timeout: Duration,
    ) -> Result<(), ReaderError> {
        match self {
            Self::Single(r) => {
                r.wait_read_consistency_until_last_produced_offset(timeout)
                    .await
            }
            Self::Multi(r) => {
                r.wait_read_consistency_until_last_produced_offset(timeout)
                    .await
            }
        }
    }

    pub fn state(&self) -> ReaderState {
        match self {
            Self::Single(r) => r.state(),
            Self::Multi(r) => r.state(),
        }
    }

    pub fn enforce_read_max_delay(&self, max_delay: Duration) -> Result<(), ReaderError> {
        match self {
            Self::Single(r) => r.enforce_read_max_delay(max_delay),
            Self::Multi(r) => r.enforce_read_max_delay(max_delay),
        }
    }

    pub async fn start(&self) -> Result<(), ReaderError> {
        match self {
            Self::Single(r) => r.start().await,
            Self::Multi(r) => r.start().await,
        }
    }

    pub async fn stop(&self) {
        match self {
            Self::Single(r) => r.stop().await,
            Self::Multi(r) => r.stop().await,
        }
    }
}

/// Adapts [`Ingester`] into [`PreCommitNotifier`].
pub struct IngesterStorageAdapter(pub Arc<Ingester>);

pub fn ingester_err_to_pusher_err(err: IngesterError) -> PusherError {
    let cause = err.has_ingester_error_details().then(|| err.error_cause());
    let grpc_code = match cause {
        Some(ErrorCause::BadData) => "InvalidArgument",
        Some(ErrorCause::TenantLimit) => "FailedPrecondition",
        Some(ErrorCause::ServiceUnavailable)
        | Some(ErrorCause::InstanceLimit)
        | Some(ErrorCause::CircuitBreakerOpen) => "Unavailable",
        Some(ErrorCause::MethodNotAllowed) => "Unimplemented",
        _ => "Internal",
    };
    let log_policy = if err.is_do_not_log() {
        Some(LogPolicy::DoNotLog)
    } else if err.is_optional_logging() {
        Some(LogPolicy::Sampled {
            should_log: err.should_log_error(),
            reason: err.sampling_reason().unwrap_or_default(),
        })
    } else {
        None
    };
    PusherError {
        message: err.to_string(),
        cause,
        grpc_code: Some(grpc_code.to_string()),
        log_policy,
    }
}

impl PreCommitNotifier for IngesterStorageAdapter {
    fn notify_pre_commit(&self) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        // The fsyncs are blocking: run them on the blocking pool, not on the reader task.
        let ingester = Arc::clone(&self.0);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || ingester.notify_pre_commit())
                .await
                .map_err(|e| format!("fsync task failed: {e}"))?
                .map_err(|e| e.to_string())
        })
    }
}

#[inline]
fn checked_arena_u32(val: usize) -> Option<u32> {
    u32::try_from(val).ok()
}

#[derive(Clone, Copy)]
struct ShardSeriesItem {
    record_offset: i64,
    prom_hash: u64,
    created_timestamp: i64,
    min_ts: i64,
    rec_seq: u32,
    tenant_idx: u32,
    trace_id_idx: u32,
    source: i32,
    label_bytes_start: u32,
    label_bytes_len: u32,
    raw_label_bytes_start: u32,
    raw_label_bytes_len: u32,
    samples_start: u32,
    samples_len: u32,
    histograms_start: u32,
    histograms_len: u32,
    exemplars_start: u32,
    exemplars_len: u32,
    worker_idx: u16,
    skip_label_validation: bool,
    labels_sorted_unique: bool,
    bad_utf8: bool,
}

/// Metric metadata entry stashed during Phase A; strings live in `MetadataStash::bytes`.
#[derive(Clone, Copy)]
struct ShardMetadataItem {
    worker_idx: u16,
    rec_seq: u32,
    tenant_idx: u32,
    source: cortexpb::write_request::SourceEnum,
    record_offset: i64,
    metric_type: i32,
    trace_id_idx: u32,
    /// `[name_start, help_start, unit_start, unit_end)` offsets into `MetadataStash::bytes`.
    bounds: [usize; 4],
}

struct TrackedBufferGuard(mimir_proto::ref_leaks::TrackedBuffer);

impl Drop for TrackedBufferGuard {
    fn drop(&mut self) {
        self.0.free();
    }
}

// Kafka fetch limits are on compressed bytes. Bound the uncompressed input and
// the decoded working set separately: RW2 symbols can expand many times over.
struct ReplayLimits {
    payload_bytes: usize,
    decoded_bytes: usize,
    single_rw2_label_bytes: usize,
}

const REPLAY_LIMITS: ReplayLimits = ReplayLimits {
    payload_bytes: 8 << 20,
    decoded_bytes: 64 << 20,
    single_rw2_label_bytes: DEFAULT_MAX_RW2_LABEL_BYTES,
};

// These are admission budgets, not RSS limits. Allow for allocator growth,
// scratch, WAL, the queued fetch and concurrent queries. A single record is
// indivisible; don't turn temporary pressure into a permanent offset stall.
fn replay_limits_for_memory(max: usize, current: usize) -> ReplayLimits {
    let decoded_bytes = (max / 32)
        .min(max.saturating_sub(current) / 8)
        .clamp(1 << 20, REPLAY_LIMITS.decoded_bytes);
    ReplayLimits {
        decoded_bytes,
        payload_bytes: REPLAY_LIMITS.payload_bytes.min(decoded_bytes),
        ..REPLAY_LIMITS
    }
}

fn replay_limits() -> ReplayLimits {
    // Container-local cgroup v2 files also reflect in-place resizes. Read
    // once per fetched page. Unrestricted and non-Linux hosts retain the
    // same fixed upper budgets, not an unbounded allocation path.
    #[cfg(target_os = "linux")]
    {
        let read = |path| {
            std::fs::read_to_string(path)
                .ok()?
                .trim()
                .parse::<usize>()
                .ok()
        };
        if let Some(max) = read("/sys/fs/cgroup/memory.max") {
            let current = read("/sys/fs/cgroup/memory.current").unwrap_or(0);
            return replay_limits_for_memory(max, current);
        }
    }
    REPLAY_LIMITS
}

enum BatchOutcome {
    Consumed,
    Split,
}

struct WorkerArena {
    wr_scratch: WriteRequestScratch,
    rw2_resolved: Rw2ResolvedScratch,
    label_bytes_arena: Vec<u8>,
    samples_arena: Vec<cortexpb::Sample>,
    histograms_buckets: Vec<Mutex<Vec<ConvertedHistogram>>>,
    exemplars_arena: Vec<crate::push::ConvertedExemplarResult>,
    shard_buckets: Vec<Vec<ShardSeriesItem>>,
    metadata: MetadataStash,
    trace_ids: Vec<String>,
    /// `(rec_seq, record_offset, tenant_idx, is_empty)` for records whose tenant key is empty/invalid.
    tenant_key_errors: Vec<(u32, i64, u32, bool)>,
    /// `(tenant_idx, norm_source)` pairs for every validly decoded record in Phase A.
    decoded_pushers: Vec<(u32, i32)>,
    /// `(rec_seq, worker_idx, record_offset, tenant_idx, norm_source, trace_id_idx)` for valid empty records in sequential mode.
    seq_empty_records: Vec<(u32, u16, i64, u32, i32, u32)>,
    tracked_buffers: Vec<TrackedBufferGuard>,
    total_series: usize,
}

#[inline]
fn try_append_stringlabel_pair(buf: &mut Vec<u8>, name: &[u8], value: &[u8]) -> Result<(), String> {
    if name.len() >= (1 << 24) || value.len() >= (1 << 24) {
        return Err("label string exceeds 16 MiB stringlabels limit".to_string());
    }
    append_stringlabel_pair(buf, name, value);
    Ok(())
}

/// Per-worker metric metadata copied out of the records during Phase A, bucketed by shard.
struct MetadataStash {
    bytes: Vec<u8>,
    buckets: Vec<Vec<ShardMetadataItem>>,
    total: usize,
}

impl MetadataStash {
    fn new(num_shards: usize) -> Self {
        Self {
            bytes: Vec::new(),
            buckets: (0..num_shards).map(|_| Vec::new()).collect(),
            total: 0,
        }
    }

    fn reset_for(&mut self, num_shards: usize) {
        self.clear();
        if self.buckets.len() < num_shards {
            self.buckets.resize_with(num_shards, Vec::new);
        }
    }

    fn clear(&mut self) {
        self.bytes.clear();
        if self.bytes.capacity() > 4 * 1024 * 1024 {
            self.bytes.shrink_to(256 * 1024);
        }
        for b in &mut self.buckets {
            b.clear();
            if b.capacity() > 16 * 1024 {
                b.shrink_to(1024);
            }
        }
        self.total = 0;
    }

    /// Copies the metadata of one record, distributing entries round-robin across `spread`
    /// consecutive shards (the tenant's Go `idealShardsFor`) like Go
    /// `parallelStorageShards.PushToStorageAndReleaseRequest`.
    fn stash<'m>(
        &mut self,
        num_shards: usize,
        spread: usize,
        item: ShardMetadataItem,
        first_series_shard: Option<usize>,
        metadata: impl Iterator<Item = BorrowedMetadata<'m>>,
    ) {
        let num_shards = num_shards.clamp(1, self.buckets.len().max(1));
        let spread = spread.clamp(1, num_shards);
        // Go starts from a random shard to avoid hotspots. Start from the shard holding the
        // record's first series so metadata of small tenants (one ideal shard in Go) flushes
        // with its series as one request, else from the record offset as a well-distributed
        // stand-in.
        let start =
            first_series_shard.unwrap_or((item.record_offset as u64 % num_shards as u64) as usize);
        for (i, m) in metadata.enumerate() {
            let shard = (start + i % spread) % num_shards;
            let name_start = self.bytes.len();
            self.bytes
                .extend_from_slice(m.metric_family_name.as_bytes());
            let help_start = self.bytes.len();
            self.bytes.extend_from_slice(m.help.as_bytes());
            let unit_start = self.bytes.len();
            self.bytes.extend_from_slice(m.unit.as_bytes());
            let unit_end = self.bytes.len();
            if let Some(bucket) = self.buckets.get_mut(shard) {
                bucket.push(ShardMetadataItem {
                    metric_type: m.metric_type,
                    bounds: [name_start, help_start, unit_start, unit_end],
                    ..item
                });
                self.total += 1;
            }
        }
    }

    #[inline]
    fn view(&self, item: &ShardMetadataItem) -> BorrowedMetadata<'_> {
        let [n, h, u, end] = item.bounds;
        let s = |a: usize, b: usize| {
            self.bytes
                .get(a..b)
                .and_then(|raw| std::str::from_utf8(raw).ok())
                .unwrap_or_default()
        };
        BorrowedMetadata {
            metric_type: item.metric_type,
            metric_family_name: s(n, h),
            help: s(h, u),
            unit: s(u, end),
        }
    }
}

impl WorkerArena {
    fn new(num_shards: usize) -> Self {
        Self {
            wr_scratch: WriteRequestScratch::new(),
            rw2_resolved: Rw2ResolvedScratch::new(),
            label_bytes_arena: Vec::with_capacity(65_536),
            samples_arena: Vec::with_capacity(512),
            histograms_buckets: (0..num_shards).map(|_| Mutex::new(Vec::new())).collect(),
            exemplars_arena: Vec::new(),
            shard_buckets: (0..num_shards).map(|_| Vec::with_capacity(128)).collect(),
            metadata: MetadataStash::new(num_shards),
            trace_ids: Vec::new(),
            tenant_key_errors: Vec::new(),
            decoded_pushers: Vec::new(),
            seq_empty_records: Vec::new(),
            tracked_buffers: Vec::new(),
            total_series: 0,
        }
    }

    fn reset_for(&mut self, num_shards: usize) {
        self.wr_scratch.clear();
        self.label_bytes_arena.clear();
        if self.label_bytes_arena.capacity() > 4 * 1024 * 1024 {
            self.label_bytes_arena.shrink_to(256 * 1024);
        }
        self.samples_arena.clear();
        if self.samples_arena.capacity() > 256 * 1024 {
            self.samples_arena.shrink_to(16 * 1024);
        }
        if self.histograms_buckets.len() < num_shards {
            self.histograms_buckets
                .resize_with(num_shards, || Mutex::new(Vec::new()));
        }
        for hb in &mut self.histograms_buckets {
            let v = hb.get_mut();
            v.clear();
            if v.capacity() > 4 * 1024 {
                v.shrink_to(256);
            }
        }
        self.exemplars_arena.clear();
        if self.exemplars_arena.capacity() > 16 * 1024 {
            self.exemplars_arena.shrink_to(1024);
        }
        if self.shard_buckets.len() < num_shards {
            self.shard_buckets
                .resize_with(num_shards, || Vec::with_capacity(128));
        }
        for b in &mut self.shard_buckets {
            b.clear();
            if b.capacity() > 16 * 1024 {
                b.shrink_to(1024);
            }
        }
        self.metadata.reset_for(num_shards);
        self.trace_ids.clear();
        self.tenant_key_errors.clear();
        self.decoded_pushers.clear();
        self.seq_empty_records.clear();
        self.tracked_buffers.clear();
        self.total_series = 0;
    }

    #[inline]
    fn decoded_bytes(&mut self) -> usize {
        self.label_bytes_arena.len()
            + self.samples_arena.len() * size_of::<cortexpb::Sample>()
            + self.exemplars_arena.len() * size_of::<crate::push::ConvertedExemplarResult>()
            + self.total_series * size_of::<ShardSeriesItem>()
            + self
                .histograms_buckets
                .iter_mut()
                .map(|b| b.get_mut().len() * size_of::<ConvertedHistogram>())
                .sum::<usize>()
            + self.metadata.bytes.len()
            + self.metadata.total * size_of::<ShardMetadataItem>()
    }

    #[inline]
    fn label_bytes_slice(&self, start: usize, len: usize) -> &[u8] {
        &self.label_bytes_arena[start..start + len]
    }
}

struct ArenaPoolGuard<'a> {
    pool: &'a Mutex<Vec<WorkerArena>>,
    arenas: Vec<WorkerArena>,
}

impl Drop for ArenaPoolGuard<'_> {
    fn drop(&mut self) {
        let mut arenas = std::mem::take(&mut self.arenas);
        for a in &mut arenas {
            a.tracked_buffers.clear();
            a.label_bytes_arena.clear();
            a.samples_arena.clear();
            for hb in &mut a.histograms_buckets {
                let v = hb.get_mut();
                v.clear();
                if v.capacity() > 2048 {
                    v.shrink_to(256);
                }
            }
            a.exemplars_arena.clear();
            a.wr_scratch.clear_or_shrink(1024 * 1024);
            for b in &mut a.shard_buckets {
                b.clear();
                if b.capacity() > 2048 {
                    b.shrink_to(512);
                }
            }
            a.metadata.clear();
            if a.metadata.bytes.capacity() > 256 * 1024 {
                a.metadata.bytes = Vec::new();
            }
            // Prevent retaining outlier allocations after massive spikes.
            if a.label_bytes_arena.capacity() > 512 * 1024 {
                a.label_bytes_arena = Vec::with_capacity(65_536);
            }
            if a.samples_arena.capacity() > 16_384 {
                a.samples_arena = Vec::with_capacity(512);
            }
        }
        let mut pool = self.pool.lock();
        for a in arenas {
            if pool.len() < 16 {
                pool.push(a);
            }
        }
    }
}

struct MutSlicePtr<T>(*mut T);

impl<T> MutSlicePtr<T> {
    /// SAFETY: caller must ensure `idx` is in-bounds and no two threads concurrently
    /// call `get(idx)` with the same `idx`.
    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn get(&self, idx: usize) -> &mut T {
        &mut *self.0.add(idx)
    }
}

// SAFETY: callers only access disjoint indices `idx` across worker jobs.
unsafe impl<T: Send> Send for MutSlicePtr<T> {}
unsafe impl<T: Send> Sync for MutSlicePtr<T> {}

/// Zero-allocation, pre-hashed, two-phase scoped-parallel Kafka `ingest_storage` consumer.
///
/// Phase A: parallel decode (`BorrowedWriteRequest`) + metadata + single `xxh64` hash +
/// power-of-two `StripeSeries`-aligned shard bucketing.
/// Phase B: parallel shard ingestion directly into `Ingester::ingest_prehashed_shard_batch`
/// in batches of up to `ingestion_concurrency_batch_size` series per flush.
pub struct IngesterShardedBatchConsumer {
    ingester: Arc<Ingester>,
    kafka_cfg: KafkaConfig,
    metrics: PusherConsumerMetrics,
    processing_time_empty: OnceLock<Arc<NativeHistogram>>,
    processing_time_timeseries: OnceLock<Arc<NativeHistogram>>,
    processing_time_metadata: OnceLock<Arc<NativeHistogram>>,
    processing_time_timeseries_and_metadata: OnceLock<Arc<NativeHistogram>>,
    error_handler: Arc<PushErrorHandler>,
    arena_pool: Mutex<Vec<WorkerArena>>,
    worker_pool: ScopedWorkerPool,
}

impl IngesterShardedBatchConsumer {
    pub fn new(
        ingester: Arc<Ingester>,
        kafka_cfg: KafkaConfig,
        metrics: PusherConsumerMetrics,
    ) -> Self {
        let sampler = if ingester.cfg.error_sample_rate > 0 {
            Some(Arc::new(StorageErrorSampler::new(
                ingester.cfg.error_sample_rate,
            )))
        } else {
            None
        };
        let error_handler = Arc::new(PushErrorHandler::new(
            metrics.storage_pusher_metrics.clone(),
            sampler,
            None,
        ));
        let hw_threads = mimir_common::cached_available_parallelism();
        let max_shards = if kafka_cfg.ingestion_concurrency_max <= 0 {
            1
        } else {
            let max_s = kafka_cfg.ingestion_concurrency_max as usize;
            (1usize << (usize::BITS - 1 - max_s.leading_zeros())).clamp(1, 16)
        };
        let pool_threads = hw_threads.min(8).max(max_shards).saturating_sub(1);
        let worker_pool = ScopedWorkerPool::new("ingest-batch", pool_threads);
        Self {
            ingester,
            kafka_cfg,
            metrics,
            processing_time_empty: OnceLock::new(),
            processing_time_timeseries: OnceLock::new(),
            processing_time_metadata: OnceLock::new(),
            processing_time_timeseries_and_metadata: OnceLock::new(),
            error_handler,
            arena_pool: Mutex::new(Vec::new()),
            worker_pool,
        }
    }

    pub fn with_error_log_sink(mut self, sink: Arc<Mutex<Vec<String>>>) -> Self {
        let sampler = if self.ingester.cfg.error_sample_rate > 0 {
            Some(Arc::new(StorageErrorSampler::new(
                self.ingester.cfg.error_sample_rate,
            )))
        } else {
            None
        };
        self.error_handler = Arc::new(PushErrorHandler::new(
            self.metrics.storage_pusher_metrics.clone(),
            sampler,
            Some(sink),
        ));
        self
    }

    fn take_arenas(&self, count: usize, num_shards: usize) -> ArenaPoolGuard<'_> {
        let mut arenas = Vec::with_capacity(count);
        {
            let mut pool = self.arena_pool.lock();
            while arenas.len() < count {
                if let Some(mut a) = pool.pop() {
                    a.reset_for(num_shards);
                    arenas.push(a);
                } else {
                    break;
                }
            }
        }
        while arenas.len() < count {
            arenas.push(WorkerArena::new(num_shards));
        }
        ArenaPoolGuard {
            pool: &self.arena_pool,
            arenas,
        }
    }

    pub fn consume_records_sync(&self, records: &[FetchedRecord]) -> Result<(), String> {
        // This runs on the blocking consumer, never in the per-series loop.
        let limits = replay_limits();
        self.consume_bounded(records, &limits)
    }

    fn consume_bounded(
        &self,
        mut records: &[FetchedRecord],
        limits: &ReplayLimits,
    ) -> Result<(), String> {
        // Finish each prefix (including all shard flushes) before admitting the next.
        // A failed prefix fails the entire fetch, so the reader cannot commit past it.
        const MAX_RECORDS: usize = 4096;
        let mut window = MAX_RECORDS;
        while !records.is_empty() {
            let mut remaining = limits.payload_bytes;
            let mut count = 0;
            for rec in records.iter().take(window) {
                let Some(next) = remaining.checked_sub(rec.value.len() + rec.key.len()) else {
                    break;
                };
                remaining = next;
                count += 1;
            }
            // A record cannot be split. Decode outliers alone under the codec's normal cap.
            let count = count.max(1);
            match self.consume_batch(&records[..count], limits)? {
                BatchOutcome::Consumed => {
                    records = &records[count..];
                    // Probe gradually to avoid repeatedly decoding an oversized window.
                    window = (window + window.div_ceil(8)).min(MAX_RECORDS);
                }
                BatchOutcome::Split if count > 1 => window = count / 2,
                BatchOutcome::Split => {
                    return Err(format!(
                        "ingest worker arena limit exceeded at offset {}",
                        records[0].offset
                    ))
                }
            }
        }
        Ok(())
    }

    fn consume_batch(
        &self,
        records: &[FetchedRecord],
        limits: &ReplayLimits,
    ) -> Result<BatchOutcome, String> {
        // Map each record to a deduplicated tenant index + accumulate bytes per tenant for metrics.
        let mut tenants: SmallVec<[String; 4]> = SmallVec::new();
        let mut tenant_bytes: SmallVec<[usize; 4]> = SmallVec::new();
        let mut rec_tenant_idx: SmallVec<[u32; 64]> = SmallVec::with_capacity(records.len());
        let mut fallback_map: Option<HashMap<String, u32>> = None;
        for rec in records {
            let tid_cow = String::from_utf8_lossy(&rec.key);
            let tid_str = tid_cow.as_ref();
            let tid_idx = if let Some(ref mut map) = fallback_map {
                if let Some(&idx) = map.get(tid_str) {
                    tenant_bytes[idx as usize] += rec.value.len();
                    idx
                } else {
                    let idx = tenants.len() as u32;
                    tenants.push(tid_str.to_owned());
                    tenant_bytes.push(rec.value.len());
                    map.insert(tid_str.to_owned(), idx);
                    idx
                }
            } else if let Some(pos) = tenants.iter().position(|t| t == tid_str) {
                tenant_bytes[pos] += rec.value.len();
                pos as u32
            } else if tenants.len() < 8 {
                let idx = tenants.len() as u32;
                tenants.push(tid_str.to_owned());
                tenant_bytes.push(rec.value.len());
                idx
            } else {
                let mut map = HashMap::with_capacity(16);
                for (i, t) in tenants.iter().enumerate() {
                    map.insert(t.clone(), i as u32);
                }
                let idx = tenants.len() as u32;
                tenants.push(tid_str.to_owned());
                tenant_bytes.push(rec.value.len());
                map.insert(tid_str.to_owned(), idx);
                fallback_map = Some(map);
                idx
            };
            rec_tenant_idx.push(tid_idx);
        }

        // Resolve every distinct record key once to its canonical tenant ID like Go's
        // `tenant.TenantID(ctx)` (dskit/tenant/resolver.go): strip `:key=value` metadata
        // (`123456:product=k6` -> `123456`), accept `a|a`, and apply dskit's strict
        // validation (prevents path traversal).
        let mut tenant_ids: SmallVec<[String; 4]> = SmallVec::with_capacity(tenants.len());
        let mut tenant_invalid_errors: SmallVec<[Option<String>; 4]> =
            SmallVec::with_capacity(tenants.len());
        for tid in &tenants {
            if tid.is_empty() {
                tenant_ids.push(String::new());
                tenant_invalid_errors.push(None);
                continue;
            }
            match mimir_common::tenant::parse_single_tenant_id(tid) {
                Ok(id) => {
                    tenant_ids.push(id);
                    tenant_invalid_errors.push(None);
                }
                Err(e) => {
                    tenant_ids.push(String::new());
                    tenant_invalid_errors.push(Some(e.to_string()));
                }
            }
        }

        let is_sequential = self.kafka_cfg.ingestion_concurrency_max <= 0;
        let max_batch_series = if is_sequential {
            usize::MAX
        } else {
            self.kafka_cfg.ingestion_concurrency_batch_size.max(1) as usize
        };

        let num_shards = if is_sequential {
            1
        } else {
            let max_s = self.kafka_cfg.ingestion_concurrency_max as usize;
            let p2 = 1usize << (usize::BITS - 1 - max_s.leading_zeros());
            p2.clamp(1, 16)
        };
        let shard_mask = num_shards - 1;

        let norm_source_i32 = |raw: i32| -> i32 {
            cortexpb::write_request::SourceEnum::try_from(raw)
                .map(|s| s as i32)
                .unwrap_or(cortexpb::write_request::SourceEnum::Api as i32)
        };

        // Go `parallelStoragePusher.idealShardsFor`: each tenant's series (and metadata) are
        // spread over at most that many shards, so a small tenant's batch is pushed as one
        // request like Go. Distinct tenants start at distinct shards to keep Phase B parallel.
        let tenant_shard_spread: SmallVec<[usize; 4]> = tenant_bytes
            .iter()
            .map(|&bytes| {
                let k = &self.kafka_cfg;
                if k.ingestion_concurrency_max <= 0 {
                    return 1;
                }
                let expected =
                    bytes as i64 / k.ingestion_concurrency_estimated_bytes_per_sample.max(1);
                let ideal = expected
                    / k.ingestion_concurrency_batch_size.max(1)
                    / k.ingestion_concurrency_target_flushes_per_shard.max(1);
                ideal.min(k.ingestion_concurrency_max).max(1) as usize
            })
            .collect();
        let shard_for = |tenant_idx: u32, prom_hash: u64| -> usize {
            let spread = tenant_shard_spread
                .get(tenant_idx as usize)
                .copied()
                .unwrap_or(1);
            if spread >= num_shards {
                (prom_hash as usize) & shard_mask
            } else {
                (tenant_idx as usize + (prom_hash % spread as u64) as usize) & shard_mask
            }
        };

        let hw_threads = mimir_common::cached_available_parallelism();
        let total_payload_bytes: usize = tenant_bytes.iter().sum();
        let num_workers = if records.len() <= 1 || total_payload_bytes < 32 * 1024 {
            1
        } else {
            records.len().min(hw_threads).min(8)
        };

        let mut pool_guard = self.take_arenas(num_workers, num_shards);
        let batch_started = Instant::now();
        let ref_leaks_tracker = self.ingester.ref_leaks_tracker();

        let split = AtomicBool::new(false);
        let worker_budget = limits.decoded_bytes / num_workers;
        // Phase A: parallel decode + metadata + single xxh64 hash + shard bucketing.
        let decode_worker = |worker_idx: usize,
                             rec_offset_start: usize,
                             slice: &[FetchedRecord],
                             tids: &[u32],
                             arena: &mut WorkerArena| {
            let propagators = mimir_common::tracing::PropagatorSet::tracecontext_only();
            let topic_name = &self.kafka_cfg.topic;
            let mut tmp_ex: Vec<crate::push::ConvertedExemplarResult> = Vec::new();
            let mut bucket_bases = [0usize; 16];
            let mut hist_bucket_bases = [0usize; 16];
            for (local_i, rec) in slice.iter().enumerate() {
                if split.load(Ordering::Relaxed) {
                    return;
                }
                let label_budget = if records.len() == 1 {
                    limits.single_rw2_label_bytes
                } else {
                    let remaining = worker_budget.saturating_sub(arena.decoded_bytes());
                    if remaining == 0 {
                        split.store(true, Ordering::Relaxed);
                        return;
                    }
                    remaining.min(limits.single_rw2_label_bytes)
                };
                let WorkerArena {
                    wr_scratch,
                    rw2_resolved,
                    label_bytes_arena,
                    samples_arena,
                    histograms_buckets,
                    exemplars_arena,
                    shard_buckets,
                    metadata,
                    trace_ids,
                    tenant_key_errors,
                    decoded_pushers,
                    seq_empty_records,
                    tracked_buffers,
                    total_series,
                } = arena;
                let rec_seq = (rec_offset_start + local_i) as u32;
                let tenant_idx = tids[local_i];
                let bad_tenant_key = tenants[tenant_idx as usize].is_empty()
                    || tenant_invalid_errors[tenant_idx as usize].is_some();
                if bad_tenant_key {
                    let version = parse_record_version(
                        rec.headers.iter().map(|(k, v)| (k.as_str(), v.as_ref())),
                    );
                    if (0..=2).contains(&version) {
                        if let Some(tb) = ref_leaks_tracker
                            .as_ref()
                            .and_then(|t| t.maybe_instrument_ref_leaks(&rec.value))
                        {
                            let _ = tb.read_only_data();
                            tracked_buffers.push(TrackedBufferGuard(tb));
                        }
                    }
                    if version == 2 {
                        let label_bytes_base = label_bytes_arena.len();
                        let samples_base = samples_arena.len();
                        let mut rec_metadata: Vec<BorrowedMetadata<'_>> = Vec::new();
                        let mut rec_series_count = 0usize;
                        let stream_res = decode_rw2_stream_with_limit(
                            &rec.value,
                            DecodeOptions::kafka_v2(),
                            wr_scratch,
                            rw2_resolved,
                            label_bytes_arena,
                            samples_arena,
                            &mut rec_metadata,
                            label_budget,
                            |_| {
                                rec_series_count += 1;
                            },
                        );
                        label_bytes_arena.truncate(label_bytes_base);
                        samples_arena.truncate(samples_base);
                        if matches!(stream_res, Err(DecodeError::LabelArenaLimitExceeded { .. })) {
                            split.store(true, Ordering::Relaxed);
                            return;
                        }
                        match stream_res {
                            Ok(hdr) => {
                                let norm_src = norm_source_i32(hdr.source);
                                if !decoded_pushers.contains(&(tenant_idx, norm_src)) {
                                    decoded_pushers.push((tenant_idx, norm_src));
                                }
                                let is_empty = rec_series_count == 0 && rec_metadata.is_empty();
                                if !is_empty || is_sequential {
                                    tenant_key_errors
                                        .push((rec_seq, rec.offset, tenant_idx, is_empty));
                                }
                            }
                            Err(e) => {
                                let err_msg = format!("parsing ingest consumer write request: {e}");
                                error!(err = %err_msg, "failed to parse write request; skipping");
                            }
                        }
                        drop(rec_metadata);
                        wr_scratch.clear();
                    } else {
                        match deserialize_record_content(&rec.value, version, wr_scratch) {
                            Ok(borrowed) => {
                                let norm_src = norm_source_i32(borrowed.source);
                                if !decoded_pushers.contains(&(tenant_idx, norm_src)) {
                                    decoded_pushers.push((tenant_idx, norm_src));
                                }
                                let is_empty =
                                    borrowed.timeseries_len() == 0 && borrowed.metadata_len() == 0;
                                if !is_empty || is_sequential {
                                    tenant_key_errors
                                        .push((rec_seq, rec.offset, tenant_idx, is_empty));
                                }
                            }
                            Err(e) => {
                                let err_msg = format!("parsing ingest consumer write request: {e}");
                                error!(err = %err_msg, "failed to parse write request; skipping");
                            }
                        }
                        wr_scratch.clear();
                    }
                    continue;
                }

                let rec_trace_idx = if rec.headers.is_empty()
                    || !rec
                        .headers
                        .iter()
                        .any(|(k, _)| k.eq_ignore_ascii_case("traceparent"))
                {
                    u32::MAX
                } else {
                    let extracted = mimir_common::tracing::extract_from_headers(
                        rec.headers.iter().filter_map(|(k, v)| {
                            std::str::from_utf8(v).ok().map(|vs| (k.as_str(), vs))
                        }),
                        &propagators,
                    );
                    // Go `sampledOnlyTracer.OnFetchRecordBuffered`: uses `recordsPropagator()`
                    // unconditionally. When `extracted.is_sampled()`, preserve the remote sampled
                    // context even if global tracing is unset/disabled, and when global tracing is
                    // enabled mint a sampled child consumer span without demoting via root sampler.
                    if extracted.is_sampled() {
                        let rt = mimir_common::tracing::global_tracing();
                        let (span_ctx, parent_span_id, tracing_enabled) =
                            mimir_common::tracing::start_kafka_sampled_span_context_with_runtime(
                                rt, &extracted,
                            );
                        if tracing_enabled {
                            if let Some(rt) = rt {
                                if rt.exporter.is_some() {
                                    let now_ns = mimir_common::tracing::now_unix_nanos();
                                    mimir_common::tracing::export_span_with_runtime(
                                        rt,
                                        mimir_common::tracing::ExportedSpan {
                                            service_name: rt.service_name.clone(),
                                            trace_id: span_ctx.trace_id,
                                            span_id: span_ctx.span_id,
                                            parent_span_id,
                                            name: format!("{topic_name} receive"),
                                            kind: 5,
                                            start_time_unix_nano: now_ns,
                                            end_time_unix_nano: now_ns,
                                            attributes: vec![
                                                mimir_common::tracing::SpanAttribute {
                                                    key: "messaging.system".to_string(),
                                                    value:
                                                        mimir_common::tracing::SpanAttrValue::String(
                                                            "kafka".to_string(),
                                                        ),
                                                },
                                                mimir_common::tracing::SpanAttribute {
                                                    key: "messaging.destination.name".to_string(),
                                                    value:
                                                        mimir_common::tracing::SpanAttrValue::String(
                                                            topic_name.clone(),
                                                        ),
                                                },
                                            ],
                                            status_error: false,
                                        },
                                    );
                                }
                            }
                        }
                        let idx = trace_ids.len() as u32;
                        trace_ids.push(span_ctx.trace_id_hex());
                        idx
                    } else {
                        u32::MAX
                    }
                };

                let version =
                    parse_record_version(rec.headers.iter().map(|(k, v)| (k.as_str(), v.as_ref())));
                if (0..=2).contains(&version) {
                    if let Some(tb) = ref_leaks_tracker
                        .as_ref()
                        .and_then(|t| t.maybe_instrument_ref_leaks(&rec.value))
                    {
                        let _ = tb.read_only_data();
                        tracked_buffers.push(TrackedBufferGuard(tb));
                    }
                }

                if version == 2 {
                    let label_bytes_base = label_bytes_arena.len();
                    let samples_base = samples_arena.len();
                    let ex_base = exemplars_arena.len();
                    let total_series_base = *total_series;
                    for s_idx in 0..num_shards {
                        bucket_bases[s_idx] = shard_buckets[s_idx].len();
                        hist_bucket_bases[s_idx] = histograms_buckets[s_idx].get_mut().len();
                    }

                    let mut rec_metadata: Vec<BorrowedMetadata<'_>> = Vec::new();
                    let mut rec_first_shard: Option<usize> = None;
                    let mut rec_series_count = 0usize;
                    let mut arena_overflow = false;
                    // Exemplars are always unmarshalled and retained during decode, matching Go:
                    // only the distributor sets `SkipUnmarshalingExemplars`, and
                    // `max_global_exemplars_per_user > 0` is checked at exemplar append time.
                    let stream_res = decode_rw2_stream_with_limit(
                        &rec.value,
                        DecodeOptions::kafka_v2(),
                        wr_scratch,
                        rw2_resolved,
                        label_bytes_arena,
                        samples_arena,
                        &mut rec_metadata,
                        label_budget,
                        |ts| {
                            rec_series_count += 1;
                            let label_bytes_start = ts.label_bytes_range.start;
                            let label_bytes_len =
                                ts.label_bytes_range.end - ts.label_bytes_range.start;
                            let (raw_label_bytes_start, raw_label_bytes_len) =
                                match ts.raw_label_bytes_range {
                                    Some(ref rr) => (rr.start, rr.len()),
                                    None => (label_bytes_start, label_bytes_len),
                                };
                            let prom_hash =
                                if !ts.bad_utf8 && ts.labels_sorted_unique && label_bytes_len > 0 {
                                    xxh64(ts.encoded_labels, 0)
                                } else {
                                    0
                                };

                            let shard = shard_for(tenant_idx, prom_hash);
                            let mut min_ts = ts.min_sample_ts;
                            let shard_hists = histograms_buckets[shard].get_mut();
                            let hist_start = shard_hists.len();
                            let mut hist_len = 0usize;
                            if ts.histograms_len() > 0 {
                                for h in ts.histograms() {
                                    let conv = convert_borrowed_histogram(&h);
                                    min_ts = min_ts.min(conv.0);
                                    shard_hists.push(conv);
                                    hist_len += 1;
                                }
                            }

                            let ex_start = exemplars_arena.len();
                            let mut ex_len = 0usize;
                            if ts.exemplars_len() > 0 {
                                tmp_ex.clear();
                                for ex in ts.exemplars() {
                                    min_ts = min_ts.min(ex.timestamp_ms());
                                    let res = convert_borrowed_exemplar(&ex);
                                    tmp_ex.push(res);
                                    ex_len += 1;
                                }
                                exemplars_arena.append(&mut tmp_ex);
                            }
                            let Some((lbs, lbl, rlbs, rlbl, ss, sl, hs, hl, es, el)) = (|| {
                                Some((
                                    checked_arena_u32(label_bytes_start)?,
                                    checked_arena_u32(label_bytes_len)?,
                                    checked_arena_u32(raw_label_bytes_start)?,
                                    checked_arena_u32(raw_label_bytes_len)?,
                                    checked_arena_u32(ts.samples_range.start)?,
                                    checked_arena_u32(
                                        ts.samples_range.end - ts.samples_range.start,
                                    )?,
                                    checked_arena_u32(hist_start)?,
                                    checked_arena_u32(hist_len)?,
                                    checked_arena_u32(ex_start)?,
                                    checked_arena_u32(ex_len)?,
                                ))
                            })(
                            ) else {
                                arena_overflow = true;
                                return;
                            };
                            rec_first_shard.get_or_insert(shard);
                            shard_buckets[shard].push(ShardSeriesItem {
                                worker_idx: worker_idx as u16,
                                rec_seq,
                                record_offset: rec.offset,
                                tenant_idx,
                                trace_id_idx: rec_trace_idx,
                                source: ts.source,
                                skip_label_validation: ts.skip_label_validation,
                                labels_sorted_unique: ts.labels_sorted_unique,
                                bad_utf8: ts.bad_utf8,
                                prom_hash,
                                label_bytes_start: lbs,
                                label_bytes_len: lbl,
                                raw_label_bytes_start: rlbs,
                                raw_label_bytes_len: rlbl,
                                samples_start: ss,
                                samples_len: sl,
                                created_timestamp: ts.created_timestamp,
                                histograms_start: hs,
                                histograms_len: hl,
                                exemplars_start: es,
                                exemplars_len: el,
                                min_ts,
                            });
                            *total_series += 1;
                        },
                    );

                    if arena_overflow
                        || matches!(stream_res, Err(DecodeError::LabelArenaLimitExceeded { .. }))
                    {
                        split.store(true, Ordering::Relaxed);
                        return;
                    }

                    match stream_res {
                        Ok(hdr) => {
                            let norm_src = norm_source_i32(hdr.source);
                            if !decoded_pushers.contains(&(tenant_idx, norm_src)) {
                                decoded_pushers.push((tenant_idx, norm_src));
                            }
                            if is_sequential && rec_series_count == 0 && rec_metadata.is_empty() {
                                seq_empty_records.push((
                                    rec_seq,
                                    worker_idx as u16,
                                    rec.offset,
                                    tenant_idx,
                                    norm_src,
                                    rec_trace_idx,
                                ));
                            }
                            if hdr.header_changed_after_series {
                                for s_idx in 0..num_shards {
                                    for item in &mut shard_buckets[s_idx][bucket_bases[s_idx]..] {
                                        item.source = hdr.source;
                                        item.skip_label_validation = hdr.skip_label_validation;
                                    }
                                }
                            }
                            if !rec_metadata.is_empty() {
                                let norm_source =
                                    cortexpb::write_request::SourceEnum::try_from(hdr.source)
                                        .unwrap_or(cortexpb::write_request::SourceEnum::Api);
                                metadata.stash(
                                    num_shards,
                                    tenant_shard_spread[tenant_idx as usize],
                                    ShardMetadataItem {
                                        worker_idx: worker_idx as u16,
                                        rec_seq,
                                        tenant_idx,
                                        source: norm_source,
                                        record_offset: rec.offset,
                                        metric_type: 0,
                                        trace_id_idx: rec_trace_idx,
                                        bounds: [0; 4],
                                    },
                                    rec_first_shard,
                                    rec_metadata.iter().copied(),
                                );
                            }
                        }
                        Err(e) => {
                            let err_msg = format!("parsing ingest consumer write request: {e}");
                            error!(err = %err_msg, "failed to parse write request; skipping");
                            label_bytes_arena.truncate(label_bytes_base);
                            samples_arena.truncate(samples_base);
                            exemplars_arena.truncate(ex_base);
                            for s_idx in 0..num_shards {
                                shard_buckets[s_idx].truncate(bucket_bases[s_idx]);
                                histograms_buckets[s_idx]
                                    .get_mut()
                                    .truncate(hist_bucket_bases[s_idx]);
                            }
                            *total_series = total_series_base;
                        }
                    }
                    drop(rec_metadata);
                    wr_scratch.clear();
                    let _ = rec_offset_start;
                    continue;
                }

                let borrowed = match deserialize_record_content(&rec.value, version, wr_scratch) {
                    Ok(b) => b,
                    Err(e) => {
                        let err_msg = format!("parsing ingest consumer write request: {e}");
                        error!(err = %err_msg, "failed to parse write request; skipping");
                        wr_scratch.clear();
                        continue;
                    }
                };

                let label_bytes_base = label_bytes_arena.len();
                let samples_base = samples_arena.len();
                let ex_base = exemplars_arena.len();
                let total_series_base = *total_series;
                for s_idx in 0..num_shards {
                    bucket_bases[s_idx] = shard_buckets[s_idx].len();
                    hist_bucket_bases[s_idx] = histograms_buckets[s_idx].get_mut().len();
                }

                let mut rec_first_shard: Option<usize> = None;
                let source = borrowed.source;
                let skip_label_validation = borrowed.skip_label_validation;
                let ts_count = borrowed.timeseries_len();
                let mut label_encode_err: Option<String> = None;

                for ts in borrowed.timeseries() {
                    let label_bytes_start = label_bytes_arena.len();
                    let mut labels_sorted_unique = true;
                    let mut bad_utf8 = false;
                    let mut dropped_empty = false;
                    let mut prev_name: Option<&str> = None;

                    if let Some(ts_labels_str) = ts.labels_str() {
                        label_bytes_arena.reserve(ts_labels_str.len() * 24);
                        for (k, v) in ts_labels_str {
                            if let Some(pn) = prev_name {
                                if pn >= k {
                                    labels_sorted_unique = false;
                                }
                            }
                            prev_name = Some(k);
                            if !v.is_empty() {
                                if let Err(e) = try_append_stringlabel_pair(
                                    label_bytes_arena,
                                    k.as_bytes(),
                                    v.as_bytes(),
                                ) {
                                    label_encode_err = Some(e);
                                    break;
                                }
                            } else {
                                dropped_empty = true;
                            }
                        }
                    } else {
                        let ts_labels = ts.labels();
                        label_bytes_arena.reserve(ts_labels.len() * 24);
                        for lp in ts_labels {
                            let Ok(k) = fast_utf8_str(lp.name) else {
                                bad_utf8 = true;
                                break;
                            };
                            let Ok(v) = fast_utf8_str(lp.value) else {
                                bad_utf8 = true;
                                break;
                            };
                            if let Some(pn) = prev_name {
                                if pn >= k {
                                    labels_sorted_unique = false;
                                }
                            }
                            prev_name = Some(k);
                            if !v.is_empty() {
                                if let Err(e) = try_append_stringlabel_pair(
                                    label_bytes_arena,
                                    k.as_bytes(),
                                    v.as_bytes(),
                                ) {
                                    label_encode_err = Some(e);
                                    break;
                                }
                            } else {
                                dropped_empty = true;
                            }
                        }
                    }
                    if label_encode_err.is_some() {
                        break;
                    }

                    let mut raw_range: Option<(usize, usize)> = None;
                    let label_bytes_end = if bad_utf8 {
                        label_bytes_arena.truncate(label_bytes_start);
                        if let Some(ts_labels_str) = ts.labels_str() {
                            for (k, v) in ts_labels_str {
                                if let Err(e) = try_append_stringlabel_pair(
                                    label_bytes_arena,
                                    k.as_bytes(),
                                    v.as_bytes(),
                                ) {
                                    label_encode_err = Some(e);
                                    break;
                                }
                            }
                        } else {
                            for lp in ts.labels() {
                                if let Err(e) = try_append_stringlabel_pair(
                                    label_bytes_arena,
                                    lp.name,
                                    lp.value,
                                ) {
                                    label_encode_err = Some(e);
                                    break;
                                }
                            }
                        }
                        if label_encode_err.is_some() {
                            break;
                        }
                        raw_range = Some((
                            label_bytes_start,
                            label_bytes_arena.len() - label_bytes_start,
                        ));
                        label_bytes_start
                    } else if !labels_sorted_unique && dropped_empty {
                        label_bytes_arena.truncate(label_bytes_start);
                        if let Some(ts_labels_str) = ts.labels_str() {
                            for (k, v) in ts_labels_str {
                                if let Err(e) = try_append_stringlabel_pair(
                                    label_bytes_arena,
                                    k.as_bytes(),
                                    v.as_bytes(),
                                ) {
                                    label_encode_err = Some(e);
                                    break;
                                }
                            }
                        } else {
                            for lp in ts.labels() {
                                if let Err(e) = try_append_stringlabel_pair(
                                    label_bytes_arena,
                                    lp.name,
                                    lp.value,
                                ) {
                                    label_encode_err = Some(e);
                                    break;
                                }
                            }
                        }
                        if label_encode_err.is_some() {
                            break;
                        }
                        label_bytes_arena.len()
                    } else if labels_sorted_unique && dropped_empty {
                        let enc_end = label_bytes_arena.len();
                        let raw_start = enc_end;
                        if let Some(ts_labels_str) = ts.labels_str() {
                            for (k, v) in ts_labels_str {
                                if let Err(e) = try_append_stringlabel_pair(
                                    label_bytes_arena,
                                    k.as_bytes(),
                                    v.as_bytes(),
                                ) {
                                    label_encode_err = Some(e);
                                    break;
                                }
                            }
                        } else {
                            for lp in ts.labels() {
                                if let Err(e) = try_append_stringlabel_pair(
                                    label_bytes_arena,
                                    lp.name,
                                    lp.value,
                                ) {
                                    label_encode_err = Some(e);
                                    break;
                                }
                            }
                        }
                        if label_encode_err.is_some() {
                            break;
                        }
                        raw_range = Some((raw_start, label_bytes_arena.len() - raw_start));
                        enc_end
                    } else {
                        label_bytes_arena.len()
                    };
                    let label_bytes_len = label_bytes_end - label_bytes_start;
                    let (raw_label_bytes_start, raw_label_bytes_len) =
                        raw_range.unwrap_or((label_bytes_start, label_bytes_len));
                    let prom_hash = if !bad_utf8 && labels_sorted_unique && label_bytes_len > 0 {
                        xxh64(&label_bytes_arena[label_bytes_start..label_bytes_end], 0)
                    } else {
                        0
                    };

                    let samples = ts.samples();
                    let samples_start = samples_arena.len();
                    let samples_len = samples.len();
                    let mut min_ts = i64::MAX;
                    for s in samples {
                        min_ts = min_ts.min(s.timestamp_ms);
                    }
                    samples_arena.extend_from_slice(samples);

                    let shard = shard_for(tenant_idx, prom_hash);
                    let shard_hists = histograms_buckets[shard].get_mut();
                    let hist_start = shard_hists.len();
                    let mut hist_len = 0usize;
                    for h in ts.histograms() {
                        let conv = convert_borrowed_histogram(&h);
                        min_ts = min_ts.min(conv.0);
                        shard_hists.push(conv);
                        hist_len += 1;
                    }

                    let ex_start = exemplars_arena.len();
                    let mut ex_len = 0usize;
                    if ts.exemplars().len() > 0 {
                        tmp_ex.clear();
                        for ex in ts.exemplars() {
                            min_ts = min_ts.min(ex.timestamp_ms());
                            let res = convert_borrowed_exemplar(&ex);
                            tmp_ex.push(res);
                            ex_len += 1;
                        }
                        exemplars_arena.append(&mut tmp_ex);
                    }
                    let Some((lbs, lbl, rlbs, rlbl, ss, sl, hs, hl, es, el)) = (|| {
                        Some((
                            checked_arena_u32(label_bytes_start)?,
                            checked_arena_u32(label_bytes_len)?,
                            checked_arena_u32(raw_label_bytes_start)?,
                            checked_arena_u32(raw_label_bytes_len)?,
                            checked_arena_u32(samples_start)?,
                            checked_arena_u32(samples_len)?,
                            checked_arena_u32(hist_start)?,
                            checked_arena_u32(hist_len)?,
                            checked_arena_u32(ex_start)?,
                            checked_arena_u32(ex_len)?,
                        ))
                    })(
                    ) else {
                        split.store(true, Ordering::Relaxed);
                        return;
                    };
                    rec_first_shard.get_or_insert(shard);
                    shard_buckets[shard].push(ShardSeriesItem {
                        worker_idx: worker_idx as u16,
                        rec_seq,
                        record_offset: rec.offset,
                        tenant_idx,
                        trace_id_idx: rec_trace_idx,
                        source,
                        skip_label_validation,
                        labels_sorted_unique,
                        bad_utf8,
                        prom_hash,
                        label_bytes_start: lbs,
                        label_bytes_len: lbl,
                        raw_label_bytes_start: rlbs,
                        raw_label_bytes_len: rlbl,
                        samples_start: ss,
                        samples_len: sl,
                        created_timestamp: ts.created_timestamp(),
                        histograms_start: hs,
                        histograms_len: hl,
                        exemplars_start: es,
                        exemplars_len: el,
                        min_ts,
                    });
                    *total_series += 1;
                }

                if let Some(e) = label_encode_err {
                    let err_msg = format!("parsing ingest consumer write request: {e}");
                    error!(err = %err_msg, "failed to parse write request; skipping");
                    label_bytes_arena.truncate(label_bytes_base);
                    samples_arena.truncate(samples_base);
                    exemplars_arena.truncate(ex_base);
                    for s_idx in 0..num_shards {
                        shard_buckets[s_idx].truncate(bucket_bases[s_idx]);
                        histograms_buckets[s_idx]
                            .get_mut()
                            .truncate(hist_bucket_bases[s_idx]);
                    }
                    *total_series = total_series_base;
                    wr_scratch.clear();
                    continue;
                }

                let norm_src = norm_source_i32(source);
                if !decoded_pushers.contains(&(tenant_idx, norm_src)) {
                    decoded_pushers.push((tenant_idx, norm_src));
                }
                if is_sequential && ts_count == 0 && borrowed.metadata_len() == 0 {
                    seq_empty_records.push((
                        rec_seq,
                        worker_idx as u16,
                        rec.offset,
                        tenant_idx,
                        norm_src,
                        rec_trace_idx,
                    ));
                }

                if borrowed.metadata_len() > 0 {
                    let norm_source = cortexpb::write_request::SourceEnum::try_from(source)
                        .unwrap_or(cortexpb::write_request::SourceEnum::Api);
                    metadata.stash(
                        num_shards,
                        tenant_shard_spread[tenant_idx as usize],
                        ShardMetadataItem {
                            worker_idx: worker_idx as u16,
                            rec_seq,
                            tenant_idx,
                            source: norm_source,
                            record_offset: rec.offset,
                            metric_type: 0,
                            trace_id_idx: rec_trace_idx,
                            bounds: [0; 4],
                        },
                        rec_first_shard,
                        borrowed.metadata(),
                    );
                }

                let _ = rec_offset_start;
                let _ = ts_count;
                wr_scratch.clear();
            }
        };

        if num_workers == 1 {
            decode_worker(0, 0, records, &rec_tenant_idx, &mut pool_guard.arenas[0]);
        } else {
            let chunk_size = records.len().div_ceil(num_workers);
            let arenas_ptr = MutSlicePtr(pool_guard.arenas.as_mut_ptr());
            self.worker_pool.scoped_execute(num_workers, |w_idx| {
                let start = (w_idx * chunk_size).min(records.len());
                let end = (start + chunk_size).min(records.len());
                // SAFETY: `w_idx < num_workers == pool_guard.arenas.len()`, and each `w_idx`
                // executes at most once so `&mut arenas[w_idx]` is exclusive.
                let arena = unsafe { arenas_ptr.get(w_idx) };
                decode_worker(
                    w_idx,
                    start,
                    &records[start..end],
                    &rec_tenant_idx[start..end],
                    arena,
                );
            });
        }

        // No shard has been pushed yet. Drop every worker's scratch before
        // retrying a smaller prefix, never treating resource limits as bad data.
        if split.into_inner()
            || (records.len() > 1
                && pool_guard
                    .arenas
                    .iter_mut()
                    .any(|a| a.decoded_bytes() > worker_budget))
        {
            return Ok(BatchOutcome::Split);
        }

        struct ParallelPusherMetricsGuard<'a> {
            metrics: &'a mimir_storage::ingest::pusher::StoragePusherMetrics,
            active_shards: usize,
            pushers: usize,
        }
        impl Drop for ParallelPusherMetricsGuard<'_> {
            fn drop(&mut self) {
                self.metrics
                    .shards_per_push
                    .observe(self.active_shards as f64);
                self.metrics.pushers_per_push.observe(self.pushers as f64);
            }
        }

        let _parallel_metrics_guard = if !is_sequential {
            let mut pushers: SmallVec<[(u32, i32); 16]> = SmallVec::new();
            if pool_guard.arenas.len() == 1 {
                pushers.extend_from_slice(&pool_guard.arenas[0].decoded_pushers);
            } else {
                for a in &pool_guard.arenas {
                    for &p in &a.decoded_pushers {
                        if !pushers.contains(&p) {
                            pushers.push(p);
                        }
                    }
                }
            }
            let bytes_per_sample = self
                .kafka_cfg
                .ingestion_concurrency_estimated_bytes_per_sample
                .max(1) as usize;
            let mut est_total = 0usize;
            let mut active_shards = 0usize;
            for &(t_idx, _) in &pushers {
                est_total +=
                    tenant_bytes.get(t_idx as usize).copied().unwrap_or(0) / bytes_per_sample;
                active_shards += tenant_shard_spread
                    .get(t_idx as usize)
                    .copied()
                    .unwrap_or(1);
            }
            if est_total > 0 {
                self.metrics
                    .storage_pusher_metrics
                    .estimated_timeseries
                    .inc_by(est_total as f64);
            }
            Some(ParallelPusherMetricsGuard {
                metrics: &self.metrics.storage_pusher_metrics,
                active_shards,
                pushers: pushers.len(),
            })
        } else {
            None
        };

        let mut total_series = 0usize;
        let mut total_metadata = 0usize;
        let mut first_tenant_key_err: Option<(u32, i64, u32, bool)> = None;
        for a in &pool_guard.arenas {
            total_series += a.total_series;
            total_metadata += a.metadata.total;
            for &item in &a.tenant_key_errors {
                if first_tenant_key_err.is_none_or(|prev| item.0 < prev.0) {
                    first_tenant_key_err = Some(item);
                }
            }
        }

        if let Some((_, offset, tid_idx, is_empty)) = first_tenant_key_err {
            let tid = &tenants[tid_idx as usize];
            let msg = if tid.is_empty() {
                "no org id"
            } else {
                tenant_invalid_errors[tid_idx as usize]
                    .as_deref()
                    .unwrap_or("invalid tenant id")
            };
            let err = PusherError {
                message: msg.to_string(),
                cause: None,
                grpc_code: Some("Internal".to_string()),
                log_policy: None,
            };
            let m = &self.metrics.storage_pusher_metrics;
            if is_sequential && is_empty {
                m.time_series_per_flush.observe(0.0);
                self.processing_time_empty
                    .get_or_init(|| m.processing_time.with_label_values(&["empty"]))
                    .observe(0.0);
            }
            if !is_sequential {
                m.batch_age.observe(batch_started.elapsed().as_secs_f64());
                m.batching_queue_metrics.flush_total.inc();
                m.batching_queue_metrics.flush_errors_total.inc();
            }
            let _ = self.error_handler.is_server_error(tid, None, Some(&err));
            return Err(format!(
                "consuming record at offset {offset} for tenant {tid}: {err}"
            ));
        }

        let seq_empty_records: Vec<(u32, u16, i64, u32, i32, u32)> = if is_sequential {
            let mut empty_recs = Vec::new();
            for a in &pool_guard.arenas {
                empty_recs.extend_from_slice(&a.seq_empty_records);
            }
            empty_recs.sort_by_key(|r| r.0);
            empty_recs
        } else {
            Vec::new()
        };

        if total_series == 0 && total_metadata == 0 && seq_empty_records.is_empty() {
            return Ok(BatchOutcome::Consumed);
        }

        // Phase B: parallel shard ingestion across `num_shards` threads.
        let arenas_ref: &[WorkerArena] = &pool_guard.arenas;
        let tenants_ref: &[String] = &tenants;
        let tenant_ids_ref: &[String] = &tenant_ids;

        let n_tenants = tenants_ref.len();
        let run_shard = |shard_idx: usize| -> Result<(), String> {
            // Stagger tenant flush order per shard in parallel mode so concurrent shards
            // hit different tenants' WAL/series locks instead of convoying on tenant 0 first.
            let rot_tenant = |t_idx: u32| -> u32 {
                if n_tenants <= 1 {
                    t_idx
                } else {
                    ((t_idx as usize + shard_idx) % n_tenants) as u32
                }
            };
            let mut owned_items: Vec<ShardSeriesItem> = Vec::new();
            let items_for_shard: &[ShardSeriesItem] = if arenas_ref.len() == 1 {
                let b = &arenas_ref[0].shard_buckets[shard_idx];
                if is_sequential
                    || b.len() <= 1
                    || b.windows(2).all(|w| {
                        (rot_tenant(w[0].tenant_idx), norm_source_i32(w[0].source))
                            <= (rot_tenant(w[1].tenant_idx), norm_source_i32(w[1].source))
                    })
                {
                    b.as_slice()
                } else {
                    owned_items.extend_from_slice(b);
                    owned_items
                        .sort_by_key(|it| (rot_tenant(it.tenant_idx), norm_source_i32(it.source)));
                    owned_items.as_slice()
                }
            } else {
                for arena in arenas_ref {
                    let b = &arena.shard_buckets[shard_idx];
                    if !b.is_empty() {
                        owned_items.extend_from_slice(b);
                    }
                }
                if !is_sequential {
                    owned_items
                        .sort_by_key(|it| (rot_tenant(it.tenant_idx), norm_source_i32(it.source)));
                }
                owned_items.as_slice()
            };

            let mut owned_metas: Vec<ShardMetadataItem> = Vec::new();
            let metas_for_shard: &[ShardMetadataItem] = if arenas_ref.len() == 1 {
                let mb = arenas_ref[0]
                    .metadata
                    .buckets
                    .get(shard_idx)
                    .map_or(&[][..], Vec::as_slice);
                if is_sequential
                    || mb.len() <= 1
                    || mb.windows(2).all(|w| {
                        (rot_tenant(w[0].tenant_idx), w[0].source as i32)
                            <= (rot_tenant(w[1].tenant_idx), w[1].source as i32)
                    })
                {
                    mb
                } else {
                    owned_metas.extend_from_slice(mb);
                    owned_metas.sort_by_key(|it| (rot_tenant(it.tenant_idx), it.source as i32));
                    owned_metas.as_slice()
                }
            } else {
                for arena in arenas_ref {
                    if let Some(mb) = arena.metadata.buckets.get(shard_idx) {
                        owned_metas.extend_from_slice(mb);
                    }
                }
                if !is_sequential {
                    owned_metas.sort_by_key(|it| (rot_tenant(it.tenant_idx), it.source as i32));
                }
                owned_metas.as_slice()
            };

            if items_for_shard.is_empty() && metas_for_shard.is_empty() {
                return Ok(());
            }

            // One flush == one Go `Pusher.PushToStorageAndReleaseRequest` call: the series
            // batch plus (on the tenant's first flush in this shard) its metadata, all under a
            // single `startPushRequest` and `pushErrorHandler.IsServerError` accounting.
            let flush_batch = |tenant_idx: u32,
                               source_raw: i32,
                               min_ts: i64,
                               last_off: i64,
                               last_series_rec: Option<(u32, u16, u32)>,
                               batch_vec: &mut Vec<PrehashedSeriesItem<'_>>,
                               metas: &[ShardMetadataItem]|
             -> Result<(), String> {
                if batch_vec.is_empty() && metas.is_empty() {
                    return Ok(());
                }
                let tenant_key = &tenants_ref[tenant_idx as usize];
                let tenant_id = &tenant_ids_ref[tenant_idx as usize];
                let norm_source = cortexpb::write_request::SourceEnum::try_from(source_raw)
                    .unwrap_or(cortexpb::write_request::SourceEnum::Api);
                let m = &self.metrics.storage_pusher_metrics;
                let processing_hist = match (batch_vec.is_empty(), metas.is_empty()) {
                    (false, false) => {
                        self.processing_time_timeseries_and_metadata
                            .get_or_init(|| {
                                m.processing_time
                                    .with_label_values(&["timeseries_and_metadata"])
                            })
                    }
                    (false, true) => self
                        .processing_time_timeseries
                        .get_or_init(|| m.processing_time.with_label_values(&["timeseries"])),
                    _ => self
                        .processing_time_metadata
                        .get_or_init(|| m.processing_time.with_label_values(&["metadata"])),
                };
                let meta_views: SmallVec<[BorrowedMetadata<'_>; 8]> = metas
                    .iter()
                    .map(|it| arenas_ref[it.worker_idx as usize].metadata.view(it))
                    .collect();

                if !is_sequential {
                    m.batch_age.observe(batch_started.elapsed().as_secs_f64());
                    m.batching_queue_metrics.flush_total.inc();
                }
                m.time_series_per_flush.observe(batch_vec.len() as f64);

                // Go `batchingQueue.AddToBatch` / `AddMetadataToBatch` overwrite
                // `currentBatch.Context` on every append, so the flush runs under the context
                // of the LAST record that contributed to the batch (a record's metadata is added
                // after its series); an unsampled last record means no `trace_id`.
                let last_meta_rec = metas
                    .iter()
                    .max_by_key(|it| it.rec_seq)
                    .map(|it| (it.rec_seq, it.worker_idx, it.trace_id_idx));
                let batch_ctx_rec = match (last_series_rec, last_meta_rec) {
                    (Some(s), Some(m)) => Some(if m.0 >= s.0 { m } else { s }),
                    (s, m) => s.or(m),
                };
                let sampled_trace_id = batch_ctx_rec.and_then(|(_, w_idx, t_idx)| {
                    if t_idx == u32::MAX {
                        return None;
                    }
                    arenas_ref
                        .get(w_idx as usize)
                        .and_then(|a| a.trace_ids.get(t_idx as usize))
                        .map(String::as_str)
                });
                let proc_t0 = Instant::now();
                let res = self
                    .ingester
                    .ingest_prehashed_shard_batch_with_trace(
                        tenant_id,
                        norm_source,
                        min_ts,
                        batch_vec,
                        &meta_views,
                        sampled_trace_id,
                    )
                    .map_err(ingester_err_to_pusher_err);
                processing_hist.observe(proc_t0.elapsed().as_secs_f64());
                batch_vec.clear();

                match res {
                    Ok(()) => {
                        self.error_handler
                            .is_server_error(tenant_id, sampled_trace_id, None);
                        Ok(())
                    }
                    Err(err) => {
                        if self.error_handler.is_server_error(
                            tenant_id,
                            sampled_trace_id,
                            Some(&err),
                        ) {
                            if !is_sequential {
                                m.batching_queue_metrics.flush_errors_total.inc();
                            }
                            Err(format!(
                                "consuming record at offset {last_off} for tenant {tenant_key}: {err}"
                            ))
                        } else {
                            Ok(())
                        }
                    }
                }
            };

            let meta_key = |it: &ShardMetadataItem| -> (u32, i32) {
                if is_sequential {
                    (it.rec_seq, 0)
                } else {
                    (rot_tenant(it.tenant_idx), it.source as i32)
                }
            };
            // End (exclusive) of the run of metadata items for `key` starting at `pos`.
            let meta_run_end = |pos: usize, key: (u32, i32)| -> usize {
                metas_for_shard[pos..]
                    .iter()
                    .position(|it| meta_key(it) != key)
                    .map_or(metas_for_shard.len(), |n| pos + n)
            };
            // Metadata-only flushes for keys (sorted) before `upto` without series here.
            let flush_metadata_only_before =
                |upto: (u32, i32), pos: &mut usize| -> Result<(), String> {
                    while let Some(first) = metas_for_shard.get(*pos) {
                        let key = meta_key(first);
                        if key >= upto {
                            break;
                        }
                        let end = meta_run_end(*pos, key);
                        let last_off = metas_for_shard[end - 1].record_offset;
                        flush_batch(
                            first.tenant_idx,
                            first.source as i32,
                            i64::MAX,
                            last_off,
                            None,
                            &mut Vec::new(),
                            &metas_for_shard[*pos..end],
                        )?;
                        *pos = end;
                    }
                    Ok(())
                };
            let mut meta_pos = 0usize;

            let Some(first_item) = items_for_shard.first() else {
                return flush_metadata_only_before((u32::MAX, i32::MAX), &mut meta_pos);
            };
            let mut arena_hists: SmallVec<
                [parking_lot::MutexGuard<'_, Vec<ConvertedHistogram>>; 8],
            > = arenas_ref
                .iter()
                .map(|a| a.histograms_buckets[shard_idx].lock())
                .collect();
            let mut batch_hists: Vec<ConvertedHistogram> = Vec::new();
            let mut batch_min_ts = i64::MAX;
            let mut batch_last_rec: Option<(u32, u16, u32)> = None;
            let mut cur_tenant_idx = first_item.tenant_idx;
            let mut cur_rec_seq = first_item.rec_seq;
            let mut cur_source = first_item.source;
            let mut last_offset = first_item.record_offset;
            let mut run_start = 0usize;

            let mut flush_run = |run_slice: &[ShardSeriesItem],
                                 tenant_idx: u32,
                                 source_raw: i32,
                                 min_ts: i64,
                                 last_off: i64,
                                 last_rec: Option<(u32, u16, u32)>,
                                 metas: &[ShardMetadataItem]|
             -> Result<(), String> {
                batch_hists.clear();
                let mut total_hists = 0usize;
                for it in run_slice {
                    total_hists += it.histograms_len as usize;
                }
                if total_hists > 0 {
                    batch_hists.reserve(total_hists);
                    for it in run_slice {
                        let hlen = it.histograms_len as usize;
                        if hlen > 0 {
                            let hstart = it.histograms_start as usize;
                            let src =
                                &mut arena_hists[it.worker_idx as usize][hstart..hstart + hlen];
                            for h in src.iter_mut() {
                                batch_hists.push(std::mem::take(h));
                            }
                        }
                    }
                }
                let mut hist_rest = batch_hists.as_mut_slice();
                let mut batch: Vec<PrehashedSeriesItem<'_>> = Vec::with_capacity(run_slice.len());
                for item in run_slice {
                    let wa = &arenas_ref[item.worker_idx as usize];
                    let encoded_labels = wa.label_bytes_slice(
                        item.label_bytes_start as usize,
                        item.label_bytes_len as usize,
                    );
                    let raw_encoded_labels = wa.label_bytes_slice(
                        item.raw_label_bytes_start as usize,
                        item.raw_label_bytes_len as usize,
                    );
                    let s_start = item.samples_start as usize;
                    let s_end = s_start + item.samples_len as usize;
                    let samples = &wa.samples_arena[s_start..s_end];

                    let hlen = item.histograms_len as usize;
                    let histograms = if hlen == 0 {
                        &mut [][..]
                    } else {
                        let (h_slice, rest) = hist_rest.split_at_mut(hlen);
                        hist_rest = rest;
                        h_slice
                    };
                    let elen = item.exemplars_len as usize;
                    let exemplars = if elen == 0 {
                        &[][..]
                    } else {
                        let e_start = item.exemplars_start as usize;
                        &wa.exemplars_arena[e_start..e_start + elen]
                    };

                    batch.push(PrehashedSeriesItem {
                        encoded_labels,
                        raw_encoded_labels,
                        samples,
                        created_timestamp: item.created_timestamp,
                        prom_hash: item.prom_hash,
                        labels_sorted_unique: item.labels_sorted_unique,
                        bad_utf8: item.bad_utf8,
                        histograms,
                        exemplars,
                    });
                }
                flush_batch(
                    tenant_idx, source_raw, min_ts, last_off, last_rec, &mut batch, metas,
                )
            };

            for (idx, item) in items_for_shard.iter().enumerate() {
                let norm_item_src = norm_source_i32(item.source);
                let norm_cur_src = norm_source_i32(cur_source);
                let run_len = idx - run_start;

                let flush_needed = if is_sequential {
                    item.rec_seq != cur_rec_seq
                } else {
                    item.tenant_idx != cur_tenant_idx
                        || norm_item_src != norm_cur_src
                        || (run_len > 0 && run_len >= max_batch_series)
                };

                if flush_needed {
                    let cur_key = if is_sequential {
                        (cur_rec_seq, 0)
                    } else {
                        (rot_tenant(cur_tenant_idx), norm_cur_src)
                    };
                    flush_metadata_only_before(cur_key, &mut meta_pos)?;
                    let meta_end = meta_run_end(meta_pos, cur_key);
                    flush_run(
                        &items_for_shard[run_start..idx],
                        cur_tenant_idx,
                        norm_cur_src,
                        batch_min_ts,
                        last_offset,
                        batch_last_rec,
                        &metas_for_shard[meta_pos..meta_end],
                    )?;
                    meta_pos = meta_end;
                    run_start = idx;
                    batch_min_ts = i64::MAX;
                    batch_last_rec = None;
                    cur_tenant_idx = item.tenant_idx;
                    cur_rec_seq = item.rec_seq;
                    cur_source = item.source;
                }

                if batch_last_rec.is_none_or(|(seq, _, _)| item.rec_seq >= seq) {
                    batch_last_rec = Some((item.rec_seq, item.worker_idx, item.trace_id_idx));
                }
                batch_min_ts = batch_min_ts.min(item.min_ts);
                last_offset = item.record_offset;
            }

            let norm_cur_src = norm_source_i32(cur_source);
            let cur_key = if is_sequential {
                (cur_rec_seq, 0)
            } else {
                (rot_tenant(cur_tenant_idx), norm_cur_src)
            };
            flush_metadata_only_before(cur_key, &mut meta_pos)?;
            let meta_end = meta_run_end(meta_pos, cur_key);
            flush_run(
                &items_for_shard[run_start..],
                cur_tenant_idx,
                norm_cur_src,
                batch_min_ts,
                last_offset,
                batch_last_rec,
                &metas_for_shard[meta_pos..meta_end],
            )?;
            meta_pos = meta_end;
            flush_metadata_only_before((u32::MAX, i32::MAX), &mut meta_pos)
        };

        // Compact to actually non-empty shards so we never wake worker threads for empty buckets.
        let mut active_shards: SmallVec<[usize; 16]> = SmallVec::new();
        for s in 0..num_shards {
            let has_work = arenas_ref.iter().any(|a| {
                !a.shard_buckets[s].is_empty()
                    || a.metadata.buckets.get(s).is_some_and(|mb| !mb.is_empty())
            });
            if has_work {
                active_shards.push(s);
            }
        }

        let mut first_err: Option<String> = None;
        if active_shards.len() <= 1 || total_series < 128 {
            for &s in &active_shards {
                if let Err(e) = run_shard(s) {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                    break;
                }
            }
        } else {
            let shard_errs: SmallVec<[Mutex<Option<String>>; 16]> =
                (0..active_shards.len()).map(|_| Mutex::new(None)).collect();
            self.worker_pool.scoped_execute(active_shards.len(), |idx| {
                if let Err(e) = run_shard(active_shards[idx]) {
                    *shard_errs[idx].lock() = Some(e);
                }
            });
            for slot in shard_errs {
                if let Some(e) = slot.into_inner() {
                    first_err = Some(e);
                    break;
                }
            }
        }

        if first_err.is_none() && !seq_empty_records.is_empty() {
            let m = &self.metrics.storage_pusher_metrics;
            let empty_hist = self
                .processing_time_empty
                .get_or_init(|| m.processing_time.with_label_values(&["empty"]));
            for (_, w_idx, offset, tid_idx, norm_src, trace_idx) in seq_empty_records {
                let tenant_key = &tenants_ref[tid_idx as usize];
                let tenant_id = &tenant_ids_ref[tid_idx as usize];
                let norm_source = cortexpb::write_request::SourceEnum::try_from(norm_src)
                    .unwrap_or(cortexpb::write_request::SourceEnum::Api);
                let sampled_trace_id = if trace_idx == u32::MAX {
                    None
                } else {
                    arenas_ref
                        .get(w_idx as usize)
                        .and_then(|a| a.trace_ids.get(trace_idx as usize))
                        .map(String::as_str)
                };
                m.time_series_per_flush.observe(0.0);
                let proc_t0 = Instant::now();
                let res = self
                    .ingester
                    .ingest_prehashed_shard_batch_with_trace(
                        tenant_id,
                        norm_source,
                        i64::MAX,
                        &mut [],
                        &[],
                        sampled_trace_id,
                    )
                    .map_err(ingester_err_to_pusher_err);
                empty_hist.observe(proc_t0.elapsed().as_secs_f64());
                match res {
                    Ok(()) => {
                        self.error_handler
                            .is_server_error(tenant_id, sampled_trace_id, None);
                    }
                    Err(err) => {
                        if self.error_handler.is_server_error(
                            tenant_id,
                            sampled_trace_id,
                            Some(&err),
                        ) {
                            first_err = Some(format!(
                                "consuming record at offset {offset} for tenant {tenant_key}: {err}"
                            ));
                            break;
                        }
                    }
                }
            }
        }

        match first_err {
            Some(e) => Err(e),
            None => Ok(BatchOutcome::Consumed),
        }
    }
}

struct ShardedConsumerHandle(Arc<IngesterShardedBatchConsumer>);

impl RecordBatchConsumer for ShardedConsumerHandle {
    fn consume(
        &self,
        records: Vec<FetchedRecord>,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move {
            let start = Instant::now();
            let t = Arc::clone(&this);
            let res = tokio::task::spawn_blocking(move || t.consume_records_sync(&records))
                .await
                .map_err(|e| format!("ingest consumer task join error: {e}"))?;
            this.metrics
                .processing_time_seconds
                .observe(start.elapsed().as_secs_f64());
            res
        })
    }

    fn consume_shared(
        &self,
        records: Arc<[FetchedRecord]>,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move {
            let start = Instant::now();
            let t = Arc::clone(&this);
            let res = tokio::task::spawn_blocking(move || t.consume_records_sync(&records))
                .await
                .map_err(|e| format!("ingest consumer task join error: {e}"))?;
            this.metrics
                .processing_time_seconds
                .observe(start.elapsed().as_secs_f64());
            res
        })
    }
}

pub async fn start_ingest_reader(
    ingester: Arc<Ingester>,
) -> Result<Arc<IngestReaderHandle>, ReaderError> {
    let tsdb_dir = PathBuf::from(&ingester.blocks_cfg.tsdb.dir);
    let adapter = Arc::new(IngesterStorageAdapter(Arc::clone(&ingester)));
    let notifier: Arc<dyn PreCommitNotifier> = adapter;

    // Go `NewPusherConsumer(pusher, clusterCfg, NewPusherConsumerMetrics(reg), ...)`.
    let consumer_factory = |kafka_cfg: &KafkaConfig,
                            reg: Option<&prometheus::Registry>|
     -> Arc<dyn RecordBatchConsumer> {
        Arc::new(ShardedConsumerHandle(Arc::new(
            IngesterShardedBatchConsumer::new(
                Arc::clone(&ingester),
                kafka_cfg.clone(),
                PusherConsumerMetrics::new(reg),
            ),
        )))
    };
    let max_replay_period =
        Duration::from_nanos(ingester.blocks_cfg.tsdb.retention_period.as_nanos().max(0) as u64);

    let compartments = ingester.compartments_config();
    let reader = if compartments.enabled {
        let rc_id = ingester.cfg.read_compartment_id.max(0) as usize;
        let topic = ingester
            .ingest_cfg
            .kafka
            .topic
            .replace(READ_COMPARTMENT_ID_PLACEHOLDER, &rc_id.to_string());
        let num_wc = compartments.write.num_compartments.max(1) as usize;
        let cluster_configs = write_compartment_configs(&ingester.ingest_cfg.kafka, num_wc, &topic);
        let offset_paths = (0..cluster_configs.len())
            .map(|w| Some(tsdb_dir.join(format!("kafka-offset-wc-{w}.json"))))
            .collect();
        let multi = MultiClusterPartitionReader::new_with_notifier(
            &cluster_configs,
            &ingester.ingest_cfg.ordered_consumption,
            ingester.ingest_partition_id,
            &ingester.cfg.ring.instance_id,
            offset_paths,
            &consumer_factory,
            notifier,
            max_replay_period,
            ingester.registry.as_ref(),
        )?;
        Arc::new(IngestReaderHandle::Multi(Arc::new(multi)))
    } else {
        let offset_file_path = tsdb_dir.join("kafka-offset.json");
        let mut single = SingleClusterPartitionReader::new_with_notifier(
            ingester.ingest_cfg.kafka.clone(),
            ingester.ingest_partition_id,
            &ingester.cfg.ring.instance_id,
            Some(offset_file_path),
            consumer_factory(&ingester.ingest_cfg.kafka, ingester.registry.as_ref()),
            notifier,
            ingester.registry.as_ref(),
        )?;
        if !max_replay_period.is_zero() {
            single = single.with_max_replay_period(max_replay_period);
        }
        Arc::new(IngestReaderHandle::Single(Arc::new(single)))
    };

    // Store handle before awaiting startup catchup so stop() and push readiness checks see it.
    *ingester.ingest_reader.write() = Some(Arc::clone(&reader));
    if let Err(e) = reader.start().await {
        reader.stop().await;
        *ingester.ingest_reader.write() = None;
        return Err(e);
    }

    info!(
        partition = ingester.ingest_partition_id,
        topic = %ingester.ingest_cfg.kafka.topic,
        compartments_enabled = compartments.enabled,
        "ingest storage partition reader started"
    );
    Ok(reader)
}

/// Delegate resetting the read reactive limiter when this ingester's partition transitions to ACTIVE.
pub struct IngesterPartitionRingDelegate {
    ingester: Arc<Ingester>,
}

impl IngesterPartitionRingDelegate {
    pub fn new(ingester: Arc<Ingester>) -> Arc<Self> {
        Arc::new(Self { ingester })
    }
}

impl PartitionRingWatcherDelegate for IngesterPartitionRingDelegate {
    fn on_partition_ring_changed(&self, old: &PartitionRingDesc, new: &PartitionRingDesc) {
        let pid = self.ingester.ingest_partition_id;
        if let (Some(op), Some(np)) = (old.partitions.get(&pid), new.partitions.get(&pid)) {
            if op.state != np.state
                && np.state == mimir_proto::ringpb::PartitionState::PartitionActive as i32
            {
                if let Some(ref rl) = self.ingester.reactive_limiter.read {
                    rl.reset();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mimir_common::services::State;

    #[test]
    fn overflowing_partition_id_has_upstream_startup_error() {
        assert_eq!(
            ingester_partition_id_from_instance_id("ingester-zone-a-2147483648").unwrap_err(),
            "no ingester sequence number in ingester ID ingester-zone-a-2147483648"
        );
    }

    #[test]
    fn error_mapping_distinguishes_client_and_server_errors() {
        let bad_data = IngesterError::sample_out_of_order(100, "up{job=\"a\"}".into());
        let bad_pusher = ingester_err_to_pusher_err(bad_data);
        assert!(bad_pusher.is_client_error());

        let tenant_limit = IngesterError::per_user_series_limit_reached(100);
        let limit_pusher = ingester_err_to_pusher_err(tenant_limit);
        assert!(limit_pusher.is_client_error());

        let tsdb_unavail = IngesterError::tsdb_closing();
        assert!(!ingester_err_to_pusher_err(tsdb_unavail).is_client_error());

        let unavail = IngesterError::Unavailable {
            state: State::Starting,
        };
        assert!(!ingester_err_to_pusher_err(unavail).is_client_error());

        let inst_limit = IngesterError::max_in_memory_series_reached();
        let inst_pusher = ingester_err_to_pusher_err(inst_limit);
        assert!(!inst_pusher.is_client_error());
        assert_eq!(inst_pusher.log_policy, Some(LogPolicy::DoNotLog));
    }

    #[test]
    fn batch_consumer_rejects_path_traversal_tenant_and_starting_bypasses_max_series() {
        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = mimir_config::IngesterConfig::default();
        cfg.ring.instance_id = "test-0".to_string();
        cfg.instance_limits.max_series = 1;
        let mut blocks_cfg = mimir_config::BlocksStorageConfig::default();
        blocks_cfg.tsdb.dir = tmp.path().to_string_lossy().into_owned();
        let ingest_cfg = mimir_config::IngestStorageConfig::default();
        let overrides = mimir_config::Overrides::new(mimir_config::LimitsConfig::default());

        let ing = Ingester::new(
            cfg,
            blocks_cfg,
            ingest_cfg.clone(),
            overrides,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();

        // While Starting, get_instance_limits() returns None, so max_series=1 is bypassed.
        ing.set_state_for_test(State::Starting);
        assert!(ing.get_instance_limits().is_none());
        let db = ing.get_or_create_tsdb("tenant-a").unwrap();
        {
            let mut app = db.db.appender();
            app.append_float(None, &[("__name__", "m1")], 1000, 1.0)
                .unwrap();
            app.append_float(None, &[("__name__", "m2")], 1000, 2.0)
                .unwrap();
            app.commit().unwrap();
        }
        assert_eq!(db.db.head().num_series(), 2);

        // Once Running, max_series=1 is enforced.
        ing.set_state_for_test(State::Running);
        assert_eq!(ing.get_instance_limits().unwrap().max_series, 1);
        {
            let mut app = db.db.appender();
            assert!(app
                .append_float(None, &[("__name__", "m3")], 1000, 3.0)
                .is_err());
        }

        // H6: path-traversal tenant ID in Kafka record key is rejected and never creates TSDB dir.
        let reg = prometheus::Registry::new();
        let pusher_metrics = PusherConsumerMetrics::new(Some(&reg));
        let consumer =
            IngesterShardedBatchConsumer::new(Arc::clone(&ing), ingest_cfg.kafka, pusher_metrics);
        use mimir_proto::prost::Message as _;
        let wr = cortexpb::WriteRequest {
            timeseries: vec![cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair::from_static("__name__", "m_probe")],
                samples: vec![cortexpb::Sample {
                    value: 1.0,
                    timestamp_ms: 1000,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let rec = FetchedRecord {
            key: bytes::Bytes::from_static(b"../mimir_traversal_probe"),
            value: bytes::Bytes::from(wr.encode_to_vec()),
            headers: vec![],
            offset: 1,
            timestamp_ms: 0,
        };
        assert!(consumer.consume_records_sync(&[rec]).is_err());
        assert!(ing.get_tsdb("../mimir_traversal_probe").is_none());
        assert!(!tmp.path().join("../mimir_traversal_probe").exists());
        assert_eq!(
            consumer
                .metrics
                .storage_pusher_metrics
                .server_err_requests
                .get(),
            1.0
        );
        assert_eq!(
            consumer
                .metrics
                .storage_pusher_metrics
                .client_err_requests
                .get(),
            0.0
        );
    }
}

#[cfg(test)]
mod consumer_tests {
    use super::*;
    use mimir_common::services::State;
    use mimir_storage::ingest::{RecordSerializer, RecordVersion};

    fn running_ingester(dir: &std::path::Path) -> Arc<Ingester> {
        let mut cfg = mimir_config::IngesterConfig::default();
        cfg.ring.instance_id = "test-0".to_string();
        let mut blocks_cfg = mimir_config::BlocksStorageConfig::default();
        blocks_cfg.tsdb.dir = dir.to_string_lossy().into_owned();
        let overrides = mimir_config::Overrides::new(mimir_config::LimitsConfig::default());
        let ing = Ingester::new(
            cfg,
            blocks_cfg,
            mimir_config::IngestStorageConfig::default(),
            overrides,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        ing.set_state_for_test(State::Running);
        ing
    }

    fn consumer(ing: &Arc<Ingester>, reg: &prometheus::Registry) -> IngesterShardedBatchConsumer {
        IngesterShardedBatchConsumer::new(
            Arc::clone(ing),
            mimir_config::IngestStorageConfig::default().kafka,
            PusherConsumerMetrics::new(Some(reg)),
        )
    }

    fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    }

    fn series(name: &str) -> cortexpb::TimeSeries {
        cortexpb::TimeSeries {
            labels: vec![cortexpb::LabelPair {
                name: "__name__".into(),
                value: bytes::Bytes::copy_from_slice(name.as_bytes()),
            }],
            samples: vec![cortexpb::Sample {
                timestamp_ms: now_ms(),
                value: 1.0,
            }],
            ..Default::default()
        }
    }

    fn metadata(name: &str) -> cortexpb::MetricMetadata {
        cortexpb::MetricMetadata {
            r#type: cortexpb::metric_metadata::MetricType::Counter as i32,
            metric_family_name: name.into(),
            help: "help".into(),
            unit: String::new(),
        }
    }

    fn records(
        version: RecordVersion,
        key: &str,
        req: &cortexpb::WriteRequest,
        first_offset: i64,
    ) -> Vec<FetchedRecord> {
        let (recs, _) = RecordSerializer::new(version)
            .to_records("t", 0, key, req, 16 << 20)
            .unwrap();
        recs.into_iter()
            .enumerate()
            .map(|(i, r)| FetchedRecord {
                key: r.key,
                value: r.value,
                headers: r.headers,
                offset: first_offset + i as i64,
                timestamp_ms: 0,
            })
            .collect()
    }

    fn processing_count(reg: &prometheus::Registry, contents: &str) -> u64 {
        reg.gather()
            .iter()
            .find(|mf| {
                mf.get_name() == "cortex_ingest_storage_reader_pusher_processing_time_seconds"
            })
            .and_then(|mf| {
                mf.get_metric()
                    .iter()
                    .find(|m| m.get_label().iter().any(|l| l.get_value() == contents))
                    .map(|m| m.get_histogram().get_sample_count())
            })
            .unwrap_or(0)
    }

    #[test]
    fn replay_budget_tracks_cgroup_size_and_headroom() {
        let mib = 1 << 20;
        let limits = |max, current| replay_limits_for_memory(max * mib, current * mib);
        assert_eq!(limits(7168, 4096).decoded_bytes, 64 * mib);
        assert_eq!(limits(192, 32).decoded_bytes, 6 * mib);
        assert_eq!(limits(7168, 7136).decoded_bytes, 4 * mib);
        assert_eq!(limits(192, 200).payload_bytes, mib);
    }

    #[test]
    fn replay_splits_expanded_arenas_before_pushing_any_shard() {
        for version in [RecordVersion::V1, RecordVersion::V2] {
            let tmp = tempfile::tempdir().unwrap();
            let ing = running_ingester(tmp.path());
            let reg = prometheus::Registry::new();
            let c = consumer(&ing, &reg);
            let mut batch = Vec::new();
            for i in 0..5 {
                let mut ts = series(&format!("wide_{i}"));
                for j in 0..50 {
                    ts.labels.push(cortexpb::LabelPair::from_strs(
                        format!("label_{j:02}"),
                        "a_long_repeated_symbol_shared_across_the_whole_record",
                    ));
                }
                let req = cortexpb::WriteRequest {
                    timeseries: vec![ts],
                    ..Default::default()
                };
                batch.extend(records(version, "wide", &req, i));
            }
            // One decoded series fits, two do not. In v2 the repeated symbol
            // makes the wire representation much smaller than the label bytes.
            let limits = ReplayLimits {
                decoded_bytes: 4096,
                ..REPLAY_LIMITS
            };
            assert!(matches!(
                c.consume_batch(&batch, &limits).unwrap(),
                BatchOutcome::Split
            ));
            assert!(ing.get_tsdb("wide").is_none());
            c.consume_bounded(&batch, &limits).unwrap();
            assert_eq!(ing.get_tsdb("wide").unwrap().db.head().num_series(), 5);
            assert_eq!(processing_count(&reg, "timeseries"), 5);
        }
    }

    // 2,700 records expand to >4 GiB of stringlabels while retaining only the
    // symbolised wire bytes in the fixture. The default still crosses a window.
    #[test]
    fn replay_wide_rw2_series_in_order() {
        const SERIES_PER_RECORD: usize = 64;
        let count = std::env::var("MIMIR_REPLAY_TEST_RECORDS")
            .map(|s| s.parse::<usize>().unwrap())
            .unwrap_or(48);
        let tmp = tempfile::tempdir().unwrap();
        let ing = running_ingester(tmp.path());
        let reg = prometheus::Registry::new();
        let c = consumer(&ing, &reg);
        let mut ts = series("wide_rw2");
        let symbol = "x".repeat(512);
        for j in 0..50 {
            ts.labels.push(cortexpb::LabelPair::from_strs(
                format!("label_{j:02}"),
                &symbol,
            ));
        }
        let mut req = cortexpb::WriteRequest {
            timeseries: vec![ts; SERIES_PER_RECORD],
            ..Default::default()
        };
        let end = now_ms();
        let start = end - (count * SERIES_PER_RECORD) as i64;
        let mut batch = Vec::with_capacity(count);
        for i in 0..count {
            for (j, ts) in req.timeseries.iter_mut().enumerate() {
                let seq = i * SERIES_PER_RECORD + j;
                ts.samples[0].timestamp_ms = start + seq as i64;
                ts.samples[0].value = seq as f64;
            }
            batch.extend(records(RecordVersion::V2, "repeat", &req, i as i64));
        }
        c.consume_records_sync(&batch).unwrap();
        let db = ing.get_tsdb("repeat").unwrap();
        assert_eq!(db.db.head().num_series(), 1);
        use mimir_tsdb::matcher::{LabelMatcher, MatchType};
        let metric = LabelMatcher::new(MatchType::Equal, "__name__", "wide_rw2").unwrap();
        let result = db.db.querier(start, end).select(false, &[metric]).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].samples.len(), count * SERIES_PER_RECORD);
        for (i, sample) in result[0].samples.iter().enumerate() {
            assert_eq!(sample.t, start + i as i64);
            assert!(
                matches!(sample.value, mimir_tsdb::compact::SampleValue::Float(v) if v == i as f64)
            );
        }
    }

    #[test]
    fn replay_stops_at_unsplittable_record_and_returns_error_to_reader() {
        let tmp = tempfile::tempdir().unwrap();
        let ing = running_ingester(tmp.path());
        let reg = prometheus::Registry::new();
        let c = consumer(&ing, &reg);
        let mut batch = Vec::new();
        for (i, tenant) in ["before", "oversized", "after"].into_iter().enumerate() {
            let req = cortexpb::WriteRequest {
                timeseries: vec![series(if i == 1 {
                    "metric_exceeding_the_tiny_codec_limit"
                } else {
                    "ok"
                })],
                ..Default::default()
            };
            batch.extend(records(RecordVersion::V2, tenant, &req, 41 + i as i64));
        }
        let limits = ReplayLimits {
            payload_bytes: 1,
            single_rw2_label_bytes: 24,
            ..REPLAY_LIMITS
        };
        let err = c.consume_bounded(&batch, &limits).unwrap_err();
        assert!(err.contains("offset 42"), "{err}");
        assert_eq!(ing.get_tsdb("before").unwrap().db.head().num_series(), 1);
        assert!(ing.get_tsdb("oversized").is_none());
        assert!(ing.get_tsdb("after").is_none());
    }

    /// W2-02: dskit `tenant.TenantID` strips `:key=value` metadata from the Kafka record key.
    #[test]
    fn record_key_with_tenant_metadata_is_normalized() {
        for version in [RecordVersion::V1, RecordVersion::V2] {
            let tmp = tempfile::tempdir().unwrap();
            let ing = running_ingester(tmp.path());
            let reg = prometheus::Registry::new();
            let c = consumer(&ing, &reg);
            let req = cortexpb::WriteRequest {
                timeseries: vec![series("m1")],
                ..Default::default()
            };
            let mut recs = records(version, "123456:product=k6", &req, 1);
            recs.extend(records(version, "a|a:k=v", &req, 2));
            c.consume_records_sync(&recs).unwrap();

            assert_eq!(ing.get_tsdb("123456").unwrap().db.head().num_series(), 1);
            assert!(ing.get_tsdb("123456:product=k6").is_none());
            assert_eq!(ing.get_tsdb("a").unwrap().db.head().num_series(), 1);

            let bad_recs = records(version, "x|y", &req, 3);
            assert!(
                c.consume_records_sync(&bad_recs).is_err(),
                "x|y (ErrTooManyOrgIDs) must fail Consume as a server error (WLL-02)"
            );
            assert!(ing.get_tsdb("x").is_none() && ing.get_tsdb("x|y").is_none());
            let m = &c.metrics.storage_pusher_metrics;
            assert_eq!(m.server_err_requests.get(), 1.0);
            assert_eq!(m.client_err_requests.get(), 0.0);
            assert_eq!(m.total_requests.get(), 3.0);
        }
    }

    /// W2-11: metadata goes through the pusher accounting like Go `requestContents`.
    #[test]
    fn metadata_records_are_accounted_as_pusher_requests() {
        for version in [RecordVersion::V1, RecordVersion::V2] {
            let tmp = tempfile::tempdir().unwrap();
            let ing = running_ingester(tmp.path());
            let reg = prometheus::Registry::new();
            let c = consumer(&ing, &reg);

            // Go decodes RW2 metadata as attached to a (sample-less) series, so a v2
            // metadata-only record still reaches the pusher as `timeseries_and_metadata`.
            let v2 = version == RecordVersion::V2;
            let meta_entries = vec![metadata("m_meta"), metadata("m_meta_2")];
            let num_meta = meta_entries.len();
            let meta_only = cortexpb::WriteRequest {
                metadata: meta_entries,
                ..Default::default()
            };
            c.consume_records_sync(&records(version, "tenant-a", &meta_only, 1))
                .unwrap();
            let m = &c.metrics.storage_pusher_metrics;
            // All entries in one request (Go: a single ideal shard for a small tenant).
            assert_eq!(m.total_requests.get(), 1.0);
            let meta_only_contents = if v2 {
                "timeseries_and_metadata"
            } else {
                "metadata"
            };
            assert_eq!(processing_count(&reg, meta_only_contents), 1);
            if !v2 {
                assert!(
                    ing.get_tsdb("tenant-a").is_none(),
                    "metadata-only must not create a TSDB"
                );
            }
            let stored = ing
                .get_user_metadata("tenant-a")
                .unwrap()
                .query(&[], "", -1, -1);
            assert_eq!(stored.len(), num_meta);
            assert!(stored.iter().any(|m| m.metric_family_name == "m_meta"));

            let mixed = cortexpb::WriteRequest {
                timeseries: vec![series("m1")],
                metadata: vec![metadata("m1")],
                ..Default::default()
            };
            c.consume_records_sync(&records(version, "tenant-a", &mixed, 2))
                .unwrap();
            assert_eq!(m.total_requests.get(), 2.0);
            assert_eq!(
                processing_count(&reg, "timeseries_and_metadata"),
                1 + u64::from(v2)
            );
            assert_eq!(processing_count(&reg, "timeseries"), 0);
            assert_eq!(
                ing.get_user_metadata("tenant-a")
                    .unwrap()
                    .query(&[], "", -1, -1)
                    .len(),
                num_meta + 1
            );
            assert_eq!(ing.get_tsdb("tenant-a").unwrap().db.head().num_series(), 1);
        }
    }

    /// W2-11: metadata-only records pass through `startPushRequest` (rejected when not running).
    #[test]
    fn metadata_only_record_goes_through_start_push_request() {
        let tmp = tempfile::tempdir().unwrap();
        let ing = running_ingester(tmp.path());
        ing.set_state_for_test(State::Stopping);
        let reg = prometheus::Registry::new();
        let c = consumer(&ing, &reg);
        let meta_only = cortexpb::WriteRequest {
            metadata: vec![metadata("m_meta")],
            ..Default::default()
        };
        let err = c
            .consume_records_sync(&records(RecordVersion::V1, "tenant-a", &meta_only, 7))
            .unwrap_err();
        assert!(
            err.contains("consuming record at offset 7 for tenant tenant-a"),
            "{err}"
        );
        assert_eq!(
            c.metrics.storage_pusher_metrics.server_err_requests.get(),
            1.0
        );
        assert!(ing.get_user_metadata("tenant-a").is_none());
    }

    #[test]
    fn f4_w24_b01_kafka_v1_and_v2_preserve_wire_exemplars_when_max_exemplars_is_zero() {
        for version in [RecordVersion::V1, RecordVersion::V2] {
            let tmp = tempfile::tempdir().unwrap();
            let ing = running_ingester(tmp.path());
            let reg = prometheus::Registry::new();
            let c = consumer(&ing, &reg);

            // Seed tenant-a so head is initialized and min_append_time_available is true.
            let t0 = now_ms();
            let seed = cortexpb::WriteRequest {
                timeseries: vec![cortexpb::TimeSeries {
                    labels: vec![cortexpb::LabelPair {
                        name: "__name__".into(),
                        value: "kafka_f4_seed".into(),
                    }],
                    samples: vec![cortexpb::Sample {
                        timestamp_ms: t0,
                        value: 1.0,
                    }],
                    exemplars: vec![cortexpb::Exemplar {
                        labels: vec![cortexpb::LabelPair {
                            name: "trace_id".into(),
                            value: "t0".into(),
                        }],
                        value: 1.0,
                        timestamp_ms: t0,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            c.consume_records_sync(&records(version, "tenant-a", &seed, 1))
                .unwrap();

            // Sample commits, exemplar is not stored when max_global_exemplars_per_user == 0.
            let db = ing.get_tsdb("tenant-a").unwrap();
            let mut ex_count = 0usize;
            db.db
                .head()
                .exemplars()
                .iterate_exemplars(|_, _| ex_count += 1);
            assert_eq!(ex_count, 0);

            // Exemplar-only series with invalid UTF-8 labels must be treated as a 4xx client error
            // and increment ingested_exemplars_fail (NOT silently accepted!).
            let fail_before = ing.metrics.ingested_exemplars_fail.get();
            let bad_ex_only = cortexpb::WriteRequest {
                timeseries: vec![cortexpb::TimeSeries {
                    labels: vec![cortexpb::LabelPair {
                        name: "__name__".into(),
                        value: if version == RecordVersion::V2 {
                            bytes::Bytes::from_static(b"BAD_MARKER_UTF8")
                        } else {
                            bytes::Bytes::from_static(&[0xff, 0xfe])
                        },
                    }],
                    exemplars: vec![cortexpb::Exemplar {
                        labels: vec![cortexpb::LabelPair {
                            name: "trace_id".into(),
                            value: "t_bad".into(),
                        }],
                        value: 1.0,
                        timestamp_ms: t0,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let mut recs_bad = records(version, "tenant-a", &bad_ex_only, 2);
            if version == RecordVersion::V2 {
                // Replace the valid ASCII marker inside the V2 symbol table with invalid UTF-8
                // while keeping the snappy/raw frame length identical.
                let needle = b"BAD_MARKER_UTF8";
                let mut patched = false;
                for r in &mut recs_bad {
                    let mut buf = r.value.to_vec();
                    if let Some(pos) = buf.windows(needle.len()).position(|w| w == needle) {
                        buf[pos] = 0xff;
                        buf[pos + 1] = 0xfe;
                        r.value = bytes::Bytes::from(buf);
                        patched = true;
                    }
                }
                assert!(patched, "expected V2 symbol marker in serialized record");
            }
            let client_before = c.metrics.storage_pusher_metrics.client_err_requests.get();
            c.consume_records_sync(&recs_bad).unwrap();
            assert_eq!(
                c.metrics.storage_pusher_metrics.client_err_requests.get(),
                client_before + 1.0,
                "version={version:?}: exemplar-only invalid UTF-8 must count as client error"
            );
            assert_eq!(ing.metrics.ingested_exemplars_fail.get(), fail_before + 1.0);

            // OOB sample + missing __name__ + wire exemplar must trigger server error (500),
            // not OOB fast-path 400!
            let ooo_missing_name = cortexpb::WriteRequest {
                timeseries: vec![cortexpb::TimeSeries {
                    labels: vec![cortexpb::LabelPair {
                        name: "job".into(),
                        value: "missing_name".into(),
                    }],
                    samples: vec![cortexpb::Sample {
                        timestamp_ms: t0 - 3_600_000,
                        value: 1.0,
                    }],
                    exemplars: vec![cortexpb::Exemplar {
                        labels: vec![cortexpb::LabelPair {
                            name: "trace_id".into(),
                            value: "t_oob".into(),
                        }],
                        value: 1.0,
                        timestamp_ms: t0,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let res = c.consume_records_sync(&records(version, "tenant-a", &ooo_missing_name, 3));
            assert!(
                res.is_err(),
                "version={version:?}: OOB sample + missing __name__ + exemplar must hard-fail as server error"
            );
        }
    }

    #[test]
    fn compartment_consumer_factory_receives_divided_concurrency_and_resolved_topic() {
        let tmp = tempfile::tempdir().unwrap();
        let mut ing_cfg = mimir_config::IngesterConfig::default();
        ing_cfg.ring.instance_id = "ing-0".to_string();
        ing_cfg.read_compartment_id = 3;
        let mut blocks_cfg = mimir_config::BlocksStorageConfig::default();
        blocks_cfg.tsdb.dir = tmp.path().to_string_lossy().to_string();
        let mut ingest_cfg = mimir_config::IngestStorageConfig {
            enabled: true,
            ..Default::default()
        };
        ingest_cfg.kafka.address =
            mimir_config::types::StringSliceCSV(vec!["127.0.0.1:9092".to_string()]);
        ingest_cfg.kafka.topic = "ingest-<read-compartment-id>".to_string();
        ingest_cfg.kafka.ingestion_concurrency_max = 8;

        let ing = Ingester::new(
            ing_cfg,
            blocks_cfg,
            ingest_cfg,
            mimir_config::Overrides::new(mimir_config::LimitsConfig::default()),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();

        let topic = ing
            .ingest_cfg
            .kafka
            .topic
            .replace(READ_COMPARTMENT_ID_PLACEHOLDER, "3");
        let cluster_configs = write_compartment_configs(&ing.ingest_cfg.kafka, 2, &topic);

        let seen: std::sync::Arc<parking_lot::Mutex<Vec<(String, i64)>>> =
            std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen_c = Arc::clone(&seen);
        let factory = |kafka_cfg: &KafkaConfig,
                       reg: Option<&prometheus::Registry>|
         -> Arc<dyn RecordBatchConsumer> {
            let consumer = IngesterShardedBatchConsumer::new(
                Arc::clone(&ing),
                kafka_cfg.clone(),
                PusherConsumerMetrics::new(reg),
            );
            seen_c.lock().push((
                consumer.kafka_cfg.topic.clone(),
                consumer.kafka_cfg.ingestion_concurrency_max,
            ));
            Arc::new(ShardedConsumerHandle(Arc::new(consumer)))
        };

        let _multi = MultiClusterPartitionReader::new_with_notifier(
            &cluster_configs,
            &mimir_config::OrderedConsumptionConfig::default(),
            0,
            "ing-0",
            vec![None, None],
            &factory,
            Arc::new(IngesterStorageAdapter(Arc::clone(&ing))),
            Duration::ZERO,
            None,
        )
        .unwrap();

        let captured = seen.lock().clone();
        assert_eq!(
            captured,
            vec![("ingest-3".to_string(), 4), ("ingest-3".to_string(), 4),]
        );
    }

    #[test]
    fn bad_utf8_v1_record_after_valid_record_in_single_worker_arena_does_not_panic() {
        use bytes::Bytes;
        use mimir_storage::ingest::version::{RecordSerializer, RecordVersion};

        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = mimir_config::IngesterConfig::default();
        cfg.ring.instance_id = "ing-0".to_string();
        let mut blocks_cfg = mimir_config::BlocksStorageConfig::default();
        blocks_cfg.tsdb.dir = tmp.path().to_string_lossy().into_owned();
        let ing = Ingester::new(
            cfg,
            blocks_cfg,
            mimir_config::IngestStorageConfig::default(),
            mimir_config::Overrides::new(mimir_config::LimitsConfig::default()),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        ing.set_state_for_test(State::Running);

        let kcfg = KafkaConfig {
            ingestion_concurrency_max: 4,
            ..KafkaConfig::default()
        };
        let consumer = IngesterShardedBatchConsumer::new(
            Arc::clone(&ing),
            kcfg,
            PusherConsumerMetrics::new(None),
        );
        let ser = RecordSerializer::new(RecordVersion::V1);
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        let mk_rec = |offset: i64, wr: &cortexpb::WriteRequest| {
            let (mut recs, _) = ser
                .to_records("ingest", 0, "t-utf8", wr, 1_048_576)
                .unwrap();
            let r = recs.pop().unwrap();
            FetchedRecord {
                offset,
                timestamp_ms: ts,
                key: r.key,
                value: r.value,
                headers: r.headers,
            }
        };

        let wr_good1 = cortexpb::WriteRequest {
            timeseries: vec![cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair::from_strs("__name__", "good_before")],
                samples: vec![cortexpb::Sample {
                    value: 1.0,
                    timestamp_ms: ts,
                }],
                ..Default::default()
            }],
            source: cortexpb::write_request::SourceEnum::Api as i32,
            ..Default::default()
        };
        let wr_bad = cortexpb::WriteRequest {
            timeseries: vec![cortexpb::TimeSeries {
                labels: vec![
                    cortexpb::LabelPair::from_strs("__name__", "bad_utf8"),
                    cortexpb::LabelPair {
                        name: Bytes::from_static(b"k"),
                        value: Bytes::from_static(&[0xff, 0xfe]),
                    },
                ],
                samples: vec![cortexpb::Sample {
                    value: 2.0,
                    timestamp_ms: ts,
                }],
                ..Default::default()
            }],
            source: cortexpb::write_request::SourceEnum::Api as i32,
            ..Default::default()
        };
        let wr_good2 = cortexpb::WriteRequest {
            timeseries: vec![cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair::from_strs("__name__", "good_after")],
                samples: vec![cortexpb::Sample {
                    value: 3.0,
                    timestamp_ms: ts,
                }],
                ..Default::default()
            }],
            source: cortexpb::write_request::SourceEnum::Api as i32,
            ..Default::default()
        };

        // Small (< 32 KiB) 3-record batch runs on 1 decode worker so wr_bad sits at label_bytes_start > 0.
        let batch = vec![
            mk_rec(1, &wr_good1),
            mk_rec(2, &wr_bad),
            mk_rec(3, &wr_good2),
        ];
        consumer.consume_records_sync(&batch).unwrap();
        let db = ing.get_tsdb("t-utf8").unwrap();
        assert_eq!(db.db.head().num_series(), 2);
    }
}
