//! Distributor core: write path fan-out, validation, rate limits and query delegation.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/distributor.go.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::errors::{ErrorDetails, ErrorWithStatus};
use mimir_config::{LimitsConfig, ModelDuration, Overrides, ReactiveLimiterConfig};
use mimir_proto::cortexpb::{
    Exemplar, Histogram, LabelPair, MetricMetadata, Sample, TimeSeries, WriteRequest, WriteResponse,
};
use mimir_proto::ingesterpb::{LabelValueSeriesCount, LabelValues, LabelValuesCardinalityResponse};
use mimir_proto::sharding::shard_by_metric_name;
use mimir_ring::partition_ring::ring::PartitionKeys;
use mimir_ring::partition_ring::{ActivePartitionBatchRing, PartitionRing as IngestPartitionRing};
use mimir_ring::ring::batch::{do_batch, BatchReplicationSets, DoBatchRing};
use mimir_ring::ring::replication_set_tracker::{BoxDynError, RingContext};
use mimir_ring::ring::replication_strategy::{Operation, ReplicationSet, WRITE_NO_EXTEND};
use mimir_ring::ring::RingError;
use prometheus::{Counter, CounterVec, Gauge, GaugeVec, HistogramVec, Opts, Registry};
use prost::Message;
use rand::Rng;

use crate::errors::Error as _;
use crate::errors::HaDedupeError;
use crate::errors::{
    error_cause_to_grpc_status_code, is_ingestion_client_error, to_error_with_grpc_status,
    wrap_deadline_exceeded_push_error, wrap_ingester_push_error, ActiveSeriesLimitedError,
    IngesterPushError, IngestionBurstSizeLimitedError, IngestionRateLimitedError, MessageError,
    RequestRateLimitedError, ValidationError,
};
use crate::ha_dedupe::HaDedupe;
use crate::ha_tracker::{HaTracker, HaTrackerError, NopHaTracker};
use crate::instance_limits::{effective_instance_limits, InstanceLimits};
use crate::push::{PushLimits, RetryConfig, WriteResponseStats};
use crate::query::{
    CardinalityCountMethod, DistributorQuery, QueryConfig, QueryContext, QueryError, QueryLimits,
    QueryMetrics,
};
use crate::rate_strategy::{
    new_global_rate_strategy_with_burst_factor, new_infinite_rate_strategy,
    new_request_rate_strategy, ReadLifecycler,
};
use crate::reactivelimiter::DistributorReactiveLimiter;
use crate::request::Request;
use crate::validate::{
    clean_and_validate_metadata, validate_exemplar, validate_exemplar_timestamp,
    ExemplarValidationMetrics, LabelValidationConfig, LabelValueTooLongSummaries,
    MetadataValidationMetrics, SampleValidationMetrics, ValidationConfig, ValidationResult,
    REASON_DUPLICATE_TIMESTAMP,
};
use mimir_common::limiter::RateLimiter;

pub const DISTRIBUTOR_RING_KEY: &str = "distributor";
pub const META_LABEL_TENANT_ID: &str = "__meta_tenant_id";
pub const INSTANCE_INGESTION_RATE_TICK_INTERVAL: Duration = Duration::from_secs(1);
pub const INGESTION_RATE_LIMIT_CLEANUP_INTERVAL: Duration = Duration::from_secs(3600);
pub const INGESTION_RATE_LIMIT_STALENESS_DURATION: Duration = Duration::from_secs(24 * 3600);
pub const ARTIFICIAL_DELAY_JITTER: f64 = 0.10;
pub const REMOTE_WRITE_VERSION_1: &str = "1.0";
pub const REMOTE_WRITE_VERSION_2: &str = "2.0";
pub const WRITE_REQUEST_SLAB_POOL_SIZE: usize = 512 * 1024;
pub const DECOMPRESSION_EST_MULTIPLIER: i64 = 8;

pub const REASON_DISTRIBUTOR_MAX_INGESTION_RATE: &str = "distributor_max_ingestion_rate";
pub const REASON_DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS: &str =
    "distributor_max_inflight_push_requests";
pub const REASON_DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS_BYTES: &str =
    "distributor_max_inflight_push_requests_bytes";

/// Distributor configuration (`distributor.Config`).
#[derive(Clone)]
pub struct Config {
    pub max_recv_msg_size: usize,
    pub max_otlp_request_size: usize,
    pub max_influx_request_size: usize,
    pub max_request_pool_buffer_size: usize,
    pub remote_timeout: Duration,
    pub skip_label_validation: bool,
    pub skip_label_count_validation: bool,
    pub shuffle_sharding_enabled: bool,
    pub ingesters_lookback_period: Duration,
    pub streaming_chunks_per_ingester_series_buffer_size: u64,
    pub minimize_ingester_requests: bool,
    pub minimise_ingester_requests_hedging_delay: Duration,
    pub prefer_availability_zones: Vec<String>,
    pub default_limits: InstanceLimits,
    pub instance_limits_fn: Option<Arc<dyn Fn() -> InstanceLimits + Send + Sync>>,
    pub retry: RetryConfig,
    pub reactive_limiter: ReactiveLimiterConfig,
    pub write_requests_buffer_pooling_enabled: bool,
    pub reusable_ingester_push_workers: usize,
    pub ingest_storage_enabled: bool,
    /// ingest_storage.migration.distributor_send_to_ingesters_enabled
    pub ingest_storage_send_to_ingesters: bool,
    /// ingest_storage.migration.ignore_ingest_storage_errors
    pub ingest_storage_ignore_errors: bool,
    pub ingest_storage_max_wait_time: Duration,
    pub compartments_enabled: bool,
    pub write_compartment_id: usize,
    pub read_compartments: usize,
    /// Mirrors `-timeseries-unmarshal-caching-optimization-enabled`.
    /// When `None`, falls back to `mimir_proto::timeseries::is_timeseries_unmarshal_caching_enabled()`.
    pub timeseries_unmarshal_caching_optimization_enabled: Option<bool>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("max_recv_msg_size", &self.max_recv_msg_size)
            .field("max_otlp_request_size", &self.max_otlp_request_size)
            .field("max_influx_request_size", &self.max_influx_request_size)
            .field("remote_timeout", &self.remote_timeout)
            .field("ingest_storage_enabled", &self.ingest_storage_enabled)
            .field(
                "ingest_storage_send_to_ingesters",
                &self.ingest_storage_send_to_ingesters,
            )
            .field(
                "ingest_storage_ignore_errors",
                &self.ingest_storage_ignore_errors,
            )
            .field(
                "ingest_storage_max_wait_time",
                &self.ingest_storage_max_wait_time,
            )
            .field("compartments_enabled", &self.compartments_enabled)
            .field("write_compartment_id", &self.write_compartment_id)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_recv_msg_size: 100 << 20,
            max_otlp_request_size: 100 << 20,
            max_influx_request_size: 100 << 20,
            max_request_pool_buffer_size: 0,
            remote_timeout: Duration::from_secs(2),
            skip_label_validation: false,
            skip_label_count_validation: false,
            shuffle_sharding_enabled: false,
            ingesters_lookback_period: Duration::ZERO,
            streaming_chunks_per_ingester_series_buffer_size: 0,
            minimize_ingester_requests: false,
            minimise_ingester_requests_hedging_delay: Duration::ZERO,
            prefer_availability_zones: Vec::new(),
            default_limits: InstanceLimits::default(),
            instance_limits_fn: None,
            retry: RetryConfig::default(),
            reactive_limiter: ReactiveLimiterConfig::default(),
            write_requests_buffer_pooling_enabled: true,
            reusable_ingester_push_workers: 0,
            ingest_storage_enabled: false,
            ingest_storage_send_to_ingesters: false,
            ingest_storage_ignore_errors: false,
            ingest_storage_max_wait_time: Duration::ZERO,
            compartments_enabled: false,
            write_compartment_id: 0,
            read_compartments: 1,
            timeseries_unmarshal_caching_optimization_enabled: None,
        }
    }
}

impl Config {
    /// Go: `Config.Validate`.
    pub fn validate(
        &self,
        limits: &LimitsConfig,
        compartments_enabled: bool,
        num_write_compartments: usize,
    ) -> Result<(), String> {
        if limits.ingestion_tenant_shard_size < 0 {
            return Err(
                "invalid tenant shard size, the value must be greater than or equal to zero"
                    .to_string(),
            );
        }
        if compartments_enabled {
            if self.write_compartment_id >= num_write_compartments {
                return Err(format!(
                    "distributor write compartment ID {} is out of range [0, {})",
                    self.write_compartment_id, num_write_compartments
                ));
            }
        } else if self.write_compartment_id != 0 {
            return Err(
                "distributor write compartment ID must be 0 when compartments are disabled"
                    .to_string(),
            );
        }
        crate::reactivelimiter::validate_config(&self.reactive_limiter)?;
        self.retry.validate().map_err(str::to_string)
    }
}

/// Push-specific view of the ingester ring.
pub trait PushRing: Send + Sync {
    fn get_replication_set(&self, key: u32, op: Operation) -> Result<ReplicationSet, RingError>;
    /// dskit ReadRing.GetAllHealthy: one ring-wide scan, no token lookups.
    fn get_all_healthy(&self, op: Operation) -> Result<ReplicationSet, RingError> {
        self.get_replication_set(0, op)
    }
    /// dskit ReadRing.GetReplicationSetForOperation: every healthy instance in
    /// the ring in a single replication set, with quorum metadata.
    fn get_replication_set_for_operation(
        &self,
        op: Operation,
    ) -> Result<ReplicationSet, RingError> {
        self.get_all_healthy(op)
    }
    fn replication_factor(&self) -> usize;
    fn instances_count(&self) -> usize;
    fn shuffle_shard(self: Arc<Self>, user_id: &str, shard_size: usize) -> Arc<dyn PushRing>;
    /// Batch form of [`Self::get_replication_set`] for DoBatch; see
    /// [`DoBatchRing::get_replication_sets`]. `Ring` resolves the whole batch without cloning an
    /// `InstanceDesc` per key.
    fn get_replication_sets(
        &self,
        keys: &[u32],
        op: Operation,
        out: &mut BatchReplicationSets,
    ) -> Result<(), RingError> {
        for &key in keys {
            let rs = self.get_replication_set(key, op)?;
            for desc in &rs.instances {
                let slot = out.intern(desc);
                out.replicas.push(slot);
            }
            out.end_key(rs.max_errors);
        }
        Ok(())
    }
}

/// Adapter implementing dskit's DoBatchRing over a type-erased PushRing.
pub struct DoBatchRingAdapter<'a>(pub &'a dyn PushRing);

impl DoBatchRing for DoBatchRingAdapter<'_> {
    fn get_replication_set(&self, key: u32, op: Operation) -> Result<ReplicationSet, RingError> {
        self.0.get_replication_set(key, op)
    }

    fn get_replication_sets(
        &self,
        keys: &[u32],
        op: Operation,
        out: &mut BatchReplicationSets,
    ) -> Result<(), RingError> {
        self.0.get_replication_sets(keys, op, out)
    }

    fn replication_factor(&self) -> usize {
        self.0.replication_factor()
    }

    fn instances_count(&self) -> usize {
        self.0.instances_count()
    }
}

impl PushRing for mimir_ring::ring::Ring {
    fn get_replication_set(&self, key: u32, op: Operation) -> Result<ReplicationSet, RingError> {
        self.get(key, op)
    }

    fn get_replication_sets(
        &self,
        keys: &[u32],
        op: Operation,
        out: &mut BatchReplicationSets,
    ) -> Result<(), RingError> {
        self.get_batch(keys, op, out)
    }

    fn get_all_healthy(&self, op: Operation) -> Result<ReplicationSet, RingError> {
        mimir_ring::ring::Ring::get_all_healthy(self, op)
    }

    fn get_replication_set_for_operation(
        &self,
        op: Operation,
    ) -> Result<ReplicationSet, RingError> {
        mimir_ring::ring::Ring::get_replication_set_for_operation(self, op)
    }

    fn replication_factor(&self) -> usize {
        mimir_ring::ring::Ring::replication_factor(self)
    }

    fn instances_count(&self) -> usize {
        self.instances_count()
    }

    fn shuffle_shard(self: Arc<Self>, user_id: &str, shard_size: usize) -> Arc<dyn PushRing> {
        mimir_ring::ring::Ring::shuffle_shard(&self, user_id, shard_size)
    }
}

impl DoBatchRing for dyn PushRing {
    fn get_replication_set(&self, key: u32, op: Operation) -> Result<ReplicationSet, RingError> {
        self.get_replication_set(key, op)
    }

    fn get_replication_sets(
        &self,
        keys: &[u32],
        op: Operation,
        out: &mut BatchReplicationSets,
    ) -> Result<(), RingError> {
        PushRing::get_replication_sets(self, keys, op, out)
    }

    fn replication_factor(&self) -> usize {
        self.replication_factor()
    }

    fn instances_count(&self) -> usize {
        self.instances_count()
    }
}

/// A write request shared across all replicas with per-replica indexes.
///
/// This mirrors upstream's PreallocTimeseries pointers: the request payload is
/// materialized once and each replica receives an Arc plus the indexes it owns.
#[derive(Clone, Debug)]
pub struct SharedPushRequest {
    pub request: Arc<WriteRequest>,
    /// Optional unmodified RW1 raw wire bytes per `request.timeseries` index
    /// (mirrors Go `PreallocTimeseries.marshalledData`).
    pub raw_timeseries: Option<Arc<[Option<bytes::Bytes>]>>,
    pub indexes: Arc<[usize]>,
    pub initial_metadata_index: usize,
    /// Serialized size of the per-replica WriteRequest (Go `req.Size()`).
    pub serialized_size: usize,
}

impl SharedPushRequest {
    pub fn materialize(&self) -> WriteRequest {
        self.request
            .for_indexes(&self.indexes, self.initial_metadata_index)
    }

    /// Returns true if any series in `self.indexes` carries cached unmodified RW1 wire bytes.
    pub fn has_raw_timeseries(&self) -> bool {
        let Some(raw) = &self.raw_timeseries else {
            return false;
        };
        self.indexes.iter().any(|&i| {
            i < self.initial_metadata_index && raw.get(i).and_then(Option::as_ref).is_some()
        })
    }

    /// Borrowing wire form of this replica's request: encodes the same bytes as
    /// [`Self::materialize_prealloc`] (or [`Self::materialize`] when no raw bytes are cached)
    /// without cloning any series, so replicas encoding concurrently never touch the shared
    /// request buffer's refcount.
    pub fn wire_slice(&self) -> mimir_proto::cortexpb::SharedWriteRequestSlice {
        mimir_proto::cortexpb::SharedWriteRequestSlice {
            request: Arc::clone(&self.request),
            raw_timeseries: self.raw_timeseries.clone(),
            indexes: Arc::clone(&self.indexes),
            initial_metadata_index: self.initial_metadata_index,
        }
    }

    /// Materializes a `PreallocWriteRequestMessage` preserving unmodified RW1 raw wire bytes.
    pub fn materialize_prealloc(&self) -> mimir_proto::cortexpb::PreallocWriteRequestMessage {
        use mimir_proto::cortexpb::{PreallocSeriesWire, PreallocWriteRequestMessage};
        let mut timeseries = Vec::new();
        let mut metadata = Vec::new();
        for &i in self.indexes.iter() {
            if i >= self.initial_metadata_index {
                if let Some(m) = self.request.metadata.get(i - self.initial_metadata_index) {
                    metadata.push(m.clone());
                }
            } else if let Some(raw) = self
                .raw_timeseries
                .as_ref()
                .and_then(|r| r.get(i))
                .and_then(Option::as_ref)
            {
                timeseries.push(PreallocSeriesWire::Raw(raw.clone()));
            } else if let Some(ts) = self.request.timeseries.get(i) {
                timeseries.push(PreallocSeriesWire::Owned(ts.clone()));
            }
        }
        PreallocWriteRequestMessage {
            timeseries,
            source: self.request.source,
            metadata,
            skip_label_validation: self.request.skip_label_validation,
            skip_label_count_validation: false,
        }
    }
}

/// Exact serialized size of `request.for_indexes(indexes, initial_metadata_index)`.
fn write_request_slice_size(
    request: &WriteRequest,
    raw_timeseries: Option<&[Option<bytes::Bytes>]>,
    indexes: &[usize],
    initial_metadata_index: usize,
) -> usize {
    let mut size = 0;
    if request.source != 0 {
        size += 1 + prost::encoding::encoded_len_varint(request.source as u64);
    }
    if request.skip_label_validation {
        size += 3;
    }
    for &i in indexes {
        let field = if i >= initial_metadata_index {
            request.metadata.get(i - initial_metadata_index)
        } else {
            None
        };
        let len = if let Some(metadata) = field {
            metadata.encoded_len()
        } else if i < initial_metadata_index {
            if let Some(raw) = raw_timeseries
                .and_then(|r| r.get(i))
                .and_then(Option::as_ref)
            {
                raw.len()
            } else {
                match request.timeseries.get(i) {
                    Some(ts) => ts.encoded_len(),
                    None => continue,
                }
            }
        } else {
            continue;
        };
        size += 1 + len + prost::encoding::encoded_len_varint(len as u64);
    }
    size
}

pub trait IngesterPushClient: Send + Sync {
    fn push<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a WriteRequest,
        metadata: &'a tonic::metadata::MetadataMap,
    ) -> futures::future::BoxFuture<'a, Result<WriteResponse, BoxDynError>>;

    fn push_shared<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: SharedPushRequest,
        metadata: &'a tonic::metadata::MetadataMap,
    ) -> futures::future::BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
        let req = req.materialize();
        Box::pin(async move { self.push(ctx, user_id, &req, metadata).await })
    }

    /// Pushes a `cortexpb.WriteRequest` serialized ahead of time (the borrowed classic fast path
    /// builds each replica's request bytes straight from the decoded body). The default decodes
    /// it and calls [`Self::push`]; the gRPC client sends the bytes verbatim.
    fn push_encoded<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        body: bytes::Bytes,
        metadata: &'a tonic::metadata::MetadataMap,
    ) -> futures::future::BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
        Box::pin(async move {
            let req = <WriteRequest as prost::Message>::decode(body.as_ref())
                .map_err(|e| Arc::new(crate::errors::MessageError(e.to_string())) as BoxDynError)?;
            self.push(ctx, user_id, &req, metadata).await
        })
    }
}

/// Reference-counted view of ingester addresses with live clients.
///
/// Go has one shared ingester client pool per process. Distributor-only and
/// querier-only targets each register their addresses, while -target=all uses
/// the same address through both the push and query pools. Gauge updates happen
/// only on the 0 -> 1 and 1 -> 0 transitions.
#[derive(Clone, Default)]
pub struct IngesterClientTracker {
    gauge: Option<Gauge>,
    refs: Arc<parking_lot::Mutex<HashMap<String, usize>>>,
}

impl IngesterClientTracker {
    pub fn new(gauge: Option<Gauge>) -> Self {
        Self {
            gauge,
            refs: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        }
    }

    pub fn register(&self, addr: &str) {
        let mut refs = self.refs.lock();
        let count = refs.entry(addr.to_string()).or_insert(0);
        *count += 1;
        if *count == 1 {
            if let Some(gauge) = &self.gauge {
                gauge.inc();
            }
        }
    }

    pub fn unregister(&self, addr: &str) {
        let mut refs = self.refs.lock();
        let Some(count) = refs.get_mut(addr) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            refs.remove(addr);
            if let Some(gauge) = &self.gauge {
                gauge.dec();
            }
        }
    }

    pub fn clear(&self) {
        let mut refs = self.refs.lock();
        let addresses: Vec<String> = refs.keys().cloned().collect();
        for addr in addresses {
            refs.remove(&addr);
            if let Some(gauge) = &self.gauge {
                gauge.dec();
            }
        }
    }

    pub fn ref_count(&self, addr: &str) -> usize {
        self.refs.lock().get(addr).copied().unwrap_or(0)
    }
}

#[derive(Clone, Default)]
pub struct IngesterClientMetrics {
    pub request_duration: Option<HistogramVec>,
    pub transferred_bytes: Option<CounterVec>,
    /// Go's global cortex_distributor_ingester_clients, updated by the dskit pool
    /// when a client is created or closed.
    pub ingester_clients: Option<Gauge>,
    /// Shared push/query address tracker. Both pools receive a clone of this.
    pub ingester_client_tracker: IngesterClientTracker,
}

impl IngesterClientMetrics {
    pub fn tracker(&self) -> IngesterClientTracker {
        let mut tracker = self.ingester_client_tracker.clone();
        // Keep compatibility with callers that only set the legacy gauge field.
        if tracker.gauge.is_none() {
            tracker.gauge = self.ingester_clients.clone();
        }
        tracker
    }
}

pub trait IngesterPushPool: Send + Sync {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a mimir_proto::ringpb::InstanceDesc,
    ) -> futures::future::BoxFuture<'a, Result<Arc<dyn IngesterPushClient>, BoxDynError>>;

    /// Attaches `cortex_ingester_client_*` metrics to a transport-backed push pool.
    /// Returns `true` when the pool records duration & wire bytes itself.
    fn attach_client_metrics(&self, _metrics: IngesterClientMetrics) -> bool {
        false
    }
}

/// Absolute deadline of the per-ingester push, carried in the `RingContext` so push clients
/// can derive the exact remaining timeout.
#[derive(Clone, Copy, Debug)]
pub struct PushDeadline(pub tokio::time::Instant);

/// Go `sync.OnceValues(context.WithTimeout(..))`: the clock starts at the first call and is
/// shared by every backend write of one push.
#[derive(Clone, Debug)]
pub struct LazyDeadline {
    timeout: Duration,
    at: Arc<std::sync::OnceLock<tokio::time::Instant>>,
}

impl LazyDeadline {
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            at: Arc::new(std::sync::OnceLock::new()),
        }
    }

    pub fn instant(&self) -> tokio::time::Instant {
        *self
            .at
            .get_or_init(|| tokio::time::Instant::now() + self.timeout)
    }

    pub fn remaining(&self) -> Duration {
        self.instant()
            .saturating_duration_since(tokio::time::Instant::now())
    }
}

/// Write path for ingest-storage partitions.
pub trait PartitionWriter: Send + Sync {
    fn write_partitions<'a>(
        &'a self,
        topic: &'a str,
        tenant_id: &'a str,
        requests: Vec<PartitionWriteRequestOwned>,
        timeout: Option<Duration>,
    ) -> futures::future::BoxFuture<'a, Result<(), BoxDynError>>;

    fn supports_borrowed_write(&self) -> bool {
        false
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_borrowed_partitions(
        &self,
        _topic: &str,
        _tenant_id: &str,
        _req: &mimir_proto::zerocopy::BorrowedWriteRequest<'_, '_>,
        _slices: &[mimir_storage::ingest::BorrowedPartitionSlice<'_>],
        _initial_metadata_index: usize,
        _labels_prevalidated_utf8: bool,
    ) -> Result<mimir_storage::ingest::PreparedPartitionBatch, BoxDynError> {
        Err(Arc::new(MessageError(
            "partition writer does not support borrowed writes".to_string(),
        )))
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_borrowed_partitions_with_raw(
        &self,
        topic: &str,
        tenant_id: &str,
        req: &mimir_proto::zerocopy::BorrowedWriteRequest<'_, '_>,
        slices: &[mimir_storage::ingest::BorrowedPartitionSlice<'_>],
        initial_metadata_index: usize,
        labels_prevalidated_utf8: bool,
        _preserve_raw_rw1: bool,
    ) -> Result<mimir_storage::ingest::PreparedPartitionBatch, BoxDynError> {
        self.prepare_borrowed_partitions(
            topic,
            tenant_id,
            req,
            slices,
            initial_metadata_index,
            labels_prevalidated_utf8,
        )
    }

    fn produce_prepared_batch<'a>(
        &'a self,
        _batch: mimir_storage::ingest::PreparedPartitionBatch,
        _timeout: Option<Duration>,
    ) -> futures::future::BoxFuture<'a, Result<(), BoxDynError>> {
        Box::pin(async {
            Err(Arc::new(MessageError(
                "partition writer does not support borrowed writes".to_string(),
            )) as BoxDynError)
        })
    }
}

#[derive(Clone, Debug)]
pub struct PartitionWriteRequestOwned {
    pub partition_id: i32,
    pub write_request: WriteRequest,
    pub raw_timeseries: Vec<Option<bytes::Bytes>>,
}

/// One `WriteRequest::for_indexes` per partition. An unshared request has its series and metadata
/// moved into the partition requests instead of deep-cloned (Go's `ForIndexes` copies pointers);
/// the resulting requests are identical either way.
/// Unrolled FNV-1 (multiply, then xor), identical to `mimir_proto::sharding::hash_add_32`.
#[inline(always)]
pub(crate) fn fnv1_add_bytes(mut h: u32, bytes: &[u8]) -> u32 {
    const PRIME: u32 = mimir_proto::sharding::FNV_PRIME_32;
    let (chunks, remainder) = bytes.as_chunks::<4>();
    for chunk in chunks {
        h = h.wrapping_mul(PRIME) ^ chunk[0] as u32;
        h = h.wrapping_mul(PRIME) ^ chunk[1] as u32;
        h = h.wrapping_mul(PRIME) ^ chunk[2] as u32;
        h = h.wrapping_mul(PRIME) ^ chunk[3] as u32;
    }
    for &b in remainder {
        h = h.wrapping_mul(PRIME) ^ b as u32;
    }
    h
}

fn raw_slice_for_indexes(
    raw_timeseries: Option<&[Option<bytes::Bytes>]>,
    indexes: &[usize],
    initial_metadata_index: usize,
) -> Vec<Option<bytes::Bytes>> {
    let Some(raw) = raw_timeseries else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for &i in indexes {
        if i < initial_metadata_index {
            out.push(raw.get(i).and_then(Option::as_ref).cloned());
        }
    }
    if out.iter().any(Option::is_some) {
        out
    } else {
        Vec::new()
    }
}

fn write_request_encoded_len_with_raw(
    req: &WriteRequest,
    raw_timeseries: &[Option<bytes::Bytes>],
) -> usize {
    if raw_timeseries.len() != req.timeseries.len() || !raw_timeseries.iter().any(Option::is_some) {
        return prost::Message::encoded_len(req);
    }
    let mut len = 0usize;
    for (i, ts) in req.timeseries.iter().enumerate() {
        let ts_len = raw_timeseries[i]
            .as_ref()
            .map_or_else(|| ts.encoded_len(), bytes::Bytes::len);
        len += prost::encoding::key_len(1)
            + prost::encoding::encoded_len_varint(ts_len as u64)
            + ts_len;
    }
    if req.source != 0 {
        len += prost::encoding::int32::encoded_len(2, &req.source);
    }
    for m in &req.metadata {
        len += prost::encoding::message::encoded_len(3, m);
    }
    for s in &req.symbols_rw2 {
        len += prost::encoding::string::encoded_len(4, s);
    }
    for ts in &req.timeseries_rw2 {
        len += prost::encoding::message::encoded_len(5, ts);
    }
    if req.skip_label_validation {
        len += prost::encoding::bool::encoded_len(1000, &req.skip_label_validation);
    }
    if req.skip_label_count_validation {
        len += prost::encoding::bool::encoded_len(1001, &req.skip_label_count_validation);
    }
    len
}

fn partition_write_requests(
    req: Arc<WriteRequest>,
    raw_timeseries: Option<Arc<[Option<bytes::Bytes>]>>,
    partition_keys: Vec<PartitionKeys>,
    initial_metadata_index: usize,
) -> Vec<PartitionWriteRequestOwned> {
    let raw_ref = raw_timeseries.as_deref();
    fn cloned(
        req: &WriteRequest,
        raw_timeseries: Option<&[Option<bytes::Bytes>]>,
        partition_keys: Vec<PartitionKeys>,
        initial_metadata_index: usize,
    ) -> Vec<PartitionWriteRequestOwned> {
        partition_keys
            .into_iter()
            .map(|pk| PartitionWriteRequestOwned {
                partition_id: pk.partition_id,
                write_request: req.for_indexes(&pk.indexes, initial_metadata_index),
                raw_timeseries: raw_slice_for_indexes(
                    raw_timeseries,
                    &pk.indexes,
                    initial_metadata_index,
                ),
            })
            .collect()
    }
    let mut req = match Arc::try_unwrap(req) {
        Ok(req) => req,
        Err(req) => return cloned(&req, raw_ref, partition_keys, initial_metadata_index),
    };
    let series_len = req.timeseries.len().min(initial_metadata_index);
    let total = initial_metadata_index + req.metadata.len();
    let mut seen = vec![false; total];
    let movable = partition_keys
        .iter()
        .flat_map(|pk| pk.indexes.iter())
        .all(|&i| {
            i < total
                && (i >= initial_metadata_index || i < series_len)
                && !std::mem::replace(&mut seen[i], true)
        });
    if !movable {
        return cloned(&req, raw_ref, partition_keys, initial_metadata_index);
    }
    let mut timeseries: Vec<Option<TimeSeries>> = std::mem::take(&mut req.timeseries)
        .into_iter()
        .map(Some)
        .collect();
    let mut metadata: Vec<Option<MetricMetadata>> = std::mem::take(&mut req.metadata)
        .into_iter()
        .map(Some)
        .collect();
    partition_keys
        .into_iter()
        .map(|pk| {
            let metadata_count = pk
                .indexes
                .iter()
                .filter(|&&i| i >= initial_metadata_index)
                .count();
            let mut ts = Vec::with_capacity(pk.indexes.len() - metadata_count);
            let mut md = Vec::with_capacity(metadata_count);
            let raw = raw_slice_for_indexes(raw_ref, &pk.indexes, initial_metadata_index);
            for &i in &pk.indexes {
                if i >= initial_metadata_index {
                    md.extend(metadata[i - initial_metadata_index].take());
                } else {
                    ts.extend(timeseries[i].take());
                }
            }
            PartitionWriteRequestOwned {
                partition_id: pk.partition_id,
                write_request: WriteRequest {
                    timeseries: ts,
                    metadata: md,
                    source: req.source,
                    skip_label_validation: req.skip_label_validation,
                    ..Default::default()
                },
                raw_timeseries: raw,
            }
        })
        .collect()
}

/// Go errors.Join: newline-separated messages; the chain exposes the first error
/// so the error cause of the soft partition errors is preserved.
#[derive(Debug)]
struct JoinedPushErrors(Vec<crate::errors::PushError>);

impl std::fmt::Display for JoinedPushErrors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, err) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str("\n")?;
            }
            write!(f, "{err}")?;
        }
        Ok(())
    }
}

impl std::error::Error for JoinedPushErrors {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0
            .first()
            .map(|err| err.as_ref() as &(dyn std::error::Error + 'static))
    }
}

/// Per-read-compartment ingest-storage partition rings, resolved on every write
/// (Go: ingesterPartitionRings, a single ring when compartments are disabled).
pub type IngestPartitionRings = Arc<dyn Fn() -> Vec<Arc<dyn PartitionRing>> + Send + Sync>;

/// View of the ingest-storage partition ring needed by the distributor.
pub trait PartitionRing: Send + Sync {
    fn as_any(&self) -> &dyn std::any::Any;
    fn active_partition_batch_ring(
        &self,
        user_id: &str,
        shard_size: usize,
    ) -> Result<Arc<ActivePartitionBatchRing>, String>;
    fn partition_subring(
        &self,
        user_id: &str,
        shard_size: usize,
        lookback: Duration,
        now: SystemTime,
    ) -> Result<Arc<IngestPartitionRing>, String>;
    fn topic(&self) -> String;
    fn partition_ids(&self) -> Vec<i32>;
    fn partition_owner_ids(&self, partition_id: i32) -> Vec<String>;
    fn partitions_count(&self) -> usize;
    fn active_partitions_count(&self) -> usize;
}

pub struct StaticPartitionRing {
    pub ring: Arc<IngestPartitionRing>,
    pub topic: String,
    pub instance_ring: Option<Arc<dyn mimir_ring::partition_ring::InstanceRingReader>>,
    pub heartbeat_timeout: Duration,
}

impl StaticPartitionRing {
    pub fn from_desc(
        desc: mimir_proto::ringpb::PartitionRingDesc,
        topic: impl Into<String>,
    ) -> Result<Self, String> {
        let ring = IngestPartitionRing::new(desc).map_err(|e| e.to_string())?;
        Ok(Self {
            ring,
            topic: topic.into(),
            instance_ring: None,
            heartbeat_timeout: Duration::from_secs(60),
        })
    }

    pub fn with_instance_ring(
        mut self,
        ring: Arc<dyn mimir_ring::partition_ring::InstanceRingReader>,
        heartbeat_timeout: Duration,
    ) -> Self {
        self.instance_ring = Some(ring);
        self.heartbeat_timeout = heartbeat_timeout;
        self
    }
}

impl PartitionRing for StaticPartitionRing {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn active_partition_batch_ring(
        &self,
        user_id: &str,
        shard_size: usize,
    ) -> Result<Arc<ActivePartitionBatchRing>, String> {
        let subring = self
            .ring
            .shuffle_shard(user_id, shard_size)
            .map_err(|e| e.to_string())?;
        Ok(Arc::new(ActivePartitionBatchRing::new(subring)))
    }

    fn partition_subring(
        &self,
        user_id: &str,
        shard_size: usize,
        lookback: Duration,
        now: SystemTime,
    ) -> Result<Arc<IngestPartitionRing>, String> {
        self.ring
            .shuffle_shard_with_lookback(user_id, shard_size, lookback, now)
            .map_err(|e| e.to_string())
    }

    fn topic(&self) -> String {
        self.topic.clone()
    }

    fn partition_ids(&self) -> Vec<i32> {
        self.ring.partition_ids()
    }

    fn partition_owner_ids(&self, partition_id: i32) -> Vec<String> {
        self.ring.partition_owner_ids_copy(partition_id)
    }

    fn partitions_count(&self) -> usize {
        self.ring.partitions_count()
    }

    fn active_partitions_count(&self) -> usize {
        self.ring.active_partitions_count()
    }
}

pub struct DistributorQueryPartitionRing {
    pub ring: Arc<dyn PartitionRing>,
    pub user_id: String,
    pub shard_size: usize,
    pub lookback: Duration,
}

impl crate::query::QueryPartitionRing for DistributorQueryPartitionRing {
    fn get_replication_sets_for_operation(
        &self,
        op: Operation,
    ) -> Result<Vec<ReplicationSet>, QueryError> {
        let Some(static_ring) = self.ring.as_any().downcast_ref::<StaticPartitionRing>() else {
            return Err(QueryError::message(
                "partition ring does not expose instance ownership",
            ));
        };
        let Some(instance_ring) = &static_ring.instance_ring else {
            return Err(QueryError::message(
                "partition ring has no instance ring configured",
            ));
        };
        let now = SystemTime::now();
        let subring = static_ring
            .ring
            .shuffle_shard_with_lookback(&self.user_id, self.shard_size, self.lookback, now)
            .map_err(|e| QueryError::message(e.to_string()))?;
        let mut sets = Vec::new();
        for partition_id in subring.partition_ids() {
            let mut instances = Vec::new();
            for owner_id in static_ring.ring.partition_owner_ids(partition_id) {
                let Ok(instance) = instance_ring.get_instance(owner_id) else {
                    continue;
                };
                if !mimir_ring::ring::model::InstanceDescExt::is_healthy(
                    &instance,
                    op,
                    static_ring.heartbeat_timeout,
                    now,
                ) {
                    continue;
                }
                instances.push(instance);
            }
            if instances.is_empty() {
                return Err(QueryError::message(format!(
                    "partition {partition_id}: no healthy owners"
                )));
            }
            let mut zones = Vec::new();
            for inst in &instances {
                if !zones.contains(&inst.zone) {
                    zones.push(inst.zone.clone());
                }
            }
            sets.push(ReplicationSet {
                instances,
                max_errors: 0,
                max_unavailable_zones: zones.len().saturating_sub(1),
                zone_awareness_enabled: true,
                partition_id,
            });
        }
        Ok(sets)
    }

    fn shuffle_shard(
        &self,
        user_id: &str,
        shard_size: usize,
    ) -> Arc<dyn crate::query::QueryPartitionRing> {
        Arc::new(Self {
            ring: Arc::clone(&self.ring),
            user_id: user_id.to_string(),
            shard_size,
            lookback: Duration::ZERO,
        })
    }

    fn shuffle_shard_with_lookback(
        &self,
        user_id: &str,
        shard_size: usize,
        lookback: Duration,
        _now: SystemTime,
    ) -> Arc<dyn crate::query::QueryPartitionRing> {
        Arc::new(Self {
            ring: Arc::clone(&self.ring),
            user_id: user_id.to_string(),
            shard_size,
            lookback,
        })
    }

    fn shuffle_shard_size(&self, size: usize) -> usize {
        let active = self.ring.active_partitions_count();
        if size == 0 || size > active {
            active
        } else {
            size
        }
    }

    fn partitions_count(&self) -> usize {
        self.ring.partitions_count()
    }

    fn active_partitions_count(&self) -> usize {
        self.ring.active_partitions_count()
    }
}

pub struct FnPushPool<F>(pub F);

impl<F> IngesterPushPool for FnPushPool<F>
where
    F: Fn(&mimir_proto::ringpb::InstanceDesc) -> Result<Arc<dyn IngesterPushClient>, BoxDynError>
        + Send
        + Sync,
{
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a mimir_proto::ringpb::InstanceDesc,
    ) -> futures::future::BoxFuture<'a, Result<Arc<dyn IngesterPushClient>, BoxDynError>> {
        let result = (self.0)(instance);
        Box::pin(async move { result })
    }
}

/// Per-RPC request state shared between the gRPC inflight limiter and the HTTP push handler,
/// mirroring Go's context-stored requestState.
#[derive(Clone, Default)]
pub struct SharedRequestState {
    state: Arc<parking_lot::Mutex<RequestState>>,
}

impl SharedRequestState {
    pub fn new(state: RequestState) -> Self {
        Self {
            state: Arc::new(parking_lot::Mutex::new(state)),
        }
    }

    pub fn lock(&self) -> parking_lot::MutexGuard<'_, RequestState> {
        self.state.lock()
    }

    /// Claim cleanup before the push handler's first fallible/awaiting step.
    pub fn claim_cleanup(&self) {
        self.lock().claim_inflight_cleanup();
    }

    pub fn handler_performs_cleanup(&self) -> bool {
        self.lock().inflight_cleanup.handler_claimed()
    }

    pub fn cleanup_released(&self) -> bool {
        self.lock().inflight_cleanup.released()
    }

    /// Test helper: whether the handler claimed cleanup ownership.
    pub fn handler_claimed_for_test(&self) -> bool {
        self.lock().inflight_cleanup.handler_claimed()
    }
}

/// Exactly-once inflight cleanup ownership. Stored behind an Arc in
/// RequestState so every clone shares the same claim, just like Go's single
/// context-stored requestState pointer.
#[derive(Debug, Default)]
pub struct InflightCleanup {
    handler_claimed: AtomicBool,
    released: AtomicBool,
    started: AtomicBool,
    httpgrpc_request_size: AtomicI64,
    write_request_size: AtomicI64,
}

impl InflightCleanup {
    fn claim_handler(&self) {
        self.handler_claimed.store(true, Ordering::Release);
    }

    fn handler_claimed(&self) -> bool {
        self.handler_claimed.load(Ordering::Acquire)
    }

    fn mark_started(&self) {
        self.started.store(true, Ordering::Release);
    }

    fn started(&self) -> bool {
        self.started.load(Ordering::Acquire)
    }

    fn set_httpgrpc_request_size(&self, size: i64) {
        self.httpgrpc_request_size.store(size, Ordering::Release);
    }

    fn set_write_request_size(&self, size: i64) {
        self.write_request_size.store(size, Ordering::Release);
    }

    fn httpgrpc_request_size(&self) -> i64 {
        self.httpgrpc_request_size.load(Ordering::Acquire)
    }

    fn write_request_size(&self) -> i64 {
        self.write_request_size.load(Ordering::Acquire)
    }

    /// True for exactly one caller, and only once admission succeeded.
    pub(crate) fn try_release(&self) -> bool {
        if !self.started() {
            return false;
        }
        !self.released.swap(true, Ordering::AcqRel)
    }

    fn released(&self) -> bool {
        self.released.load(Ordering::Acquire)
    }
}

#[derive(Clone, Debug, Default)]
pub struct RequestState {
    pub httpgrpc_request_size: i64,
    pub write_request_size: i64,
    pub reactive_limiter_permit_acquired: bool,
    /// Shared exactly-once cleanup claim; cloning RequestState keeps ownership shared.
    pub inflight_cleanup: Arc<InflightCleanup>,
    /// Go's requestStateKey context marker: set once start_push_request has
    /// successfully admitted this logical request, making repeated starts no-ops.
    pub inflight_started: bool,
    /// RW2 counts, populated only once the request has passed the
    /// distributor's admission checks (limits middleware).
    pub write_response_stats: Option<WriteResponseStats>,
    /// Go `WriteRequest.unmarshalFromRW2`, reported as the `version` label.
    pub unmarshal_from_rw2: bool,
    /// Go `Request.artificialDelay`; `None` is Go's -1 (no delay configured).
    pub artificial_delay: Option<Duration>,
    /// Uncompressed original request body size (wire bytes before protocol conversion).
    pub uncompressed_body_size: usize,
    /// Optional cached raw RW1 `TimeSeries` wire bytes aligned with `req.timeseries`
    /// (mirrors Go `PreallocTimeseries.marshalledData`).
    pub raw_timeseries: Vec<Option<bytes::Bytes>>,
}

impl RequestState {
    /// Go limitsMiddleware: `rs.pushHandlerPerformsCleanup = true`.
    pub fn claim_inflight_cleanup(&mut self) {
        self.inflight_cleanup.claim_handler();
    }
}

/// RAII release for a shared request's inflight counters. The cleanup record is
/// shared, so whichever of the gRPC limiter, HTTP handler, or a dropped future
/// releases first wins; all others become no-ops.
pub struct InflightCleanupGuard {
    distributor: Arc<Distributor>,
    cleanup: Arc<InflightCleanup>,
    armed: bool,
}

impl InflightCleanupGuard {
    pub(crate) fn new(distributor: &Arc<Distributor>, state: &RequestState) -> Self {
        Self {
            distributor: Arc::clone(distributor),
            cleanup: Arc::clone(&state.inflight_cleanup),
            armed: true,
        }
    }

    pub(crate) fn release(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        if self.cleanup.try_release() {
            self.distributor
                .decrease_inflight_push_request_counters_from_cleanup(&self.cleanup);
        }
    }
}

impl Drop for InflightCleanupGuard {
    fn drop(&mut self) {
        self.release();
    }
}

struct InflightRequestGuard<'a> {
    distributor: &'a Distributor,
    cleanup: Arc<InflightCleanup>,
    armed: bool,
}

impl<'a> InflightRequestGuard<'a> {
    fn new(distributor: &'a Distributor, state: &RequestState) -> Self {
        Self {
            distributor,
            cleanup: Arc::clone(&state.inflight_cleanup),
            armed: true,
        }
    }

    fn release(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        if self.cleanup.try_release() {
            self.distributor
                .decrease_inflight_push_request_counters_from_cleanup(&self.cleanup);
        }
    }
}

impl Drop for InflightRequestGuard<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

#[derive(Clone)]
pub struct InflightRequestState {
    pub httpgrpc_request_size: i64,
    pub write_request_size: i64,
}

pub struct DistributorMetrics {
    pub received_requests: Option<CounterVec>,
    pub received_samples: Option<CounterVec>,
    pub received_exemplars: Option<CounterVec>,
    pub received_metadata: Option<CounterVec>,
    pub received_native_histogram_samples: Option<CounterVec>,
    pub received_native_histogram_buckets: Option<CounterVec>,
    pub received_bytes: Option<CounterVec>,
    pub incoming_requests: Option<CounterVec>,
    pub incoming_samples: Option<CounterVec>,
    pub incoming_exemplars: Option<CounterVec>,
    pub incoming_metadata: Option<CounterVec>,
    pub non_ha_samples: Option<CounterVec>,
    pub deduped_samples: Option<CounterVec>,
    pub labels_histogram: Option<HistogramVec>,
    pub sample_delay: Option<HistogramVec>,
    pub incoming_samples_per_request: Option<HistogramVec>,
    pub incoming_exemplars_per_request: Option<HistogramVec>,
    pub latest_seen_sample_timestamp_per_user: Option<GaugeVec>,
    pub dropped_native_histograms: Option<CounterVec>,
    pub discarded_samples_too_many_ha_clusters: Option<CounterVec>,
    pub discarded_samples_per_user_series_limit: Option<CounterVec>,
    pub discarded_samples_rate_limited: Option<CounterVec>,
    pub discarded_requests_rate_limited: Option<CounterVec>,
    pub discarded_exemplars_rate_limited: Option<CounterVec>,
    pub discarded_metadata_rate_limited: Option<CounterVec>,
    pub rejected_requests: Option<CounterVec>,
    pub async_usage_tracker_calls: Option<CounterVec>,
    pub async_usage_tracker_calls_with_rejected_series: Option<CounterVec>,
    pub sample_validation: Option<SampleValidationMetrics>,
    pub exemplar_validation: Option<ExemplarValidationMetrics>,
    pub metadata_validation: Option<MetadataValidationMetrics>,
    pub inflight_push_requests: Option<Gauge>,
    pub inflight_push_requests_bytes: Option<Gauge>,
    pub ingestion_rate_samples_per_second: Option<Gauge>,
    pub instance_limits: Option<GaugeVec>,
    pub ingest_storage_enabled: Option<Gauge>,
    pub replication_factor: Option<Gauge>,
    pub query_duration: Option<HistogramVec>,
    pub hash_collision_count: Option<Counter>,
    pub ingester_client_request_duration: Option<HistogramVec>,
    pub ingester_client_transferred_bytes: Option<CounterVec>,
    pub ingester_clients: Option<Gauge>,
    pub ingester_client_tracker: IngesterClientTracker,
    per_tenant: parking_lot::RwLock<HashMap<String, Arc<PerTenantMetrics>>>,
}

/// Lazily resolved child handles of the per-user metric vectors, so a push resolves its labels
/// once instead of once per metric. Children are created on first use, exactly when the
/// uncached `with_label_values` call would have created them.
pub struct PerTenantMetrics {
    user: String,
    incoming_requests_rw1: std::sync::OnceLock<Option<Counter>>,
    incoming_requests_rw2: std::sync::OnceLock<Option<Counter>>,
    incoming_samples: std::sync::OnceLock<Option<Counter>>,
    incoming_exemplars: std::sync::OnceLock<Option<Counter>>,
    incoming_metadata: std::sync::OnceLock<Option<Counter>>,
    incoming_samples_per_request: std::sync::OnceLock<Option<prometheus::Histogram>>,
    incoming_exemplars_per_request: std::sync::OnceLock<Option<prometheus::Histogram>>,
    latest_seen_sample_timestamp_per_user: std::sync::OnceLock<Option<Gauge>>,
    sample_delay: std::sync::OnceLock<Option<prometheus::Histogram>>,
    received_requests: std::sync::OnceLock<Option<Counter>>,
    received_samples: std::sync::OnceLock<Option<Counter>>,
    received_native_histogram_samples: std::sync::OnceLock<Option<Counter>>,
    received_native_histogram_buckets: std::sync::OnceLock<Option<Counter>>,
    received_exemplars: std::sync::OnceLock<Option<Counter>>,
    received_metadata: std::sync::OnceLock<Option<Counter>>,
    received_bytes: std::sync::OnceLock<Option<Counter>>,
}

macro_rules! per_tenant_accessor {
    ($name:ident, $field:ident, $ty:ty, $vec:ty) => {
        pub fn $name<'a>(&'a self, metrics: &DistributorMetrics) -> Option<&'a $ty> {
            self.$field
                .get_or_init(|| {
                    let vec: &Option<$vec> = &metrics.$name;
                    vec.as_ref()
                        .map(|v| v.with_label_values(&[self.user.as_str()]))
                })
                .as_ref()
        }
    };
}

impl PerTenantMetrics {
    fn new(user: &str) -> Self {
        Self {
            user: user.to_string(),
            incoming_requests_rw1: Default::default(),
            incoming_requests_rw2: Default::default(),
            incoming_samples: Default::default(),
            incoming_exemplars: Default::default(),
            incoming_metadata: Default::default(),
            incoming_samples_per_request: Default::default(),
            incoming_exemplars_per_request: Default::default(),
            latest_seen_sample_timestamp_per_user: Default::default(),
            sample_delay: Default::default(),
            received_requests: Default::default(),
            received_samples: Default::default(),
            received_native_histogram_samples: Default::default(),
            received_native_histogram_buckets: Default::default(),
            received_exemplars: Default::default(),
            received_metadata: Default::default(),
            received_bytes: Default::default(),
        }
    }

    pub fn incoming_requests(&self, metrics: &DistributorMetrics, rw2: bool) -> Option<&Counter> {
        let (cell, version) = if rw2 {
            (&self.incoming_requests_rw2, REMOTE_WRITE_VERSION_2)
        } else {
            (&self.incoming_requests_rw1, REMOTE_WRITE_VERSION_1)
        };
        cell.get_or_init(|| {
            metrics
                .incoming_requests
                .as_ref()
                .map(|v| v.with_label_values(&[self.user.as_str(), version]))
        })
        .as_ref()
    }

    per_tenant_accessor!(incoming_samples, incoming_samples, Counter, CounterVec);
    per_tenant_accessor!(incoming_exemplars, incoming_exemplars, Counter, CounterVec);
    per_tenant_accessor!(incoming_metadata, incoming_metadata, Counter, CounterVec);
    per_tenant_accessor!(
        incoming_samples_per_request,
        incoming_samples_per_request,
        prometheus::Histogram,
        HistogramVec
    );
    per_tenant_accessor!(
        incoming_exemplars_per_request,
        incoming_exemplars_per_request,
        prometheus::Histogram,
        HistogramVec
    );
    per_tenant_accessor!(
        latest_seen_sample_timestamp_per_user,
        latest_seen_sample_timestamp_per_user,
        Gauge,
        GaugeVec
    );
    per_tenant_accessor!(
        sample_delay,
        sample_delay,
        prometheus::Histogram,
        HistogramVec
    );
    per_tenant_accessor!(received_requests, received_requests, Counter, CounterVec);
    per_tenant_accessor!(received_samples, received_samples, Counter, CounterVec);
    per_tenant_accessor!(
        received_native_histogram_samples,
        received_native_histogram_samples,
        Counter,
        CounterVec
    );
    per_tenant_accessor!(
        received_native_histogram_buckets,
        received_native_histogram_buckets,
        Counter,
        CounterVec
    );
    per_tenant_accessor!(received_exemplars, received_exemplars, Counter, CounterVec);
    per_tenant_accessor!(received_metadata, received_metadata, Counter, CounterVec);
    per_tenant_accessor!(received_bytes, received_bytes, Counter, CounterVec);
}

/// Go's three `cortex_distributor_instance_limits` GaugeFuncs: the effective
/// limits are read at scrape time.
struct InstanceLimitsCollector {
    gauge: GaugeVec,
    default_limits: InstanceLimits,
    limits_fn: Option<Arc<dyn Fn() -> InstanceLimits + Send + Sync>>,
}

impl prometheus::core::Collector for InstanceLimitsCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        self.gauge.desc()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let limits = match &self.limits_fn {
            Some(f) => effective_instance_limits(Some(&f())),
            None => effective_instance_limits(Some(&self.default_limits)),
        };
        self.gauge
            .with_label_values(&["max_inflight_push_requests"])
            .set(limits.max_inflight_push_requests as f64);
        self.gauge
            .with_label_values(&["max_inflight_push_requests_bytes"])
            .set(limits.max_inflight_push_requests_bytes as f64);
        self.gauge
            .with_label_values(&["max_ingestion_rate"])
            .set(limits.max_ingestion_rate);
        self.gauge.collect()
    }
}

fn counter_vec(
    reg: Option<&Registry>,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Option<CounterVec> {
    let counter = CounterVec::new(Opts::new(name, help), labels).ok()?;
    if let Some(reg) = reg {
        reg.register(Box::new(counter.clone())).ok()?;
    }
    Some(counter)
}

fn gauge_vec(reg: Option<&Registry>, name: &str, help: &str, labels: &[&str]) -> Option<GaugeVec> {
    let gauge = GaugeVec::new(Opts::new(name, help), labels).ok()?;
    if let Some(reg) = reg {
        reg.register(Box::new(gauge.clone())).ok()?;
    }
    Some(gauge)
}

fn gauge(reg: Option<&Registry>, name: &str, help: &str) -> Option<Gauge> {
    let gauge = Gauge::with_opts(Opts::new(name, help)).ok()?;
    if let Some(reg) = reg {
        reg.register(Box::new(gauge.clone())).ok()?;
    }
    Some(gauge)
}

fn histogram_vec(
    reg: Option<&Registry>,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Option<HistogramVec> {
    let histogram = HistogramVec::new(prometheus::HistogramOpts::new(name, help), labels).ok()?;
    if let Some(reg) = reg {
        reg.register(Box::new(histogram.clone())).ok()?;
    }
    Some(histogram)
}

fn histogram_vec_with_buckets(
    reg: Option<&Registry>,
    name: &str,
    help: &str,
    labels: &[&str],
    buckets: Vec<f64>,
) -> Option<HistogramVec> {
    let histogram = HistogramVec::new(
        prometheus::HistogramOpts::new(name, help).buckets(buckets),
        labels,
    )
    .ok()?;
    if let Some(reg) = reg {
        reg.register(Box::new(histogram.clone())).ok()?;
    }
    Some(histogram)
}

/// Go histogram with only native buckets: its text exposition has just the
/// implicit +Inf bucket. The Rust prometheus crate turns an empty bucket list
/// into DefBuckets, so pass a lone +Inf sentinel and let it strip that.
fn histogram_vec_without_classic_buckets(
    reg: Option<&Registry>,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Option<HistogramVec> {
    histogram_vec_with_buckets(reg, name, help, labels, vec![f64::INFINITY])
}

fn discarded_counter(
    reg: Option<&Registry>,
    name: &str,
    help: &str,
    reason: &str,
    labels: &[&str],
) -> Option<CounterVec> {
    let counter =
        CounterVec::new(Opts::new(name, help).const_label("reason", reason), labels).ok()?;
    if let Some(reg) = reg {
        reg.register(Box::new(counter.clone())).ok()?;
    }
    Some(counter)
}

/// Go `DeletePartialMatch(prometheus.Labels{"user": user})`.
fn delete_partial_match_user(counter: &CounterVec, user: &str) {
    let variable: Vec<String> = prometheus::core::Collector::desc(counter)
        .first()
        .map(|desc| desc.variable_labels.clone())
        .unwrap_or_default();
    let label_sets: Vec<Vec<(String, String)>> = prometheus::core::Collector::collect(counter)
        .iter()
        .flat_map(|family| family.get_metric())
        .map(|metric| {
            metric
                .get_label()
                .iter()
                .filter(|l| variable.iter().any(|name| name == l.get_name()))
                .map(|l| (l.get_name().to_string(), l.get_value().to_string()))
                .collect::<Vec<_>>()
        })
        .filter(|labels| labels.iter().any(|(k, v)| k == "user" && v == user))
        .collect();
    for labels in label_sets {
        let map: std::collections::HashMap<&str, &str> = labels
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let _ = counter.remove(&map);
    }
}

fn discarded_samples(reg: Option<&Registry>, reason: &str) -> Option<CounterVec> {
    discarded_counter(
        reg,
        "cortex_discarded_samples_total",
        "The total number of samples that were discarded.",
        reason,
        &["user", "group"],
    )
}

fn discarded_requests(reg: Option<&Registry>, reason: &str) -> Option<CounterVec> {
    discarded_counter(
        reg,
        "cortex_discarded_requests_total",
        "The total number of requests that were discarded.",
        reason,
        &["user"],
    )
}

fn discarded_exemplars(reg: Option<&Registry>, reason: &str) -> Option<CounterVec> {
    discarded_counter(
        reg,
        "cortex_discarded_exemplars_total",
        "The total number of exemplars that were discarded.",
        reason,
        &["user"],
    )
}

fn discarded_metadata(reg: Option<&Registry>, reason: &str) -> Option<CounterVec> {
    discarded_counter(
        reg,
        "cortex_discarded_metadata_total",
        "The total number of metadata that were discarded.",
        reason,
        &["user"],
    )
}

impl DistributorMetrics {
    pub fn new(reg: Option<&Registry>) -> Self {
        Self {
            received_requests: counter_vec(
                reg,
                "cortex_distributor_received_requests_total",
                "The total number of received requests, excluding rejected and deduped requests.",
                &["user"],
            ),
            received_samples: counter_vec(
                reg,
                "cortex_distributor_received_samples_total",
                "The total number of received samples, including native histogram samples, excluding rejected and deduped samples.",
                &["user"],
            ),
            received_exemplars: counter_vec(
                reg,
                "cortex_distributor_received_exemplars_total",
                "The total number of received exemplars, excluding rejected and deduped exemplars.",
                &["user"],
            ),
            received_metadata: counter_vec(
                reg,
                "cortex_distributor_received_metadata_total",
                "The total number of received metadata, excluding rejected.",
                &["user"],
            ),
            received_native_histogram_samples: counter_vec(
                reg,
                "cortex_distributor_received_native_histogram_samples_total",
                "The total number of received native histogram samples, excluding rejected and deduped samples.",
                &["user"],
            ),
            received_native_histogram_buckets: counter_vec(
                reg,
                "cortex_distributor_received_native_histogram_buckets_total",
                "The total number of received native histogram buckets, excluding rejected and deduped samples.",
                &["user"],
            ),
            received_bytes: counter_vec(
                reg,
                "cortex_distributor_received_bytes_total",
                "The total number of uncompressed bytes received in the original request body (before any protocol conversion).",
                &["user"],
            ),
            incoming_requests: counter_vec(
                reg,
                "cortex_distributor_requests_in_total",
                "The total number of requests that have come in to the distributor, including rejected or deduped requests.",
                &["user", "version"],
            ),
            incoming_samples: counter_vec(
                reg,
                "cortex_distributor_samples_in_total",
                "The total number of samples that have come in to the distributor, including rejected or deduped samples.",
                &["user"],
            ),
            incoming_exemplars: counter_vec(
                reg,
                "cortex_distributor_exemplars_in_total",
                "The total number of exemplars that have come in to the distributor, including rejected or deduped exemplars.",
                &["user"],
            ),
            incoming_metadata: counter_vec(
                reg,
                "cortex_distributor_metadata_in_total",
                "The total number of metadata the have come in to the distributor, including rejected.",
                &["user"],
            ),
            non_ha_samples: counter_vec(
                reg,
                "cortex_distributor_non_ha_samples_received_total",
                "The total number of received samples for a user that has HA tracking turned on, but the sample didn't contain both HA labels.",
                &["user"],
            ),
            deduped_samples: counter_vec(
                reg,
                "cortex_distributor_deduped_samples_total",
                "The total number of deduplicated samples.",
                &["user", "cluster"],
            ),
            labels_histogram: histogram_vec_with_buckets(
                reg,
                "cortex_labels_per_sample",
                "Number of labels per sample.",
                &[],
                vec![5.0, 10.0, 15.0, 20.0, 25.0],
            ),
            sample_delay: histogram_vec_without_classic_buckets(
                reg,
                "cortex_distributor_sample_delay_seconds",
                "Number of seconds by which a sample came in late wrt wallclock.",
                &["user"],
            ),
            incoming_samples_per_request: histogram_vec_without_classic_buckets(
                reg,
                "cortex_distributor_samples_per_request",
                "Number of samples per request before deduplication and validation.",
                &["user"],
            ),
            incoming_exemplars_per_request: histogram_vec_without_classic_buckets(
                reg,
                "cortex_distributor_exemplars_per_request",
                "Number of exemplars per request before deduplication and validation.",
                &["user"],
            ),
            latest_seen_sample_timestamp_per_user: gauge_vec(
                reg,
                "cortex_distributor_latest_seen_sample_timestamp_seconds",
                "Unix timestamp of latest received sample per user.",
                &["user"],
            ),
            dropped_native_histograms: counter_vec(
                reg,
                "cortex_distributor_dropped_native_histograms_total",
                "The total number of native histograms that were silently dropped because native histograms ingestion is disabled.",
                &["user"],
            ),
            discarded_samples_too_many_ha_clusters: discarded_samples(reg, "too_many_ha_clusters"),
            discarded_samples_per_user_series_limit: discarded_samples(
                reg,
                "per_user_active_series_limit",
            ),
            discarded_samples_rate_limited: discarded_samples(reg, "rate_limited"),
            discarded_requests_rate_limited: discarded_requests(reg, "rate_limited"),
            discarded_exemplars_rate_limited: discarded_exemplars(reg, "rate_limited"),
            discarded_metadata_rate_limited: discarded_metadata(reg, "rate_limited"),
            rejected_requests: counter_vec(
                reg,
                "cortex_distributor_instance_rejected_requests_total",
                "Requests discarded for hitting per-instance limits",
                &["reason"],
            ),
            async_usage_tracker_calls: counter_vec(
                reg,
                "cortex_distributor_async_usage_tracker_calls_total",
                "The total number of asynchronous usage-tracker calls performed per user.",
                &["user"],
            ),
            async_usage_tracker_calls_with_rejected_series: counter_vec(
                reg,
                "cortex_distributor_async_usage_tracker_calls_with_rejected_series_total",
                "The total number of asynchronous usage-tracker calls that rejected series per user.",
                &["user"],
            ),
            sample_validation: reg
                .and_then(|reg| crate::validate::new_sample_validation_metrics(reg).ok()),
            exemplar_validation: reg
                .and_then(|reg| crate::validate::new_exemplar_validation_metrics(reg).ok()),
            metadata_validation: reg
                .and_then(|reg| crate::validate::new_metadata_validation_metrics(reg).ok()),
            inflight_push_requests: gauge(
                reg,
                "cortex_distributor_inflight_push_requests",
                "Current number of inflight push requests in distributor.",
            ),
            inflight_push_requests_bytes: gauge(
                reg,
                "cortex_distributor_inflight_push_requests_bytes",
                "Current sum of inflight push requests in distributor in bytes.",
            ),
            ingestion_rate_samples_per_second: gauge(
                reg,
                "cortex_distributor_ingestion_rate_samples_per_second",
                "Current ingestion rate in samples/sec that distributor is using to limit access.",
            ),
            instance_limits: GaugeVec::new(
                Opts::new(
                    "cortex_distributor_instance_limits",
                    "Instance limits used by this distributor.",
                ),
                &["limit"],
            )
            .ok(),
            ingest_storage_enabled: gauge(
                reg,
                "cortex_distributor_ingest_storage_enabled",
                "Whether writes are being processed via ingest storage. Equal to 1 if ingest storage is enabled, 0 if disabled.",
            ),
            replication_factor: gauge(
                reg,
                "cortex_distributor_replication_factor",
                "The configured replication factor.",
            ),
            query_duration: histogram_vec(
                reg,
                "cortex_distributor_query_duration_seconds",
                "Time spent executing expression and exemplar queries.",
                &["method", "status_code"],
            ),
            hash_collision_count: reg.and_then(|reg| {
                let counter = Counter::new(
                    "cortex_distributor_hash_collisions_total",
                    "Number of times a hash collision was detected when de-duplicating samples.",
                )
                .ok()?;
                reg.register(Box::new(counter.clone())).ok()?;
                Some(counter)
            }),
            ingester_client_request_duration: reg.and_then(|reg| {
                let buckets = prometheus::exponential_buckets(0.001, 4.0, 8).ok()?;
                let hist = HistogramVec::new(
                    prometheus::HistogramOpts::new(
                        "cortex_ingester_client_request_duration_seconds",
                        "Time spent doing Ingester requests.",
                    )
                    .buckets(buckets),
                    &["operation", "status_code"],
                )
                .ok()?;
                reg.register(Box::new(hist.clone())).ok()?;
                Some(hist)
            }),
            ingester_client_transferred_bytes: counter_vec(
                reg,
                "cortex_ingester_client_transferred_bytes_total",
                "Total bytes transferred to/from the ingester.",
                &["ingester_zone"],
            ),
            ingester_clients: None,
            ingester_client_tracker: IngesterClientTracker::default(),
            per_tenant: parking_lot::RwLock::new(HashMap::new()),
        }
    }

    /// The cached per-user child handles; one map lookup per request.
    pub fn per_tenant_metrics(&self, user: &str) -> Arc<PerTenantMetrics> {
        if let Some(cached) = self.per_tenant.read().get(user) {
            return Arc::clone(cached);
        }
        let mut cache = self.per_tenant.write();
        Arc::clone(
            cache
                .entry(user.to_string())
                .or_insert_with(|| Arc::new(PerTenantMetrics::new(user))),
        )
    }

    pub(crate) fn inc(counter: &Option<CounterVec>, labels: &[&str], value: f64) {
        if let Some(counter) = counter {
            counter.with_label_values(labels).inc_by(value);
        }
    }

    pub fn delete_user_metrics(&self, user: &str) {
        self.per_tenant.write().remove(user);
        for counter in [
            &self.received_requests,
            &self.received_samples,
            &self.received_exemplars,
            &self.received_metadata,
            &self.received_native_histogram_samples,
            &self.received_native_histogram_buckets,
            &self.received_bytes,
            &self.incoming_samples,
            &self.incoming_exemplars,
            &self.incoming_metadata,
            &self.non_ha_samples,
            &self.dropped_native_histograms,
            &self.async_usage_tracker_calls,
            &self.async_usage_tracker_calls_with_rejected_series,
        ]
        .into_iter()
        .flatten()
        {
            let _ = counter.remove_label_values(&[user]);
        }
        if let Some(counter) = &self.incoming_requests {
            let _ = counter.remove_label_values(&[user, REMOTE_WRITE_VERSION_1]);
            let _ = counter.remove_label_values(&[user, REMOTE_WRITE_VERSION_2]);
        }
        for counter in [
            &self.deduped_samples,
            &self.discarded_samples_too_many_ha_clusters,
            &self.discarded_samples_rate_limited,
        ]
        .into_iter()
        .flatten()
        {
            delete_partial_match_user(counter, user);
        }
        if let Some(counter) = &self.latest_seen_sample_timestamp_per_user {
            let _ = counter.remove_label_values(&[user]);
        }
        if let Some(counter) = &self.discarded_requests_rate_limited {
            let _ = counter.remove_label_values(&[user]);
        }
        if let Some(counter) = &self.discarded_exemplars_rate_limited {
            let _ = counter.remove_label_values(&[user]);
        }
        if let Some(counter) = &self.discarded_metadata_rate_limited {
            let _ = counter.remove_label_values(&[user]);
        }
        if let Some(metrics) = &self.sample_validation {
            metrics.delete_user_metrics(user);
        }
        if let Some(metrics) = &self.exemplar_validation {
            metrics.delete_user_metrics(user);
        }
        if let Some(metrics) = &self.metadata_validation {
            metrics.delete_user_metrics(user);
        }
    }
}

#[derive(Clone)]
pub struct Distributor {
    pub cfg: Config,
    pub partition_ring: Option<Arc<dyn PartitionRing>>,
    pub partition_writer: Option<Arc<dyn PartitionWriter>>,
    /// Write-path partition rings; overrides `partition_ring` for writes when set.
    pub ingest_partition_rings: Option<IngestPartitionRings>,
    /// Shards series to read compartments. None when compartments are disabled.
    pub compartment_router: Option<mimir_common::compartments::TopicRouter>,
    pub limits: Arc<Overrides>,
    pub ingesters_ring: Arc<dyn PushRing>,
    pub ingester_pool: Arc<dyn IngesterPushPool>,
    pub ingester_pool_instrumented: bool,
    /// Whether classic pushes may take the borrowed fast path
    /// ([`crate::borrowed_classic_push`]). Always `true` in production; tests clear it to
    /// compare against the owned path.
    pub borrowed_classic_push_enabled: bool,
    pub distributors_ring: Option<Arc<dyn ReadLifecycler>>,
    pub healthy_instances_count: Arc<AtomicU32>,
    pub healthy_instances_in_zone_count: Arc<AtomicU32>,
    pub ring_zones_count: Arc<AtomicU32>,
    pub ha_tracker: Option<Arc<dyn HaTracker>>,
    pub ha_dedupe: Option<Arc<HaDedupe>>,
    pub request_rate_limiter: Arc<RateLimiter>,
    pub ingestion_rate_limiter: Arc<RateLimiter>,
    pub ingestion_rate: Arc<EwmaRate>,
    pub inflight_push_requests: Arc<AtomicI64>,
    pub inflight_push_requests_bytes: Arc<AtomicI64>,
    pub metrics: Arc<DistributorMetrics>,
    pub push_metrics: crate::push::PushMetrics,
    pub query: Arc<DistributorQuery>,
    pub reactive_limiter: Option<Arc<DistributorReactiveLimiter>>,
    pub cost_attribution: Option<Arc<crate::costattribution::Manager>>,
    pub state: Arc<AtomicU8>,
    pub now: Arc<dyn Fn() -> SystemTime + Send + Sync>,
    pub async_sleep: AsyncSleepFn,
    pub usage_tracker: Option<Arc<dyn crate::distributor_middleware::UsageTracker>>,
    pub do_batch_push_workers_count: Arc<AtomicI64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ServiceState {
    New = 0,
    Starting = 1,
    Running = 2,
    Stopping = 3,
    Terminated = 4,
    Failed = 5,
}

impl ServiceState {
    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Starting,
            2 => Self::Running,
            3 => Self::Stopping,
            4 => Self::Terminated,
            5 => Self::Failed,
            _ => Self::New,
        }
    }
}

pub struct EwmaRate {
    alpha: f64,
    interval_secs: f64,
    new_events: AtomicI64,
    state: parking_lot::Mutex<(f64, bool)>,
}

impl EwmaRate {
    pub fn new(alpha: f64, interval: Duration) -> Self {
        Self {
            alpha,
            interval_secs: interval.as_secs_f64().max(0.001),
            new_events: AtomicI64::new(0),
            state: parking_lot::Mutex::new((0.0, false)),
        }
    }

    pub fn add(&self, delta: i64) {
        self.new_events.fetch_add(delta, Ordering::Relaxed);
    }

    pub fn rate(&self) -> f64 {
        self.state.lock().0
    }

    pub fn tick(&self) {
        let new_events = self.new_events.swap(0, Ordering::AcqRel);
        let instant_rate = new_events as f64 / self.interval_secs;
        let mut state = self.state.lock();
        if state.1 {
            state.0 += self.alpha * (instant_rate - state.0);
        } else {
            state.1 = true;
            state.0 = instant_rate;
        }
    }
}

pub struct DistributorBuilder {
    pub cfg: Config,
    pub partition_ring: Option<Arc<dyn PartitionRing>>,
    pub partition_writer: Option<Arc<dyn PartitionWriter>>,
    pub ingest_partition_rings: Option<IngestPartitionRings>,
    pub compartment_router: Option<mimir_common::compartments::TopicRouter>,
    pub limits: Arc<Overrides>,
    pub ring: Arc<dyn PushRing>,
    pub pool: Arc<dyn IngesterPushPool>,
    pub reg: Option<Registry>,
    pub ha_tracker: Option<Arc<dyn HaTracker>>,
    pub ha_dedupe: Option<Arc<HaDedupe>>,
    pub distributors_ring: Option<Arc<dyn ReadLifecycler>>,
    pub cost_attribution: Option<Arc<crate::costattribution::Manager>>,
    pub query_ring: Option<Arc<dyn crate::query::QueryRing>>,
    pub query_client_pool: Option<Arc<dyn crate::query::IngesterClientPool>>,
    pub query_partition_rings: Option<Arc<dyn crate::query::QueryPartitionRingSet>>,
    pub ingester_clients: Option<Gauge>,
    pub now: Option<Arc<dyn Fn() -> SystemTime + Send + Sync>>,
    pub async_sleep: Option<AsyncSleepFn>,
    pub state: ServiceState,
}

impl DistributorBuilder {
    pub fn new(
        cfg: Config,
        limits: Arc<Overrides>,
        ring: Arc<dyn PushRing>,
        pool: Arc<dyn IngesterPushPool>,
    ) -> Self {
        Self {
            cfg,
            limits,
            ring,
            pool,
            partition_ring: None,
            partition_writer: None,
            ingest_partition_rings: None,
            compartment_router: None,
            reg: None,
            ha_tracker: None,
            ha_dedupe: None,
            distributors_ring: None,
            cost_attribution: None,
            query_ring: None,
            query_client_pool: None,
            query_partition_rings: None,
            ingester_clients: None,
            now: None,
            async_sleep: None,
            state: ServiceState::Running,
        }
    }

    pub fn build(self) -> Distributor {
        self.try_build()
            .unwrap_or_else(|err| panic!("invalid distributor configuration: {err}"))
    }

    pub fn try_build(self) -> Result<Distributor, String> {
        let reg = self.reg.as_ref();
        let limits_for_rate = Arc::clone(&self.limits);
        let healthy = Arc::new(AtomicU32::new(1));
        let healthy_zone = Arc::new(AtomicU32::new(1));
        let zones = Arc::new(AtomicU32::new(1));
        let ring: Arc<dyn ReadLifecycler> = self.distributors_ring.clone().unwrap_or_else(|| {
            Arc::new(StaticLifecycler::new(
                Arc::clone(&healthy),
                Arc::clone(&healthy_zone),
                Arc::clone(&zones),
            ))
        });

        let request_rate_limiter = Arc::new(RateLimiter::new(
            new_request_rate_strategy(Arc::clone(&limits_for_rate)),
            Duration::from_secs(10),
        ));
        let ingestion_strategy = if self.distributors_ring.is_some() {
            new_global_rate_strategy_with_burst_factor(
                Arc::clone(&limits_for_rate),
                Arc::clone(&ring),
                false,
            )
        } else {
            new_infinite_rate_strategy()
        };
        let ingestion_rate_limiter = Arc::new(RateLimiter::new(
            ingestion_strategy,
            Duration::from_secs(10),
        ));
        let reactive_limiter = crate::reactivelimiter::new_distributor_reactive_limiter(
            &self.cfg.reactive_limiter,
            reg,
        )?;
        let mut metrics_inner = DistributorMetrics::new(reg);
        metrics_inner.ingester_clients = self.ingester_clients.clone();
        metrics_inner.ingester_client_tracker =
            IngesterClientTracker::new(metrics_inner.ingester_clients.clone());
        let metrics = Arc::new(metrics_inner);
        if let Some(counter) = &metrics.rejected_requests {
            for reason in [
                REASON_DISTRIBUTOR_MAX_INGESTION_RATE,
                REASON_DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS,
                REASON_DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS_BYTES,
            ] {
                counter.with_label_values(&[reason]);
            }
        }
        if let (Some(reg), Some(gauge)) = (reg, &metrics.instance_limits) {
            let _ = reg.register(Box::new(InstanceLimitsCollector {
                gauge: gauge.clone(),
                default_limits: self.cfg.default_limits.clone(),
                limits_fn: self.cfg.instance_limits_fn.clone(),
            }));
        }
        if let Some(gauge) = &metrics.ingest_storage_enabled {
            gauge.set(if self.cfg.ingest_storage_enabled {
                1.0
            } else {
                0.0
            });
        }
        if let Some(gauge) = &metrics.replication_factor {
            gauge.set(self.ring.replication_factor() as f64);
        }
        let query_limits: Arc<dyn QueryLimits> = Arc::new(self.limits.as_ref().clone());
        let query_ring = self
            .query_ring
            .unwrap_or_else(|| Arc::new(QueryRingFromPush::new(Arc::clone(&self.ring))));
        let client_metrics = IngesterClientMetrics {
            request_duration: metrics.ingester_client_request_duration.clone(),
            transferred_bytes: metrics.ingester_client_transferred_bytes.clone(),
            ingester_clients: metrics.ingester_clients.clone(),
            ingester_client_tracker: metrics.ingester_client_tracker.clone(),
        };
        let ingester_pool_instrumented = self.pool.attach_client_metrics(client_metrics.clone());
        let raw_query_pool = self
            .query_client_pool
            .unwrap_or_else(|| Arc::new(EmptyQueryClientPool));
        // Go has one shared pool per process; both Rust pools share the
        // refcounted address tracker so -target=all counts an address once.
        let query_client_metrics = client_metrics;
        let query_pool_instrumented = raw_query_pool.attach_client_metrics(query_client_metrics);
        let query_pool: Arc<dyn crate::query::IngesterClientPool> = if !query_pool_instrumented {
            if let Some(hist) = &metrics.ingester_client_request_duration {
                Arc::new(crate::query::InstrumentedQueryClientPool::new(
                    raw_query_pool,
                    hist.clone(),
                ))
            } else {
                raw_query_pool
            }
        } else {
            raw_query_pool
        };
        let mut query = DistributorQuery::new(
            QueryConfig {
                ingest_storage_enabled: self.cfg.ingest_storage_enabled,
                shuffle_sharding_enabled: self.cfg.shuffle_sharding_enabled,
                ingesters_lookback_period: self.cfg.ingesters_lookback_period,
                streaming_chunks_per_ingester_series_buffer_size: self
                    .cfg
                    .streaming_chunks_per_ingester_series_buffer_size,
                minimize_ingester_requests: self.cfg.minimize_ingester_requests,
                minimise_ingester_requests_hedging_delay: self
                    .cfg
                    .minimise_ingester_requests_hedging_delay,
                prefer_availability_zones: self.cfg.prefer_availability_zones.clone(),
                compartments_enabled: self.cfg.compartments_enabled,
            },
            query_limits,
            query_ring,
            query_pool,
        );
        if let Some(rings) = self.query_partition_rings {
            query = query.with_partition_rings(rings);
        } else if let Some(partition_ring) = &self.partition_ring {
            let query_partition_ring = DistributorQueryPartitionRing {
                ring: Arc::clone(partition_ring),
                user_id: String::new(),
                shard_size: 0,
                lookback: Duration::ZERO,
            };
            query = query.with_partition_rings(Arc::new(crate::query::StaticPartitionRings::new(
                vec![Arc::new(query_partition_ring)],
            )));
        }
        let query = Arc::new(query);
        let ha_dedupe = self.ha_dedupe.unwrap_or_else(|| {
            let tracker: Arc<dyn HaTracker> = match &self.ha_tracker {
                Some(tracker) => Arc::clone(tracker),
                None => Arc::new(NopHaTracker::new(Arc::clone(&self.limits))),
            };
            Arc::new(HaDedupe::with_metrics(
                Arc::clone(&self.limits),
                tracker,
                self.cost_attribution.clone(),
                Arc::clone(&metrics),
            ))
        });
        Ok(Distributor {
            cfg: self.cfg,
            partition_ring: self.partition_ring,
            partition_writer: self.partition_writer,
            ingest_partition_rings: self.ingest_partition_rings,
            compartment_router: self.compartment_router,
            limits: self.limits,
            ingesters_ring: self.ring,
            ingester_pool: self.pool,
            ingester_pool_instrumented,
            borrowed_classic_push_enabled: true,
            distributors_ring: self.distributors_ring,
            healthy_instances_count: healthy,
            healthy_instances_in_zone_count: healthy_zone,
            ring_zones_count: zones,
            ha_tracker: self.ha_tracker,
            ha_dedupe: Some(ha_dedupe),
            request_rate_limiter,
            ingestion_rate_limiter,
            ingestion_rate: Arc::new(EwmaRate::new(0.2, INSTANCE_INGESTION_RATE_TICK_INTERVAL)),
            inflight_push_requests: Arc::new(AtomicI64::new(0)),
            inflight_push_requests_bytes: Arc::new(AtomicI64::new(0)),
            metrics,
            push_metrics: crate::push::PushMetrics::new(reg),
            query,
            reactive_limiter,
            cost_attribution: self.cost_attribution,
            state: Arc::new(AtomicU8::new(self.state as u8)),
            now: self.now.unwrap_or_else(|| Arc::new(SystemTime::now)),
            async_sleep: self.async_sleep.unwrap_or_else(|| Arc::new(tokio_sleep)),
            usage_tracker: None,
            do_batch_push_workers_count: Arc::new(AtomicI64::new(0)),
        })
    }
}

pub struct StaticLifecycler {
    healthy: Arc<AtomicU32>,
    healthy_zone: Arc<AtomicU32>,
    zones: Arc<AtomicU32>,
}

impl StaticLifecycler {
    pub fn new(
        healthy: Arc<AtomicU32>,
        healthy_zone: Arc<AtomicU32>,
        zones: Arc<AtomicU32>,
    ) -> Self {
        Self {
            healthy,
            healthy_zone,
            zones,
        }
    }
}

impl ReadLifecycler for StaticLifecycler {
    fn healthy_instances_count(&self) -> usize {
        self.healthy.load(Ordering::Relaxed) as usize
    }

    fn healthy_instances_in_zone_count(&self) -> usize {
        self.healthy_zone.load(Ordering::Relaxed) as usize
    }

    fn zones_count(&self) -> usize {
        self.zones.load(Ordering::Relaxed).max(1) as usize
    }
}

struct QueryRingFromPush {
    ring: Arc<dyn PushRing>,
}

impl QueryRingFromPush {
    fn new(ring: Arc<dyn PushRing>) -> Self {
        Self { ring }
    }
}

impl crate::query::QueryRing for QueryRingFromPush {
    fn get_replication_set_for_operation(
        &self,
        op: Operation,
    ) -> Result<ReplicationSet, QueryError> {
        self.ring
            .get_replication_set_for_operation(op)
            .map_err(QueryError::from)
    }

    fn get_all_healthy(&self, op: Operation) -> Result<ReplicationSet, QueryError> {
        self.ring.get_all_healthy(op).map_err(QueryError::from)
    }

    fn shuffle_shard(&self, user_id: &str, shard_size: usize) -> Arc<dyn crate::query::QueryRing> {
        Arc::new(QueryRingFromPush::new(
            self.ring.clone().shuffle_shard(user_id, shard_size),
        ))
    }

    fn shuffle_shard_with_lookback(
        &self,
        user_id: &str,
        shard_size: usize,
        _lookback: Duration,
        _now: SystemTime,
    ) -> Arc<dyn crate::query::QueryRing> {
        self.shuffle_shard(user_id, shard_size)
    }

    fn replication_factor(&self) -> usize {
        self.ring.replication_factor()
    }

    fn instances_with_tokens_count(&self) -> usize {
        self.ring.instances_count()
    }
}

struct EmptyQueryClientPool;

impl crate::query::IngesterClientPool for EmptyQueryClientPool {
    fn get_client_for_instance<'a>(
        &'a self,
        _instance: &'a mimir_proto::ringpb::InstanceDesc,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Arc<dyn crate::query::IngesterQueryClient>, QueryError>,
    > {
        Box::pin(async { Err(QueryError::message("query client pool not configured")) })
    }
}

impl Distributor {
    pub fn builder(
        cfg: Config,
        limits: Arc<Overrides>,
        ring: Arc<dyn PushRing>,
        pool: Arc<dyn IngesterPushPool>,
    ) -> DistributorBuilder {
        DistributorBuilder::new(cfg, limits, ring, pool)
    }

    pub fn set_state(&self, state: ServiceState) {
        self.state.store(state as u8, Ordering::Release);
    }

    pub fn service_state(&self) -> ServiceState {
        ServiceState::from_u8(self.state.load(Ordering::Acquire))
    }

    pub fn now_ms(&self) -> i64 {
        (self.now)()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }

    pub fn get_instance_limits(&self) -> InstanceLimits {
        if let Some(f) = &self.cfg.instance_limits_fn {
            return effective_instance_limits(Some(&f()));
        }
        effective_instance_limits(Some(&self.cfg.default_limits))
    }

    pub fn healthy_instances_count(&self) -> usize {
        self.healthy_instances_count.load(Ordering::Relaxed) as usize
    }

    pub fn healthy_instances_in_zone_count(&self) -> usize {
        self.healthy_instances_in_zone_count.load(Ordering::Relaxed) as usize
    }

    pub fn zones_count(&self) -> usize {
        self.ring_zones_count.load(Ordering::Relaxed).max(1) as usize
    }

    pub fn start_push_request(
        &self,
        state: &mut RequestState,
        httpgrpc_request_size: i64,
    ) -> Result<InflightRequestState, BoxDynError> {
        if self.service_state() != ServiceState::Running {
            return Err(Arc::new(UnavailableError {
                state: self.service_state(),
            }));
        }
        // Go: startPushRequest returns the existing request state immediately when the
        // request is already in the context. This must be checked before any other logic.
        if state.inflight_started {
            return Ok(InflightRequestState {
                httpgrpc_request_size: state.httpgrpc_request_size,
                write_request_size: state.write_request_size,
            });
        }
        if let Some(rl) = &self.reactive_limiter {
            if !rl.can_acquire_permit() {
                self.inc_rejected(REASON_DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS);
                return Err(Arc::new(crate::errors::ReactiveLimiterExceededError::new(
                    crate::reactivelimiter::err_reactive_limiter_limit_exceeded(),
                )));
            }
        }
        let inflight = self.inflight_push_requests.fetch_add(1, Ordering::AcqRel) + 1;
        let limits = self.get_instance_limits();
        if limits.max_inflight_push_requests > 0 && inflight > limits.max_inflight_push_requests {
            self.inflight_push_requests.fetch_sub(1, Ordering::AcqRel);
            self.inc_rejected(REASON_DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS);
            return Err(Arc::new(
                crate::instance_limits::err_max_inflight_requests_reached(),
            ));
        }
        if limits.max_ingestion_rate > 0.0
            && self.ingestion_rate.rate() >= limits.max_ingestion_rate
        {
            self.inflight_push_requests.fetch_sub(1, Ordering::AcqRel);
            self.inc_rejected(REASON_DISTRIBUTOR_MAX_INGESTION_RATE);
            return Err(Arc::new(
                crate::instance_limits::err_max_ingestion_rate_reached(),
            ));
        }
        if httpgrpc_request_size > 0 && state.httpgrpc_request_size == 0 {
            state.httpgrpc_request_size = httpgrpc_request_size;
            state
                .inflight_cleanup
                .set_httpgrpc_request_size(httpgrpc_request_size);
            let total = self
                .inflight_push_requests_bytes
                .fetch_add(httpgrpc_request_size, Ordering::AcqRel)
                + httpgrpc_request_size;
            if let Err(err) = self
                .check_inflight_bytes(total + DECOMPRESSION_EST_MULTIPLIER * httpgrpc_request_size)
            {
                // Go's defer in startPushRequest calls decreaseInflightPushRequestCounters(rs),
                // which removes both the request count and every recorded byte size.
                self.decrease_inflight_push_request_counters(state);
                state.httpgrpc_request_size = 0;
                state.inflight_cleanup.set_httpgrpc_request_size(0);
                return Err(err);
            }
        }
        state.inflight_started = true;
        state.inflight_cleanup.mark_started();
        self.sync_inflight_gauges();
        Ok(InflightRequestState {
            httpgrpc_request_size: state.httpgrpc_request_size,
            write_request_size: state.write_request_size,
        })
    }

    pub fn check_write_request_size(
        &self,
        state: &mut RequestState,
        write_request_size: i64,
    ) -> Result<(), BoxDynError> {
        if state.write_request_size > 0 {
            return Ok(());
        }
        state.write_request_size = write_request_size;
        state
            .inflight_cleanup
            .set_write_request_size(write_request_size);
        let total = self
            .inflight_push_requests_bytes
            .fetch_add(write_request_size, Ordering::AcqRel)
            + write_request_size;
        self.sync_inflight_gauges();
        // Go's limitsMiddleware registers its cleanup right after
        // startPushRequest, then calls checkWriteRequestSize. On failure the
        // cleanup performs the one-and-only subtraction, so leave both the
        // request state and shared sizes untouched here.
        self.check_inflight_bytes(total)?;
        Ok(())
    }

    fn check_inflight_bytes(&self, inflight_bytes: i64) -> Result<(), BoxDynError> {
        let limits = self.get_instance_limits();
        if limits.max_inflight_push_requests_bytes > 0
            && inflight_bytes > limits.max_inflight_push_requests_bytes
        {
            self.inc_rejected(REASON_DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS_BYTES);
            return Err(Arc::new(
                crate::instance_limits::err_max_inflight_requests_bytes_reached(),
            ));
        }
        Ok(())
    }

    fn inc_rejected(&self, reason: &str) {
        DistributorMetrics::inc(&self.metrics.rejected_requests, &[reason], 1.0);
    }

    fn sync_inflight_gauges(&self) {
        if let Some(gauge) = &self.metrics.inflight_push_requests {
            gauge.set(self.inflight_push_requests.load(Ordering::Relaxed) as f64);
        }
        if let Some(gauge) = &self.metrics.inflight_push_requests_bytes {
            gauge.set(self.inflight_push_requests_bytes.load(Ordering::Relaxed) as f64);
        }
        if let Some(gauge) = &self.metrics.ingestion_rate_samples_per_second {
            gauge.set(self.ingestion_rate.rate());
        }
    }

    pub fn decrease_inflight_push_request_counters(&self, state: &RequestState) {
        self.decrease_inflight_push_request_counters_by_size(
            state.httpgrpc_request_size,
            state.write_request_size,
        );
    }

    pub(crate) fn decrease_inflight_push_request_counters_by_size(
        &self,
        httpgrpc_request_size: i64,
        write_request_size: i64,
    ) {
        self.inflight_push_requests.fetch_sub(1, Ordering::AcqRel);
        let bytes = httpgrpc_request_size + write_request_size;
        if bytes != 0 {
            self.inflight_push_requests_bytes
                .fetch_sub(bytes, Ordering::AcqRel);
        }
        self.sync_inflight_gauges();
    }

    pub(crate) fn decrease_inflight_push_request_counters_from_cleanup(
        &self,
        cleanup: &InflightCleanup,
    ) {
        self.decrease_inflight_push_request_counters_by_size(
            cleanup.httpgrpc_request_size(),
            cleanup.write_request_size(),
        );
    }

    pub fn finish_push_request(&self, state: &RequestState) {
        if !state.inflight_started || state.inflight_cleanup.handler_claimed() {
            return;
        }
        if !state.inflight_cleanup.try_release() {
            return;
        }
        self.decrease_inflight_push_request_counters_from_cleanup(&state.inflight_cleanup);
    }

    /// Synchronous RAII owner for callers that block before the async push path
    /// is polled (OTLP/Influx blocking handlers). Claim the shared state first.
    pub fn inflight_cleanup_guard(self: &Arc<Self>, state: &RequestState) -> InflightCleanupGuard {
        InflightCleanupGuard::new(self, state)
    }

    pub fn cleanup_inactive_user(&self, user: &str) {
        self.metrics.delete_user_metrics(user);
    }

    pub fn remove_group_metrics_for_user(&self, user: &str, group: &str) {
        if let Some(metrics) = &self.metrics.sample_validation {
            metrics.delete_user_metrics_for_group(user, group);
        }
    }

    /// Go: `handlePushError`.
    pub fn handle_push_error(&self, err: &(dyn std::error::Error + 'static)) -> ErrorWithStatus {
        if is_context_canceled(err) {
            return ErrorWithStatus::new(
                err.to_string(),
                mimir_common::errors::Code::Cancelled,
                None,
            )
            .with_ctx_err(mimir_common::errors::ContextError::Canceled);
        }
        if is_context_deadline_exceeded(err) {
            return ErrorWithStatus::new(
                err.to_string(),
                mimir_common::errors::Code::DeadlineExceeded,
                None,
            )
            .with_ctx_err(mimir_common::errors::ContextError::DeadlineExceeded);
        }
        to_error_with_grpc_status(err)
    }

    pub fn get_series_and_metadata_tokens(user_id: &str, req: &WriteRequest) -> (Vec<u32>, usize) {
        let mut keys = Vec::with_capacity(req.timeseries.len() + req.metadata.len());
        let user_hash = mimir_proto::sharding::shard_by_user(user_id);
        for series in &req.timeseries {
            keys.push(token_for_labels_with_user_hash(user_hash, &series.labels));
        }
        let initial_metadata_index = keys.len();
        for metadata in &req.metadata {
            keys.push(token_for_metadata(user_id, &metadata.metric_family_name));
        }
        (keys, initial_metadata_index)
    }

    pub async fn push_request(
        &self,
        user_id: &str,
        req: WriteRequest,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        self.push_request_with_state(user_id, req).await.0
    }

    /// Like `push_request`, but also returns the request state so HTTP handlers
    /// can read post-admission RW2 response statistics.
    pub async fn push_request_with_state(
        &self,
        user_id: &str,
        req: WriteRequest,
    ) -> (Result<WriteResponse, ErrorWithStatus>, RequestState) {
        let uncompressed_body_size = take_push_uncompressed_body_size().unwrap_or(0);
        let initial_state = RequestState {
            uncompressed_body_size,
            ..Default::default()
        };
        self.push_request_with_initial_state(user_id, req, initial_state)
            .await
    }

    /// Pushes an `OtlpPushRequest` (used by OTLP and Influx HTTP handlers), preserving its
    /// original decompressed request body length for `cortex_distributor_received_bytes_total`.
    pub async fn push_otlp_request(
        &self,
        user_id: &str,
        req: &crate::otel::OtlpPushRequest,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        let initial_state = RequestState {
            uncompressed_body_size: req.uncompressed_body_size,
            ..Default::default()
        };
        self.push_request_with_initial_state(user_id, req.write_request(), initial_state)
            .await
            .0
    }

    pub async fn push_request_with_initial_state(
        &self,
        user_id: &str,
        req: WriteRequest,
        mut state: RequestState,
    ) -> (Result<WriteResponse, ErrorWithStatus>, RequestState) {
        let result = self.push_with_state(user_id, req, &mut state).await;
        self.finish_push_request(&state);
        (result, state)
    }

    /// Go's PushWithMiddlewares with a requestState already installed by the gRPC method
    /// limiter in the context. The limiter owns the final `FinishPushRequest` call.
    pub async fn push_with_state_shared(
        &self,
        user_id: &str,
        req: WriteRequest,
        shared: SharedRequestState,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        shared.claim_cleanup();
        let mut state = shared.lock().clone();
        let mut cleanup_guard = InflightRequestGuard::new(self, &state);
        let result = self.push_with_state(user_id, req, &mut state).await;
        cleanup_guard.release();
        *shared.lock() = state;
        result
    }

    pub async fn push_with_state(
        &self,
        user_id: &str,
        req: WriteRequest,
        state: &mut RequestState,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        let started = std::time::Instant::now();
        let result = self.push_with_state_inner(user_id, req, state).await;
        // Go's outerMaybeDelayMiddleware wraps the whole middleware chain,
        // including early-limit and error returns.
        state.artificial_delay = self.finish_artificial_delay(user_id, started).await;
        result
    }

    pub fn timeseries_unmarshal_caching_enabled(&self) -> bool {
        self.cfg
            .timeseries_unmarshal_caching_optimization_enabled
            .unwrap_or_else(mimir_proto::timeseries::is_timeseries_unmarshal_caching_enabled)
    }

    async fn push_with_state_inner(
        &self,
        user_id: &str,
        req: WriteRequest,
        state: &mut RequestState,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        let size = write_request_encoded_len_with_raw(&req, &state.raw_timeseries) as i64;
        if let Err(err) = self.start_push_request(state, 0) {
            return Err(self.handle_push_error(err.as_ref()));
        }
        state.claim_inflight_cleanup();
        let size_check = self.check_write_request_size(state, size);
        let mut inflight_guard = InflightRequestGuard::new(self, state);
        if let Err(err) = size_check {
            return Err(self.handle_push_error(err.as_ref()));
        }
        let mut permit = None;
        if let Some(rl) = &self.reactive_limiter {
            if !state.reactive_limiter_permit_acquired {
                match rl.acquire_permit().await {
                    Ok(p) => {
                        state.reactive_limiter_permit_acquired = true;
                        permit = Some(p);
                    }
                    Err(err) => {
                        self.inc_rejected(REASON_DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS);
                        return Err(self.handle_push_error(
                            &crate::errors::ReactiveLimiterExceededError::new(
                                crate::reactivelimiter::ReactiveLimiterExceededError::from_limit_error(
                                    err,
                                ),
                            ),
                        ));
                    }
                }
            }
        }
        let result = self.push_after_permit(user_id, req, state).await;
        inflight_guard.release();
        if let Some(permit) = permit {
            match &result {
                Err(e) if e.ctx_err == Some(mimir_common::errors::ContextError::Canceled) => {
                    permit.drop_permit()
                }
                _ => permit.record(),
            }
        }
        result
    }

    async fn push_after_permit(
        &self,
        user_id: &str,
        req: WriteRequest,
        state: &mut RequestState,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        if !self
            .request_rate_limiter
            .allow_n(std::time::Instant::now(), user_id, 1)
        {
            DistributorMetrics::inc(
                &self.metrics.discarded_requests_rate_limited,
                &[user_id],
                1.0,
            );
            let limits = self.limits.for_tenant(user_id);
            let err = RequestRateLimitedError::new(limits.request_rate, limits.request_burst_size);
            return Err(self.handle_push_error(&err));
        }

        state.write_response_stats = Some(write_response_stats(&req));
        self.push_inner(user_id, req, state).await
    }

    async fn push_inner(
        &self,
        user_id: &str,
        mut req: WriteRequest,
        state: &mut RequestState,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        let now_ms = self.now_ms();
        let tenant_limits = self.limits.for_tenant(user_id);
        let incoming_float_samples: usize = req.timeseries.iter().map(|ts| ts.samples.len()).sum();
        let incoming_samples: usize = incoming_float_samples
            + req
                .timeseries
                .iter()
                .map(|ts| ts.histograms.len())
                .sum::<usize>();
        let incoming_exemplars: usize = req.timeseries.iter().map(|ts| ts.exemplars.len()).sum();
        let incoming_metadata = req.metadata.len();
        let protocol_version = if state.unmarshal_from_rw2 {
            REMOTE_WRITE_VERSION_2
        } else {
            REMOTE_WRITE_VERSION_1
        };
        DistributorMetrics::inc(
            &self.metrics.incoming_requests,
            &[user_id, protocol_version],
            1.0,
        );
        DistributorMetrics::inc(
            &self.metrics.incoming_samples,
            &[user_id],
            incoming_samples as f64,
        );
        DistributorMetrics::inc(
            &self.metrics.incoming_exemplars,
            &[user_id],
            incoming_exemplars as f64,
        );
        DistributorMetrics::inc(
            &self.metrics.incoming_metadata,
            &[user_id],
            incoming_metadata as f64,
        );
        if let Some(histogram) = &self.metrics.incoming_samples_per_request {
            histogram
                .with_label_values(&[user_id])
                .observe(incoming_float_samples as f64);
        }
        if let Some(histogram) = &self.metrics.incoming_exemplars_per_request {
            histogram
                .with_label_values(&[user_id])
                .observe(incoming_exemplars as f64);
        }

        let group = crate::validate::metrics_group_label(&self.limits, user_id, &req);
        let ha_to_push_error = |err: HaDedupeError| -> BoxDynError {
            match err {
                HaDedupeError::Tracker(HaTrackerError::ReplicasDidNotMatch(e)) => Arc::new(e),
                HaDedupeError::Tracker(HaTrackerError::TooManyClusters(e)) => Arc::new(e),
                other => Arc::new(other),
            }
        };
        let mut deferred_ha_error: Option<BoxDynError> = None;
        let mut raw_timeseries = std::mem::take(&mut state.raw_timeseries);
        if let Some(dedupe) = &self.ha_dedupe {
            if !req.timeseries.is_empty() && dedupe.accept_ha_samples(user_id) {
                if dedupe.per_sample_dedupe(user_id) {
                    let (has_accepted, err) = dedupe
                        .dedupe_per_sample_split_with_raw(
                            user_id,
                            &mut req,
                            &mut raw_timeseries,
                            now_ms,
                            &group,
                        )
                        .await;
                    let err = err.map(ha_to_push_error);
                    if !has_accepted {
                        return match err {
                            Some(err) => Err(self.handle_push_error(err.as_ref())),
                            None => Ok(WriteResponse::default()),
                        };
                    }
                    deferred_ha_error = err;
                } else {
                    let mut next = |req: &mut WriteRequest| -> Result<(), HaDedupeError> {
                        let _ = req;
                        Ok(())
                    };
                    if let Err(err) = dedupe
                        .dedupe_per_request_with_raw(
                            user_id,
                            &mut req,
                            &mut raw_timeseries,
                            now_ms,
                            &group,
                            &mut next,
                        )
                        .await
                    {
                        let push_err = ha_to_push_error(err);
                        return Err(self.handle_push_error(push_err.as_ref()));
                    }
                }
            }
        }

        let result = self
            .push_validated(
                user_id,
                req,
                raw_timeseries,
                now_ms,
                &tenant_limits,
                &group,
                state.uncompressed_body_size,
            )
            .await;
        match (result, deferred_ha_error) {
            (Err(err), _) => Err(err),
            (Ok(resp), None) => Ok(resp),
            (Ok(_), Some(err)) => Err(self.handle_push_error(err.as_ref())),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn push_validated(
        &self,
        user_id: &str,
        mut req: WriteRequest,
        mut raw_timeseries: Vec<Option<bytes::Bytes>>,
        now_ms: i64,
        tenant_limits: &mimir_config::LimitsConfig,
        group: &str,
        uncompressed_body_size: usize,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        self.inc_received_requests(user_id);
        if raw_timeseries.len() != req.timeseries.len() {
            raw_timeseries.clear();
        }
        self.apply_push_middlewares_with_raw(user_id, tenant_limits, &mut req, &mut raw_timeseries);
        let outcome = self.validate_request_with_limits_and_raw(
            user_id,
            tenant_limits,
            &mut req,
            &mut raw_timeseries,
            now_ms,
            group,
        )?;
        if outcome.validated_samples == 0 && outcome.validated_metadata == 0 {
            if let Some(err) = outcome.no_data_error {
                // Matches upstream's hard validationError: soft=false and no
                // rejected-samples count (the count is only meaningful for
                // partial-success responses).
                let validation = ValidationError::from_arc(Arc::from(err));
                return Err(self.handle_push_error(&validation));
            }
            return Ok(WriteResponse::default());
        }
        let validated_samples = outcome.validated_samples;
        let first_validation_error = outcome.first_error;
        let first_metadata_error = outcome.first_metadata_error;
        let rejected_samples = outcome.rejected_samples as i64;

        let total =
            outcome.validated_samples + outcome.validated_exemplars + outcome.validated_metadata;
        let now = std::time::Instant::now();
        if !self.ingestion_rate_limiter.allow_n(now, user_id, total) {
            DistributorMetrics::inc(
                &self.metrics.discarded_samples_rate_limited,
                &[user_id, group],
                outcome.validated_samples as f64,
            );
            if let Some(mgr) = &self.cost_attribution {
                if let Some(tracker) = mgr.sample_tracker(user_id) {
                    if let Some(first) = req.timeseries.first() {
                        tracker.increment_discarded_samples_label_pairs(
                            &first.labels,
                            outcome.validated_samples as f64,
                            crate::validate::REASON_RATE_LIMITED,
                            (self.now)(),
                        );
                    }
                }
            }
            DistributorMetrics::inc(
                &self.metrics.discarded_exemplars_rate_limited,
                &[user_id],
                outcome.validated_exemplars as f64,
            );
            DistributorMetrics::inc(
                &self.metrics.discarded_metadata_rate_limited,
                &[user_id],
                outcome.validated_metadata as f64,
            );
            let limits = &tenant_limits;
            let burst = self.ingestion_rate_limiter.burst(now, user_id) as i64;
            let err: BoxDynError = if total as i64 > burst {
                Arc::new(IngestionBurstSizeLimitedError::new(burst, total as i64))
            } else {
                Arc::new(IngestionRateLimitedError::new(limits.ingestion_rate, burst))
            };
            return Err(self.handle_push_error(err.as_ref()));
        }
        self.ingestion_rate.add(total as i64);

        let (req, mut raw_timeseries, max_series_error) = self
            .apply_max_series_limit(user_id, req, raw_timeseries)
            .await?;
        if raw_timeseries.len() != req.timeseries.len() {
            raw_timeseries.clear();
        }
        if let Some(err) = &max_series_error {
            if req.timeseries.is_empty() {
                return Err(self.handle_push_error(err));
            }
        }

        if req.timeseries.is_empty() && req.metadata.is_empty() {
            return Ok(WriteResponse::default());
        }

        self.update_received_metrics(user_id, &req, uncompressed_body_size);
        let (keys, initial_metadata_index) = Self::get_series_and_metadata_tokens(user_id, &req);
        let req = Arc::new(req);
        let raw_timeseries: Option<Arc<[Option<bytes::Bytes>]>> = (raw_timeseries.len()
            == req.timeseries.len()
            && raw_timeseries.iter().any(Option::is_some))
        .then(|| Arc::from(raw_timeseries));
        let remote_deadline = LazyDeadline::new(self.cfg.remote_timeout);
        let partitions_deadline = if self.cfg.ingest_storage_send_to_ingesters
            && !self.cfg.ingest_storage_max_wait_time.is_zero()
        {
            LazyDeadline::new(self.cfg.ingest_storage_max_wait_time)
        } else {
            remote_deadline.clone()
        };
        let write_result: Result<(), ErrorWithStatus> = if !self.cfg.ingest_storage_enabled {
            let subring = self.ingesters_ring.clone().shuffle_shard(
                user_id,
                tenant_limits.ingestion_tenant_shard_size.max(0) as usize,
            );
            self.send_write_request_to_ingesters(
                user_id,
                subring,
                Arc::clone(&req),
                raw_timeseries,
                &keys,
                initial_metadata_index,
                remote_deadline,
            )
            .await
            .map_err(|err| self.handle_push_error(err.as_ref()))
        } else if self.cfg.ingest_storage_send_to_ingesters {
            let subring = self.ingesters_ring.clone().shuffle_shard(
                user_id,
                tenant_limits.ingestion_tenant_shard_size.max(0) as usize,
            );
            let ingesters = self.send_write_request_to_ingesters(
                user_id,
                subring,
                Arc::clone(&req),
                raw_timeseries.clone(),
                &keys,
                initial_metadata_index,
                remote_deadline,
            );
            let partitions = self.send_write_request_to_partitions(
                user_id,
                Arc::clone(&req),
                raw_timeseries,
                &keys,
                initial_metadata_index,
                &partitions_deadline,
            );
            let (ingesters_res, partitions_res) = tokio::join!(ingesters, partitions);
            if let Err(err) = partitions_res {
                if !(self.cfg.ingest_storage_ignore_errors && ingesters_res.is_ok()) {
                    Err(err)
                } else {
                    Ok(())
                }
            } else {
                ingesters_res.map_err(|err| self.handle_push_error(err.as_ref()))
            }
        } else {
            self.send_write_request_to_partitions(
                user_id,
                req,
                raw_timeseries,
                &keys,
                initial_metadata_index,
                &partitions_deadline,
            )
            .await
        };

        if let Err(err) = write_result {
            let mut err = err;
            if let Some(active) = &max_series_error {
                if let Some(combined) =
                    crate::errors::merge_status_rejected_samples(&err, active.rejected_samples)
                {
                    err = combined;
                }
            }
            if let Some(combined) = crate::errors::merge_status_rejected_samples_including_active(
                &err,
                rejected_samples,
            ) {
                err = combined;
            }
            return Err(err);
        }

        if let Some(mut err) = max_series_error {
            if err.is_soft() && rejected_samples > 0 {
                err.rejected_samples += rejected_samples;
            }
            return Err(self.handle_push_error(&err));
        }
        if let Some(err) = first_validation_error {
            if validated_samples > 0 {
                return Err(self.handle_push_error(&ValidationError::from_arc_soft(
                    Arc::from(err),
                    rejected_samples,
                )));
            }
            return Err(self.handle_push_error(&ValidationError::from_arc(Arc::from(err))));
        }
        if let Some(err) = first_metadata_error {
            return Err(self.handle_push_error(&ValidationError::from_arc(Arc::from(err))));
        }
        Ok(WriteResponse::default())
    }

    fn artificial_delay(&self, user_id: &str) -> Option<Duration> {
        let nanos = self.limits.for_tenant(user_id).ingestion_artificial_delay.0;
        if nanos <= 0 {
            None
        } else {
            Some(Duration::from_nanos(nanos as u64))
        }
    }

    async fn finish_artificial_delay(
        &self,
        user_id: &str,
        started: std::time::Instant,
    ) -> Option<Duration> {
        let delay = self.artificial_delay(user_id)?;
        let remaining = delay.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Some(Duration::ZERO);
        }
        let jittered = duration_with_jitter(remaining, ARTIFICIAL_DELAY_JITTER);
        (self.async_sleep)(jittered).await;
        Some(jittered)
    }

    fn apply_push_middlewares_with_raw(
        &self,
        user_id: &str,
        tenant_limits: &mimir_config::LimitsConfig,
        req: &mut WriteRequest,
        raw_timeseries: &mut Vec<Option<bytes::Bytes>>,
    ) {
        crate::distributor_middleware::relabel_write_request_in_place_with_raw(
            req,
            raw_timeseries,
            user_id,
            &tenant_limits.drop_labels,
            &tenant_limits.metric_relabel_configs,
            self.limits.name_validation_scheme(user_id) == mimir_config::NameValidationScheme::Utf8,
        );
        crate::distributor_middleware::sort_and_filter_write_request_with_raw(req, raw_timeseries);
        if req.timeseries.len() > 1 && tenant_limits.merge_duplicate_timeseries {
            crate::distributor_middleware::merge_write_request_with_raw(req, raw_timeseries);
        }
    }

    async fn apply_max_series_limit(
        &self,
        user_id: &str,
        req: WriteRequest,
        mut raw_timeseries: Vec<Option<bytes::Bytes>>,
    ) -> Result<
        (
            WriteRequest,
            Vec<Option<bytes::Bytes>>,
            Option<ActiveSeriesLimitedError>,
        ),
        ErrorWithStatus,
    > {
        let Some(tracker) = &self.usage_tracker else {
            return Ok((req, raw_timeseries, None));
        };
        let mut middleware = crate::distributor_middleware::MaxSeriesMiddleware::new(
            self.limits.clone(),
            Arc::clone(tracker),
            user_id.to_string(),
        );
        middleware.async_usage_tracker_calls = self.metrics.async_usage_tracker_calls.clone();
        middleware.discarded_samples_per_user_series_limit =
            self.metrics.discarded_samples_per_user_series_limit.clone();
        middleware.compartment_router = self.compartment_router.clone();
        let (_cancel_guard, cancel) = crate::distributor_middleware::PushCancellation::new();
        if let Some(tracker) = middleware.tracker.with_cancellation(cancel) {
            middleware.tracker = tracker;
        }
        let (req, raw_timeseries, error) = tokio::task::spawn_blocking(move || {
            let mut request = Request::new_parsed(req, 0);
            let decision = middleware.pretrack_with_raw(&mut request, &mut raw_timeseries)?;
            Ok::<_, crate::errors::PushError>((
                request.take_request().unwrap_or_default(),
                raw_timeseries,
                decision.error,
            ))
        })
        .await
        .map_err(|err| self.handle_push_error(&MessageError(err.to_string())))?
        .map_err(|err| self.handle_push_error(err.as_ref()))?;
        Ok((req, raw_timeseries, error))
    }

    fn update_cost_attribution(
        &self,
        labels: &[mimir_proto::cortexpb::LabelPair],
        user_id: &str,
        discarded: &std::collections::BTreeMap<String, i64>,
        now: SystemTime,
    ) {
        let Some(mgr) = &self.cost_attribution else {
            return;
        };
        let Some(tracker) = mgr.sample_tracker(user_id) else {
            return;
        };
        for (reason, count) in discarded {
            if reason == REASON_DUPLICATE_TIMESTAMP {
                continue;
            }
            tracker.increment_discarded_samples_label_pairs(labels, *count as f64, reason, now);
        }
    }

    pub(crate) fn partitions_write_timeout(&self) -> Duration {
        if self.cfg.ingest_storage_send_to_ingesters
            && !self.cfg.ingest_storage_max_wait_time.is_zero()
        {
            self.cfg.ingest_storage_max_wait_time
        } else {
            self.cfg.remote_timeout
        }
    }

    /// Go: receivedRequests is incremented in prePushValidationMiddleware
    /// (distributor.go:1552) before validation and rate limiting.
    fn inc_received_requests(&self, user_id: &str) {
        DistributorMetrics::inc(&self.metrics.received_requests, &[user_id], 1.0);
    }

    fn update_received_metrics(
        &self,
        user_id: &str,
        req: &WriteRequest,
        uncompressed_body_size: usize,
    ) {
        if let Some(mgr) = &self.cost_attribution {
            if let Some(tracker) = mgr.sample_tracker(user_id) {
                tracker.increment_received_samples_write_request(req, (self.now)());
            }
        }
        let mut samples = 0usize;
        let mut histograms = 0usize;
        let mut buckets = 0usize;
        let mut exemplars = 0usize;
        for ts in &req.timeseries {
            samples += ts.samples.len();
            exemplars += ts.exemplars.len();
            histograms += ts.histograms.len();
            for histogram in &ts.histograms {
                buckets += histogram_bucket_count(histogram);
            }
        }
        DistributorMetrics::inc(
            &self.metrics.received_samples,
            &[user_id],
            (samples + histograms) as f64,
        );
        DistributorMetrics::inc(
            &self.metrics.received_native_histogram_samples,
            &[user_id],
            histograms as f64,
        );
        DistributorMetrics::inc(
            &self.metrics.received_native_histogram_buckets,
            &[user_id],
            buckets as f64,
        );
        DistributorMetrics::inc(
            &self.metrics.received_exemplars,
            &[user_id],
            exemplars as f64,
        );
        DistributorMetrics::inc(
            &self.metrics.received_metadata,
            &[user_id],
            req.metadata.len() as f64,
        );
        let req_size = if uncompressed_body_size > 0 {
            uncompressed_body_size
        } else {
            prost::Message::encoded_len(req)
        };
        DistributorMetrics::inc(&self.metrics.received_bytes, &[user_id], req_size as f64);
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_write_request_to_partitions(
        &self,
        user_id: &str,
        req: Arc<WriteRequest>,
        raw_timeseries: Option<Arc<[Option<bytes::Bytes>]>>,
        keys: &[u32],
        initial_metadata_index: usize,
        deadline: &LazyDeadline,
    ) -> Result<(), ErrorWithStatus> {
        let rings: Vec<Arc<dyn PartitionRing>> = match &self.ingest_partition_rings {
            Some(rings) => rings(),
            None => self.partition_ring.iter().cloned().collect(),
        };
        let Some(ring) = rings.first() else {
            return Err(self.handle_push_error(&MessageError(
                "ingest storage is enabled but no partition ring is configured".to_string(),
            )));
        };
        let Some(writer) = &self.partition_writer else {
            return Err(self.handle_push_error(&MessageError(
                "ingest storage is enabled but no partition writer is configured".to_string(),
            )));
        };
        let shard_size = self
            .limits
            .for_tenant(user_id)
            .effective_ingestion_partitions_tenant_write_shard_size()
            .max(0) as usize;
        if self.cfg.compartments_enabled {
            return self
                .send_write_request_to_compartments(
                    user_id,
                    &rings,
                    writer,
                    &req,
                    raw_timeseries.as_deref(),
                    shard_size,
                    deadline,
                )
                .await;
        }
        let batch_ring = ring
            .active_partition_batch_ring(user_id, shard_size)
            .map_err(|err| self.handle_push_error(&MessageError(err)))?;
        let partition_keys = batch_ring
            .get_keys_by_partition(None, keys)
            .map_err(|err| {
                let wrapped = crate::errors::wrap_push_error(
                    "send data to partitions",
                    Arc::new(MessageError(err.to_string())),
                );
                self.handle_push_error(wrapped.as_ref())
            })?;
        let requests =
            partition_write_requests(req, raw_timeseries, partition_keys, initial_metadata_index);
        let topic = ring.topic();
        writer
            .write_partitions(&topic, user_id, requests, Some(deadline.remaining()))
            .await
            .map_err(|err| {
                let err = crate::errors::wrap_partitions_push_error_arc(err);
                let err = wrap_deadline_exceeded_push_error(Box::new(err));
                let wrapped =
                    crate::errors::wrap_push_error("send data to partitions", Arc::from(err));
                self.handle_push_error(wrapped.as_ref())
            })
    }

    /// Go: sendWriteRequestToCompartments. Each read compartment has its own partition
    /// ring and topic; a hard error cancels the remaining writes, soft errors are joined.
    #[allow(clippy::too_many_arguments)]
    async fn send_write_request_to_compartments(
        &self,
        user_id: &str,
        rings: &[Arc<dyn PartitionRing>],
        writer: &Arc<dyn PartitionWriter>,
        req: &WriteRequest,
        raw_timeseries: Option<&[Option<bytes::Bytes>]>,
        shard_size: usize,
        deadline: &LazyDeadline,
    ) -> Result<(), ErrorWithStatus> {
        let Some(router) = &self.compartment_router else {
            return Err(self.handle_push_error(&MessageError(
                "ingest storage compartments are enabled but no compartment router is configured"
                    .to_string(),
            )));
        };
        let mut subrings = Vec::with_capacity(rings.len());
        for ring in rings {
            subrings.push(
                ring.active_partition_batch_ring(user_id, shard_size)
                    .map_err(|err| self.handle_push_error(&MessageError(err)))?,
            );
        }
        let (compartments, initial_metadata_index) =
            crate::compartments::get_compartment_tokens_for_write_request(router, user_id, req);
        let writes = compartments.into_iter().map(|ct| {
            let subring = subrings.get(ct.compartment_id).cloned();
            async move {
                let Some(subring) = subring else {
                    return Err(Box::new(MessageError(format!(
                        "no partition ring for read compartment {}",
                        ct.compartment_id
                    ))) as crate::errors::PushError);
                };
                let partition_keys =
                    subring
                        .get_keys_by_partition(None, &ct.tokens)
                        .map_err(|err| {
                            Box::new(MessageError(err.to_string())) as crate::errors::PushError
                        })?;
                let requests = partition_keys
                    .into_iter()
                    .map(|pk| {
                        let req_indexes = ct.write_request_indexes(&pk.indexes);
                        PartitionWriteRequestOwned {
                            partition_id: pk.partition_id,
                            write_request: req.for_indexes(&req_indexes, initial_metadata_index),
                            raw_timeseries: raw_slice_for_indexes(
                                raw_timeseries,
                                &req_indexes,
                                initial_metadata_index,
                            ),
                        }
                    })
                    .collect();
                match writer
                    .write_partitions(&ct.topic, user_id, requests, Some(deadline.remaining()))
                    .await
                {
                    Ok(()) => Ok(None),
                    Err(err) => {
                        let err = wrap_deadline_exceeded_push_error(Box::new(
                            crate::errors::wrap_partitions_push_error_arc(err),
                        ));
                        if is_ingestion_client_error(err.as_ref()) {
                            Ok(Some(err))
                        } else {
                            Err(err)
                        }
                    }
                }
            }
        });
        let soft_errors: Vec<crate::errors::PushError> =
            match futures::future::try_join_all(writes).await {
                Ok(results) => results.into_iter().flatten().collect(),
                Err(hard) => {
                    let wrapped =
                        crate::errors::wrap_push_error("send data to partitions", Arc::from(hard));
                    return Err(self.handle_push_error(wrapped.as_ref()));
                }
            };
        if soft_errors.is_empty() {
            return Ok(());
        }
        let joined: Arc<dyn std::error::Error + Send + Sync> =
            Arc::new(JoinedPushErrors(soft_errors));
        let wrapped = crate::errors::wrap_push_error("send data to partitions", joined);
        Err(self.handle_push_error(wrapped.as_ref()))
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_write_request_to_ingesters(
        &self,
        user_id: &str,
        ring: Arc<dyn PushRing>,
        req: Arc<WriteRequest>,
        raw_timeseries: Option<Arc<[Option<bytes::Bytes>]>>,
        keys: &[u32],
        initial_metadata_index: usize,
        remote_deadline: LazyDeadline,
    ) -> Result<(), BoxDynError> {
        let pool = Arc::clone(&self.ingester_pool);
        let req_duration = if self.ingester_pool_instrumented {
            None
        } else {
            self.metrics.ingester_client_request_duration.clone()
        };
        let user_id = user_id.to_string();
        let batch_ring = DoBatchRingAdapter(ring.as_ref());
        do_batch(
            &RingContext::background(),
            WRITE_NO_EXTEND,
            &batch_ring,
            keys,
            move |instance, indexes| {
                let req = SharedPushRequest {
                    request: Arc::clone(&req),
                    raw_timeseries: raw_timeseries.clone(),
                    indexes: Arc::from(indexes),
                    initial_metadata_index,
                    serialized_size: 0,
                };
                let serialized_size = write_request_slice_size(
                    req.request.as_ref(),
                    req.raw_timeseries.as_deref(),
                    &req.indexes,
                    req.initial_metadata_index,
                );
                push_to_ingester(
                    Arc::clone(&pool),
                    req_duration.clone(),
                    remote_deadline.clone(),
                    user_id.clone(),
                    instance,
                    IngesterPayload::Shared(SharedPushRequest {
                        serialized_size,
                        ..req
                    }),
                )
            },
            Some(Arc::new(|| {})),
        )
        .await
        .map_err(|err| crate::errors::wrap_push_error("send data to ingesters", err))
    }
}

/// What one ingester receives on the classic push path.
pub(crate) enum IngesterPayload {
    /// The shared decoded request plus this replica's indexes (owned path).
    Shared(SharedPushRequest),
    /// This replica's `WriteRequest`, serialized ahead of time (borrowed fast path).
    Encoded(bytes::Bytes),
}

/// Sends one replica's part of a push to `instance` (the per-instance body of Go's
/// `Distributor.send`): client lookup, remote deadline, message size metadata, the
/// `cortex_ingester_client_request_duration_seconds` observation and ingester error wrapping.
pub(crate) async fn push_to_ingester(
    pool: Arc<dyn IngesterPushPool>,
    req_duration: Option<HistogramVec>,
    remote_deadline: LazyDeadline,
    user_id: String,
    instance: mimir_proto::ringpb::InstanceDesc,
    payload: IngesterPayload,
) -> Result<(), BoxDynError> {
    let client = pool.get_client_for_instance(&instance).await?;
    let (ctx, cancel) = RingContext::background().with_timeout(remote_deadline.remaining());
    let ctx = ctx.with_value::<PushDeadline, _>(PushDeadline(remote_deadline.instant()));
    let serialized_size = match &payload {
        IngesterPayload::Shared(req) => req.serialized_size,
        IngesterPayload::Encoded(body) => body.len(),
    };
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert(
        mimir_proto::grpcutil::METADATA_MESSAGE_SIZE,
        serialized_size
            .to_string()
            .parse()
            .unwrap_or_else(|_| tonic::metadata::MetadataValue::from_static("0")),
    );
    let started = std::time::Instant::now();
    let result = match payload {
        IngesterPayload::Shared(req) => client.push_shared(&ctx, &user_id, req, &metadata).await,
        IngesterPayload::Encoded(body) => {
            client.push_encoded(&ctx, &user_id, body, &metadata).await
        }
    };
    cancel.cancel(None);
    if let Some(hist) = &req_duration {
        let status_code = ingester_client_status_label(
            result
                .as_ref()
                .err()
                .map(|e| e.as_ref() as &(dyn std::error::Error + 'static)),
        );
        hist.with_label_values(&["/cortex.Ingester/Push", status_code.as_str()])
            .observe(started.elapsed().as_secs_f64());
    }

    match result {
        Ok(_) => Ok(()),
        Err(err) => {
            let wrapped = wrap_ingester_push_error(err.as_ref(), &instance.id);
            let wrapped = wrap_deadline_exceeded_push_error(wrapped);
            Err(Arc::new(SharedError(wrapped)) as BoxDynError)
        }
    }
}

impl Distributor {
    pub fn validate_request(
        &self,
        user_id: &str,
        req: &mut WriteRequest,
        now_ms: i64,
    ) -> Result<ValidationOutcome, ErrorWithStatus> {
        let group = crate::validate::metrics_group_label(&self.limits, user_id, req);
        self.validate_request_with_group(user_id, req, now_ms, &group)
    }

    fn validate_request_with_group(
        &self,
        user_id: &str,
        req: &mut WriteRequest,
        now_ms: i64,
        group: &str,
    ) -> Result<ValidationOutcome, ErrorWithStatus> {
        let tenant_limits = self.limits.for_tenant(user_id);
        self.validate_request_with_limits(user_id, &tenant_limits, req, now_ms, group)
    }

    fn validate_request_with_limits(
        &self,
        user_id: &str,
        tenant_limits: &mimir_config::LimitsConfig,
        req: &mut WriteRequest,
        now_ms: i64,
        group: &str,
    ) -> Result<ValidationOutcome, ErrorWithStatus> {
        self.validate_request_with_limits_and_raw(
            user_id,
            tenant_limits,
            req,
            &mut Vec::new(),
            now_ms,
            group,
        )
    }

    fn validate_request_with_limits_and_raw(
        &self,
        user_id: &str,
        tenant_limits: &mimir_config::LimitsConfig,
        req: &mut WriteRequest,
        raw_timeseries: &mut Vec<Option<bytes::Bytes>>,
        now_ms: i64,
        group: &str,
    ) -> Result<ValidationOutcome, ErrorWithStatus> {
        let cfg = crate::validate::new_validation_config_from_limits(
            tenant_limits,
            self.limits.name_validation_scheme(user_id),
        );
        self.run_validation(
            user_id,
            tenant_limits,
            req,
            raw_timeseries,
            now_ms,
            cfg,
            group,
            req.skip_label_validation,
            req.skip_label_count_validation,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn run_validation(
        &self,
        user_id: &str,
        tenant_limits: &mimir_config::LimitsConfig,
        req: &mut WriteRequest,
        raw_timeseries: &mut Vec<Option<bytes::Bytes>>,
        now_ms: i64,
        cfg: ValidationConfig,
        group: &str,
        skip_label_validation: bool,
        skip_label_count_validation: bool,
    ) -> Result<ValidationOutcome, ErrorWithStatus> {
        let track_raw = raw_timeseries.len() == req.timeseries.len();
        let mut earliest = i64::MAX;
        let mut latest = 0i64;
        for ts in &req.timeseries {
            for sample in &ts.samples {
                earliest = earliest.min(sample.timestamp_ms);
                latest = latest.max(sample.timestamp_ms);
            }
            for histogram in &ts.histograms {
                earliest = earliest.min(histogram.timestamp);
                latest = latest.max(histogram.timestamp);
            }
        }
        if latest > 0 {
            if let Some(gauge) = &self.metrics.latest_seen_sample_timestamp_per_user {
                gauge
                    .with_label_values(&[user_id])
                    .set(latest as f64 / 1000.0);
            }
        }
        let min_exemplar_ts = if earliest == i64::MAX {
            0
        } else {
            let mut min_ts = earliest.saturating_sub(5 * 60 * 1000);
            let past = cfg.samples.past_grace_period.as_millis();
            if past > 0 {
                let limit = now_ms
                    .saturating_sub(past)
                    .saturating_sub(cfg.samples.out_of_order_time_window.as_millis());
                min_ts = min_ts.max(limit);
            }
            min_ts
        };
        let max_exemplar_ts = now_ms.saturating_add(cfg.samples.creation_grace_period.as_millis());
        let native_histograms_enabled = tenant_limits.native_histograms_ingestion_enabled;
        let sample_delay = self
            .metrics
            .sample_delay
            .as_ref()
            .map(|h| h.with_label_values(&[user_id]));
        let max_global_exemplars = tenant_limits.max_global_exemplars_per_user;
        let max_exemplars_per_series = tenant_limits.max_exemplars_per_series_per_request;
        let mut remove_series = Vec::new();
        let mut outcome = ValidationOutcome::default();
        let mut series_res = ValidationResult::default();
        let mut value_summaries = LabelValueTooLongSummaries::default();
        let labels_histogram = self
            .metrics
            .labels_histogram
            .as_ref()
            .map(|h| h.with_label_values(&[]));
        let count_dropped_histograms = !native_histograms_enabled;
        for (idx, ts) in req.timeseries.iter_mut().enumerate() {
            if let Some(histogram) = &labels_histogram {
                histogram.observe(ts.labels.len() as f64);
            }
            series_res.reset_counters();
            let first_err;
            let mut labels_changed = false;
            if !crate::validate::validate_label_pairs_tracking_changes(
                &mut series_res,
                &cfg.labels,
                &mut ts.labels,
                skip_label_validation,
                skip_label_count_validation,
                Some(&mut value_summaries),
                (ts.samples.len() + ts.histograms.len()) as i64,
                &mut labels_changed,
            ) {
                ts.samples.clear();
                ts.histograms.clear();
                remove_series.push(idx);
                first_err = series_res.first_err.take();
            } else {
                let samples_changed = Self::validate_samples(
                    &mut series_res,
                    now_ms,
                    ts,
                    &cfg,
                    sample_delay.as_ref(),
                );
                let histograms_changed = Self::validate_histograms(
                    &mut series_res,
                    now_ms,
                    ts,
                    &cfg,
                    sample_delay.as_ref(),
                );
                if count_dropped_histograms {
                    outcome.dropped_native_histograms += ts.histograms.len();
                }
                if series_res.rejected_samples > 0
                    && ts.samples.is_empty()
                    && ts.histograms.is_empty()
                {
                    remove_series.push(idx);
                    first_err = series_res.first_err.take();
                } else {
                    let exemplars_changed = self.validate_exemplars(
                        user_id,
                        max_global_exemplars,
                        max_exemplars_per_series,
                        ts,
                        min_exemplar_ts,
                        max_exemplar_ts,
                    );
                    if track_raw
                        && (labels_changed
                            || samples_changed
                            || histograms_changed
                            || exemplars_changed)
                    {
                        raw_timeseries[idx] = None;
                    }
                    first_err = series_res.first_err.take();
                    outcome.validated_samples += ts.samples.len() + ts.histograms.len();
                    outcome.validated_exemplars += ts.exemplars.len();
                }
            }
            if !series_res.discarded_samples_by_reason.is_empty() {
                self.update_cost_attribution(
                    &ts.labels,
                    user_id,
                    &series_res.discarded_samples_by_reason,
                    (self.now)(),
                );
                if let Some(metrics) = &self.metrics.sample_validation {
                    metrics.update(&series_res.discarded_samples_by_reason, user_id, group);
                }
            }
            outcome.rejected_samples += series_res.rejected_samples as usize;
            if outcome.first_error.is_none() {
                outcome.first_error = first_err;
            }
        }
        if outcome.dropped_native_histograms > 0 {
            DistributorMetrics::inc(
                &self.metrics.dropped_native_histograms,
                &[user_id],
                outcome.dropped_native_histograms as f64,
            );
        }
        if !remove_series.is_empty() {
            req.timeseries = remove_indices(std::mem::take(&mut req.timeseries), &remove_series);
            if track_raw {
                *raw_timeseries = remove_indices(std::mem::take(raw_timeseries), &remove_series);
            }
        }

        let mut metadata_remove = Vec::new();
        for idx in 0..req.metadata.len() {
            let mut metadata = std::mem::take(&mut req.metadata[idx]);
            if let Some(metrics) = &self.metrics.metadata_validation {
                if let Some(err) =
                    clean_and_validate_metadata(metrics, &cfg.metadata, user_id, &mut metadata)
                {
                    if outcome.first_metadata_error.is_none() {
                        outcome.first_metadata_error = Some(err);
                    }
                    metadata_remove.push(idx);
                    continue;
                }
            }
            req.metadata[idx] = metadata;
            outcome.validated_metadata += 1;
        }
        if !metadata_remove.is_empty() {
            req.metadata = remove_indices(std::mem::take(&mut req.metadata), &metadata_remove);
        }

        if outcome.validated_samples == 0 && outcome.validated_metadata == 0 {
            outcome.no_data_error = outcome
                .first_error
                .take()
                .or_else(|| outcome.first_metadata_error.take());
        }
        Ok(outcome)
    }

    fn validate_samples(
        res: &mut ValidationResult,
        now_ms: i64,
        ts: &mut TimeSeries,
        cfg: &ValidationConfig,
        observer: Option<&prometheus::Histogram>,
    ) -> bool {
        if ts.samples.is_empty() {
            return false;
        }
        let original_len = ts.samples.len();
        let ascending = ts.samples.len() <= 1
            || ts
                .samples
                .windows(2)
                .all(|pair| pair[0].timestamp_ms < pair[1].timestamp_ms);
        let mut seen = std::collections::HashSet::new();
        let mut write_idx = 0usize;
        for idx in 0..ts.samples.len() {
            let sample = ts.samples[idx];
            if !ascending && !seen.insert(sample.timestamp_ms) {
                res.increment(REASON_DUPLICATE_TIMESTAMP);
                continue;
            }
            if let Some(observer) = observer {
                observer.observe((now_ms - sample.timestamp_ms) as f64 / 1000.0);
            }
            if !crate::validate::validate_sample_pairs(
                res,
                now_ms,
                &cfg.samples,
                &ts.labels,
                &sample,
            ) {
                continue;
            }
            ts.samples[write_idx] = sample;
            write_idx += 1;
        }
        ts.samples.truncate(write_idx);
        write_idx != original_len
    }

    fn validate_histograms(
        res: &mut ValidationResult,
        now_ms: i64,
        ts: &mut TimeSeries,
        cfg: &ValidationConfig,
        observer: Option<&prometheus::Histogram>,
    ) -> bool {
        if ts.histograms.is_empty() {
            return false;
        }
        let ascending = ts.histograms.len() <= 1
            || ts
                .histograms
                .windows(2)
                .all(|pair| pair[0].timestamp < pair[1].timestamp);
        let mut seen = std::collections::HashSet::new();
        let mut write_idx = 0usize;
        let mut updated = false;
        for idx in 0..ts.histograms.len() {
            if !ascending && !seen.insert(ts.histograms[idx].timestamp) {
                res.increment(REASON_DUPLICATE_TIMESTAMP);
                updated = true;
                continue;
            }
            if let Some(observer) = observer {
                observer.observe((now_ms - ts.histograms[idx].timestamp) as f64 / 1000.0);
            }
            let (changed, valid) = crate::validate::validate_sample_histogram_pairs(
                res,
                now_ms,
                &cfg.samples,
                &ts.labels,
                &mut ts.histograms[idx],
            );
            if !valid {
                updated = true;
                continue;
            }
            updated |= changed;
            ts.histograms.swap(write_idx, idx);
            write_idx += 1;
        }
        if updated {
            ts.histograms.truncate(write_idx);
        }
        updated
    }

    /// Returns true if `ts` was invalidated for raw prealloc passthrough
    /// (matching Go `distributor.go:1149-1180` where `max_global == 0` unconditionally
    /// calls `ts.ClearExemplars()` -> `clearUnmarshalData()`).
    fn validate_exemplars(
        &self,
        user_id: &str,
        max_global: i64,
        allowed: i64,
        ts: &mut TimeSeries,
        min_ts: i64,
        max_ts: i64,
    ) -> bool {
        if max_global == 0 {
            ts.exemplars.clear();
            return true;
        }
        if ts.exemplars.is_empty() {
            return false;
        }
        let mut changed = false;
        if allowed > 0 && ts.exemplars.len() as i64 > allowed {
            if let Some(metrics) = &self.metrics.exemplar_validation {
                metrics
                    .too_many_exemplars
                    .with_label_values(&[user_id])
                    .inc_by((ts.exemplars.len() as i64 - allowed) as f64);
            }
            ts.exemplars.truncate(allowed as usize);
            changed = true;
        }
        let Some(metrics) = &self.metrics.exemplar_validation else {
            return changed;
        };
        let mut idx = 0usize;
        let mut previous = i64::MIN;
        let mut in_order = true;
        let labels = label_adapters(&ts.labels);
        while idx < ts.exemplars.len() {
            let exemplar = ts.exemplars[idx].clone();
            if validate_exemplar(metrics, user_id, &labels, &exemplar).is_some()
                || !validate_exemplar_timestamp(metrics, user_id, min_ts, max_ts, &exemplar)
            {
                ts.exemplars.swap_remove(idx);
                changed = true;
                continue;
            }
            if in_order && previous > exemplar.timestamp_ms {
                in_order = false;
            }
            previous = exemplar.timestamp_ms;
            idx += 1;
        }
        if !in_order {
            ts.exemplars.sort_by_key(|e| e.timestamp_ms);
            changed = true;
        }
        changed
    }

    pub async fn query_stream(
        &self,
        ctx: &QueryContext,
        metrics: &QueryMetrics,
        from: i64,
        to: i64,
        matchers: &[mimir_proto::client::compat::PromLabelMatcher],
    ) -> Result<crate::query::CombinedQueryStreamResponse, QueryError> {
        self.query
            .query_stream(ctx, metrics, from, to, matchers)
            .await
    }

    pub async fn label_names(
        &self,
        ctx: &QueryContext,
        from: i64,
        to: i64,
        hints: Option<&mimir_proto::client::compat::LabelHints>,
        matchers: &[mimir_proto::client::compat::PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        self.query.label_names(ctx, from, to, hints, matchers).await
    }

    pub async fn label_values_for_label_name(
        &self,
        ctx: &QueryContext,
        from: i64,
        to: i64,
        label_name: &str,
        hints: Option<&mimir_proto::client::compat::LabelHints>,
        matchers: &[mimir_proto::client::compat::PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        self.query
            .label_values_for_label_name(ctx, from, to, label_name, hints, matchers)
            .await
    }

    pub async fn metrics_for_label_matchers(
        &self,
        ctx: &QueryContext,
        from: i64,
        through: i64,
        hints: Option<&mimir_proto::client::compat::SelectHints>,
        matchers: &[mimir_proto::client::compat::PromLabelMatcher],
    ) -> Result<Vec<mimir_proto::compat::PromLabels>, QueryError> {
        self.query
            .metrics_for_label_matchers(ctx, from, through, hints, matchers)
            .await
    }

    pub async fn metrics_metadata(
        &self,
        ctx: &QueryContext,
        req: &mimir_proto::ingesterpb::MetricsMetadataRequest,
    ) -> Result<Vec<crate::query::ScrapeMetricMetadata>, QueryError> {
        self.query.metrics_metadata(ctx, req).await
    }

    pub async fn label_names_and_values(
        &self,
        ctx: &QueryContext,
        matchers: &[mimir_proto::client::compat::PromLabelMatcher],
        count_method: CardinalityCountMethod,
    ) -> Result<mimir_proto::ingesterpb::LabelNamesAndValuesResponse, QueryError> {
        self.query
            .label_names_and_values(ctx, matchers, count_method)
            .await
    }

    pub async fn label_values_cardinality(
        &self,
        ctx: &QueryContext,
        label_names: &[String],
        matchers: &[mimir_proto::client::compat::PromLabelMatcher],
        count_method: CardinalityCountMethod,
    ) -> Result<(u64, LabelValuesCardinalityResponse), QueryError> {
        self.query
            .label_values_cardinality(ctx, label_names, matchers, count_method)
            .await
    }

    pub async fn active_series(
        &self,
        ctx: &QueryContext,
        matchers: &[mimir_proto::client::compat::PromLabelMatcher],
    ) -> Result<Vec<mimir_proto::compat::PromLabels>, QueryError> {
        self.query.active_series(ctx, matchers).await
    }

    pub async fn active_native_histogram_metrics(
        &self,
        ctx: &QueryContext,
        matchers: &[mimir_proto::client::compat::PromLabelMatcher],
    ) -> Result<crate::query::ActiveNativeHistogramMetricsResponse, QueryError> {
        self.query
            .active_native_histogram_metrics(ctx, matchers)
            .await
    }

    pub async fn user_stats(
        &self,
        ctx: &QueryContext,
        count_method: CardinalityCountMethod,
    ) -> Result<crate::query::UserStats, QueryError> {
        self.query.user_stats(ctx, count_method).await
    }

    pub async fn all_user_stats(
        &self,
        ctx: &QueryContext,
    ) -> Result<Vec<crate::query::UserIDStats>, QueryError> {
        self.query.all_user_stats(ctx).await
    }
}

#[derive(Debug)]
struct SharedError(Box<dyn std::error::Error + Send + Sync + 'static>);

impl std::fmt::Display for SharedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for SharedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

#[derive(Debug)]
pub struct UnavailableError {
    pub state: ServiceState,
}

impl std::fmt::Display for UnavailableError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "distributor is not running (state: {:?})", self.state)
    }
}

impl std::error::Error for UnavailableError {}

#[derive(Debug, Default)]
pub struct ValidationOutcome {
    pub validated_samples: usize,
    pub validated_exemplars: usize,
    pub validated_metadata: usize,
    pub dropped_native_histograms: usize,
    /// Samples rejected by distributor validation, excluding duplicate timestamps.
    pub rejected_samples: usize,
    /// First series validation error.
    pub first_error: Option<Box<dyn std::error::Error + Send + Sync>>,
    /// First metadata validation error.
    pub first_metadata_error: Option<Box<dyn std::error::Error + Send + Sync>>,
    pub no_data_error: Option<Box<dyn std::error::Error + Send + Sync>>,
}

thread_local! {
    static PENDING_PUSH_UNCOMPRESSED_BODY_SIZE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

struct PushBodySizeGuard(Option<usize>);

impl Drop for PushBodySizeGuard {
    fn drop(&mut self) {
        PENDING_PUSH_UNCOMPRESSED_BODY_SIZE.with(|cell| cell.set(self.0));
    }
}

/// Propagates the original decompressed HTTP body size from synchronous OTLP/Influx handlers
/// into `Distributor::push_request` so `cortex_distributor_received_bytes_total` counts the
/// decoded input body bytes rather than the converted `WriteRequest` size.
pub(crate) fn with_push_uncompressed_body_size<R>(size: usize, f: impl FnOnce() -> R) -> R {
    let prev = PENDING_PUSH_UNCOMPRESSED_BODY_SIZE.with(|cell| cell.replace(Some(size)));
    let _guard = PushBodySizeGuard(prev);
    f()
}

fn take_push_uncompressed_body_size() -> Option<usize> {
    PENDING_PUSH_UNCOMPRESSED_BODY_SIZE.with(|cell| cell.take())
}

pub fn ingester_client_status_label(err: Option<&(dyn std::error::Error + 'static)>) -> String {
    let Some(err) = err else {
        return "OK".to_string();
    };
    if is_context_canceled(err) {
        return "Canceled".to_string();
    }
    if mimir_common::errors::error_has_context_error(
        err,
        mimir_common::errors::ContextError::DeadlineExceeded,
    ) {
        return "DeadlineExceeded".to_string();
    }
    if let Some(status) = crate::errors::tonic_status_in_chain(err) {
        if let Some(http_code) = crate::errors::status_http_code(status) {
            if (100..600).contains(&http_code) {
                return format!("{}xx", http_code / 100);
            }
        }
        return crate::query::grpc_code_name(status.code()).to_string();
    }
    "Unknown".to_string()
}

fn label_adapters(labels: &[LabelPair]) -> Vec<mimir_proto::compat::LabelAdapter> {
    labels
        .iter()
        .map(|label| mimir_proto::compat::LabelAdapter {
            name: label.name_str().unwrap_or("").to_string(),
            value: label.value_str().unwrap_or("").to_string(),
        })
        .collect()
}

fn remove_indices<T>(items: Vec<T>, remove: &[usize]) -> Vec<T> {
    if remove.is_empty() {
        return items;
    }
    let mut remove = remove.to_vec();
    remove.sort_unstable();
    remove.dedup();
    items
        .into_iter()
        .enumerate()
        .filter(|(idx, _)| remove.binary_search(idx).is_err())
        .map(|(_, item)| item)
        .collect()
}

pub fn token_for_labels(user_id: &str, labels: &[LabelPair]) -> u32 {
    token_for_labels_with_user_hash(mimir_proto::sharding::shard_by_user(user_id), labels)
}

fn token_for_labels_with_user_hash(user_hash: u32, labels: &[LabelPair]) -> u32 {
    let mut h = user_hash;
    for label in labels {
        let name: &[u8] = &label.name;
        let value: &[u8] = &label.value;
        h = fnv1_add_bytes(h, name);
        h = fnv1_add_bytes(h, value);
    }
    h
}

pub fn token_for_metadata(user_id: &str, metric_name: &str) -> u32 {
    shard_by_metric_name(user_id, metric_name)
}

pub fn get_tokens_for_series(user_id: &str, series: &[TimeSeries]) -> Vec<u32> {
    let user_hash = mimir_proto::sharding::shard_by_user(user_id);
    series
        .iter()
        .map(|ts| token_for_labels_with_user_hash(user_hash, &ts.labels))
        .collect()
}

pub fn get_tokens_for_metadata(user_id: &str, metadata: &[MetricMetadata]) -> Vec<u32> {
    metadata
        .iter()
        .map(|m| token_for_metadata(user_id, &m.metric_family_name))
        .collect()
}

pub fn get_series_and_metadata_tokens(user_id: &str, req: &WriteRequest) -> (Vec<u32>, usize) {
    let series_tokens = get_tokens_for_series(user_id, &req.timeseries);
    let metadata_tokens = get_tokens_for_metadata(user_id, &req.metadata);
    let initial_metadata_index = series_tokens.len();
    let mut tokens = Vec::with_capacity(series_tokens.len() + metadata_tokens.len());
    tokens.extend(series_tokens);
    tokens.extend(metadata_tokens);
    (tokens, initial_metadata_index)
}

pub fn histogram_bucket_count(histogram: &Histogram) -> usize {
    histogram.positive_counts.len()
        + histogram.negative_counts.len()
        + histogram.positive_deltas.len()
        + histogram.negative_deltas.len()
}

pub fn first_validation_error(
    errors: impl IntoIterator<Item = Option<Box<dyn std::error::Error + Send + Sync + 'static>>>,
) -> Option<Box<dyn std::error::Error + Send + Sync + 'static>> {
    errors.into_iter().flatten().next().map(|err| {
        Box::new(ValidationError::from_arc(Arc::from(err)))
            as Box<dyn std::error::Error + Send + Sync>
    })
}

pub fn is_context_canceled(err: &(dyn std::error::Error + 'static)) -> bool {
    mimir_common::errors::error_has_context_error(err, mimir_common::errors::ContextError::Canceled)
}

pub fn is_context_deadline_exceeded(err: &(dyn std::error::Error + 'static)) -> bool {
    mimir_common::errors::error_has_context_error(
        err,
        mimir_common::errors::ContextError::DeadlineExceeded,
    )
}

pub type PushError = Box<dyn std::error::Error + Send + Sync + 'static>;
pub type AsyncSleepFn =
    Arc<dyn Fn(Duration) -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

pub fn tokio_sleep(duration: Duration) -> futures::future::BoxFuture<'static, ()> {
    Box::pin(tokio::time::sleep(duration))
}

pub fn write_response_stats(req: &WriteRequest) -> WriteResponseStats {
    let mut stats = WriteResponseStats::default();
    for ts in &req.timeseries {
        stats.samples += ts.samples.len() as i64;
        stats.histograms += ts.histograms.len() as i64;
        stats.exemplars += ts.exemplars.len() as i64;
    }
    stats
}

pub fn rejected_sample_count(err: &(dyn std::error::Error + 'static)) -> i64 {
    let mut current = Some(err);
    while let Some(err) = current {
        if let Some(err) = err.downcast_ref::<IngesterPushError>() {
            return err.rejected_samples;
        }
        if let Some(err) = err.downcast_ref::<ActiveSeriesLimitedError>() {
            return err.rejected_samples;
        }
        current = err.source();
    }
    0
}

#[allow(dead_code)]
fn _assert_traits(
    _: &dyn Fn(&str),
    _: &HashMap<String, String>,
    _: &LabelValues,
    _: &LabelValueSeriesCount,
) {
    let _ = (ModelDuration::ZERO, ErrorDetails::default());
    let _ = error_cause_to_grpc_status_code(mimir_proto::cortexpb::ErrorCause::Unknown);
    let _ = is_ingestion_client_error(&MessageError(String::new()));
}

#[allow(dead_code)]
#[derive(Debug)]
struct IngestDummy;
impl std::fmt::Display for IngestDummy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("")
    }
}
impl std::error::Error for IngestDummy {}

/// Port of util.DurationWithJitter: input ± input*variance.
pub fn duration_with_jitter(duration: Duration, variance: f64) -> Duration {
    let variance_ns = (duration.as_nanos() as f64 * variance) as i64;
    if variance_ns <= 0 {
        return duration;
    }
    let jitter = rand::thread_rng().gen_range(-variance_ns..=variance_ns);
    let adjusted = duration.as_nanos() as i128 + jitter as i128;
    Duration::from_nanos(adjusted.clamp(0, u64::MAX as i128) as u64)
}

#[allow(dead_code)]
fn sample_exemplar_labels(exemplar: &Exemplar) -> Vec<LabelPair> {
    exemplar.labels.clone()
}

#[allow(dead_code)]
fn sample_copy(sample: &Sample) -> Sample {
    *sample
}

#[allow(dead_code)]
fn metric_metadata_copy(metadata: &MetricMetadata) -> MetricMetadata {
    metadata.clone()
}

#[allow(dead_code)]
fn unused_validation_config(cfg: &ValidationConfig) -> LabelValidationConfig {
    cfg.labels.clone()
}

#[allow(dead_code)]
fn unused_push_limits(limits: &dyn PushLimits) -> i64 {
    limits.max_global_exemplars_per_user("")
}

#[allow(dead_code)]
fn unused_request(req: &Request) -> Option<Duration> {
    req.artificial_delay
}

#[allow(dead_code)]
fn unused_operation(op: Operation) -> Operation {
    op
}
