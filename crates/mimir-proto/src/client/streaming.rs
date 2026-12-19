//! Ported from github.com/grafana/mimir/pkg/ingester/client/streaming.go,
//! streaming_test_utils.go, pkg/querier/stats/query_metrics.go, and
//! pkg/util/limiter/{query_limiter.go,memory_consumption.go,series_labels_deduplicator.go,errors.go}.

use std::collections::{HashMap, HashSet};
use std::fmt;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

use parking_lot::Mutex;
use prometheus::core::{Collector, Desc};
use prometheus::proto::{
    Gauge as ProtoGauge, Metric as ProtoMetric, MetricFamily, MetricType as PromMetricType,
};
use prometheus::{Counter, CounterVec, Opts, Registry};
use tokio::sync::{mpsc, oneshot, watch};

use std::hash::{BuildHasher, Hasher};

use crate::compat::{
    are_label_adapters_sorted_by_name, are_label_pairs_sorted_by_name,
    are_str_pairs_sorted_by_name, from_label_adapters_to_labels_with_copy,
    from_label_pairs_to_labels, hash_sorted_str_pairs, LabelAdapter, PromLabels, SharedPromLabels,
    StringLabelsScratch,
};

#[derive(Clone, Copy, Default)]
struct FastU64BuildHasher;

#[derive(Default)]
struct FastU64Hasher(u64);

impl Hasher for FastU64Hasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self
                .0
                .wrapping_mul(0x517cc1b727220a95)
                .wrapping_add(u64::from(b));
        }
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = i.wrapping_mul(0x517cc1b727220a95);
    }
}

impl BuildHasher for FastU64BuildHasher {
    type Hasher = FastU64Hasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastU64Hasher(0)
    }
}
use crate::cortexpb;
use crate::ingesterpb;

fn local_cause(_local_cancel: &watch::Receiver<bool>) -> Arc<dyn std::error::Error + Send + Sync> {
    Arc::new(crate::grpcutil::ContextCanceledError)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LimitError(pub String);

impl fmt::Display for LimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LimitError {}

#[derive(Clone, Debug)]
pub enum StreamError {
    Canceled(String),
    Limit(LimitError),
    Status(Box<tonic::Status>),
    Aborted {
        source: Arc<dyn std::error::Error + Send + Sync>,
    },
    Wrapped {
        prefix: String,
        source: Box<StreamError>,
    },
    Other(String),
}

impl StreamError {
    /// Go `grpcutil.IsCanceled`: context cancellation or a Canceled gRPC status.
    pub fn is_canceled(&self) -> bool {
        self.is_context_canceled()
            || matches!(self, StreamError::Status(status) if status.code() == tonic::Code::Cancelled)
    }

    /// Go `errors.Is(err, context.Canceled)`.
    pub fn is_context_canceled(&self) -> bool {
        let mut current: Option<&(dyn std::error::Error + 'static)> = Some(self);
        while let Some(err) = current {
            if err.is::<crate::grpcutil::ContextCanceledError>() {
                return true;
            }
            current = err.source();
        }
        false
    }

    pub fn is_limit(&self) -> bool {
        matches!(self, StreamError::Limit(_))
    }

    pub fn source_error(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        match self {
            StreamError::Canceled(_) => Some(Arc::new(crate::grpcutil::ContextCanceledError)),
            StreamError::Limit(l) => Some(Arc::new(l.clone())),
            StreamError::Status(status) => Some(Arc::new(status.as_ref().clone())),
            StreamError::Aborted { source } => Some(Arc::clone(source)),
            StreamError::Wrapped { source, .. } => source.source_error(),
            StreamError::Other(_) => None,
        }
    }

    fn aborted(source: Arc<dyn std::error::Error + Send + Sync>) -> Self {
        Self::Aborted { source }
    }

    fn wrap(prefix: impl Into<String>, source: StreamError) -> Self {
        let prefix = prefix.into();
        match source {
            StreamError::Limit(limit) => {
                StreamError::Limit(LimitError(format!("{prefix}: {limit}")))
            }
            source => StreamError::Wrapped {
                prefix,
                source: Box::new(source),
            },
        }
    }
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StreamError::Canceled(m) | StreamError::Other(m) => f.write_str(m),
            StreamError::Limit(l) => f.write_str(&l.0),
            StreamError::Status(status) => {
                let code = if status.details().is_empty() {
                    status.code() as i32
                } else {
                    crate::grpcutilpb::decode_status_details(status)
                        .map_or(status.code() as i32, |decoded| decoded.code)
                };
                let name = match code {
                    0 => "OK".to_string(),
                    1 => "Canceled".to_string(),
                    2 => "Unknown".to_string(),
                    3 => "InvalidArgument".to_string(),
                    4 => "DeadlineExceeded".to_string(),
                    5 => "NotFound".to_string(),
                    6 => "AlreadyExists".to_string(),
                    7 => "PermissionDenied".to_string(),
                    8 => "ResourceExhausted".to_string(),
                    9 => "FailedPrecondition".to_string(),
                    10 => "Aborted".to_string(),
                    11 => "OutOfRange".to_string(),
                    12 => "Unimplemented".to_string(),
                    13 => "Internal".to_string(),
                    14 => "Unavailable".to_string(),
                    15 => "DataLoss".to_string(),
                    16 => "Unauthenticated".to_string(),
                    other => format!("Code({other})"),
                };
                write!(f, "rpc error: code = {name} desc = {}", status.message())
            }
            StreamError::Aborted { source } => {
                write!(f, "aborted stream because query was cancelled: {source}")
            }
            StreamError::Wrapped { prefix, source } => write!(f, "{prefix}: {source}"),
        }
    }
}

impl std::error::Error for StreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StreamError::Canceled(_) => Some(&crate::grpcutil::ContextCanceledError),
            StreamError::Limit(l) => Some(l),
            StreamError::Status(status) => Some(status.as_ref()),
            StreamError::Aborted { source } => Some(source.as_ref()),
            StreamError::Wrapped { source, .. } => Some(source.as_ref()),
            StreamError::Other(_) => None,
        }
    }
}

const CARDINALITY_STRATEGY: &str = "Consider reducing the time range and/or number of series selected by the query. One way to reduce the number of selected series is to add more label matchers to the query";

pub const REJECT_REASON_MAX_SERIES: &str = "max-fetched-series-per-query";
pub const REJECT_REASON_MAX_CHUNK_BYTES: &str = "max-fetched-chunk-bytes-per-query";
pub const REJECT_REASON_MAX_CHUNKS: &str = "max-fetched-chunks-per-query";
pub const REJECT_REASON_MAX_ESTIMATED_CHUNKS: &str = "max-estimated-fetched-chunks-per-query";
pub const REJECT_REASON_MAX_ESTIMATED_QUERY_MEMORY_CONSUMPTION: &str =
    "max-estimated-memory-consumption-per-query";

const REJECT_REASONS: [&str; 5] = [
    REJECT_REASON_MAX_SERIES,
    REJECT_REASON_MAX_CHUNK_BYTES,
    REJECT_REASON_MAX_CHUNKS,
    REJECT_REASON_MAX_ESTIMATED_CHUNKS,
    REJECT_REASON_MAX_ESTIMATED_QUERY_MEMORY_CONSUMPTION,
];

/// Ported from `stats.QueryMetrics` in `pkg/querier/stats/query_metrics.go`.
#[derive(Clone)]
pub struct QueryMetrics {
    pub ingester_chunks_deduplicated: Counter,
    pub ingester_chunks_total: Counter,
    pub queries_rejected_total: CounterVec,
    pub queries_executed_total: CounterVec,
}

impl QueryMetrics {
    pub fn new(reg: Option<&Registry>) -> Self {
        let ingester_chunks_deduplicated = Counter::with_opts(Opts::new(
            "cortex_distributor_query_ingester_chunks_deduped_total",
            "Number of chunks received from ingesters at query time but discarded as duplicates.",
        ))
        .expect("valid metric");
        let ingester_chunks_total = Counter::with_opts(Opts::new(
            "cortex_distributor_query_ingester_chunks_total",
            "Number of chunks received from ingesters at query time, including any chunks discarded as duplicates.",
        ))
        .expect("valid metric");
        let queries_rejected_total = CounterVec::new(
            Opts::new(
                "cortex_querier_queries_rejected_total",
                "Number of queries that were rejected, for example because they exceeded a limit.",
            ),
            &["reason"],
        )
        .expect("valid metric");
        let queries_executed_total = CounterVec::new(
            Opts::new(
                "cortex_querier_queries_storage_type_total",
                "Number of PromQL queries that were executed against a particular storage type.",
            ),
            &["storage"],
        )
        .expect("valid metric");

        for reason in REJECT_REASONS {
            queries_rejected_total.with_label_values(&[reason]);
        }

        if let Some(r) = reg {
            let _ = r.register(Box::new(ingester_chunks_deduplicated.clone()));
            let _ = r.register(Box::new(ingester_chunks_total.clone()));
            let _ = r.register(Box::new(queries_rejected_total.clone()));
            let _ = r.register(Box::new(queries_executed_total.clone()));
        }

        Self {
            ingester_chunks_deduplicated,
            ingester_chunks_total,
            queries_rejected_total,
            queries_executed_total,
        }
    }
}

/// Ported from `limiter.QueryLimiter` in `pkg/util/limiter/query_limiter.go`.
pub struct QueryLimiter {
    unique_series: Mutex<HashSet<u64, FastU64BuildHasher>>,
    chunk_bytes_count: AtomicI64,
    chunk_count: AtomicI64,
    estimated_chunk_count: AtomicI64,
    max_series_per_query: usize,
    max_chunk_bytes_per_query: usize,
    max_chunks_per_query: usize,
    max_estimated_chunks_per_query: usize,
    query_metrics: Option<Arc<QueryMetrics>>,
}

impl QueryLimiter {
    pub fn new(
        max_series_per_query: usize,
        max_chunk_bytes_per_query: usize,
        max_chunks_per_query: usize,
        max_estimated_chunks_per_query: usize,
    ) -> Self {
        Self::with_metrics(
            max_series_per_query,
            max_chunk_bytes_per_query,
            max_chunks_per_query,
            max_estimated_chunks_per_query,
            None,
        )
    }

    pub fn with_metrics(
        max_series_per_query: usize,
        max_chunk_bytes_per_query: usize,
        max_chunks_per_query: usize,
        max_estimated_chunks_per_query: usize,
        query_metrics: Option<Arc<QueryMetrics>>,
    ) -> Self {
        Self {
            unique_series: Mutex::new(HashSet::with_hasher(FastU64BuildHasher)),
            chunk_bytes_count: AtomicI64::new(0),
            chunk_count: AtomicI64::new(0),
            estimated_chunk_count: AtomicI64::new(0),
            max_series_per_query,
            max_chunk_bytes_per_query,
            max_chunks_per_query,
            max_estimated_chunks_per_query,
            query_metrics,
        }
    }

    pub fn add_series(&self, series_labels: &PromLabels) -> Result<(), LimitError> {
        if self.max_series_per_query == 0 {
            return Ok(());
        }
        self.add_series_hash(series_labels.hash())
    }

    pub fn add_series_hash(&self, fingerprint: u64) -> Result<(), LimitError> {
        if self.max_series_per_query == 0 {
            return Ok(());
        }
        let mut set = self.unique_series.lock();
        let before = set.len();
        set.insert(fingerprint);
        let after = set.len();
        if after > self.max_series_per_query {
            if before <= self.max_series_per_query {
                if let Some(ref m) = self.query_metrics {
                    m.queries_rejected_total
                        .with_label_values(&[REJECT_REASON_MAX_SERIES])
                        .inc();
                }
            }
            return Err(LimitError(format!(
                "the query exceeded the maximum number of series (limit: {} series) (err-mimir-max-series-per-query). {CARDINALITY_STRATEGY}. Otherwise, to adjust the related per-tenant limit, configure -querier.max-fetched-series-per-query, or contact your service administrator.",
                self.max_series_per_query
            )));
        }
        Ok(())
    }

    pub fn unique_series_count(&self) -> usize {
        self.unique_series.lock().len()
    }

    pub fn add_chunk_bytes(&self, chunk_size_in_bytes: usize) -> Result<(), LimitError> {
        if self.max_chunk_bytes_per_query == 0 {
            return Ok(());
        }
        let prev = self
            .chunk_bytes_count
            .fetch_add(chunk_size_in_bytes as i64, Ordering::SeqCst);
        let total_bytes = prev + chunk_size_in_bytes as i64;
        if total_bytes > self.max_chunk_bytes_per_query as i64 {
            if prev <= self.max_chunk_bytes_per_query as i64 {
                if let Some(ref m) = self.query_metrics {
                    m.queries_rejected_total
                        .with_label_values(&[REJECT_REASON_MAX_CHUNK_BYTES])
                        .inc();
                }
            }
            return Err(LimitError(format!(
                "the query exceeded the aggregated chunks size limit (limit: {} bytes) (err-mimir-max-chunks-bytes-per-query). {CARDINALITY_STRATEGY}. Otherwise, to adjust the related per-tenant limit, configure -querier.max-fetched-chunk-bytes-per-query, or contact your service administrator.",
                self.max_chunk_bytes_per_query
            )));
        }
        Ok(())
    }

    pub fn add_chunks(&self, count: usize) -> Result<(), LimitError> {
        if self.max_chunks_per_query == 0 {
            return Ok(());
        }
        let prev = self.chunk_count.fetch_add(count as i64, Ordering::SeqCst);
        let total = prev + count as i64;
        if total > self.max_chunks_per_query as i64 {
            if prev <= self.max_chunks_per_query as i64 {
                if let Some(ref m) = self.query_metrics {
                    m.queries_rejected_total
                        .with_label_values(&[REJECT_REASON_MAX_CHUNKS])
                        .inc();
                }
            }
            return Err(LimitError(format!(
                "the query exceeded the maximum number of chunks (limit: {} chunks) (err-mimir-max-chunks-per-query). {CARDINALITY_STRATEGY}. Otherwise, to adjust the related per-tenant limit, configure -querier.max-fetched-chunks-per-query, or contact your service administrator.",
                self.max_chunks_per_query
            )));
        }
        Ok(())
    }

    pub fn add_estimated_chunks(&self, count: usize) -> Result<(), LimitError> {
        if self.max_estimated_chunks_per_query == 0 {
            return Ok(());
        }
        let prev = self
            .estimated_chunk_count
            .fetch_add(count as i64, Ordering::SeqCst);
        let total = prev + count as i64;
        if total > self.max_estimated_chunks_per_query as i64 {
            if prev <= self.max_estimated_chunks_per_query as i64 {
                if let Some(ref m) = self.query_metrics {
                    m.queries_rejected_total
                        .with_label_values(&[REJECT_REASON_MAX_ESTIMATED_CHUNKS])
                        .inc();
                }
            }
            return Err(LimitError(format!(
                "the estimated number of chunks for the query exceeded the maximum allowed (limit: {} chunks) (err-mimir-max-estimated-chunks-per-query). {CARDINALITY_STRATEGY}. Otherwise, to adjust the related per-tenant limit, configure -querier.max-estimated-chunks-per-query-multiplier, or contact your service administrator.",
                self.max_estimated_chunks_per_query
            )));
        }
        Ok(())
    }
}

/// Ported from `limiter.MemoryConsumptionSource` in `pkg/util/limiter/memory_consumption.go`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(usize)]
pub enum MemoryConsumptionSource {
    IngesterChunks = 0,
    StoreGatewayChunks = 1,
    FPointSlices = 2,
    HPointSlices = 3,
    Vectors = 4,
    Float64Slices = 5,
    IntSlices = 6,
    IntSliceSlice = 7,
    Int64Slices = 8,
    BoolSlices = 9,
    HistogramPointerSlices = 10,
    SeriesMetadataSlices = 11,
    BucketSlices = 12,
    BucketsSlices = 13,
    QuantileGroupSlices = 14,
    TopKBottomKInstantQuerySeriesSlices = 15,
    TopKBottomKRangeQuerySeriesSlices = 16,
    Labels = 17,
    CounterResetHintSlices = 18,
    SeriesGroupPairSlices = 19,
    BucketGroupPointerSlices = 20,
    GroupPointerSlices = 21,
    AggregationGroup = 22,
    BufferedQuerierResponses = 23,
    CachedResponses = 24,
    BinaryOperationOutputSeries = 25,
}

pub const MEMORY_CONSUMPTION_SOURCE_COUNT: usize = 26;

impl MemoryConsumptionSource {
    pub const ALL: [MemoryConsumptionSource; MEMORY_CONSUMPTION_SOURCE_COUNT] = [
        Self::IngesterChunks,
        Self::StoreGatewayChunks,
        Self::FPointSlices,
        Self::HPointSlices,
        Self::Vectors,
        Self::Float64Slices,
        Self::IntSlices,
        Self::IntSliceSlice,
        Self::Int64Slices,
        Self::BoolSlices,
        Self::HistogramPointerSlices,
        Self::SeriesMetadataSlices,
        Self::BucketSlices,
        Self::BucketsSlices,
        Self::QuantileGroupSlices,
        Self::TopKBottomKInstantQuerySeriesSlices,
        Self::TopKBottomKRangeQuerySeriesSlices,
        Self::Labels,
        Self::CounterResetHintSlices,
        Self::SeriesGroupPairSlices,
        Self::BucketGroupPointerSlices,
        Self::GroupPointerSlices,
        Self::AggregationGroup,
        Self::BufferedQuerierResponses,
        Self::CachedResponses,
        Self::BinaryOperationOutputSeries,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::IngesterChunks => "ingester chunks",
            Self::StoreGatewayChunks => "store-gateway chunks",
            Self::FPointSlices => "[]promql.FPoint",
            Self::HPointSlices => "[]promql.HPoint",
            Self::Vectors => "promql.Vector",
            Self::Float64Slices => "[]float64",
            Self::IntSlices => "[]int",
            Self::IntSliceSlice => "[][]int",
            Self::Int64Slices => "[]int64",
            Self::CounterResetHintSlices => "[]CounterResetHint",
            Self::BoolSlices => "[]bool",
            Self::HistogramPointerSlices => "[]*histogram.FloatHistogram",
            Self::SeriesMetadataSlices => "[]SeriesMetadata",
            Self::BucketSlices => "[]promql.Bucket",
            Self::BucketsSlices => "[]promql.Buckets",
            Self::QuantileGroupSlices => "[]aggregations.qGroup",
            Self::TopKBottomKInstantQuerySeriesSlices => "[]topkbottom.instantQuerySeries",
            Self::TopKBottomKRangeQuerySeriesSlices => "[]topkbottom.rangeQuerySeries",
            Self::Labels => "labels.Labels",
            Self::SeriesGroupPairSlices => "[]functions.seriesGroupPair",
            Self::BucketGroupPointerSlices => "[]*functions.bucketGroup",
            Self::GroupPointerSlices => "[]*aggregations.group",
            Self::AggregationGroup => "aggregation.AggregationGroup",
            Self::BufferedQuerierResponses => "buffered querier responses",
            Self::CachedResponses => "cached responses",
            Self::BinaryOperationOutputSeries => "binary operation output series",
        }
    }
}

impl fmt::Display for MemoryConsumptionSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug)]
struct TrackerState {
    current_bytes: u64,
    peak_bytes: u64,
    by_source: [u64; MEMORY_CONSUMPTION_SOURCE_COUNT],
    have_recorded_rejection: bool,
}

impl Default for TrackerState {
    fn default() -> Self {
        Self {
            current_bytes: 0,
            peak_bytes: 0,
            by_source: [0u64; MEMORY_CONSUMPTION_SOURCE_COUNT],
            have_recorded_rejection: false,
        }
    }
}

/// Ported from `limiter.MemoryConsumptionTracker` in `pkg/util/limiter/memory_consumption.go`.
pub struct MemoryConsumptionTracker {
    max_estimated_memory_bytes: u64,
    state: Mutex<TrackerState>,
    rejections: Option<Counter>,
    query_description: String,
    trace_id: String,
    producer: Option<std::sync::Weak<InflightMemoryConsumptionTracker>>,
    parent: Option<Arc<MemoryConsumptionTracker>>,
    start_time: Option<SystemTime>,
}

impl fmt::Debug for MemoryConsumptionTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryConsumptionTracker")
            .field(
                "max_estimated_memory_bytes",
                &self.max_estimated_memory_bytes,
            )
            .field("query_description", &self.query_description)
            .field("trace_id", &self.trace_id)
            .finish()
    }
}

impl MemoryConsumptionTracker {
    pub fn new(max_estimated_memory_bytes: u64, rejections: Option<Counter>) -> Self {
        Self::new_with_details(max_estimated_memory_bytes, rejections, "", None)
    }

    pub fn new_with_details(
        max_estimated_memory_bytes: u64,
        rejections: Option<Counter>,
        query_description: impl Into<String>,
        trace_id: Option<String>,
    ) -> Self {
        Self {
            max_estimated_memory_bytes,
            state: Mutex::new(TrackerState::default()),
            rejections,
            query_description: query_description.into(),
            trace_id: trace_id.unwrap_or_default(),
            producer: None,
            parent: None,
            start_time: None,
        }
    }

    pub fn unlimited() -> Self {
        Self::new(0, None)
    }

    pub fn max_estimated_memory_consumption_bytes(&self) -> u64 {
        self.max_estimated_memory_bytes
    }

    pub fn query_description(&self) -> &str {
        &self.query_description
    }

    pub fn increase_memory_consumption(&self, bytes: u64) -> Result<(), LimitError> {
        self.increase_memory_consumption_by_source(bytes, MemoryConsumptionSource::IngesterChunks)
    }

    pub fn increase_memory_consumption_by_source(
        &self,
        bytes: u64,
        source: MemoryConsumptionSource,
    ) -> Result<(), LimitError> {
        if let Some(ref parent) = self.parent {
            parent.increase_memory_consumption_by_source(bytes, source)?;
        }

        let mut st = self.state.lock();
        if self.max_estimated_memory_bytes > 0
            && st.current_bytes.saturating_add(bytes) > self.max_estimated_memory_bytes
        {
            if !st.have_recorded_rejection {
                st.have_recorded_rejection = true;
                if let Some(ref counter) = self.rejections {
                    counter.inc();
                }
            }
            return Err(LimitError(format!(
                "the query exceeded the maximum allowed estimated amount of memory consumed by a single query (limit: {} bytes) (err-mimir-max-estimated-memory-consumption-per-query). {CARDINALITY_STRATEGY}. Otherwise, to adjust the related per-tenant limit, configure -querier.max-estimated-memory-consumption-per-query, or contact your service administrator.",
                self.max_estimated_memory_bytes
            )));
        }

        st.by_source[source as usize] += bytes;
        st.current_bytes += bytes;
        st.peak_bytes = st.peak_bytes.max(st.current_bytes);
        Ok(())
    }

    pub fn decrease_memory_consumption(&self, bytes: u64) {
        self.decrease_memory_consumption_by_source(bytes, MemoryConsumptionSource::IngesterChunks);
    }

    pub fn decrease_memory_consumption_by_source(
        &self,
        bytes: u64,
        source: MemoryConsumptionSource,
    ) {
        if let Some(ref parent) = self.parent {
            parent.decrease_memory_consumption_by_source(bytes, source);
        }

        let mut st = self.state.lock();
        let current_src = st.by_source[source as usize];
        if bytes > current_src {
            let trace_description = if self.trace_id.is_empty() {
                String::new()
            } else {
                format!(" (trace ID: {})", self.trace_id)
            };
            panic!(
                "Estimated memory consumption of all instances of {} in this query is {} bytes when trying to return {} bytes. This indicates something has been returned to a pool more than once, which is a bug. The affected query is: {}{}",
                source, current_src, bytes, self.query_description, trace_description
            );
        }
        st.current_bytes -= bytes;
        st.by_source[source as usize] -= bytes;
    }

    pub fn increase_memory_consumption_for_labels(
        &self,
        labels: &PromLabels,
    ) -> Result<(), LimitError> {
        self.increase_memory_consumption_by_source(
            labels.byte_size() as u64,
            MemoryConsumptionSource::Labels,
        )
    }

    pub fn increase_memory_consumption_for_labels_byte_size(
        &self,
        byte_size: usize,
    ) -> Result<(), LimitError> {
        self.increase_memory_consumption_by_source(
            byte_size as u64,
            MemoryConsumptionSource::Labels,
        )
    }

    pub fn decrease_memory_consumption_for_labels(&self, labels: &PromLabels) {
        self.decrease_memory_consumption_by_source(
            labels.byte_size() as u64,
            MemoryConsumptionSource::Labels,
        );
    }

    pub fn current_estimated_memory_consumption_bytes(&self) -> u64 {
        self.state.lock().current_bytes
    }

    pub fn peak_estimated_memory_consumption_bytes(&self) -> u64 {
        self.state.lock().peak_bytes
    }

    pub fn current_estimated_memory_consumption_bytes_by_source(
        &self,
        source: MemoryConsumptionSource,
    ) -> u64 {
        self.state.lock().by_source[source as usize]
    }

    pub fn describe_current_memory_consumption(&self) -> String {
        let st = self.state.lock();
        let mut out = String::new();
        for src in MemoryConsumptionSource::ALL {
            out.push_str(src.as_str());
            out.push_str(": ");
            out.push_str(&st.by_source[src as usize].to_string());
            out.push_str(" B \n");
        }
        out
    }

    pub fn new_nested_memory_consumption_tracker(
        self: &Arc<Self>,
        query_description: impl Into<String>,
        trace_id: Option<String>,
    ) -> Arc<Self> {
        let producer = self
            .producer
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .expect("cannot nest a tracker not created via a InflightMemoryConsumptionTracker");
        Arc::new(Self {
            max_estimated_memory_bytes: self.max_estimated_memory_bytes,
            state: Mutex::new(TrackerState::default()),
            rejections: producer.queries_rejected.clone(),
            query_description: query_description.into(),
            trace_id: trace_id.unwrap_or_default(),
            producer: None,
            parent: Some(Arc::clone(self)),
            start_time: None,
        })
    }
}

/// Ported from `limiter.InflightMemoryConsumptionTracker` in `pkg/util/limiter/memory_consumption.go`.
pub struct InflightMemoryConsumptionTracker {
    inflight: Mutex<HashMap<usize, Arc<MemoryConsumptionTracker>>>,
    max_desc: Desc,
    current_desc: Desc,
    peak_desc: Desc,
    sampled_desc: Desc,
    max_age_desc: Desc,
    now: Mutex<Arc<dyn Fn() -> SystemTime + Send + Sync>>,
    queries_rejected: Option<Counter>,
    force_unlimited: AtomicBool,
}

#[derive(Clone)]
struct InflightCollector(Arc<InflightMemoryConsumptionTracker>);

impl Collector for InflightCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.0.descs()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.0.collect_families()
    }
}

impl InflightMemoryConsumptionTracker {
    pub fn new_unlimited(reg: Option<&Registry>) -> Arc<Self> {
        let t = Self::new(reg, None);
        t.force_unlimited.store(true, Ordering::Release);
        t
    }

    pub fn new(reg: Option<&Registry>, queries_rejected: Option<Counter>) -> Arc<Self> {
        let t = Arc::new(Self {
            inflight: Mutex::new(HashMap::new()),
            max_desc: Desc::new(
                "cortex_querier_inflight_query_max_estimated_memory_consumption_limit_bytes".to_string(),
                "Total of the max estimated memory consumption limit across all in-flight queries.".to_string(),
                vec![],
                HashMap::new(),
            )
            .expect("valid desc"),
            current_desc: Desc::new(
                "cortex_querier_inflight_query_current_estimated_memory_consumption_bytes".to_string(),
                "Total current estimated memory consumption across all in-flight queries.".to_string(),
                vec![],
                HashMap::new(),
            )
            .expect("valid desc"),
            peak_desc: Desc::new(
                "cortex_querier_inflight_query_peak_estimated_memory_consumption_bytes".to_string(),
                "Total peak estimated memory consumption across all in-flight queries.".to_string(),
                vec![],
                HashMap::new(),
            )
            .expect("valid desc"),
            sampled_desc: Desc::new(
                "cortex_querier_inflight_query_sampled_count".to_string(),
                "Number of in-flight memory consumption trackers accumulated during the last metrics collection.".to_string(),
                vec![],
                HashMap::new(),
            )
            .expect("valid desc"),
            max_age_desc: Desc::new(
                "cortex_querier_inflight_query_max_age_seconds".to_string(),
                "Age in seconds of the oldest in-flight query memory consumption tracker. Zero when there are no in-flight queries.".to_string(),
                vec![],
                HashMap::new(),
            )
            .expect("valid desc"),
            now: Mutex::new(Arc::new(SystemTime::now)),
            queries_rejected,
            force_unlimited: AtomicBool::new(false),
        });
        if let Some(r) = reg {
            r.register(Box::new(InflightCollector(Arc::clone(&t))))
                .expect("register InflightMemoryConsumptionTracker");
        }
        t
    }

    pub fn set_clock(&self, clock: Arc<dyn Fn() -> SystemTime + Send + Sync>) {
        *self.now.lock() = clock;
    }

    fn current_time(&self) -> SystemTime {
        let f = self.now.lock().clone();
        f()
    }

    pub fn new_memory_consumption_tracker(
        self: &Arc<Self>,
        mut max_estimated_memory_bytes: u64,
        query_description: impl Into<String>,
        trace_id: Option<String>,
    ) -> Arc<MemoryConsumptionTracker> {
        if self.force_unlimited.load(Ordering::Acquire) {
            max_estimated_memory_bytes = 0;
        }
        let start = self.current_time();
        let tracker = Arc::new(MemoryConsumptionTracker {
            max_estimated_memory_bytes,
            state: Mutex::new(TrackerState::default()),
            rejections: self.queries_rejected.clone(),
            query_description: query_description.into(),
            trace_id: trace_id.unwrap_or_default(),
            producer: Some(Arc::downgrade(self)),
            parent: None,
            start_time: Some(start),
        });
        let key = Arc::as_ptr(&tracker) as usize;
        self.inflight.lock().insert(key, Arc::clone(&tracker));
        tracker
    }

    pub fn deregister(self: &Arc<Self>, tracker: &Arc<MemoryConsumptionTracker>) {
        if tracker.parent.is_some() || tracker.producer.is_none() {
            return;
        }
        if let Some(ref prod) = tracker.producer {
            if !std::ptr::eq(prod.as_ptr(), Arc::as_ptr(self)) {
                panic!("cannot deregister inflight memory consumption tracker - the given tracker was allocated by another InflightMemoryConsumptionTracker");
            }
        }
        let key = Arc::as_ptr(tracker) as usize;
        self.inflight.lock().remove(&key);
    }

    pub fn is_tracking(self: &Arc<Self>, tracker: &Arc<MemoryConsumptionTracker>) -> bool {
        match tracker.producer {
            Some(ref prod) if std::ptr::eq(prod.as_ptr(), Arc::as_ptr(self)) => {
                let key = Arc::as_ptr(tracker) as usize;
                self.inflight.lock().contains_key(&key)
            }
            _ => false,
        }
    }

    fn descs(&self) -> Vec<&Desc> {
        vec![
            &self.max_desc,
            &self.current_desc,
            &self.peak_desc,
            &self.sampled_desc,
            &self.max_age_desc,
        ]
    }

    fn collect_families(&self) -> Vec<MetricFamily> {
        let trackers: Vec<Arc<MemoryConsumptionTracker>> =
            self.inflight.lock().values().cloned().collect();
        let mut max_bytes = 0.0f64;
        let mut current_bytes = 0.0f64;
        let mut peak_bytes = 0.0f64;
        let mut oldest_start: Option<SystemTime> = None;
        let sampled = trackers.len();

        for tr in &trackers {
            max_bytes += tr.max_estimated_memory_bytes as f64;
            current_bytes += tr.current_estimated_memory_consumption_bytes() as f64;
            peak_bytes += tr.peak_estimated_memory_consumption_bytes() as f64;
            if let Some(st) = tr.start_time {
                oldest_start = Some(match oldest_start {
                    None => st,
                    Some(cur) if st < cur => st,
                    Some(cur) => cur,
                });
            }
        }

        let max_age_seconds = match oldest_start {
            Some(oldest) => {
                let now = self.current_time();
                match now.duration_since(oldest) {
                    Ok(d) => d.as_secs_f64(),
                    Err(e) => -e.duration().as_secs_f64(),
                }
            }
            None => 0.0,
        };

        let make_gauge = |desc: &Desc, val: f64| -> MetricFamily {
            let mut g = ProtoGauge::default();
            g.set_value(val);
            let mut m = ProtoMetric::default();
            m.set_gauge(g);
            let mut mf = MetricFamily::default();
            mf.set_name(desc.fq_name.clone());
            mf.set_help(desc.help.clone());
            mf.set_field_type(PromMetricType::GAUGE);
            mf.set_metric(vec![m].into());
            mf
        };

        vec![
            make_gauge(&self.max_desc, max_bytes),
            make_gauge(&self.current_desc, current_bytes),
            make_gauge(&self.peak_desc, peak_bytes),
            make_gauge(&self.sampled_desc, sampled as f64),
            make_gauge(&self.max_age_desc, max_age_seconds),
        ]
    }
}

/// Metrics for series label deduplication (`pkg/util/limiter/series_labels_deduplicator.go`).
#[derive(Clone)]
pub struct SeriesDeduplicatorMetrics {
    pub series_labels_total: Counter,
    pub series_labels_deduplicated: Counter,
}

impl SeriesDeduplicatorMetrics {
    pub fn new(reg: Option<&Registry>) -> Self {
        let series_labels_total = Counter::with_opts(Opts::new(
            "cortex_querier_labels_deduplicator_processed_total",
            "Total number of series labels processed by the deduplicator, including both unique and duplicate series.",
        ))
        .expect("valid metric");
        let series_labels_deduplicated = Counter::with_opts(Opts::new(
            "cortex_querier_labels_deduplicator_deduplicated_total",
            "Number of series labels that were deduplicated by reusing existing labels instead of creating new ones.",
        ))
        .expect("valid metric");
        if let Some(r) = reg {
            let _ = r.register(Box::new(series_labels_total.clone()));
            let _ = r.register(Box::new(series_labels_deduplicated.clone()));
        }
        Self {
            series_labels_total,
            series_labels_deduplicated,
        }
    }
}

struct DeduplicatorState {
    unique_series: HashMap<u64, SharedPromLabels, FastU64BuildHasher>,
    conflict_series: Option<HashMap<u64, Vec<SharedPromLabels>, FastU64BuildHasher>>,
}

impl Default for DeduplicatorState {
    fn default() -> Self {
        Self {
            unique_series: HashMap::with_hasher(FastU64BuildHasher),
            conflict_series: None,
        }
    }
}

/// Ported from `limiter.SeriesLabelsDeduplicator` in `pkg/util/limiter/series_labels_deduplicator.go`.
type LabelsHashFunc = Box<dyn Fn(&PromLabels) -> u64 + Send + Sync>;

enum Candidate<'a> {
    Encoded(&'a StringLabelsScratch),
    Oversize(&'a [(&'a str, &'a str)]),
}

pub struct SeriesLabelsDeduplicator {
    state: Mutex<DeduplicatorState>,
    custom_hash_func: Option<LabelsHashFunc>,
    metrics: SeriesDeduplicatorMetrics,
    #[cfg(test)]
    label_build_count: AtomicUsize,
}

impl SeriesLabelsDeduplicator {
    pub fn new(metrics: SeriesDeduplicatorMetrics) -> Self {
        Self {
            state: Mutex::new(DeduplicatorState::default()),
            custom_hash_func: None,
            metrics,
            #[cfg(test)]
            label_build_count: AtomicUsize::new(0),
        }
    }

    pub fn with_hash_func(
        metrics: SeriesDeduplicatorMetrics,
        hash_func: Box<dyn Fn(&PromLabels) -> u64 + Send + Sync>,
    ) -> Self {
        Self {
            state: Mutex::new(DeduplicatorState::default()),
            custom_hash_func: Some(hash_func),
            metrics,
            #[cfg(test)]
            label_build_count: AtomicUsize::new(0),
        }
    }

    #[cfg(test)]
    fn label_build_count(&self) -> usize {
        self.label_build_count.load(Ordering::Relaxed)
    }

    #[inline]
    fn compute_hash(&self, labels: &PromLabels) -> u64 {
        match &self.custom_hash_func {
            Some(f) => f(labels),
            None => labels.hash(),
        }
    }

    fn build_candidate(
        &self,
        candidate: &Candidate<'_>,
        tracker: &MemoryConsumptionTracker,
        count_build: bool,
    ) -> Result<SharedPromLabels, LimitError> {
        #[cfg(not(test))]
        let _ = count_build;
        let shared = match candidate {
            Candidate::Encoded(scratch) => {
                tracker
                    .increase_memory_consumption_for_labels_byte_size(scratch.as_bytes().len())?;
                SharedPromLabels::from_valid(scratch.to_valid())
            }
            Candidate::Oversize(pairs) => {
                let labels = PromLabels {
                    labels: pairs
                        .iter()
                        .map(|&(name, value)| crate::compat::PromLabel {
                            name: name.to_string(),
                            value: value.to_string(),
                        })
                        .collect(),
                };
                tracker.increase_memory_consumption_for_labels(&labels)?;
                SharedPromLabels::new(labels)
            }
        };
        #[cfg(test)]
        if count_build {
            self.label_build_count.fetch_add(1, Ordering::Relaxed);
        }
        Ok(shared)
    }

    fn dedup_locked(
        &self,
        st: &mut DeduplicatorState,
        fingerprint: u64,
        candidate: &Candidate<'_>,
        tracker: &MemoryConsumptionTracker,
        count_build: bool,
    ) -> Result<SharedPromLabels, LimitError> {
        let equals = |existing: &SharedPromLabels| match candidate {
            Candidate::Encoded(scratch) => existing.eq_encoded(scratch.as_bytes()),
            Candidate::Oversize(pairs) => existing.eq_oversize_pairs(pairs),
        };

        if let Some(existing) = st.unique_series.get(&fingerprint) {
            if equals(existing) {
                self.metrics.series_labels_deduplicated.inc();
                return Ok(existing.clone());
            }
        } else {
            let shared = self.build_candidate(candidate, tracker, count_build)?;
            st.unique_series.insert(fingerprint, shared.clone());
            return Ok(shared);
        }

        if let Some(bucket) = st
            .conflict_series
            .as_ref()
            .and_then(|conflicts| conflicts.get(&fingerprint))
        {
            for existing in bucket {
                if equals(existing) {
                    self.metrics.series_labels_deduplicated.inc();
                    return Ok(existing.clone());
                }
            }
        }

        let shared = self.build_candidate(candidate, tracker, count_build)?;
        let conflicts = st
            .conflict_series
            .get_or_insert_with(|| HashMap::with_hasher(FastU64BuildHasher));
        conflicts
            .entry(fingerprint)
            .or_default()
            .push(shared.clone());
        Ok(shared)
    }

    fn dedup_prom_labels(
        &self,
        new_labels: PromLabels,
        tracker: &MemoryConsumptionTracker,
        count_build: bool,
    ) -> Result<(SharedPromLabels, u64), LimitError> {
        let lookup_key = self.compute_hash(&new_labels);
        let mut scratch = StringLabelsScratch::default();
        let encoded = scratch.encode_prom_labels(&new_labels);
        let pairs: Vec<(&str, &str)> = if encoded {
            Vec::new()
        } else {
            new_labels
                .labels
                .iter()
                .map(|l| (l.name.as_str(), l.value.as_str()))
                .collect()
        };
        let candidate = if encoded {
            Candidate::Encoded(&scratch)
        } else {
            Candidate::Oversize(&pairs)
        };
        let mut st = self.state.lock();
        self.metrics.series_labels_total.inc();
        let shared = self.dedup_locked(&mut st, lookup_key, &candidate, tracker, count_build)?;
        drop(st);
        let canonical = if self.custom_hash_func.is_some() {
            shared.hash()
        } else {
            lookup_key
        };
        Ok((shared, canonical))
    }

    pub fn deduplicate_shared(
        &self,
        new_labels: PromLabels,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(SharedPromLabels, u64), LimitError> {
        self.dedup_prom_labels(new_labels, tracker, false)
    }

    pub fn deduplicate_label_pairs_shared(
        &self,
        pairs: &[cortexpb::LabelPair],
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(SharedPromLabels, u64), LimitError> {
        if self.custom_hash_func.is_some() || !are_label_pairs_sorted_by_name(pairs) {
            #[cfg(test)]
            self.label_build_count.fetch_add(1, Ordering::Relaxed);
            return self.dedup_prom_labels(from_label_pairs_to_labels(pairs), tracker, false);
        }
        let lossy: Vec<(std::borrow::Cow<'_, str>, std::borrow::Cow<'_, str>)> = pairs
            .iter()
            .map(|l| {
                (
                    crate::compat::bytes_as_lossy_str(&l.name),
                    crate::compat::bytes_as_lossy_str(&l.value),
                )
            })
            .collect();
        let borrowed_iter = || {
            lossy
                .iter()
                .map(|(name, value)| (name.as_ref(), value.as_ref()))
        };
        let mut scratch = StringLabelsScratch::default();
        let encoded = scratch.encode_str_pairs(borrowed_iter());
        let fingerprint = if encoded {
            scratch.hash()
        } else {
            hash_sorted_str_pairs(borrowed_iter())
        };
        let oversize: Vec<(&str, &str)> = if encoded {
            Vec::new()
        } else {
            borrowed_iter().collect()
        };
        let candidate = if encoded {
            Candidate::Encoded(&scratch)
        } else {
            Candidate::Oversize(&oversize)
        };
        let mut st = self.state.lock();
        self.metrics.series_labels_total.inc();
        let shared = self.dedup_locked(&mut st, fingerprint, &candidate, tracker, true)?;
        Ok((shared, fingerprint))
    }

    pub fn deduplicate_adapters_shared(
        &self,
        adapters: &[LabelAdapter],
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(SharedPromLabels, u64), LimitError> {
        if self.custom_hash_func.is_some() || !are_label_adapters_sorted_by_name(adapters) {
            #[cfg(test)]
            self.label_build_count.fetch_add(1, Ordering::Relaxed);
            return self.dedup_prom_labels(
                from_label_adapters_to_labels_with_copy(adapters),
                tracker,
                false,
            );
        }
        let borrowed_iter = || adapters.iter().map(|l| (l.name.as_str(), l.value.as_str()));
        let mut scratch = StringLabelsScratch::default();
        let encoded = scratch.encode_str_pairs(borrowed_iter());
        let fingerprint = if encoded {
            scratch.hash()
        } else {
            hash_sorted_str_pairs(borrowed_iter())
        };
        let oversize: Vec<(&str, &str)> = if encoded {
            Vec::new()
        } else {
            borrowed_iter().collect()
        };
        let candidate = if encoded {
            Candidate::Encoded(&scratch)
        } else {
            Candidate::Oversize(&oversize)
        };
        let mut st = self.state.lock();
        self.metrics.series_labels_total.inc();
        let shared = self.dedup_locked(&mut st, fingerprint, &candidate, tracker, true)?;
        Ok((shared, fingerprint))
    }

    /// Deduplicates borrowed string pairs with one lock acquisition for the whole batch.
    ///
    /// Results are appended to out in input order. The caller-owned post callback is invoked
    /// after each successful result so query-limit errors retain the same per-series ordering
    /// as calling deduplicate_adapters_shared individually.
    pub fn deduplicate_str_pairs_batch(
        &self,
        batches: &[&[(&str, &str)]],
        tracker: &MemoryConsumptionTracker,
        out: &mut Vec<(SharedPromLabels, u64)>,
    ) -> Result<(), LimitError> {
        self.deduplicate_str_pairs_batch_with(batches, tracker, out, |_, _| Ok(()))
    }

    pub fn deduplicate_str_pairs_batch_with<E>(
        &self,
        batches: &[&[(&str, &str)]],
        tracker: &MemoryConsumptionTracker,
        out: &mut Vec<(SharedPromLabels, u64)>,
        mut after_each: impl FnMut(usize, &(SharedPromLabels, u64)) -> Result<(), E>,
    ) -> Result<(), E>
    where
        E: From<LimitError>,
    {
        out.reserve(batches.len());
        let mut scratch = StringLabelsScratch::default();
        let mut sorted: Vec<(&str, &str)> = Vec::new();
        for (index, pairs) in batches.iter().enumerate() {
            self.metrics.series_labels_total.inc();
            let sorted_input = are_str_pairs_sorted_by_name(pairs);
            let view: &[(&str, &str)] = if sorted_input {
                pairs
            } else {
                sorted.clear();
                sorted.extend_from_slice(pairs);
                sorted.sort_by(|a, b| a.0.cmp(b.0));
                &sorted
            };
            let encoded = scratch.encode_str_pairs(view.iter().copied());
            // Hash before locking: a custom hash function is caller code and may call back
            // into this deduplicator (e.g. series_count()).
            let fingerprint = match &self.custom_hash_func {
                Some(hash_func) => {
                    let labels = PromLabels {
                        labels: view
                            .iter()
                            .map(|&(name, value)| crate::compat::PromLabel {
                                name: name.to_string(),
                                value: value.to_string(),
                            })
                            .collect(),
                    };
                    hash_func(&labels)
                }
                None if encoded => scratch.hash(),
                None => hash_sorted_str_pairs(view.iter().copied()),
            };
            let candidate = if encoded {
                Candidate::Encoded(&scratch)
            } else {
                Candidate::Oversize(view)
            };
            let mut state = self.state.lock();
            let shared = self.dedup_locked(&mut state, fingerprint, &candidate, tracker, true);
            drop(state);
            let shared = shared.map_err(E::from)?;
            let canonical = self.canonical_hash(&shared, fingerprint);
            out.push((shared, canonical));
            after_each(index, out.last().unwrap())?;
        }
        Ok(())
    }

    fn canonical_hash(&self, shared: &SharedPromLabels, fingerprint: u64) -> u64 {
        if self.custom_hash_func.is_some() {
            shared.hash()
        } else {
            fingerprint
        }
    }

    pub fn deduplicate_str_pairs_shared(
        &self,
        pairs: &[(&str, &str)],
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(SharedPromLabels, u64), LimitError> {
        let mut out = Vec::with_capacity(1);
        self.deduplicate_str_pairs_batch(std::slice::from_ref(&pairs), tracker, &mut out)?;
        Ok(out.pop().unwrap_or_else(|| {
            (
                SharedPromLabels::empty(),
                hash_sorted_str_pairs(std::iter::empty()),
            )
        }))
    }

    pub fn deduplicate(
        &self,
        new_labels: PromLabels,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<PromLabels, LimitError> {
        let (shared, _) = self.deduplicate_shared(new_labels, tracker)?;
        Ok(shared.to_prom_labels())
    }

    pub fn series_count(&self) -> usize {
        let st = self.state.lock();
        let mut count = st.unique_series.len();
        if let Some(ref conflicts) = st.conflict_series {
            for v in conflicts.values() {
                count += v.len();
            }
        }
        count
    }

    pub fn unique_series_len(&self) -> usize {
        self.state.lock().unique_series.len()
    }

    pub fn has_conflicts(&self) -> bool {
        self.state.lock().conflict_series.is_some()
    }

    pub fn conflict_bucket_len(&self, hash: u64) -> usize {
        self.state
            .lock()
            .conflict_series
            .as_ref()
            .and_then(|c| c.get(&hash))
            .map_or(0, Vec::len)
    }
}

tokio::task_local! {
    static MEMORY_TRACKER_CTX: Arc<MemoryConsumptionTracker>;
    static QUERY_LIMITER_CTX: Arc<QueryLimiter>;
    static SERIES_DEDUP_CTX: Arc<SeriesLabelsDeduplicator>;
}

pub const ERR_NO_MEMORY_CONSUMPTION_TRACKER_IN_CONTEXT: &str =
    "no memory consumption tracker in context";

pub async fn with_memory_tracker<F>(tracker: Arc<MemoryConsumptionTracker>, fut: F) -> F::Output
where
    F: std::future::Future,
{
    MEMORY_TRACKER_CTX.scope(tracker, fut).await
}

pub fn with_memory_tracker_sync<R>(
    tracker: Arc<MemoryConsumptionTracker>,
    f: impl FnOnce() -> R,
) -> R {
    MEMORY_TRACKER_CTX.sync_scope(tracker, f)
}

pub fn memory_consumption_tracker_from_context(
) -> Result<Arc<MemoryConsumptionTracker>, &'static str> {
    MEMORY_TRACKER_CTX
        .try_with(Arc::clone)
        .map_err(|_| ERR_NO_MEMORY_CONSUMPTION_TRACKER_IN_CONTEXT)
}

pub async fn with_unlimited_memory_tracker<F>(fut: F) -> F::Output
where
    F: std::future::Future,
{
    with_memory_tracker(Arc::new(MemoryConsumptionTracker::unlimited()), fut).await
}

pub async fn with_query_limiter<F>(limiter: Arc<QueryLimiter>, fut: F) -> F::Output
where
    F: std::future::Future,
{
    QUERY_LIMITER_CTX.scope(limiter, fut).await
}

pub fn query_limiter_from_context_with_fallback() -> Arc<QueryLimiter> {
    QUERY_LIMITER_CTX
        .try_with(Arc::clone)
        .unwrap_or_else(|_| Arc::new(QueryLimiter::new(0, 0, 0, 0)))
}

pub async fn with_new_series_labels_deduplicator<F>(
    metrics: SeriesDeduplicatorMetrics,
    fut: F,
) -> F::Output
where
    F: std::future::Future,
{
    SERIES_DEDUP_CTX
        .scope(Arc::new(SeriesLabelsDeduplicator::new(metrics)), fut)
        .await
}

pub fn scope_series_labels_deduplicator<R>(
    metrics: SeriesDeduplicatorMetrics,
    f: impl FnOnce() -> R,
) -> R {
    SERIES_DEDUP_CTX.sync_scope(Arc::new(SeriesLabelsDeduplicator::new(metrics)), f)
}

/// The task-local query context values, captured so they can be re-established on worker threads.
#[derive(Clone, Default)]
pub struct QueryContextSnapshot {
    memory_tracker: Option<Arc<MemoryConsumptionTracker>>,
    query_limiter: Option<Arc<QueryLimiter>>,
    deduplicator: Option<Arc<SeriesLabelsDeduplicator>>,
}

impl QueryContextSnapshot {
    pub fn capture() -> Self {
        Self {
            memory_tracker: MEMORY_TRACKER_CTX.try_with(Arc::clone).ok(),
            query_limiter: QUERY_LIMITER_CTX.try_with(Arc::clone).ok(),
            deduplicator: SERIES_DEDUP_CTX.try_with(Arc::clone).ok(),
        }
    }

    pub fn sync_scope<R>(&self, f: impl FnOnce() -> R) -> R {
        let with_dedup = || match &self.deduplicator {
            Some(dedup) => SERIES_DEDUP_CTX.sync_scope(Arc::clone(dedup), f),
            None => f(),
        };
        let with_limiter = || match &self.query_limiter {
            Some(limiter) => QUERY_LIMITER_CTX.sync_scope(Arc::clone(limiter), with_dedup),
            None => with_dedup(),
        };
        match &self.memory_tracker {
            Some(tracker) => MEMORY_TRACKER_CTX.sync_scope(Arc::clone(tracker), with_limiter),
            None => with_limiter(),
        }
    }
}

pub fn series_labels_deduplicator_from_context(
) -> Result<Arc<SeriesLabelsDeduplicator>, &'static str> {
    SERIES_DEDUP_CTX
        .try_with(Arc::clone)
        .map_err(|_| "no series deduplicator in context")
}

#[tonic::async_trait]
pub trait QueryStreamClient: Send + 'static {
    async fn recv(&mut self) -> Result<Option<ingesterpb::QueryStreamResponse>, StreamError>;
    async fn recv_raw(
        &mut self,
    ) -> Result<Option<crate::query_stream_dec::RawQueryStreamFrame>, StreamError> {
        match self.recv().await {
            Ok(Some(msg)) => Ok(Some(
                crate::query_stream_dec::RawQueryStreamFrame::from_decoded(msg),
            )),
            Ok(None) => Ok(None),
            Err(err) => Err(err),
        }
    }
    fn close_send(&mut self);
}

#[tonic::async_trait]
impl QueryStreamClient for tonic::codec::Streaming<ingesterpb::QueryStreamResponse> {
    async fn recv(&mut self) -> Result<Option<ingesterpb::QueryStreamResponse>, StreamError> {
        match self.message().await {
            Ok(Some(msg)) => Ok(Some(msg)),
            Ok(None) => Ok(None),
            Err(status) => Err(StreamError::Status(Box::new(status))),
        }
    }

    fn close_send(&mut self) {}
}

#[tonic::async_trait]
impl QueryStreamClient for tonic::codec::Streaming<crate::query_stream_dec::RawQueryStreamFrame> {
    async fn recv(&mut self) -> Result<Option<ingesterpb::QueryStreamResponse>, StreamError> {
        match self.message().await {
            Ok(Some(msg)) => Ok(Some(msg.into_owned())),
            Ok(None) => Ok(None),
            Err(status) => Err(StreamError::Status(Box::new(status))),
        }
    }

    async fn recv_raw(
        &mut self,
    ) -> Result<Option<crate::query_stream_dec::RawQueryStreamFrame>, StreamError> {
        match self.message().await {
            Ok(Some(msg)) => Ok(Some(msg)),
            Ok(None) => Ok(None),
            Err(status) => Err(StreamError::Status(Box::new(status))),
        }
    }

    fn close_send(&mut self) {}
}

pub struct StreamingSeries {
    pub labels: PromLabels,
    pub sources: Vec<StreamingSeriesSource>,
}

pub struct StreamingSeriesSource {
    pub stream_reader: SeriesChunksStreamReader,
    pub series_index: u64,
}

/// Lock-free handle that cancels a [`SeriesChunksStreamReader`] from any thread,
/// including while another task is blocked in `get_chunks()`.
#[derive(Clone)]
pub struct SeriesChunksStreamCancelHandle {
    tx: Arc<watch::Sender<bool>>,
}

impl SeriesChunksStreamCancelHandle {
    pub fn cancel(&self) {
        let _ = self.tx.send(true);
    }
}

/// Runs the cleanup callback exactly once when dropped, even if the owning task is cancelled.
struct CleanupGuard {
    cleanup: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if let Some(cb) = self.cleanup.take() {
            cb();
        }
    }
}

/// Ported from `SeriesChunksStreamReader` in `pkg/ingester/client/streaming.go`.
pub struct SeriesChunksStreamReader {
    parent_cancel: watch::Receiver<bool>,
    parent_cause: Arc<dyn Fn() -> Arc<dyn std::error::Error + Send + Sync> + Send + Sync>,
    client: Option<Box<dyn QueryStreamClient>>,
    expected_series_count: usize,
    query_limiter: Arc<QueryLimiter>,
    memory_tracker: Arc<MemoryConsumptionTracker>,
    cleanup: Option<Arc<dyn Fn() + Send + Sync>>,
    ingester_name: String,
    local_cancel_tx: Arc<watch::Sender<bool>>,
    local_cancel_rx: Option<watch::Receiver<bool>>,

    series_message_rx: Option<mpsc::Receiver<crate::query_stream_dec::RawQueryStreamFrame>>,
    error_rx: Option<oneshot::Receiver<Option<StreamError>>>,
    err: Option<StreamError>,
    has_buffered_message: bool,
    last_message_size: u64,
    raw_series_batch: Vec<crate::query_stream_dec::RawQueryStreamSeriesChunks>,
    owned_series_batch: Vec<ingesterpb::QueryStreamSeriesChunks>,
    series_batch_offset: usize,
    raw_batch: bool,
}

impl SeriesChunksStreamReader {
    pub fn new(
        parent_cancel: watch::Receiver<bool>,
        client: Box<dyn QueryStreamClient>,
        ingester_name: impl Into<String>,
        expected_series_count: usize,
        query_limiter: Arc<QueryLimiter>,
        memory_tracker: Arc<MemoryConsumptionTracker>,
        cleanup: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self::new_with_parent_cause(
            parent_cancel,
            client,
            ingester_name,
            expected_series_count,
            query_limiter,
            memory_tracker,
            cleanup,
            Arc::new(|| Arc::new(crate::grpcutil::ContextCanceledError)),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_parent_cause(
        parent_cancel: watch::Receiver<bool>,
        client: Box<dyn QueryStreamClient>,
        ingester_name: impl Into<String>,
        expected_series_count: usize,
        query_limiter: Arc<QueryLimiter>,
        memory_tracker: Arc<MemoryConsumptionTracker>,
        cleanup: Arc<dyn Fn() + Send + Sync>,
        parent_cause: Arc<dyn Fn() -> Arc<dyn std::error::Error + Send + Sync> + Send + Sync>,
    ) -> Self {
        let (local_cancel_tx, local_cancel_rx) = watch::channel(false);
        Self {
            parent_cancel,
            parent_cause,
            client: Some(client),
            expected_series_count,
            query_limiter,
            memory_tracker,
            cleanup: Some(cleanup),
            ingester_name: ingester_name.into(),
            local_cancel_tx: Arc::new(local_cancel_tx),
            local_cancel_rx: Some(local_cancel_rx),
            series_message_rx: None,
            error_rx: None,
            err: None,
            has_buffered_message: false,
            last_message_size: 0,
            raw_series_batch: Vec::new(),
            owned_series_batch: Vec::new(),
            series_batch_offset: 0,
            raw_batch: false,
        }
    }

    pub fn get_name(&self) -> &str {
        &self.ingester_name
    }

    pub fn cancel_handle(&self) -> SeriesChunksStreamCancelHandle {
        SeriesChunksStreamCancelHandle {
            tx: Arc::clone(&self.local_cancel_tx),
        }
    }

    pub fn close(&mut self) {
        if let Some(mut client) = self.client.take() {
            client.close_send();
        } else {
            let _ = self.local_cancel_tx.send(true);
            self.series_message_rx = None;
            self.error_rx = None;
        }
        if let Some(cleanup) = self.cleanup.take() {
            cleanup();
        }
    }

    /// Tears the stream down immediately: cancels the buffering task (dropping the client and
    /// resetting the underlying HTTP/2 stream), releases buffered memory and runs cleanup.
    pub fn abort(&mut self) {
        let _ = self.local_cancel_tx.send(true);
        self.free_buffer();
        self.raw_series_batch.clear();
        self.owned_series_batch.clear();
        self.series_batch_offset = 0;
        self.series_message_rx = None;
        self.error_rx = None;
        if let Some(mut c) = self.client.take() {
            c.close_send();
            drop(c);
        }
        if let Some(cleanup) = self.cleanup.take() {
            cleanup();
        }
    }

    pub fn free_buffer(&mut self) {
        if self.has_buffered_message {
            self.has_buffered_message = false;
            let size = std::mem::take(&mut self.last_message_size);
            self.memory_tracker.decrease_memory_consumption(size);
        }
    }

    fn set_last_message_size(&mut self, size: u64) -> Result<(), StreamError> {
        if self.has_buffered_message {
            return Err(StreamError::Other(
                "must call FreeBuffer() before storing the next message - this indicates a bug"
                    .to_string(),
            ));
        }
        self.memory_tracker
            .increase_memory_consumption(size)
            .map_err(StreamError::Limit)?;
        self.has_buffered_message = true;
        self.last_message_size = size;
        Ok(())
    }

    async fn wait_cancelled(rx: &mut watch::Receiver<bool>) {
        if rx.wait_for(|&c| c).await.is_ok() {
            return;
        }
        std::future::pending::<()>().await;
    }

    pub fn start_buffering(&mut self) {
        let (msg_tx, msg_rx) = mpsc::channel(1);
        let (err_tx, err_rx) = oneshot::channel();
        self.series_message_rx = Some(msg_rx);
        self.error_rx = Some(err_rx);

        let mut client = self
            .client
            .take()
            .expect("start_buffering called without client");
        let mut parent_cancel = self.parent_cancel.clone();
        let parent_cause = Arc::clone(&self.parent_cause);
        let mut local_cancel = self
            .local_cancel_rx
            .take()
            .unwrap_or_else(|| self.local_cancel_tx.subscribe());
        let expected_series_count = self.expected_series_count;
        let query_limiter = Arc::clone(&self.query_limiter);
        let guard = CleanupGuard {
            cleanup: self.cleanup.take(),
        };

        tokio::spawn(async move {
            let guard = guard;
            let res = Self::read_stream(
                &mut *client,
                &mut parent_cancel,
                parent_cause,
                &mut local_cancel,
                expected_series_count,
                &query_limiter,
                msg_tx,
            )
            .await;

            client.close_send();
            drop(client);
            drop(guard);

            let _ = err_tx.send(res.err());
        });
    }

    async fn read_stream(
        client: &mut dyn QueryStreamClient,
        parent_cancel: &mut watch::Receiver<bool>,
        parent_cause: Arc<dyn Fn() -> Arc<dyn std::error::Error + Send + Sync> + Send + Sync>,
        local_cancel: &mut watch::Receiver<bool>,
        expected_series_count: usize,
        query_limiter: &QueryLimiter,
        msg_tx: mpsc::Sender<crate::query_stream_dec::RawQueryStreamFrame>,
    ) -> Result<(), StreamError> {
        let mut total_series = 0usize;

        loop {
            let recv = tokio::select! {
                biased;
                _ = Self::wait_cancelled(parent_cancel) => Err(StreamError::aborted(
                    parent_cause(),
                )),
                _ = Self::wait_cancelled(local_cancel) => Err(StreamError::aborted(
                    local_cause(local_cancel),
                )),
                _ = msg_tx.closed() => return Ok(()),
                recv = client.recv_raw() => recv,
            };
            match recv {
                Ok(None) => {
                    if total_series < expected_series_count {
                        return Err(StreamError::Other(format!(
                            "expected to receive {expected_series_count} series, but got EOF after receiving {total_series} series"
                        )));
                    }
                    return Ok(());
                }
                Err(err) => {
                    if err.is_context_canceled() && *parent_cancel.borrow() {
                        return Err(StreamError::aborted(parent_cause()));
                    }
                    return Err(err);
                }
                Ok(Some(msg)) => {
                    let parsed = msg.parsed();
                    if parsed.streaming_series_chunks.is_empty() {
                        continue;
                    }

                    total_series += parsed.streaming_series_chunks.len();
                    if total_series > expected_series_count {
                        return Err(StreamError::Other(format!(
                            "expected to receive only {expected_series_count} series, but received at least {total_series} series"
                        )));
                    }

                    let mut chunk_bytes = 0usize;
                    for s in &parsed.streaming_series_chunks {
                        for c in &s.chunks {
                            chunk_bytes += crate::query_stream_dec::query_chunk_encoded_len(c);
                        }
                    }

                    query_limiter
                        .add_chunk_bytes(chunk_bytes)
                        .map_err(StreamError::Limit)?;

                    if *parent_cancel.borrow() {
                        return Err(StreamError::aborted(parent_cause()));
                    }

                    tokio::select! {
                        biased;
                        _ = Self::wait_cancelled(parent_cancel) => {
                            return Err(StreamError::aborted(parent_cause()));
                        }
                        _ = Self::wait_cancelled(local_cancel) => {
                            return Err(StreamError::aborted(local_cause(local_cancel)));
                        }
                        send_res = msg_tx.send(msg) => {
                            if send_res.is_err() {
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
    }

    pub async fn get_chunks(
        &mut self,
        series_index: u64,
    ) -> Result<Vec<ingesterpb::Chunk>, StreamError> {
        if let Some(ref prev_err) = self.err {
            return Err(StreamError::wrap(
                format!("attempted to read series at index {series_index} from ingester chunks stream, but the stream previously failed and returned an error"),
                prev_err.clone(),
            ));
        }

        let res = self.get_chunks_inner(series_index).await;
        if let Err(ref e) = res {
            self.err = Some(e.clone());
        }
        res
    }

    async fn get_chunks_inner(
        &mut self,
        series_index: u64,
    ) -> Result<Vec<ingesterpb::Chunk>, StreamError> {
        if self.series_batch_offset >= self.current_batch_len() {
            self.read_next_batch(series_index).await?;
        }

        let (actual_series_index, chunks) = if self.raw_batch {
            let series = std::mem::take(&mut self.raw_series_batch[self.series_batch_offset]);
            (
                series.series_index,
                series
                    .chunks
                    .into_iter()
                    .map(crate::query_stream_dec::owned_chunk)
                    .collect(),
            )
        } else {
            let series = std::mem::take(&mut self.owned_series_batch[self.series_batch_offset]);
            (series.series_index, series.chunks)
        };
        self.series_batch_offset += 1;
        if self.series_batch_offset >= self.current_batch_len() {
            self.raw_series_batch.clear();
            self.owned_series_batch.clear();
            self.series_batch_offset = 0;
        }

        if actual_series_index != series_index {
            return Err(StreamError::Other(format!(
                "attempted to read series at index {series_index} from ingester chunks stream, but the stream has series with index {actual_series_index}"
            )));
        }

        if series_index as usize == self.expected_series_count.saturating_sub(1) {
            if let Some(err_rx) = self.error_rx.take() {
                if let Ok(Some(err)) = err_rx.await {
                    return Err(StreamError::wrap(
                        format!("attempted to read series at index {series_index} from ingester chunks stream, but the stream has failed"),
                        err,
                    ));
                }
            }
        }

        Ok(chunks)
    }

    fn current_batch_len(&self) -> usize {
        if self.raw_batch {
            self.raw_series_batch.len()
        } else {
            self.owned_series_batch.len()
        }
    }

    async fn read_next_batch(&mut self, series_index: u64) -> Result<(), StreamError> {
        self.free_buffer();

        let msg = match self.series_message_rx.as_mut() {
            Some(rx) => rx.recv().await,
            None => None,
        };

        let Some(msg) = msg else {
            if let Some(err_rx) = self.error_rx.take() {
                if let Ok(Some(err)) = err_rx.await {
                    if err.is_limit() {
                        return Err(err);
                    }
                    return Err(StreamError::wrap(
                        format!("attempted to read series at index {series_index} from ingester chunks stream, but the stream has failed"),
                        err,
                    ));
                }
            }

            return Err(StreamError::Other(format!(
                "attempted to read series at index {series_index} from ingester chunks stream, but the stream has already been exhausted (was expecting {} series)",
                self.expected_series_count
            )));
        };

        let size = msg.encoded_len() as u64;
        self.set_last_message_size(size)?;
        let mut msg = msg;
        if let Some(owned) = msg.take_owned_chunks() {
            self.raw_batch = false;
            self.owned_series_batch = owned;
            self.raw_series_batch.clear();
        } else {
            self.raw_batch = true;
            self.raw_series_batch = std::mem::take(&mut msg.parsed_mut().streaming_series_chunks);
            self.owned_series_batch.clear();
        }
        self.series_batch_offset = 0;
        Ok(())
    }
}

impl Drop for SeriesChunksStreamReader {
    fn drop(&mut self) {
        self.abort();
    }
}

/// Prometheus `model.SamplePair` equivalent.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SamplePair {
    pub timestamp: i64,
    pub value: f64,
}

/// Merges and dedupes two sets of already sorted sample pairs.
/// Ported from `mergeSampleSets` in `pkg/ingester/client/streaming_test_utils.go`.
pub fn merge_sample_sets(a: &[SamplePair], b: &[SamplePair]) -> Vec<SamplePair> {
    let mut result = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        if a[i].timestamp < b[j].timestamp {
            result.push(a[i]);
            i += 1;
        } else if a[i].timestamp > b[j].timestamp {
            result.push(b[j]);
            j += 1;
        } else {
            result.push(a[i]);
            i += 1;
            j += 1;
        }
    }
    result.extend_from_slice(&a[i..]);
    result.extend_from_slice(&b[j..]);
    result
}

/// Merges and dedupes two sets of already sorted histograms.
/// Ported from `mergeHistogramSets` in `pkg/ingester/client/streaming_test_utils.go`.
pub fn merge_histogram_sets(
    a: &[cortexpb::Histogram],
    b: &[cortexpb::Histogram],
) -> Vec<cortexpb::Histogram> {
    let mut result = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        if a[i].timestamp < b[j].timestamp {
            result.push(a[i].clone());
            i += 1;
        } else if a[i].timestamp > b[j].timestamp {
            result.push(b[j].clone());
            j += 1;
        } else {
            result.push(a[i].clone());
            i += 1;
            j += 1;
        }
    }
    result.extend_from_slice(&a[i..]);
    result.extend_from_slice(&b[j..]);
    result
}

#[cfg(test)]
mod dedup_shared_tests {
    use prost::Message as _;

    use super::*;

    #[test]
    fn deduplicate_label_pairs_and_adapters_share_arc_on_hit_and_match_metrics() {
        let reg = Registry::new();
        let metrics = SeriesDeduplicatorMetrics::new(Some(&reg));
        let dedup = SeriesLabelsDeduplicator::new(metrics.clone());
        let tracker = MemoryConsumptionTracker::new_with_details(1_000_000, None, "test", None);

        let pairs = vec![
            cortexpb::LabelPair::from_strs("__name__", "http_requests_total"),
            cortexpb::LabelPair::from_strs("instance", "10.0.0.1:8080"),
            cortexpb::LabelPair::from_strs("job", "api"),
        ];
        let adapters = vec![
            LabelAdapter::new("__name__", "http_requests_total"),
            LabelAdapter::new("instance", "10.0.0.1:8080"),
            LabelAdapter::new("job", "api"),
        ];

        let (first, h1) = dedup
            .deduplicate_label_pairs_shared(&pairs, &tracker)
            .unwrap();
        let mem_after_first = tracker.current_estimated_memory_consumption_bytes();
        assert!(mem_after_first > 0);
        assert_eq!(h1, first.hash());
        assert_eq!(dedup.label_build_count(), 1);

        let (second, h2) = dedup
            .deduplicate_label_pairs_shared(&pairs, &tracker)
            .unwrap();
        assert!(SharedPromLabels::ptr_eq(&first, &second));
        assert_eq!(h1, h2);
        assert_eq!(
            tracker.current_estimated_memory_consumption_bytes(),
            mem_after_first
        );
        assert_eq!(
            dedup.label_build_count(),
            1,
            "primed sorted pair hit must not invoke label builder"
        );

        let (third, h3) = dedup
            .deduplicate_adapters_shared(&adapters, &tracker)
            .unwrap();
        assert!(SharedPromLabels::ptr_eq(&first, &third));
        assert_eq!(h1, h3);
        assert_eq!(
            tracker.current_estimated_memory_consumption_bytes(),
            mem_after_first
        );
        assert_eq!(
            dedup.label_build_count(),
            1,
            "primed sorted adapter hit must not invoke label builder"
        );
        assert_eq!(dedup.unique_series_len(), 1);
        assert_eq!(metrics.series_labels_total.get() as u64, 3);
        assert_eq!(metrics.series_labels_deduplicated.get() as u64, 2);

        // Also verify priming via adapters and hitting via both adapters and pairs.
        let dedup2 = SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None));
        let (a_first, _) = dedup2
            .deduplicate_adapters_shared(&adapters, &tracker)
            .unwrap();
        assert_eq!(dedup2.label_build_count(), 1);
        let (a_second, _) = dedup2
            .deduplicate_adapters_shared(&adapters, &tracker)
            .unwrap();
        let (p_third, _) = dedup2
            .deduplicate_label_pairs_shared(&pairs, &tracker)
            .unwrap();
        assert!(SharedPromLabels::ptr_eq(&a_first, &a_second));
        assert!(SharedPromLabels::ptr_eq(&a_first, &p_third));
        assert_eq!(
            dedup2.label_build_count(),
            1,
            "primed sorted hits must invoke zero builders"
        );
    }

    #[test]
    fn rejected_insertion_is_not_published_as_uncharged_hit_normal_and_collision() {
        // 1. Ordinary miss rejected by tracker must not be published into unique_series.
        let p1 = vec![
            cortexpb::LabelPair::from_strs("__name__", "up"),
            cortexpb::LabelPair::from_strs("job", "api"),
        ];
        let p1_size = from_label_pairs_to_labels(&p1).byte_size() as u64;
        let dedup = SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None));
        let tight = MemoryConsumptionTracker::new_with_details(p1_size - 1, None, "test", None);
        assert!(dedup.deduplicate_label_pairs_shared(&p1, &tight).is_err());
        assert_eq!(dedup.unique_series_len(), 0);
        assert_eq!(dedup.series_count(), 0);
        assert_eq!(tight.current_estimated_memory_consumption_bytes(), 0);
        // Second lookup of the exact same labels must still be rejected, never an uncharged hit.
        assert!(dedup.deduplicate_label_pairs_shared(&p1, &tight).is_err());
        assert_eq!(dedup.unique_series_len(), 0);
        assert_eq!(tight.current_estimated_memory_consumption_bytes(), 0);

        // 2. Hash-collision miss rejected by tracker must not be published into conflict_series.
        let p2 = vec![
            cortexpb::LabelPair::from_strs("__name__", "down"),
            cortexpb::LabelPair::from_strs("job", "api"),
        ];
        let p2_size = from_label_pairs_to_labels(&p2).byte_size() as u64;
        let dedup_col = SeriesLabelsDeduplicator::with_hash_func(
            SeriesDeduplicatorMetrics::new(None),
            Box::new(|_| 42),
        );
        let col_tracker = MemoryConsumptionTracker::new_with_details(
            p1_size + p2_size - 1,
            None,
            "test-collision",
            None,
        );
        assert!(dedup_col
            .deduplicate_label_pairs_shared(&p1, &col_tracker)
            .is_ok());
        assert_eq!(
            col_tracker.current_estimated_memory_consumption_bytes(),
            p1_size
        );
        assert!(dedup_col
            .deduplicate_label_pairs_shared(&p2, &col_tracker)
            .is_err());
        assert_eq!(dedup_col.conflict_bucket_len(42), 0);
        assert_eq!(dedup_col.series_count(), 1);
        assert_eq!(
            col_tracker.current_estimated_memory_consumption_bytes(),
            p1_size
        );
        // Second lookup of colliding labels must still fail.
        assert!(dedup_col
            .deduplicate_label_pairs_shared(&p2, &col_tracker)
            .is_err());
        assert_eq!(dedup_col.conflict_bucket_len(42), 0);
        assert_eq!(dedup_col.series_count(), 1);
        assert_eq!(
            col_tracker.current_estimated_memory_consumption_bytes(),
            p1_size
        );

        // 3. Exact budget boundary for empty-valued label (a="" -> 3 encoded bytes).
        let empty_pair = vec![cortexpb::LabelPair::from_strs("a", "")];
        let dedup_empty = SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None));
        let two_bytes = MemoryConsumptionTracker::new_with_details(2, None, "test-empty-2", None);
        assert!(dedup_empty
            .deduplicate_label_pairs_shared(&empty_pair, &two_bytes)
            .is_err());
        assert_eq!(dedup_empty.series_count(), 0);
        let three_bytes = MemoryConsumptionTracker::new_with_details(3, None, "test-empty-3", None);
        let (shared, _) = dedup_empty
            .deduplicate_label_pairs_shared(&empty_pair, &three_bytes)
            .expect("3-byte budget must accept 3-byte empty-valued label");
        assert_eq!(shared.try_stringlabels_bytes().unwrap().len(), 3);
        assert_eq!(three_bytes.current_estimated_memory_consumption_bytes(), 3);
    }

    #[test]
    fn dedup_unsorted_input_builds_once() {
        let metrics = SeriesDeduplicatorMetrics::new(None);
        let dedup = SeriesLabelsDeduplicator::new(metrics);
        let tracker = MemoryConsumptionTracker::unlimited();
        let unsorted = [("job", "api"), ("__name__", "up"), ("instance", "a")];
        let batches = [
            unsorted.as_slice(),
            unsorted.as_slice(),
            unsorted.as_slice(),
        ];
        let mut out = Vec::new();
        dedup
            .deduplicate_str_pairs_batch(&batches, &tracker, &mut out)
            .unwrap();
        assert_eq!(out.len(), 3);
        assert_eq!(dedup.label_build_count(), 1);
        assert!(SharedPromLabels::ptr_eq(&out[0].0, &out[1].0));
        assert!(SharedPromLabels::ptr_eq(&out[0].0, &out[2].0));
    }

    #[test]
    fn deduplicate_label_pairs_handles_custom_hash_collisions() {
        let metrics = SeriesDeduplicatorMetrics::new(None);
        let dedup = SeriesLabelsDeduplicator::with_hash_func(metrics, Box::new(|_| 42));
        let tracker = MemoryConsumptionTracker::unlimited();

        let p1 = vec![cortexpb::LabelPair::from_strs("__name__", "m1")];
        let p2 = vec![cortexpb::LabelPair::from_strs("__name__", "m2")];
        let (a1, h_a1) = dedup.deduplicate_label_pairs_shared(&p1, &tracker).unwrap();
        let (b1, h_b1) = dedup.deduplicate_label_pairs_shared(&p2, &tracker).unwrap();
        let (a2, h_a2) = dedup.deduplicate_label_pairs_shared(&p1, &tracker).unwrap();
        let (b2, h_b2) = dedup.deduplicate_label_pairs_shared(&p2, &tracker).unwrap();
        assert!(SharedPromLabels::ptr_eq(&a1, &a2));
        assert!(SharedPromLabels::ptr_eq(&b1, &b2));
        assert!(!SharedPromLabels::ptr_eq(&a1, &b1));
        assert_eq!(dedup.conflict_bucket_len(42), 1);
        assert_eq!(dedup.series_count(), 2);
        // Returned limiter fingerprint must be the canonical label hash, not the colliding custom key.
        assert_eq!(h_a1, a1.hash());
        assert_eq!(h_a2, a1.hash());
        assert_eq!(h_b1, b1.hash());
        assert_eq!(h_b2, b1.hash());
        assert_ne!(h_a1, h_b1);
    }

    #[test]
    fn deduplicate_label_pairs_canonicalizes_unsorted_wire_order() {
        let metrics = SeriesDeduplicatorMetrics::new(None);
        let dedup = SeriesLabelsDeduplicator::new(metrics);
        let tracker = MemoryConsumptionTracker::unlimited();

        let sorted = vec![
            cortexpb::LabelPair::from_strs("__name__", "up"),
            cortexpb::LabelPair::from_strs("job", "api"),
        ];
        let reversed = vec![
            cortexpb::LabelPair::from_strs("job", "api"),
            cortexpb::LabelPair::from_strs("__name__", "up"),
        ];
        let (s1, h1) = dedup
            .deduplicate_label_pairs_shared(&sorted, &tracker)
            .unwrap();
        let (s2, h2) = dedup
            .deduplicate_label_pairs_shared(&reversed, &tracker)
            .unwrap();
        assert!(SharedPromLabels::ptr_eq(&s1, &s2));
        assert_eq!(h1, h2);
        assert_eq!(dedup.series_count(), 1);
    }

    #[tokio::test]
    async fn free_buffer_preserves_unread_series_in_multi_series_message_and_moves_chunks() {
        struct MockClient {
            msgs: std::collections::VecDeque<ingesterpb::QueryStreamResponse>,
        }
        #[tonic::async_trait]
        impl QueryStreamClient for MockClient {
            async fn recv(
                &mut self,
            ) -> Result<Option<ingesterpb::QueryStreamResponse>, StreamError> {
                Ok(self.msgs.pop_front())
            }
            fn close_send(&mut self) {}
        }

        let make_chunk = |b: u8| ingesterpb::Chunk {
            start_timestamp_ms: 1000,
            end_timestamp_ms: 2000,
            encoding: 1,
            data: bytes::Bytes::from(vec![b; 16]),
        };
        let chunks0 = vec![make_chunk(0xAA)];
        let chunks1 = vec![make_chunk(0xBB)];
        let chunks2 = vec![make_chunk(0xCC)];
        let ptr0 = chunks0.as_ptr();
        let ptr1 = chunks1.as_ptr();
        let ptr2 = chunks2.as_ptr();

        let msg1 = ingesterpb::QueryStreamResponse {
            streaming_series_chunks: vec![
                ingesterpb::QueryStreamSeriesChunks {
                    series_index: 0,
                    chunks: chunks0,
                },
                ingesterpb::QueryStreamSeriesChunks {
                    series_index: 1,
                    chunks: chunks1,
                },
            ],
            ..Default::default()
        };
        let msg1_size = msg1.encoded_len() as u64;
        let msg2 = ingesterpb::QueryStreamResponse {
            streaming_series_chunks: vec![ingesterpb::QueryStreamSeriesChunks {
                series_index: 2,
                chunks: chunks2,
            }],
            ..Default::default()
        };
        let msg2_size = msg2.encoded_len() as u64;

        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let tracker = Arc::new(MemoryConsumptionTracker::new_with_details(
            1_000_000, None, "test", None,
        ));
        let limiter = Arc::new(QueryLimiter::new(0, 0, 0, 0));
        let mut reader = SeriesChunksStreamReader::new(
            cancel_rx,
            Box::new(MockClient {
                msgs: std::collections::VecDeque::from([msg1, msg2]),
            }),
            "ingester-0",
            3,
            limiter,
            Arc::clone(&tracker),
            Arc::new(|| {}),
        );
        reader.start_buffering();

        // Read series 0 from msg1 (2-series batch).
        let got0 = reader.get_chunks(0).await.expect("series 0");
        assert_eq!(
            got0.as_ptr(),
            ptr0,
            "chunks Vec must be moved without cloning"
        );
        assert_eq!(got0[0].data.as_ref(), &[0xAA; 16]);
        assert_eq!(
            tracker.current_estimated_memory_consumption_bytes(),
            msg1_size
        );

        // Free buffer between series 0 and series 1 (and call idempotently twice).
        reader.free_buffer();
        assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
        reader.free_buffer();
        assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);

        // Unread series 1 from msg1 must still be delivered without reading msg2!
        let got1 = reader
            .get_chunks(1)
            .await
            .expect("series 1 after free_buffer");
        assert_eq!(
            got1.as_ptr(),
            ptr1,
            "chunks Vec must be moved without cloning"
        );
        assert_eq!(got1[0].data.as_ref(), &[0xBB; 16]);
        assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);

        // Series 2 advances to msg2 and charges msg2_size.
        let got2 = reader.get_chunks(2).await.expect("series 2 from msg2");
        assert_eq!(
            got2.as_ptr(),
            ptr2,
            "chunks Vec must be moved without cloning"
        );
        assert_eq!(got2[0].data.as_ref(), &[0xCC; 16]);
        assert_eq!(
            tracker.current_estimated_memory_consumption_bytes(),
            msg2_size
        );

        reader.free_buffer();
        assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
    }

    #[test]
    fn bench_label_dedup_rf3_before_vs_after() {
        let series_count = 1_000usize;
        let pairs_list: Vec<Vec<cortexpb::LabelPair>> = (0..series_count)
            .map(|i| {
                vec![
                    cortexpb::LabelPair::from_strs(
                        "__name__",
                        "http_request_duration_seconds_bucket",
                    ),
                    cortexpb::LabelPair::from_strs("cluster", "prod-eu-west-1"),
                    cortexpb::LabelPair::from_strs("container", "api-gateway"),
                    cortexpb::LabelPair::from_strs("env", "production"),
                    cortexpb::LabelPair::from_strs(
                        "instance",
                        format!("10.24.{}.{}:8080", i / 256, i % 256),
                    ),
                    cortexpb::LabelPair::from_strs("job", "ingress-controller"),
                    cortexpb::LabelPair::from_strs("method", "POST"),
                    cortexpb::LabelPair::from_strs("namespace", "payments"),
                    cortexpb::LabelPair::from_strs("pod", format!("api-gateway-7f9b8c-{i:04}")),
                    cortexpb::LabelPair::from_strs("status", "200"),
                ]
            })
            .collect();

        // Simulate old path: LabelPair -> Vec<LabelAdapter> -> ContiguousLabels -> Vec<PromLabel> -> deduplicate (deep clone on hit/miss)
        let t0 = std::time::Instant::now();
        let dedup_old = SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None));
        let tracker_old = MemoryConsumptionTracker::unlimited();
        let mut old_out = Vec::with_capacity(series_count * 3);
        for _replica in 0..3 {
            for pairs in &pairs_list {
                let adapters: Vec<LabelAdapter> = pairs.iter().map(LabelAdapter::from).collect();
                let copied = crate::compat::ContiguousLabels::from_labels(
                    &adapters
                        .iter()
                        .map(|l| crate::compat::PromLabel {
                            name: l.name.clone(),
                            value: l.value.clone(),
                        })
                        .collect::<Vec<_>>(),
                );
                let labels = PromLabels {
                    labels: copied.to_vec(),
                };
                let unique = dedup_old.deduplicate(labels, &tracker_old).unwrap();
                old_out.push(unique);
            }
        }
        let old_dur = t0.elapsed();

        // New path: direct lookup-before-allocate + Arc-shared SharedPromLabels
        let t1 = std::time::Instant::now();
        let dedup_new = SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None));
        let tracker_new = MemoryConsumptionTracker::unlimited();
        let mut new_out = Vec::with_capacity(series_count * 3);
        for _replica in 0..3 {
            for pairs in &pairs_list {
                let (unique, _hash) = dedup_new
                    .deduplicate_label_pairs_shared(pairs, &tracker_new)
                    .unwrap();
                new_out.push(unique);
            }
        }
        let new_dur = t1.elapsed();

        assert_eq!(old_out.len(), new_out.len());
        assert!(SharedPromLabels::ptr_eq(
            &new_out[0],
            &new_out[series_count]
        ));
        eprintln!(
            "BENCH label_dedup_rf3 (1000 series x 3 replicas): old={:?} new={:?} speedup={:.2}x",
            old_dur,
            new_dur,
            old_dur.as_secs_f64() / new_dur.as_secs_f64().max(1e-9)
        );
    }
}
