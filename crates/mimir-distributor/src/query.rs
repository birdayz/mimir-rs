//! Distributor read path: fanout to ingesters and response merging.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/query.go and the
//! query-related methods in pkg/distributor/distributor.go.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures::{future::BoxFuture, Future, FutureExt};
use mimir_common::compartments::{CompartmentMatcher, Router};
use mimir_config::limits::LimitError;
use mimir_config::GoDuration;
use mimir_proto::client::compat::{
    to_active_series_request, to_exemplar_query_request, to_label_matchers, to_label_names_request,
    to_label_values_request, to_metrics_for_label_matchers_request, to_query_request, LabelHints,
    PromLabelMatcher, PromMatchType, SelectHints,
};
use mimir_proto::client::streaming::{
    query_limiter_from_context_with_fallback, series_labels_deduplicator_from_context,
    MemoryConsumptionTracker, QueryLimiter, QueryMetrics as ProtoQueryMetrics, QueryStreamClient,
    SeriesChunksStreamReader, SeriesLabelsDeduplicator, StreamError,
};
use mimir_proto::compat::{
    are_label_pairs_sorted_by_name, compare_label_adapters, from_label_adapters_to_key_string,
    from_label_pairs_to_labels, hash_label_pairs, metric_metadata_metric_type_to_metric_type,
    prom_labels_eq_pairs, LabelAdapter, ModelMetricType, PromLabels, SharedPromLabels,
};
use mimir_proto::cortexpb::{self, TimeSeries};
use mimir_proto::ingesterpb::{
    self, ActiveSeriesRequest, ActiveSeriesResponse, ExemplarQueryResponse,
    LabelNamesAndValuesRequest, LabelNamesAndValuesResponse, LabelNamesRequest, LabelNamesResponse,
    LabelValuesCardinalityRequest, LabelValuesCardinalityResponse, LabelValuesRequest,
    LabelValuesResponse, MetricsForLabelMatchersRequest, MetricsForLabelMatchersResponse,
    MetricsMetadataRequest, MetricsMetadataResponse, QueryRequest, UserStatsRequest,
    UserStatsResponse, UsersStatsResponse,
};
use mimir_proto::prost::Message as _;
use mimir_proto::query_stream_dec::{RawQueryStreamFrame, RawQueryStreamSeries};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_ring::partition_ring::{
    PartitionInstanceRing, PartitionInstanceRings, StaticPartitionRingReader,
};
use mimir_ring::ring::replication_set::{
    do_multi_until_quorum_without_successful_context_cancellation, DoUntilQuorumConfig,
};
use mimir_ring::ring::replication_set_tracker::{BoxDynError, CancelCauseFunc, RingContext};
use mimir_ring::ring::replication_strategy::{Operation, ReplicationSet};
use mimir_ring::ring::{Ring, RingError};
use prometheus::Histogram;
use tokio::sync::{watch, Mutex};

/// ring.NewOp([]ring.InstanceState{ring.ACTIVE, ring.PENDING}, nil).
pub fn read_no_extend() -> Operation {
    Operation::new(&[InstanceState::Active, InstanceState::Pending], &[])
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CardinalityCountMethod {
    InMemory,
    Active,
}

pub fn to_ingester_count_method(
    method: CardinalityCountMethod,
) -> Result<ingesterpb::CountMethod, QueryError> {
    match method {
        CardinalityCountMethod::InMemory => Ok(ingesterpb::CountMethod::InMemory),
        CardinalityCountMethod::Active => Ok(ingesterpb::CountMethod::Active),
    }
}

#[derive(Debug)]
enum QueryErrorInner {
    Message(String),
    Ring(RingError),
    /// A partition ring error. `compartment` is set only on the read-compartments path, where
    /// Go wraps the error with `errors.Wrapf(err, "read compartment %d", c)`; with compartments
    /// disabled Go returns the ring error unwrapped (pkg/distributor/query.go).
    Partition {
        compartment: Option<usize>,
        source: mimir_ring::partition_ring::PartitionRingError,
    },
    Status(tonic::Status),
    Limit(LimitError),
    LimitMessage {
        message: String,
        source: LimitError,
    },
    Stream(StreamError),
    Boxed(Arc<dyn std::error::Error + Send + Sync>),
    MissingContext(&'static str),
    Canceled,
}

/// Error returned by distributor query operations.
#[derive(Debug, Clone)]
pub struct QueryError {
    inner: Arc<QueryErrorInner>,
}

impl QueryError {
    pub fn message(msg: impl Into<String>) -> Self {
        Self {
            inner: Arc::new(QueryErrorInner::Message(msg.into())),
        }
    }

    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self::message(msg)
    }

    pub fn limit(msg: impl Into<String>) -> Self {
        Self {
            inner: Arc::new(QueryErrorInner::Limit(LimitError(msg.into()))),
        }
    }

    pub fn response_too_large() -> Self {
        Self::limit(ERR_RESPONSE_TOO_LARGE)
    }

    pub fn size_limit(message: String) -> Self {
        Self {
            inner: Arc::new(QueryErrorInner::LimitMessage {
                message,
                source: LimitError(ERR_RESPONSE_TOO_LARGE.to_string()),
            }),
        }
    }

    pub fn canceled() -> Self {
        Self {
            inner: Arc::new(QueryErrorInner::Canceled),
        }
    }

    pub fn missing_context(msg: &'static str) -> Self {
        Self {
            inner: Arc::new(QueryErrorInner::MissingContext(msg)),
        }
    }

    pub fn is_limit(&self) -> bool {
        match self.inner.as_ref() {
            QueryErrorInner::Limit(_) | QueryErrorInner::LimitMessage { .. } => true,
            QueryErrorInner::Boxed(e) => {
                mimir_common::errors::go_find::<LimitError>(e.as_ref()).is_some()
                    || mimir_common::errors::go_find::<mimir_proto::client::streaming::LimitError>(
                        e.as_ref(),
                    )
                    .is_some()
            }
            _ => false,
        }
    }

    pub fn is_canceled(&self) -> bool {
        mimir_common::errors::go_is_context(self, mimir_common::errors::ContextError::Canceled)
            || matches!(
                self.inner.as_ref(),
                QueryErrorInner::Stream(s) if s.is_canceled()
            )
    }

    pub fn is_too_many_unhealthy(&self) -> bool {
        use mimir_ring::partition_ring::PartitionRingError as P;
        matches!(
            self.inner.as_ref(),
            QueryErrorInner::Ring(RingError::TooManyUnhealthyInstances)
                | QueryErrorInner::Ring(RingError::TooFewReplicas(_))
                | QueryErrorInner::Partition {
                    source: P::TooManyUnhealthyInstances | P::PartitionTooManyUnhealthyInstances(_),
                    ..
                }
        )
    }

    pub(crate) fn from_boxed(err: BoxDynError) -> Self {
        if let Some(q) =
            (err.as_ref() as &(dyn std::error::Error + 'static)).downcast_ref::<QueryError>()
        {
            return q.clone();
        }
        Self {
            inner: Arc::new(QueryErrorInner::Boxed(err)),
        }
    }

    /// Keeps a typed source error (Go returns the original error from the goroutine).
    pub fn from_error(err: Arc<dyn std::error::Error + Send + Sync>) -> Self {
        Self {
            inner: Arc::new(QueryErrorInner::Boxed(err)),
        }
    }
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.inner.as_ref() {
            QueryErrorInner::Message(m) => f.write_str(m),
            QueryErrorInner::Ring(e) => write!(f, "{e}"),
            QueryErrorInner::Partition {
                compartment: Some(compartment),
                source,
            } => {
                write!(f, "read compartment {compartment}: {source}")
            }
            QueryErrorInner::Partition {
                compartment: None,
                source,
            } => write!(f, "{source}"),
            QueryErrorInner::Status(s) => format_grpc_status(s, f),
            QueryErrorInner::Limit(e) => write!(f, "{e}"),
            QueryErrorInner::LimitMessage { message, .. } => f.write_str(message),
            QueryErrorInner::Stream(e) => write!(f, "{e}"),
            QueryErrorInner::Boxed(e) => write!(f, "{e}"),
            QueryErrorInner::MissingContext(m) => f.write_str(m),
            QueryErrorInner::Canceled => f.write_str("context canceled"),
        }
    }
}

pub fn grpc_code_name(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "OK",
        tonic::Code::Cancelled => "Canceled",
        tonic::Code::Unknown => "Unknown",
        tonic::Code::InvalidArgument => "InvalidArgument",
        tonic::Code::DeadlineExceeded => "DeadlineExceeded",
        tonic::Code::NotFound => "NotFound",
        tonic::Code::AlreadyExists => "AlreadyExists",
        tonic::Code::PermissionDenied => "PermissionDenied",
        tonic::Code::ResourceExhausted => "ResourceExhausted",
        tonic::Code::FailedPrecondition => "FailedPrecondition",
        tonic::Code::Aborted => "Aborted",
        tonic::Code::OutOfRange => "OutOfRange",
        tonic::Code::Unimplemented => "Unimplemented",
        tonic::Code::Internal => "Internal",
        tonic::Code::Unavailable => "Unavailable",
        tonic::Code::DataLoss => "DataLoss",
        tonic::Code::Unauthenticated => "Unauthenticated",
    }
}

fn format_grpc_status(s: &tonic::Status, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    if let Some(http_code) = crate::errors::status_http_code(s) {
        if !(0..=16).contains(&http_code) {
            return write!(
                f,
                "rpc error: code = Code({http_code}) desc = {}",
                s.message()
            );
        }
    }
    write!(
        f,
        "rpc error: code = {} desc = {}",
        grpc_code_name(s.code()),
        s.message()
    )
}

impl std::error::Error for QueryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self.inner.as_ref() {
            QueryErrorInner::Ring(e) => Some(e),
            QueryErrorInner::Partition { source, .. } => Some(source),
            QueryErrorInner::Status(s) => Some(s),
            QueryErrorInner::Limit(e) => Some(e),
            QueryErrorInner::LimitMessage { source, .. } => Some(source),
            QueryErrorInner::Stream(e) => Some(e),
            QueryErrorInner::Boxed(e) => Some(e.as_ref()),
            QueryErrorInner::Canceled => Some(&mimir_common::errors::ContextError::Canceled),
            _ => None,
        }
    }
}

impl PartialEq for QueryError {
    fn eq(&self, other: &Self) -> bool {
        self.to_string() == other.to_string()
    }
}
impl Eq for QueryError {}

impl From<RingError> for QueryError {
    fn from(e: RingError) -> Self {
        Self {
            inner: Arc::new(QueryErrorInner::Ring(e)),
        }
    }
}

impl From<StreamError> for QueryError {
    fn from(e: StreamError) -> Self {
        Self {
            inner: Arc::new(QueryErrorInner::Stream(e)),
        }
    }
}

impl From<String> for QueryError {
    fn from(e: String) -> Self {
        Self::message(e)
    }
}

impl From<tonic::Status> for QueryError {
    fn from(e: tonic::Status) -> Self {
        Self {
            inner: Arc::new(QueryErrorInner::Status(e)),
        }
    }
}

pub const ERR_RESPONSE_TOO_LARGE: &str = "response too large";
pub const ERR_STREAM_CLOSED: &str = "stream closed";

fn query_is_limit_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let Some(q) = err.downcast_ref::<QueryError>() else {
        return false;
    };
    q.is_limit()
}

/// Metadata for a metric family, matching Prometheus' scrape.MetricMetadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScrapeMetricMetadata {
    pub metric_family: String,
    pub metric_type: ModelMetricType,
    pub help: String,
    pub unit: String,
}

/// Ingestion statistics for one user.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UserStats {
    pub ingestion_rate: f64,
    pub num_series: u64,
    pub api_ingestion_rate: f64,
    pub rule_ingestion_rate: f64,
}

/// Ingestion statistics for one user, including the user ID.
#[derive(Clone, Debug, PartialEq)]
pub struct UserIDStats {
    pub user_id: String,
    pub stats: UserStats,
}

struct ZonedUserStatsResponse {
    zone: String,
    resp: UserStatsResponse,
}

/// Bucket statistics for one native histogram metric.
#[derive(Clone, Debug, PartialEq)]
pub struct ActiveMetricWithBucketCount {
    pub metric: String,
    pub series_count: u64,
    pub bucket_count: u64,
    pub avg_bucket_count: f64,
    pub min_bucket_count: u64,
    pub max_bucket_count: u64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ActiveNativeHistogramMetricsResponse {
    pub data: Vec<ActiveMetricWithBucketCount>,
    pub status: String,
    pub error: String,
}

#[derive(Clone, Debug)]
struct LabelsWithBucketCount {
    labels: PromLabels,
    bucket_count: u64,
}

#[derive(Clone, Debug)]
struct ActiveSeriesEntry {
    first: LabelsWithBucketCount,
    collisions: Vec<LabelsWithBucketCount>,
}

/// Merge/deduplication state for ActiveSeries responses from multiple ingesters.
pub struct ActiveSeriesMerger {
    ignore_bucket_count: bool,
    series: HashMap<u64, ActiveSeriesEntry>,
    size: usize,
    max_size: usize,
}

impl ActiveSeriesMerger {
    fn new(max_size: usize, ignore_bucket_count: bool) -> Self {
        Self {
            ignore_bucket_count,
            series: HashMap::new(),
            size: 0,
            max_size,
        }
    }

    fn add(&mut self, resp: &ActiveSeriesResponse) -> Result<(), QueryError> {
        for (i, metric) in resp.metric.iter().enumerate() {
            let bucket_count = if self.ignore_bucket_count {
                0
            } else {
                resp.bucket_count.get(i).copied().unwrap_or(0)
            };
            if are_label_pairs_sorted_by_name(&metric.labels) {
                let hash = hash_label_pairs(&metric.labels);
                match self.series.get_mut(&hash) {
                    None => {
                        let labels = from_label_pairs_to_labels(&metric.labels);
                        let sz = labels.byte_size();
                        if self.size + sz > self.max_size {
                            return Err(QueryError::response_too_large());
                        }
                        self.size += sz;
                        self.series.insert(
                            hash,
                            ActiveSeriesEntry {
                                first: LabelsWithBucketCount {
                                    labels,
                                    bucket_count,
                                },
                                collisions: Vec::new(),
                            },
                        );
                    }
                    Some(entry) => {
                        let mut present = prom_labels_eq_pairs(&entry.first.labels, &metric.labels);
                        for collision in &entry.collisions {
                            if present {
                                break;
                            }
                            present = prom_labels_eq_pairs(&collision.labels, &metric.labels);
                        }
                        if !present {
                            let labels = from_label_pairs_to_labels(&metric.labels);
                            let sz = labels.byte_size();
                            if self.size + sz > self.max_size {
                                return Err(QueryError::response_too_large());
                            }
                            self.size += sz;
                            entry.collisions.push(LabelsWithBucketCount {
                                labels,
                                bucket_count,
                            });
                        }
                    }
                }
            } else {
                let labels = from_label_pairs_to_labels(&metric.labels);
                let hash = labels.hash();
                match self.series.get_mut(&hash) {
                    None => {
                        let sz = labels.byte_size();
                        if self.size + sz > self.max_size {
                            return Err(QueryError::response_too_large());
                        }
                        self.size += sz;
                        self.series.insert(
                            hash,
                            ActiveSeriesEntry {
                                first: LabelsWithBucketCount {
                                    labels,
                                    bucket_count,
                                },
                                collisions: Vec::new(),
                            },
                        );
                    }
                    Some(entry) => {
                        let mut present = entry.first.labels == labels;
                        for collision in &entry.collisions {
                            if present {
                                break;
                            }
                            present = collision.labels == labels;
                        }
                        if !present {
                            let sz = labels.byte_size();
                            if self.size + sz > self.max_size {
                                return Err(QueryError::response_too_large());
                            }
                            self.size += sz;
                            entry.collisions.push(LabelsWithBucketCount {
                                labels,
                                bucket_count,
                            });
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn result(self) -> (Vec<PromLabels>, u64) {
        let mut result = Vec::with_capacity(self.series.len());
        for entry in self.series.into_values() {
            result.push(entry.first.labels);
            result.extend(entry.collisions.into_iter().map(|c| c.labels));
        }
        let fetched = result.len() as u64;
        (result, fetched)
    }

    fn metric_result(self) -> (Vec<ActiveMetricWithBucketCount>, u64) {
        struct Counts {
            series_count: u64,
            bucket_count: u64,
            max_bucket_count: u64,
            min_bucket_count: u64,
        }

        let mut fetched_series = 0u64;
        let mut metrics: HashMap<String, Counts> = HashMap::new();
        for entry in self.series.into_values() {
            fetched_series += 1 + entry.collisions.len() as u64;
            for series in std::iter::once(entry.first).chain(entry.collisions) {
                let name = series
                    .labels
                    .get("__name__")
                    .unwrap_or_default()
                    .to_string();
                let bucket_count = series.bucket_count;
                match metrics.get_mut(&name) {
                    Some(counts) => {
                        counts.series_count += 1;
                        counts.bucket_count += bucket_count;
                        counts.max_bucket_count = counts.max_bucket_count.max(bucket_count);
                        counts.min_bucket_count = counts.min_bucket_count.min(bucket_count);
                    }
                    None => {
                        metrics.insert(
                            name,
                            Counts {
                                series_count: 1,
                                bucket_count,
                                max_bucket_count: bucket_count,
                                min_bucket_count: bucket_count,
                            },
                        );
                    }
                }
            }
        }

        let mut result: Vec<ActiveMetricWithBucketCount> = metrics
            .into_iter()
            .map(|(metric, counts)| ActiveMetricWithBucketCount {
                metric,
                series_count: counts.series_count,
                bucket_count: counts.bucket_count,
                avg_bucket_count: if counts.series_count == 0 {
                    0.0
                } else {
                    counts.bucket_count as f64 / counts.series_count as f64
                },
                min_bucket_count: counts.min_bucket_count,
                max_bucket_count: counts.max_bucket_count,
            })
            .collect();
        result.sort_by(|a, b| a.metric.cmp(&b.metric));
        (result, fetched_series)
    }
}

fn max_from_zones_f64(counts: &HashMap<String, f64>) -> f64 {
    counts.values().copied().fold(0.0, f64::max)
}

fn max_from_zones_u64(counts: &HashMap<String, u64>) -> u64 {
    counts.values().copied().max().unwrap_or(0)
}

fn approximate_from_zones_f64(
    zones_total: usize,
    replication_factor: usize,
    counts: &HashMap<String, f64>,
) -> f64 {
    if zones_total > 1 {
        let max = max_from_zones_f64(counts);
        if zones_total <= replication_factor || replication_factor == 0 {
            return max;
        }
        return (max * zones_total as f64 / replication_factor as f64).round();
    }
    if replication_factor == 0 {
        return 0.0;
    }
    let sum: f64 = counts.values().sum();
    (sum / replication_factor as f64).round()
}

fn approximate_from_zones_u64(
    zones_total: usize,
    replication_factor: usize,
    counts: &HashMap<String, u64>,
) -> u64 {
    if replication_factor == 0 {
        return 0;
    }
    if zones_total > 1 {
        let max = max_from_zones_u64(counts);
        if zones_total <= replication_factor {
            return max;
        }
        return ((max as f64 * zones_total as f64) / replication_factor as f64).round() as u64;
    }
    let sum: u64 = counts.values().sum();
    ((sum as f64) / replication_factor as f64).round() as u64
}

/// Per-tenant limits needed by the query path.
pub trait QueryLimits: Send + Sync {
    fn ingestion_tenant_shard_size(&self, user_id: &str) -> usize;
    fn ingestion_partitions_tenant_shard_size(&self, user_id: &str) -> usize;
    fn query_ingesters_within(&self, user_id: &str) -> Duration;
    fn label_names_and_values_results_max_size_bytes(&self, user_id: &str) -> usize;
    fn label_values_max_cardinality_label_names_per_request(&self, user_id: &str) -> usize;
    fn active_series_results_max_size_bytes(&self, user_id: &str) -> usize;
}

impl QueryLimits for mimir_config::Overrides {
    fn ingestion_tenant_shard_size(&self, user_id: &str) -> usize {
        self.for_tenant(user_id).ingestion_tenant_shard_size.max(0) as usize
    }

    fn ingestion_partitions_tenant_shard_size(&self, user_id: &str) -> usize {
        self.for_tenant(user_id)
            .ingestion_partitions_tenant_shard_size
            .max(0) as usize
    }

    fn query_ingesters_within(&self, user_id: &str) -> Duration {
        self.for_tenant(user_id)
            .query_ingesters_within
            .as_std()
            .unwrap_or(Duration::ZERO)
    }

    fn label_names_and_values_results_max_size_bytes(&self, user_id: &str) -> usize {
        self.for_tenant(user_id)
            .label_names_and_values_results_max_size_bytes
            .max(0) as usize
    }

    fn label_values_max_cardinality_label_names_per_request(&self, user_id: &str) -> usize {
        self.for_tenant(user_id)
            .label_values_max_cardinality_label_names_per_request
            .max(0) as usize
    }

    fn active_series_results_max_size_bytes(&self, user_id: &str) -> usize {
        self.for_tenant(user_id)
            .active_series_results_max_size_bytes
            .max(0) as usize
    }
}

#[derive(Clone, Debug)]
pub struct QueryConfig {
    pub ingest_storage_enabled: bool,
    pub shuffle_sharding_enabled: bool,
    pub ingesters_lookback_period: Duration,
    pub streaming_chunks_per_ingester_series_buffer_size: u64,
    pub minimize_ingester_requests: bool,
    pub minimise_ingester_requests_hedging_delay: Duration,
    pub prefer_availability_zones: Vec<String>,
    pub compartments_enabled: bool,
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            ingest_storage_enabled: false,
            shuffle_sharding_enabled: false,
            ingesters_lookback_period: Duration::ZERO,
            streaming_chunks_per_ingester_series_buffer_size: 0,
            minimize_ingester_requests: false,
            minimise_ingester_requests_hedging_delay: Duration::ZERO,
            prefer_availability_zones: Vec::new(),
            compartments_enabled: false,
        }
    }
}

/// Query-scoped context: caller cancellation plus the tenant ID.
#[derive(Clone, Debug)]
pub struct QueryContext {
    pub ring: RingContext,
    pub user_id: String,
}

impl QueryContext {
    pub fn new(user_id: impl Into<String>) -> Self {
        Self {
            ring: RingContext::background(),
            user_id: user_id.into(),
        }
    }

    pub fn with_ring(user_id: impl Into<String>, ring: RingContext) -> Self {
        Self {
            ring,
            user_id: user_id.into(),
        }
    }

    pub fn cancel(&self) {
        self.ring.with_cancel().1.cancel(None);
    }
}

#[derive(Clone)]
pub struct QueryMetrics {
    pub inner: ProtoQueryMetrics,
    pub fetched_series: Arc<std::sync::atomic::AtomicU64>,
}

impl QueryMetrics {
    pub fn new(reg: Option<&prometheus::Registry>) -> Self {
        Self {
            inner: ProtoQueryMetrics::new(reg),
            fetched_series: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    pub fn add_fetched_series(&self, n: u64) {
        self.fetched_series
            .fetch_add(n, std::sync::atomic::Ordering::Relaxed);
    }
}

pub trait QueryRing: Send + Sync {
    fn get_replication_set_for_operation(
        &self,
        op: Operation,
    ) -> Result<ReplicationSet, QueryError>;
    fn get_all_healthy(&self, op: Operation) -> Result<ReplicationSet, QueryError>;
    fn shuffle_shard(&self, user_id: &str, shard_size: usize) -> Arc<dyn QueryRing>;
    fn shuffle_shard_with_lookback(
        &self,
        user_id: &str,
        shard_size: usize,
        lookback: Duration,
        now: SystemTime,
    ) -> Arc<dyn QueryRing>;
    fn replication_factor(&self) -> usize;
    fn instances_with_tokens_count(&self) -> usize;
}

pub struct MimirQueryRing {
    ring: Arc<Ring>,
}

impl MimirQueryRing {
    pub fn new(ring: Arc<Ring>) -> Self {
        Self { ring }
    }
}

impl QueryRing for MimirQueryRing {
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

    fn shuffle_shard(&self, user_id: &str, shard_size: usize) -> Arc<dyn QueryRing> {
        Arc::new(MimirQueryRing {
            ring: self.ring.shuffle_shard(user_id, shard_size),
        })
    }

    fn shuffle_shard_with_lookback(
        &self,
        user_id: &str,
        shard_size: usize,
        lookback: Duration,
        now: SystemTime,
    ) -> Arc<dyn QueryRing> {
        Arc::new(MimirQueryRing {
            ring: self
                .ring
                .shuffle_shard_with_lookback(user_id, shard_size, lookback, now),
        })
    }

    fn replication_factor(&self) -> usize {
        self.ring.replication_factor()
    }

    fn instances_with_tokens_count(&self) -> usize {
        self.ring.instances_with_tokens_count()
    }
}

pub trait QueryPartitionRing: Send + Sync {
    fn get_replication_sets_for_operation(
        &self,
        op: Operation,
    ) -> Result<Vec<ReplicationSet>, QueryError>;
    fn shuffle_shard(&self, user_id: &str, shard_size: usize) -> Arc<dyn QueryPartitionRing>;
    fn shuffle_shard_with_lookback(
        &self,
        user_id: &str,
        shard_size: usize,
        lookback: Duration,
        now: SystemTime,
    ) -> Arc<dyn QueryPartitionRing>;
    fn shuffle_shard_size(&self, size: usize) -> usize;
    fn partitions_count(&self) -> usize;
    fn active_partitions_count(&self) -> usize;
}

pub struct MimirPartitionRing {
    inner: Arc<PartitionInstanceRing>,
    heartbeat_timeout: Duration,
}

impl MimirPartitionRing {
    pub fn new(inner: PartitionInstanceRing, heartbeat_timeout: Duration) -> Self {
        Self {
            inner: Arc::new(inner),
            heartbeat_timeout,
        }
    }
}

impl QueryPartitionRing for MimirPartitionRing {
    fn get_replication_sets_for_operation(
        &self,
        op: Operation,
    ) -> Result<Vec<ReplicationSet>, QueryError> {
        self.inner
            .get_replication_sets_for_operation(op)
            .map_err(|e| QueryError {
                inner: Arc::new(QueryErrorInner::Partition {
                    compartment: None,
                    source: e,
                }),
            })
    }

    fn shuffle_shard(&self, _user_id: &str, _shard_size: usize) -> Arc<dyn QueryPartitionRing> {
        Arc::new(MimirPartitionRing {
            inner: Arc::clone(&self.inner),
            heartbeat_timeout: self.heartbeat_timeout,
        })
    }

    fn shuffle_shard_with_lookback(
        &self,
        user_id: &str,
        shard_size: usize,
        lookback: Duration,
        now: SystemTime,
    ) -> Arc<dyn QueryPartitionRing> {
        match self
            .inner
            .shuffle_shard_with_lookback(user_id, shard_size, lookback, now)
        {
            Ok(inner) => Arc::new(MimirPartitionRing {
                inner: Arc::new(inner),
                heartbeat_timeout: self.heartbeat_timeout,
            }),
            Err(_) => Arc::new(MimirPartitionRing {
                inner: Arc::clone(&self.inner),
                heartbeat_timeout: self.heartbeat_timeout,
            }),
        }
    }

    fn shuffle_shard_size(&self, size: usize) -> usize {
        self.inner.partition_ring().shuffle_shard_size(size)
    }

    fn partitions_count(&self) -> usize {
        self.inner.partition_ring().partitions_count()
    }

    fn active_partitions_count(&self) -> usize {
        self.inner.partition_ring().active_partitions_count()
    }
}

pub trait QueryPartitionRingSet: Send + Sync {
    fn get(&self, compartment: usize) -> Option<Arc<dyn QueryPartitionRing>>;
    fn count(&self) -> usize;
}

pub struct StaticPartitionRings {
    rings: Vec<Arc<dyn QueryPartitionRing>>,
}

impl StaticPartitionRings {
    pub fn new(rings: Vec<Arc<dyn QueryPartitionRing>>) -> Self {
        Self { rings }
    }
}

impl QueryPartitionRingSet for StaticPartitionRings {
    fn get(&self, compartment: usize) -> Option<Arc<dyn QueryPartitionRing>> {
        self.rings.get(compartment).cloned()
    }

    fn count(&self) -> usize {
        self.rings.len()
    }
}

pub struct MimirPartitionRingSet {
    rings: Arc<PartitionInstanceRings>,
    heartbeat_timeout: Duration,
}

impl MimirPartitionRingSet {
    pub fn new(rings: Arc<PartitionInstanceRings>, heartbeat_timeout: Duration) -> Self {
        Self {
            rings,
            heartbeat_timeout,
        }
    }
}

impl QueryPartitionRingSet for MimirPartitionRingSet {
    fn get(&self, compartment: usize) -> Option<Arc<dyn QueryPartitionRing>> {
        if compartment >= self.rings.count() {
            return None;
        }
        let base = self.rings.get(compartment);
        let inner = PartitionInstanceRing::new(
            Arc::new(StaticPartitionRingReader::new(base.partition_ring())),
            base.instance_ring().clone(),
            self.heartbeat_timeout,
        );
        Some(Arc::new(MimirPartitionRing {
            inner: Arc::new(inner),
            heartbeat_timeout: self.heartbeat_timeout,
        }))
    }

    fn count(&self) -> usize {
        self.rings.count()
    }
}

pub trait IngesterQueryClient: Send + Sync {
    fn query_stream<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a QueryRequest,
    ) -> BoxFuture<'a, Result<Box<dyn QueryStreamClient>, QueryError>>;

    fn query_exemplars<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ingesterpb::ExemplarQueryRequest,
    ) -> BoxFuture<'a, Result<ExemplarQueryResponse, QueryError>>;

    fn label_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelValuesRequest,
    ) -> BoxFuture<'a, Result<LabelValuesResponse, QueryError>>;

    fn label_names<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelNamesRequest,
    ) -> BoxFuture<'a, Result<LabelNamesResponse, QueryError>>;

    fn metrics_for_label_matchers<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a MetricsForLabelMatchersRequest,
    ) -> BoxFuture<'a, Result<MetricsForLabelMatchersResponse, QueryError>>;

    fn metrics_metadata<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a MetricsMetadataRequest,
    ) -> BoxFuture<'a, Result<MetricsMetadataResponse, QueryError>>;

    fn label_names_and_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelNamesAndValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelNamesAndValuesResponse>>, QueryError>>;

    fn label_values_cardinality<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelValuesCardinalityRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelValuesCardinalityResponse>>, QueryError>>;

    fn active_series<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ActiveSeriesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ActiveSeriesResponse>>, QueryError>>;

    fn search_label_names<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ingesterpb::SearchLabelNamesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>, QueryError>>;

    fn search_label_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ingesterpb::SearchLabelValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>, QueryError>>;

    fn user_stats<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UserStatsResponse, QueryError>>;

    fn all_user_stats<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UsersStatsResponse, QueryError>>;
}

pub trait ResponseStream<T: Send + 'static>: Send {
    fn recv<'a>(&'a mut self) -> BoxFuture<'a, Result<Option<T>, QueryError>>;
}

pub struct VecResponseStream<T> {
    items: std::vec::IntoIter<T>,
}

impl<T> VecResponseStream<T> {
    pub fn new(items: Vec<T>) -> Self {
        Self {
            items: items.into_iter(),
        }
    }
}

impl<T: Send + 'static> ResponseStream<T> for VecResponseStream<T> {
    fn recv<'a>(&'a mut self) -> BoxFuture<'a, Result<Option<T>, QueryError>> {
        let next = self.items.next();
        async move { Ok(next) }.boxed()
    }
}

pub trait IngesterClientPool: Send + Sync {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a InstanceDesc,
    ) -> BoxFuture<'a, Result<Arc<dyn IngesterQueryClient>, QueryError>>;

    /// Attaches `cortex_ingester_client_*` metrics to a transport-backed pool.
    /// Returns `true` when the pool instruments unary and streaming RPCs itself (so `Distributor`
    /// does not wrap it and double-count observations).
    fn attach_client_metrics(&self, _metrics: crate::distributor::IngesterClientMetrics) -> bool {
        false
    }
}

struct StreamDurationObserver {
    hist: prometheus::HistogramVec,
    operation: &'static str,
    started: std::time::Instant,
    finished: bool,
}

impl StreamDurationObserver {
    fn new(
        hist: prometheus::HistogramVec,
        operation: &'static str,
        started: std::time::Instant,
    ) -> Self {
        Self {
            hist,
            operation,
            started,
            finished: false,
        }
    }

    fn finish(&mut self, err: Option<&(dyn std::error::Error + 'static)>) {
        if self.finished {
            return;
        }
        self.finished = true;
        let status = crate::distributor::ingester_client_status_label(err);
        self.hist
            .with_label_values(&[self.operation, status.as_str()])
            .observe(self.started.elapsed().as_secs_f64());
    }

    fn finish_with_label(&mut self, status: &str) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.hist
            .with_label_values(&[self.operation, status])
            .observe(self.started.elapsed().as_secs_f64());
    }
}

impl Drop for StreamDurationObserver {
    fn drop(&mut self) {
        self.finish_with_label("Canceled");
    }
}

struct InstrumentedQueryStream {
    inner: Box<dyn QueryStreamClient>,
    observer: StreamDurationObserver,
}

impl InstrumentedQueryStream {
    fn observe<T>(&mut self, res: &Result<Option<T>, StreamError>) {
        match res {
            Ok(Some(_)) => {}
            Ok(None) => self.observer.finish(None),
            Err(StreamError::Canceled(_)) => self.observer.finish_with_label("Canceled"),
            Err(err) => self.observer.finish(Some(err)),
        }
    }
}

#[tonic::async_trait]
impl QueryStreamClient for InstrumentedQueryStream {
    async fn recv(&mut self) -> Result<Option<ingesterpb::QueryStreamResponse>, StreamError> {
        let res = self.inner.recv().await;
        self.observe(&res);
        res
    }

    async fn recv_raw(&mut self) -> Result<Option<RawQueryStreamFrame>, StreamError> {
        let res = self.inner.recv_raw().await;
        self.observe(&res);
        res
    }

    fn close_send(&mut self) {
        self.inner.close_send();
    }
}

struct InstrumentedResponseStream<T> {
    inner: Box<dyn ResponseStream<T>>,
    observer: StreamDurationObserver,
}

impl<T: Send + 'static> ResponseStream<T> for InstrumentedResponseStream<T> {
    fn recv<'a>(&'a mut self) -> BoxFuture<'a, Result<Option<T>, QueryError>> {
        Box::pin(async move {
            let res = self.inner.recv().await;
            match &res {
                Ok(Some(_)) => {}
                Ok(None) => self.observer.finish(None),
                Err(err) => self.observer.finish(Some(err)),
            }
            res
        })
    }
}

struct InstrumentedIngesterQueryClient {
    inner: Arc<dyn IngesterQueryClient>,
    request_duration: prometheus::HistogramVec,
}

impl InstrumentedIngesterQueryClient {
    fn observe_unary<T>(
        &self,
        op: &'static str,
        started: std::time::Instant,
        res: &Result<T, QueryError>,
    ) {
        let status = crate::distributor::ingester_client_status_label(
            res.as_ref()
                .err()
                .map(|e| e as &(dyn std::error::Error + 'static)),
        );
        self.request_duration
            .with_label_values(&[op, status.as_str()])
            .observe(started.elapsed().as_secs_f64());
    }
}

impl IngesterQueryClient for InstrumentedIngesterQueryClient {
    fn query_stream<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a QueryRequest,
    ) -> BoxFuture<'a, Result<Box<dyn QueryStreamClient>, QueryError>> {
        let started = std::time::Instant::now();
        let hist = self.request_duration.clone();
        Box::pin(async move {
            match self.inner.query_stream(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedQueryStream {
                    inner: stream,
                    observer: StreamDurationObserver::new(
                        hist,
                        "/cortex.Ingester/QueryStream",
                        started,
                    ),
                }) as Box<dyn QueryStreamClient>),
                Err(err) => {
                    let status = crate::distributor::ingester_client_status_label(Some(&err));
                    hist.with_label_values(&["/cortex.Ingester/QueryStream", status.as_str()])
                        .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn query_exemplars<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ingesterpb::ExemplarQueryRequest,
    ) -> BoxFuture<'a, Result<ExemplarQueryResponse, QueryError>> {
        let started = std::time::Instant::now();
        Box::pin(async move {
            let res = self.inner.query_exemplars(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/QueryExemplars", started, &res);
            res
        })
    }

    fn label_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelValuesRequest,
    ) -> BoxFuture<'a, Result<LabelValuesResponse, QueryError>> {
        let started = std::time::Instant::now();
        Box::pin(async move {
            let res = self.inner.label_values(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/LabelValues", started, &res);
            res
        })
    }

    fn label_names<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelNamesRequest,
    ) -> BoxFuture<'a, Result<LabelNamesResponse, QueryError>> {
        let started = std::time::Instant::now();
        Box::pin(async move {
            let res = self.inner.label_names(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/LabelNames", started, &res);
            res
        })
    }

    fn metrics_for_label_matchers<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a MetricsForLabelMatchersRequest,
    ) -> BoxFuture<'a, Result<MetricsForLabelMatchersResponse, QueryError>> {
        let started = std::time::Instant::now();
        Box::pin(async move {
            let res = self
                .inner
                .metrics_for_label_matchers(ctx, user_id, req)
                .await;
            self.observe_unary("/cortex.Ingester/MetricsForLabelMatchers", started, &res);
            res
        })
    }

    fn metrics_metadata<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a MetricsMetadataRequest,
    ) -> BoxFuture<'a, Result<MetricsMetadataResponse, QueryError>> {
        let started = std::time::Instant::now();
        Box::pin(async move {
            let res = self.inner.metrics_metadata(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/MetricsMetadata", started, &res);
            res
        })
    }

    fn label_names_and_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelNamesAndValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelNamesAndValuesResponse>>, QueryError>>
    {
        let started = std::time::Instant::now();
        let hist = self.request_duration.clone();
        Box::pin(async move {
            match self.inner.label_names_and_values(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedResponseStream {
                    inner: stream,
                    observer: StreamDurationObserver::new(
                        hist,
                        "/cortex.Ingester/LabelNamesAndValues",
                        started,
                    ),
                }) as Box<dyn ResponseStream<_>>),
                Err(err) => {
                    let status = crate::distributor::ingester_client_status_label(Some(&err));
                    hist.with_label_values(&[
                        "/cortex.Ingester/LabelNamesAndValues",
                        status.as_str(),
                    ])
                    .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn label_values_cardinality<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelValuesCardinalityRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelValuesCardinalityResponse>>, QueryError>>
    {
        let started = std::time::Instant::now();
        let hist = self.request_duration.clone();
        Box::pin(async move {
            match self.inner.label_values_cardinality(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedResponseStream {
                    inner: stream,
                    observer: StreamDurationObserver::new(
                        hist,
                        "/cortex.Ingester/LabelValuesCardinality",
                        started,
                    ),
                }) as Box<dyn ResponseStream<_>>),
                Err(err) => {
                    let status = crate::distributor::ingester_client_status_label(Some(&err));
                    hist.with_label_values(&[
                        "/cortex.Ingester/LabelValuesCardinality",
                        status.as_str(),
                    ])
                    .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn active_series<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ActiveSeriesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ActiveSeriesResponse>>, QueryError>> {
        let started = std::time::Instant::now();
        let hist = self.request_duration.clone();
        Box::pin(async move {
            match self.inner.active_series(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedResponseStream {
                    inner: stream,
                    observer: StreamDurationObserver::new(
                        hist,
                        "/cortex.Ingester/ActiveSeries",
                        started,
                    ),
                }) as Box<dyn ResponseStream<_>>),
                Err(err) => {
                    let status = crate::distributor::ingester_client_status_label(Some(&err));
                    hist.with_label_values(&["/cortex.Ingester/ActiveSeries", status.as_str()])
                        .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn search_label_names<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ingesterpb::SearchLabelNamesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>, QueryError>>
    {
        let started = std::time::Instant::now();
        let hist = self.request_duration.clone();
        Box::pin(async move {
            match self.inner.search_label_names(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedResponseStream {
                    inner: stream,
                    observer: StreamDurationObserver::new(
                        hist,
                        "/cortex.Ingester/SearchLabelNames",
                        started,
                    ),
                }) as Box<dyn ResponseStream<_>>),
                Err(err) => {
                    let status = crate::distributor::ingester_client_status_label(Some(&err));
                    hist.with_label_values(&["/cortex.Ingester/SearchLabelNames", status.as_str()])
                        .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn search_label_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ingesterpb::SearchLabelValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>, QueryError>>
    {
        let started = std::time::Instant::now();
        let hist = self.request_duration.clone();
        Box::pin(async move {
            match self.inner.search_label_values(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedResponseStream {
                    inner: stream,
                    observer: StreamDurationObserver::new(
                        hist,
                        "/cortex.Ingester/SearchLabelValues",
                        started,
                    ),
                }) as Box<dyn ResponseStream<_>>),
                Err(err) => {
                    let status = crate::distributor::ingester_client_status_label(Some(&err));
                    hist.with_label_values(&[
                        "/cortex.Ingester/SearchLabelValues",
                        status.as_str(),
                    ])
                    .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn user_stats<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UserStatsResponse, QueryError>> {
        let started = std::time::Instant::now();
        Box::pin(async move {
            let res = self.inner.user_stats(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/UserStats", started, &res);
            res
        })
    }

    fn all_user_stats<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UsersStatsResponse, QueryError>> {
        let started = std::time::Instant::now();
        Box::pin(async move {
            let res = self.inner.all_user_stats(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/AllUserStats", started, &res);
            res
        })
    }
}

pub(crate) struct InstrumentedQueryClientPool {
    inner: Arc<dyn IngesterClientPool>,
    request_duration: prometheus::HistogramVec,
}

impl InstrumentedQueryClientPool {
    pub(crate) fn new(
        inner: Arc<dyn IngesterClientPool>,
        request_duration: prometheus::HistogramVec,
    ) -> Self {
        Self {
            inner,
            request_duration,
        }
    }
}

impl IngesterClientPool for InstrumentedQueryClientPool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a InstanceDesc,
    ) -> BoxFuture<'a, Result<Arc<dyn IngesterQueryClient>, QueryError>> {
        let hist = self.request_duration.clone();
        Box::pin(async move {
            let client = self.inner.get_client_for_instance(instance).await?;
            Ok(Arc::new(InstrumentedIngesterQueryClient {
                inner: client,
                request_duration: hist,
            }) as Arc<dyn IngesterQueryClient>)
        })
    }
}

pub struct FnClientPool<F> {
    f: F,
}

impl<F> FnClientPool<F> {
    pub fn new(f: F) -> Self {
        Self { f }
    }
}

impl<F> IngesterClientPool for FnClientPool<F>
where
    F: Fn(&InstanceDesc) -> Result<Arc<dyn IngesterQueryClient>, QueryError> + Send + Sync,
{
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a InstanceDesc,
    ) -> BoxFuture<'a, Result<Arc<dyn IngesterQueryClient>, QueryError>> {
        let res = (self.f)(instance);
        async move { res }.boxed()
    }
}

/// Distributor query implementation over its ring, client pool and limits.
pub struct DistributorQuery {
    pub config: QueryConfig,
    pub limits: Arc<dyn QueryLimits>,
    pub ingesters_ring: Arc<dyn QueryRing>,
    pub partition_rings: Option<Arc<dyn QueryPartitionRingSet>>,
    pub compartment_router: Option<Arc<Router>>,
    pub client_pool: Arc<dyn IngesterClientPool>,
    pub compartments_hit: Option<Histogram>,
}

impl DistributorQuery {
    pub fn new(
        config: QueryConfig,
        limits: Arc<dyn QueryLimits>,
        ingesters_ring: Arc<dyn QueryRing>,
        client_pool: Arc<dyn IngesterClientPool>,
    ) -> Self {
        Self {
            config,
            limits,
            ingesters_ring,
            partition_rings: None,
            compartment_router: None,
            client_pool,
            compartments_hit: None,
        }
    }

    pub fn with_partition_rings(mut self, rings: Arc<dyn QueryPartitionRingSet>) -> Self {
        self.partition_rings = Some(rings);
        self
    }

    pub fn with_compartment_router(mut self, router: Arc<Router>) -> Self {
        self.compartment_router = Some(router);
        self
    }

    pub fn with_compartments_hit(mut self, histogram: Histogram) -> Self {
        self.compartments_hit = Some(histogram);
        self
    }

    fn partition_rings(&self) -> Result<&Arc<dyn QueryPartitionRingSet>, QueryError> {
        self.partition_rings
            .as_ref()
            .ok_or_else(|| QueryError::message("partition rings not configured"))
    }

    fn compartment_router(&self) -> Result<&Arc<Router>, QueryError> {
        self.compartment_router
            .as_ref()
            .ok_or_else(|| QueryError::message("compartment router not configured"))
    }

    fn compartment_targets(
        &self,
        user_id: &str,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<usize>, QueryError> {
        let router = self.compartment_router()?;
        let converted = compartment_matchers(matchers);
        Ok(router.compartments_for_matchers(
            user_id,
            converted.iter().map(CompartmentMatcherInput::as_matcher),
        ))
    }

    /// Returns the replication sets that must be queried for a read operation.
    pub fn get_ingester_replication_sets_for_query(
        &self,
        user_id: &str,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<ReplicationSet>, QueryError> {
        if self.config.ingest_storage_enabled {
            let mut shard_size = 0usize;
            if self.config.shuffle_sharding_enabled {
                shard_size = self.limits.ingestion_partitions_tenant_shard_size(user_id);
            }

            let mut lookback = self.config.ingesters_lookback_period;
            let query_within = self.limits.query_ingesters_within(user_id);
            if !query_within.is_zero() && query_within < lookback {
                lookback = query_within;
            }
            let now = SystemTime::now();

            if self.config.compartments_enabled {
                let targets = self.compartment_targets(user_id, matchers)?;
                let rings = self.partition_rings()?;
                let mut replication_sets = Vec::new();
                for c in &targets {
                    let Some(ring) = rings.get(*c) else {
                        return Err(QueryError::message(format!(
                            "read compartment {c}: partition ring not found"
                        )));
                    };
                    let ring = ring.shuffle_shard_with_lookback(user_id, shard_size, lookback, now);
                    let sets = ring
                        .get_replication_sets_for_operation(read_no_extend())
                        .map_err(|e| match e.inner.as_ref() {
                            QueryErrorInner::Partition { source, .. } => QueryError {
                                inner: Arc::new(QueryErrorInner::Partition {
                                    compartment: Some(*c),
                                    source: clone_partition_error(source),
                                }),
                            },
                            _ => QueryError {
                                inner: Arc::new(QueryErrorInner::Partition {
                                    compartment: Some(*c),
                                    source: mimir_ring::partition_ring::PartitionRingError::Other(
                                        e.to_string(),
                                    ),
                                }),
                            },
                        })?;
                    replication_sets.extend(sets);
                }
                if let Some(h) = &self.compartments_hit {
                    h.observe(targets.len() as f64);
                }
                return Ok(replication_sets);
            }

            let rings = self.partition_rings()?;
            let Some(ring) = rings.get(0) else {
                return Err(QueryError::message("partition ring 0 not found"));
            };
            let ring = ring.shuffle_shard_with_lookback(user_id, shard_size, lookback, now);
            return ring.get_replication_sets_for_operation(read_no_extend());
        }

        let shard_size = self.limits.ingestion_tenant_shard_size(user_id);
        let mut ring = Arc::clone(&self.ingesters_ring);
        if self.config.shuffle_sharding_enabled && !self.config.ingesters_lookback_period.is_zero()
        {
            ring = ring.shuffle_shard_with_lookback(
                user_id,
                shard_size,
                self.config.ingesters_lookback_period,
                SystemTime::now(),
            );
        }
        let set = ring.get_replication_set_for_operation(read_no_extend())?;
        Ok(vec![set])
    }

    fn query_quorum_config(
        &self,
        _ctx: &RingContext,
        replication_sets: &[ReplicationSet],
    ) -> DoUntilQuorumConfig {
        let zone_sorter = if self.config.ingest_storage_enabled {
            let preferred = self.config.prefer_availability_zones.clone();
            Some(Arc::new(move |zones: Vec<String>| {
                query_ingester_partitions_ring_zone_sorter(&preferred, zones)
            })
                as mimir_ring::ring::replication_set_tracker::ZoneSorter)
        } else if replication_sets.len() == 1 {
            let set = replication_sets[0].clone();
            Some(
                Arc::new(move |zones: Vec<String>| query_ingesters_ring_zone_sorter(&set, zones))
                    as mimir_ring::ring::replication_set_tracker::ZoneSorter,
            )
        } else {
            None
        };

        DoUntilQuorumConfig {
            minimize_requests: self.config.minimize_ingester_requests,
            hedging_delay: GoDuration(
                self.config
                    .minimise_ingester_requests_hedging_delay
                    .as_nanos()
                    .min(i64::MAX as u128) as i64,
            ),
            logger: None,
            is_terminal_error: None,
            zone_sorter,
            include_replica_count: self.config.ingest_storage_enabled,
        }
    }

    async fn for_replication_sets_with_quorum_config<R, F, Fut>(
        &self,
        ctx: &RingContext,
        replication_sets: &[ReplicationSet],
        quorum_config: &DoUntilQuorumConfig,
        f: F,
    ) -> Result<Vec<R>, QueryError>
    where
        R: Send + 'static,
        F: Fn(RingContext, Arc<dyn IngesterQueryClient>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, QueryError>> + Send + 'static,
    {
        if replication_sets.is_empty() {
            return Ok(Vec::new());
        }
        let f = Arc::new(f);
        let pool = Arc::clone(&self.client_pool);
        let wrapped = move |rctx: RingContext,
                            ing: InstanceDesc,
                            _cancel: CancelCauseFunc|
              -> BoxFuture<'static, Result<R, BoxDynError>> {
            let f = Arc::clone(&f);
            let pool = Arc::clone(&pool);
            async move {
                let client = pool
                    .get_client_for_instance(&ing)
                    .await
                    .map_err(|e| Arc::new(e) as BoxDynError)?;
                f(rctx, client)
                    .await
                    .map_err(|e| Arc::new(e) as BoxDynError)
            }
            .boxed()
        };

        do_multi_until_quorum_without_successful_context_cancellation(
            ctx,
            replication_sets,
            quorum_config,
            wrapped,
            |_r: R| {},
        )
        .await
        .map_err(QueryError::from_boxed)
    }

    async fn for_replication_sets<R, F, Fut>(
        &self,
        ctx: &RingContext,
        replication_sets: &[ReplicationSet],
        f: F,
    ) -> Result<Vec<R>, QueryError>
    where
        R: Send + 'static,
        F: Fn(RingContext, Arc<dyn IngesterQueryClient>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, QueryError>> + Send + 'static,
    {
        let cfg = self.query_quorum_config(ctx, replication_sets);
        self.for_replication_sets_with_quorum_config(ctx, replication_sets, &cfg, f)
            .await
    }

    // ------------------------------------------------------------------
    // QueryStream
    // ------------------------------------------------------------------
    pub async fn query_stream(
        &self,
        ctx: &QueryContext,
        query_metrics: &QueryMetrics,
        from: i64,
        to: i64,
        matchers: &[PromLabelMatcher],
    ) -> Result<CombinedQueryStreamResponse, QueryError> {
        let shared = self
            .query_stream_shared(ctx, query_metrics, from, to, matchers)
            .await?;
        Ok(CombinedQueryStreamResponse {
            streaming_series: shared
                .streaming_series
                .into_iter()
                .map(|s| StreamingSeries {
                    labels: s.labels.to_prom_labels(),
                    sources: s.sources,
                })
                .collect(),
            stream_readers: shared.stream_readers,
        })
    }

    pub async fn query_stream_shared(
        &self,
        ctx: &QueryContext,
        query_metrics: &QueryMetrics,
        from: i64,
        to: i64,
        matchers: &[PromLabelMatcher],
    ) -> Result<SharedCombinedQueryStreamResponse, QueryError> {
        let mut req = to_query_request(from, to, matchers).map_err(QueryError::message)?;
        req.streaming_chunks_batch_size =
            self.config.streaming_chunks_per_ingester_series_buffer_size;
        let replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, matchers)?;
        self.query_ingester_stream(ctx, query_metrics, replication_sets, req)
            .await
    }

    async fn query_ingester_stream(
        &self,
        ctx: &QueryContext,
        query_metrics: &QueryMetrics,
        replication_sets: Vec<ReplicationSet>,
        req: QueryRequest,
    ) -> Result<SharedCombinedQueryStreamResponse, QueryError> {
        let query_limiter = query_limiter_from_context_with_fallback();
        let memory_tracker =
            mimir_proto::client::streaming::memory_consumption_tracker_from_context()
                .map_err(QueryError::missing_context)?;
        let deduplicator =
            series_labels_deduplicator_from_context().map_err(QueryError::missing_context)?;

        let cfg = {
            let mut cfg = self.query_quorum_config(&ctx.ring, &replication_sets);
            cfg.is_terminal_error = Some(Arc::new(query_is_limit_error));
            cfg
        };

        let pool = Arc::clone(&self.client_pool);
        let req = Arc::new(req);
        let user_id: Arc<str> = Arc::from(ctx.user_id.as_str());
        let wrapped = move |rctx: RingContext,
                            ing: InstanceDesc,
                            cancel: CancelCauseFunc|
              -> BoxFuture<
            'static,
            Result<SharedIngesterQueryResult, BoxDynError>,
        > {
            let pool = Arc::clone(&pool);
            let query_limiter = Arc::clone(&query_limiter);
            let memory_tracker = Arc::clone(&memory_tracker);
            let dedup = Arc::clone(&deduplicator);
            let req = Arc::clone(&req);
            let user_id = Arc::clone(&user_id);
            async move {
                let client = pool
                    .get_client_for_instance(&ing)
                    .await
                    .map_err(|e| Arc::new(e) as BoxDynError)?;
                query_one_ingester_stream(QueryOneIngesterStreamArgs {
                    ctx: rctx,
                    user_id,
                    ing,
                    cancel,
                    req,
                    client,
                    query_limiter,
                    memory_tracker,
                    deduplicator: dedup,
                })
                .await
                .map_err(|e| Arc::new(e) as BoxDynError)
            }
            .boxed()
        };

        let results = do_multi_until_quorum_without_successful_context_cancellation(
            &ctx.ring,
            &replication_sets,
            &cfg,
            wrapped,
            |res: SharedIngesterQueryResult| {
                if let Some(reader) = res.streaming_series.stream_reader {
                    if let Ok(mut r) = reader.try_lock() {
                        r.abort();
                    }
                }
            },
        )
        .await
        .map_err(QueryError::from_boxed)?;

        let stream_readers: Vec<Arc<Mutex<SeriesChunksStreamReader>>> = results
            .iter()
            .filter_map(|r| r.streaming_series.stream_reader.clone())
            .collect();
        for reader in &stream_readers {
            reader.lock().await.start_buffering();
        }

        let streaming_series = merge_shared_series_chunk_streams(
            &results,
            self.estimated_ingesters_per_series(&replication_sets),
        );
        query_metrics.add_fetched_series(streaming_series.len() as u64);
        Ok(SharedCombinedQueryStreamResponse {
            streaming_series,
            stream_readers,
        })
    }

    fn estimated_ingesters_per_series(&self, replication_sets: &[ReplicationSet]) -> usize {
        if self.config.ingest_storage_enabled {
            return 1;
        }
        if replication_sets.len() != 1 {
            return self.ingesters_ring.replication_factor();
        }
        let set = &replication_sets[0];
        if set.max_unavailable_zones > 0 {
            return self
                .ingesters_ring
                .replication_factor()
                .saturating_sub(set.max_unavailable_zones);
        }
        self.ingesters_ring
            .replication_factor()
            .saturating_sub(set.max_errors)
    }

    // ------------------------------------------------------------------
    // QueryExemplars
    // ------------------------------------------------------------------
    pub async fn query_exemplars(
        &self,
        ctx: &QueryContext,
        from: i64,
        to: i64,
        matchers: &[&[PromLabelMatcher]],
    ) -> Result<ExemplarQueryResponse, QueryError> {
        let req = to_exemplar_query_request(from, to, matchers).map_err(QueryError::message)?;
        let compartment_matchers: &[PromLabelMatcher] = if matchers.len() == 1 {
            matchers[0]
        } else {
            &[]
        };
        let replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, compartment_matchers)?;
        let req = Arc::new(req);
        let user_id = ctx.user_id.clone();
        let results = self
            .for_replication_sets(&ctx.ring, &replication_sets, move |rctx, client| {
                let req = Arc::clone(&req);
                let user_id = user_id.clone();
                async move { client.query_exemplars(&rctx, &user_id, &req).await }
            })
            .await?;
        Ok(merge_exemplar_query_responses(&results))
    }

    // ------------------------------------------------------------------
    // LabelValues / LabelNames
    // ------------------------------------------------------------------
    pub async fn label_values(
        &self,
        ctx: &QueryContext,
        from: i64,
        to: i64,
        label_name: &str,
        hints: Option<&LabelHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        let replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, matchers)?;
        let req = to_label_values_request(label_name, from, to, hints, matchers)
            .map_err(QueryError::message)?;
        let req = Arc::new(req);
        let user_id = ctx.user_id.clone();
        let resps = self
            .for_replication_sets(&ctx.ring, &replication_sets, move |rctx, client| {
                let req = Arc::clone(&req);
                let user_id = user_id.clone();
                async move { client.label_values(&rctx, &user_id, &req).await }
            })
            .await?;

        let mut set = HashSet::new();
        for resp in &resps {
            for v in &resp.label_values {
                set.insert(v.clone());
            }
        }
        let mut values: Vec<String> = set.into_iter().collect();
        values.sort();
        if let Some(h) = hints {
            if h.limit > 0 && values.len() > h.limit {
                values.truncate(h.limit);
            }
        }
        Ok(values)
    }

    pub async fn label_values_for_label_name(
        &self,
        ctx: &QueryContext,
        from: i64,
        to: i64,
        label_name: &str,
        hints: Option<&LabelHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        self.label_values(ctx, from, to, label_name, hints, matchers)
            .await
    }

    pub async fn label_names(
        &self,
        ctx: &QueryContext,
        from: i64,
        to: i64,
        hints: Option<&LabelHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        let replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, matchers)?;
        let req = to_label_names_request(from, to, hints, matchers).map_err(QueryError::message)?;
        let req = Arc::new(req);
        let user_id = ctx.user_id.clone();
        let resps = self
            .for_replication_sets(&ctx.ring, &replication_sets, move |rctx, client| {
                let req = Arc::clone(&req);
                let user_id = user_id.clone();
                async move { client.label_names(&rctx, &user_id, &req).await }
            })
            .await?;

        let mut set = HashSet::new();
        for resp in &resps {
            for v in &resp.label_names {
                set.insert(v.clone());
            }
        }
        let mut values: Vec<String> = set.into_iter().collect();
        values.sort();
        if let Some(h) = hints {
            if h.limit > 0 && values.len() > h.limit {
                values.truncate(h.limit);
            }
        }
        Ok(values)
    }

    // ------------------------------------------------------------------
    // MetricsForLabelMatchers
    // ------------------------------------------------------------------
    pub async fn metrics_for_label_matchers(
        &self,
        ctx: &QueryContext,
        from: i64,
        through: i64,
        hints: Option<&SelectHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<PromLabels>, QueryError> {
        let replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, matchers)?;
        let mut req = to_metrics_for_label_matchers_request(from, through, hints, matchers)
            .map_err(QueryError::message)?;
        let mut result_limit = usize::MAX;
        if let Some(h) = hints {
            if h.limit > 0 {
                result_limit = h.limit;
                req.limit =
                    self.adjust_query_request_limit(&ctx.user_id, matchers, result_limit) as i64;
            }
        }
        let req = Arc::new(req);
        let user_id = ctx.user_id.clone();
        let resps = self
            .for_replication_sets(&ctx.ring, &replication_sets, move |rctx, client| {
                let req = Arc::clone(&req);
                let user_id = user_id.clone();
                async move {
                    client
                        .metrics_for_label_matchers(&rctx, &user_id, &req)
                        .await
                }
            })
            .await?;

        let mut metrics: HashMap<u64, PromLabels> = HashMap::new();
        'resps: for resp in &resps {
            for m in &resp.metric {
                if metrics.len() >= result_limit {
                    break 'resps;
                }
                let h = hash_label_pairs(&m.labels);
                metrics.insert(h, from_label_pairs_to_labels(&m.labels));
            }
        }

        let deduplicator =
            series_labels_deduplicator_from_context().map_err(QueryError::missing_context)?;
        let tracker = mimir_proto::client::streaming::memory_consumption_tracker_from_context()
            .map_err(QueryError::missing_context)?;
        let query_limiter = query_limiter_from_context_with_fallback();

        let mut result = Vec::with_capacity(metrics.len());
        for m in metrics.into_values() {
            let unique = deduplicator
                .deduplicate(m, &tracker)
                .map_err(|e| QueryError::limit(e.0))?;
            query_limiter
                .add_series(&unique)
                .map_err(|e| QueryError::limit(e.0))?;
            result.push(unique);
        }
        Ok(result)
    }

    // ------------------------------------------------------------------
    // MetricsMetadata
    // ------------------------------------------------------------------
    pub async fn metrics_metadata(
        &self,
        ctx: &QueryContext,
        req: &MetricsMetadataRequest,
    ) -> Result<Vec<ScrapeMetricMetadata>, QueryError> {
        let mut matchers: Vec<PromLabelMatcher> = Vec::new();
        if !req.metric.is_empty() {
            matchers.push(PromLabelMatcher::new(
                PromMatchType::MatchEqual,
                "__name__",
                req.metric.clone(),
            )?);
        }
        let replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, &matchers)?;
        let req = req.clone();
        let user_id = ctx.user_id.clone();
        let resps = self
            .for_replication_sets(&ctx.ring, &replication_sets, move |rctx, client| {
                let req = req.clone();
                let user_id = user_id.clone();
                async move { client.metrics_metadata(&rctx, &user_id, &req).await }
            })
            .await?;

        let mut result = Vec::new();
        let mut dedup: HashSet<(i32, String, String, String)> = HashSet::new();
        for r in &resps {
            for m in &r.metadata {
                let key = (
                    m.r#type,
                    m.metric_family_name.clone(),
                    m.help.clone(),
                    m.unit.clone(),
                );
                if !dedup.insert(key) {
                    continue;
                }
                result.push(ScrapeMetricMetadata {
                    metric_family: m.metric_family_name.clone(),
                    help: m.help.clone(),
                    unit: m.unit.clone(),
                    metric_type: metric_metadata_metric_type_to_metric_type(m.r#type),
                });
            }
        }
        Ok(result)
    }

    // ------------------------------------------------------------------
    // LabelNamesAndValues
    // ------------------------------------------------------------------
    pub async fn label_names_and_values(
        &self,
        ctx: &QueryContext,
        matchers: &[PromLabelMatcher],
        count_method: CardinalityCountMethod,
    ) -> Result<LabelNamesAndValuesResponse, QueryError> {
        let replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, matchers)?;
        let req = to_label_names_cardinality_request(matchers, count_method)?;
        let size_limit = self
            .limits
            .label_names_and_values_results_max_size_bytes(&ctx.user_id);
        let merger = Arc::new(Mutex::new(LabelNamesAndValuesResponseMerger::new(
            size_limit,
        )));

        let req = Arc::new(req);
        let user_id = ctx.user_id.clone();
        let merger_for_query = Arc::clone(&merger);
        self.for_replication_sets(&ctx.ring, &replication_sets, move |rctx, client| {
            let req = Arc::clone(&req);
            let merger = Arc::clone(&merger_for_query);
            let user_id = user_id.clone();
            async move {
                let mut stream = client.label_names_and_values(&rctx, &user_id, &req).await?;
                while let Some(msg) = stream.recv().await? {
                    merger.lock().await.put_items_to_map(&msg)?;
                }
                Ok(())
            }
        })
        .await?;

        // Quorum can return while straggler ingester streams still hold the merger, so take it
        // under the lock like upstream toLabelNamesAndValuesResponses.
        let merger = std::mem::replace(
            &mut *merger.lock().await,
            LabelNamesAndValuesResponseMerger::new(size_limit),
        );
        Ok(merger.into_response())
    }

    // ------------------------------------------------------------------
    // LabelValuesCardinality
    // ------------------------------------------------------------------
    pub async fn label_values_cardinality(
        &self,
        ctx: &QueryContext,
        label_names: &[String],
        matchers: &[PromLabelMatcher],
        count_method: CardinalityCountMethod,
    ) -> Result<(u64, LabelValuesCardinalityResponse), QueryError> {
        let limit = self
            .limits
            .label_values_max_cardinality_label_names_per_request(&ctx.user_id);
        if label_names.len() > limit {
            return Err(QueryError::bad_request(format!(
                "label values cardinality request label names limit (limit: {limit} actual: {}) exceeded",
                label_names.len()
            )));
        }
        let card_fut = self.label_values_cardinality_only(ctx, label_names, matchers, count_method);
        let stats_fut = self.user_stats(ctx, count_method);
        let (card, stats) = tokio::join!(card_fut, stats_fut);
        Ok((stats?.num_series, card?))
    }

    async fn label_values_cardinality_only(
        &self,
        ctx: &QueryContext,
        label_names: &[String],
        matchers: &[PromLabelMatcher],
        count_method: CardinalityCountMethod,
    ) -> Result<LabelValuesCardinalityResponse, QueryError> {
        let mut replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, matchers)?;
        if !self.config.ingest_storage_enabled
            && replication_sets.len() == 1
            && replication_sets[0].zone_count() == 1
        {
            replication_sets[0].max_errors = 0;
        }
        let req = to_label_values_cardinality_request(label_names, matchers, count_method)?;
        let map = Arc::new(LabelValuesCardinalityMap::new(replication_sets.len()));
        let req = Arc::new(req);
        let user_id = ctx.user_id.clone();
        let mut futs = Vec::with_capacity(replication_sets.len());
        for (idx, set) in replication_sets.iter().cloned().enumerate() {
            let cfg = self.query_quorum_config(&ctx.ring, std::slice::from_ref(&set));
            let map = Arc::clone(&map);
            let req = Arc::clone(&req);
            let user_id = user_id.clone();
            let set_slice = vec![set];
            futs.push(async move {
                self.for_replication_sets_with_quorum_config(
                    &ctx.ring,
                    &set_slice,
                    &cfg,
                    move |rctx, client| {
                        let req = Arc::clone(&req);
                        let map = Arc::clone(&map);
                        let user_id = user_id.clone();
                        async move {
                            let mut stream = client
                                .label_values_cardinality(&rctx, &user_id, &req)
                                .await?;
                            while let Some(msg) = stream.recv().await? {
                                map.process_message(idx, "", &msg).await;
                            }
                            Ok(())
                        }
                    },
                )
                .await
            });
        }
        for res in futures::future::join_all(futs).await {
            res?;
        }

        let zones_total = replication_sets
            .first()
            .map(|s| s.zone_count())
            .unwrap_or(0);
        let rf = self.ingesters_ring.replication_factor();
        let ingest_storage = self.config.ingest_storage_enabled;
        Ok(map
            .to_response(move |counts| {
                if ingest_storage {
                    max_from_zones_u64(counts)
                } else {
                    approximate_from_zones_u64(zones_total, rf, counts)
                }
            })
            .await)
    }

    // ------------------------------------------------------------------
    // ActiveSeries
    // ------------------------------------------------------------------
    pub async fn active_series(
        &self,
        ctx: &QueryContext,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<PromLabels>, QueryError> {
        let res = self.deduplicate_active_series(ctx, matchers, false).await?;
        let (series, _fetched) = res.result();
        Ok(series)
    }

    pub async fn active_native_histogram_metrics(
        &self,
        ctx: &QueryContext,
        matchers: &[PromLabelMatcher],
    ) -> Result<ActiveNativeHistogramMetricsResponse, QueryError> {
        let res = self.deduplicate_active_series(ctx, matchers, true).await?;
        let (metrics, _fetched) = res.metric_result();
        Ok(ActiveNativeHistogramMetricsResponse {
            data: metrics,
            status: String::new(),
            error: String::new(),
        })
    }

    async fn deduplicate_active_series(
        &self,
        ctx: &QueryContext,
        matchers: &[PromLabelMatcher],
        native_histograms: bool,
    ) -> Result<ActiveSeriesMerger, QueryError> {
        let mut replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, matchers)?;
        if !self.config.ingest_storage_enabled
            && replication_sets.len() == 1
            && replication_sets[0].zone_count() == 1
        {
            replication_sets[0].max_errors = 0;
        }
        let mut req = to_active_series_request(matchers).map_err(QueryError::message)?;
        if native_histograms {
            req.r#type =
                ingesterpb::active_series_request::RequestType::NativeHistogramSeries as i32;
        }
        let max_response_size = {
            let limit = self
                .limits
                .active_series_results_max_size_bytes(&ctx.user_id);
            if limit > 0 {
                limit
            } else {
                usize::MAX
            }
        };
        let res = Arc::new(Mutex::new(ActiveSeriesMerger::new(
            max_response_size,
            !native_histograms,
        )));
        let req = Arc::new(req);
        let user_id = ctx.user_id.clone();
        let mut cfg = self.query_quorum_config(&ctx.ring, &replication_sets);
        cfg.is_terminal_error = Some(Arc::new(query_is_limit_error));
        let res_for_query = Arc::clone(&res);
        self.for_replication_sets_with_quorum_config(&ctx.ring, &replication_sets, &cfg, {
            let res = res_for_query;
            let req = Arc::clone(&req);
            move |rctx, client| {
                let res = Arc::clone(&res);
                let req = Arc::clone(&req);
                let user_id = user_id.clone();
                async move {
                    let mut stream = client.active_series(&rctx, &user_id, &req).await?;
                    while let Some(msg) = stream.recv().await? {
                        res.lock().await.add(&msg)?;
                    }
                    Ok(())
                }
            }
        })
        .await?;

        let merged = std::mem::replace(
            &mut *res.lock().await,
            ActiveSeriesMerger::new(max_response_size, !native_histograms),
        );
        Ok(merged)
    }

    // ------------------------------------------------------------------
    // UserStats / AllUserStats
    // ------------------------------------------------------------------
    pub async fn user_stats(
        &self,
        ctx: &QueryContext,
        count_method: CardinalityCountMethod,
    ) -> Result<UserStats, QueryError> {
        let mut replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, &[])?;
        if !self.config.ingest_storage_enabled
            && replication_sets.len() == 1
            && replication_sets[0].zone_count() == 1
        {
            replication_sets[0].max_errors = 0;
        }
        let ingester_count_method = to_ingester_count_method(count_method)?;
        let req = Arc::new(UserStatsRequest {
            count_method: ingester_count_method as i32,
        });
        let user_id = ctx.user_id.clone();

        let mut futs = Vec::with_capacity(replication_sets.len());
        for set in replication_sets.iter().cloned() {
            let cfg = self.query_quorum_config(&ctx.ring, std::slice::from_ref(&set));
            let req = Arc::clone(&req);
            let user_id = user_id.clone();
            let set_slice = vec![set];
            futs.push(async move {
                self.for_replication_sets_with_quorum_config(
                    &ctx.ring,
                    &set_slice,
                    &cfg,
                    move |rctx, client| {
                        let req = Arc::clone(&req);
                        let user_id = user_id.clone();
                        async move {
                            let resp = client.user_stats(&rctx, &user_id, &req).await?;
                            Ok(ZonedUserStatsResponse {
                                zone: String::new(),
                                resp,
                            })
                        }
                    },
                )
                .await
            });
        }
        let mut responses_by_set = Vec::with_capacity(replication_sets.len());
        for res in futures::future::join_all(futs).await {
            responses_by_set.push(res?);
        }

        let mut total = UserStats::default();
        for (idx, resps) in responses_by_set.iter().enumerate() {
            let set = &replication_sets[idx];
            let mut zone_ingestion: HashMap<String, f64> = HashMap::new();
            let mut zone_api: HashMap<String, f64> = HashMap::new();
            let mut zone_rule: HashMap<String, f64> = HashMap::new();
            let mut zone_series: HashMap<String, u64> = HashMap::new();
            for r in resps {
                let zone = if r.zone.is_empty() {
                    set.instances
                        .first()
                        .map(|i| i.zone.clone())
                        .unwrap_or_default()
                } else {
                    r.zone.clone()
                };
                *zone_ingestion.entry(zone.clone()).or_default() += r.resp.ingestion_rate;
                *zone_api.entry(zone.clone()).or_default() += r.resp.api_ingestion_rate;
                *zone_rule.entry(zone.clone()).or_default() += r.resp.rule_ingestion_rate;
                *zone_series.entry(zone).or_default() += r.resp.num_series;
            }
            if self.config.ingest_storage_enabled {
                total.ingestion_rate += max_from_zones_f64(&zone_ingestion);
                total.api_ingestion_rate += max_from_zones_f64(&zone_api);
                total.rule_ingestion_rate += max_from_zones_f64(&zone_rule);
                total.num_series += max_from_zones_u64(&zone_series);
            } else {
                let zones = set.zone_count();
                let rf = self.ingesters_ring.replication_factor();
                total.ingestion_rate += approximate_from_zones_f64(zones, rf, &zone_ingestion);
                total.api_ingestion_rate += approximate_from_zones_f64(zones, rf, &zone_api);
                total.rule_ingestion_rate += approximate_from_zones_f64(zones, rf, &zone_rule);
                total.num_series += approximate_from_zones_u64(zones, rf, &zone_series);
            }
        }
        Ok(total)
    }

    pub async fn all_user_stats(&self, ctx: &QueryContext) -> Result<Vec<UserIDStats>, QueryError> {
        let replication_set = self.ingesters_ring.get_all_healthy(read_no_extend())?;
        let req = UserStatsRequest { count_method: 0 };
        let mut per_user: HashMap<String, UserStats> = HashMap::new();
        for ingester in &replication_set.instances {
            let client = self.client_pool.get_client_for_instance(ingester).await?;
            let resp = client.all_user_stats(&ctx.ring, "1", &req).await?;
            for u in resp.stats {
                let Some(data) = u.data else {
                    continue;
                };
                let entry = per_user.entry(u.user_id).or_default();
                entry.ingestion_rate += data.ingestion_rate;
                entry.api_ingestion_rate += data.api_ingestion_rate;
                entry.rule_ingestion_rate += data.rule_ingestion_rate;
                entry.num_series += data.num_series;
            }
        }
        Ok(per_user
            .into_iter()
            .map(|(user_id, stats)| UserIDStats { user_id, stats })
            .collect())
    }

    // ------------------------------------------------------------------
    // Limit adjustment
    // ------------------------------------------------------------------
    pub fn adjust_query_request_limit(
        &self,
        user_id: &str,
        matchers: &[PromLabelMatcher],
        limit: usize,
    ) -> usize {
        if limit == 0 {
            return 0;
        }
        let mut shard_size = 0usize;
        if self.config.compartments_enabled {
            if let (Ok(targets), Ok(rings)) = (
                self.compartment_targets(user_id, matchers),
                self.partition_rings(),
            ) {
                for c in targets {
                    if let Some(ring) = rings.get(c) {
                        shard_size += ring.shuffle_shard_size(
                            self.limits.ingestion_partitions_tenant_shard_size(user_id),
                        );
                    }
                }
            }
        } else if self.config.ingest_storage_enabled {
            if let Ok(rings) = self.partition_rings() {
                if let Some(ring) = rings.get(0) {
                    shard_size = ring.shuffle_shard_size(
                        self.limits.ingestion_partitions_tenant_shard_size(user_id),
                    );
                }
            }
        } else {
            let subring = self
                .ingesters_ring
                .shuffle_shard(user_id, self.limits.ingestion_tenant_shard_size(user_id));
            let ingestion_shard_size = subring.instances_with_tokens_count();
            let rf = subring.replication_factor();
            if rf > 0 {
                shard_size = (ingestion_shard_size as f64 / rf as f64) as usize;
            }
        }
        if shard_size == 0 || limit <= shard_size {
            return limit;
        }
        (limit as f64 / shard_size as f64).ceil() as usize
    }
}

fn clone_partition_error(
    e: &mimir_ring::partition_ring::PartitionRingError,
) -> mimir_ring::partition_ring::PartitionRingError {
    use mimir_ring::partition_ring::PartitionRingError as P;
    match e {
        P::PartitionDoesNotExist => P::PartitionDoesNotExist,
        P::PartitionStateMismatch => P::PartitionStateMismatch,
        P::PartitionStateChangeNotAllowed { from, to } => P::PartitionStateChangeNotAllowed {
            from: *from,
            to: *to,
        },
        P::PartitionStateChangeLocked => P::PartitionStateChangeLocked,
        P::NoActivePartitionFound => P::NoActivePartitionFound,
        P::InconsistentTokensInfo => P::InconsistentTokensInfo,
        P::TooManyUnhealthyInstances => P::TooManyUnhealthyInstances,
        P::PartitionTooManyUnhealthyInstances(id) => P::PartitionTooManyUnhealthyInstances(*id),
        P::EmptyRing => P::EmptyRing,
        P::Other(s) => P::Other(s.clone()),
    }
}

fn compartment_matchers(matchers: &[PromLabelMatcher]) -> Vec<CompartmentMatcherInput<'_>> {
    matchers
        .iter()
        .map(|m| match m.match_type {
            PromMatchType::MatchEqual if m.name == "__name__" => CompartmentMatcherInput::Equal {
                name: &m.name,
                value: &m.value,
            },
            PromMatchType::MatchRegexp if m.name == "__name__" => CompartmentMatcherInput::Regexp {
                name: &m.name,
                set_matches: regex_set_matches(&m.value),
            },
            _ => CompartmentMatcherInput::Other { name: &m.name },
        })
        .collect()
}

enum CompartmentMatcherInput<'a> {
    Equal {
        name: &'a str,
        value: &'a str,
    },
    Regexp {
        name: &'a str,
        set_matches: Option<Vec<String>>,
    },
    Other {
        name: &'a str,
    },
}

impl<'a> CompartmentMatcherInput<'a> {
    fn as_matcher<'b>(&'b self) -> CompartmentMatcher<'b> {
        match self {
            CompartmentMatcherInput::Equal { name, value } => {
                CompartmentMatcher::Equal { name, value }
            }
            CompartmentMatcherInput::Regexp { name, set_matches } => CompartmentMatcher::Regexp {
                name,
                set_matches: set_matches.as_deref(),
            },
            CompartmentMatcherInput::Other { name } => CompartmentMatcher::Other { name },
        }
    }
}

/// labels.Matcher.SetMatches() for the alternating-literals regexp subset.
fn regex_set_matches(pattern: &str) -> Option<Vec<String>> {
    if pattern.is_empty() {
        return None;
    }
    let mut out = Vec::new();
    for part in pattern.split('|') {
        if regex::escape(part) != part {
            return None;
        }
        out.push(part.to_string());
    }
    Some(out)
}

fn query_ingesters_ring_zone_sorter(set: &ReplicationSet, mut zones: Vec<String>) -> Vec<String> {
    let mut inactive: HashMap<String, usize> = HashMap::new();
    for inst in &set.instances {
        if inst.state != InstanceState::Active as i32 {
            *inactive.entry(inst.zone.clone()).or_default() += 1;
        }
    }
    zones.sort_by_key(|z| inactive.get(z).copied().unwrap_or(0));
    zones
}

fn query_ingester_partitions_ring_zone_sorter(
    preferred: &[String],
    mut zones: Vec<String>,
) -> Vec<String> {
    use rand::seq::SliceRandom;
    let mut rng = rand::thread_rng();
    if zones.len() > 2 || (preferred.is_empty() && zones.len() > 1) {
        zones.shuffle(&mut rng);
    }
    if !preferred.is_empty() {
        let mut next_pos = 0usize;
        for idx in 0..zones.len() {
            if preferred.iter().any(|p| p == &zones[idx]) {
                zones.swap(next_pos, idx);
                next_pos += 1;
            }
        }
    }
    zones
}

// ----------------------------------------------------------------------
// QueryStream response types and loser-tree merge
// ----------------------------------------------------------------------

#[derive(Clone)]
pub struct StreamingSeriesSource {
    pub stream_reader: Arc<Mutex<SeriesChunksStreamReader>>,
    pub series_index: u64,
}

#[derive(Clone)]
pub struct StreamingSeries {
    pub labels: PromLabels,
    pub sources: Vec<StreamingSeriesSource>,
}

#[derive(Clone)]
pub struct SharedStreamingSeries {
    pub labels: SharedPromLabels,
    pub sources: Vec<StreamingSeriesSource>,
}

pub struct CombinedQueryStreamResponse {
    pub streaming_series: Vec<StreamingSeries>,
    pub stream_readers: Vec<Arc<Mutex<SeriesChunksStreamReader>>>,
}

pub struct SharedCombinedQueryStreamResponse {
    pub streaming_series: Vec<SharedStreamingSeries>,
    pub stream_readers: Vec<Arc<Mutex<SeriesChunksStreamReader>>>,
}

pub struct IngesterQueryResult {
    pub streaming_series: SeriesChunksStream,
}

pub struct SeriesChunksStream {
    pub stream_reader: Option<Arc<Mutex<SeriesChunksStreamReader>>>,
    pub series: Vec<PromLabels>,
}

struct SharedIngesterQueryResult {
    streaming_series: SharedSeriesChunksStream,
}

struct SharedSeriesChunksStream {
    stream_reader: Option<Arc<Mutex<SeriesChunksStreamReader>>>,
    series: Vec<SharedPromLabels>,
}

struct QueryOneIngesterStreamArgs {
    ctx: RingContext,
    user_id: Arc<str>,
    ing: InstanceDesc,
    cancel: CancelCauseFunc,
    req: Arc<QueryRequest>,
    client: Arc<dyn IngesterQueryClient>,
    query_limiter: Arc<QueryLimiter>,
    memory_tracker: Arc<MemoryConsumptionTracker>,
    deduplicator: Arc<SeriesLabelsDeduplicator>,
}

fn deduplicate_raw_query_stream_series(
    batches: &[&[(&str, &str)]],
    raw_series: &[RawQueryStreamSeries],
    deduplicator: &SeriesLabelsDeduplicator,
    query_limiter: &QueryLimiter,
    memory_tracker: &MemoryConsumptionTracker,
    series: &mut Vec<SharedPromLabels>,
) -> Result<(), QueryError> {
    let mut deduped = Vec::with_capacity(batches.len());
    deduplicator
        .deduplicate_str_pairs_batch_with(
            batches,
            memory_tracker,
            &mut deduped,
            |index, (_, fingerprint)| {
                query_limiter.add_series_hash(*fingerprint)?;
                let chunks = raw_series[index].chunk_count.max(0) as usize;
                query_limiter.add_chunks(chunks)?;
                query_limiter.add_estimated_chunks(chunks)
            },
        )
        .map_err(|e| QueryError::limit(e.0))?;
    series.extend(deduped.into_iter().map(|(shared, _)| shared));
    Ok(())
}

fn add_raw_query_stream_series(
    resp: &RawQueryStreamFrame,
    deduplicator: &SeriesLabelsDeduplicator,
    query_limiter: &QueryLimiter,
    memory_tracker: &MemoryConsumptionTracker,
    series: &mut Vec<SharedPromLabels>,
) -> Result<(), QueryError> {
    let raw_series = &resp.parsed().streaming_series;
    if raw_series.is_empty() {
        return Ok(());
    }
    series.reserve(raw_series.len());

    let mut flat_pairs = Vec::new();
    let mut ranges = Vec::new();
    if resp
        .decode_all_series_pairs(&mut flat_pairs, &mut ranges)
        .is_ok()
    {
        let batches: Vec<&[(&str, &str)]> = ranges.iter().map(|r| &flat_pairs[r.clone()]).collect();
        deduplicate_raw_query_stream_series(
            &batches,
            raw_series,
            deduplicator,
            query_limiter,
            memory_tracker,
            series,
        )?;
        return Ok(());
    }

    // QueryStream LabelPair fields are proto bytes. Preserve the old generated-protobuf
    // behavior, which converted them to strings lossily, when strict UTF-8 decoding fails.
    let mut lossy_pairs = Vec::new();
    let mut lossy_ranges = Vec::new();
    for s in raw_series {
        let start = lossy_pairs.len();
        for range in &resp.parsed().label_ranges[s.label_ranges_start..s.label_ranges_end] {
            let pair =
                cortexpb::LabelPair::decode(resp.frame().slice(range.clone())).map_err(|e| {
                    QueryError::message(format!("failed to decode QueryStream label pair: {e}"))
                })?;
            lossy_pairs.push((
                String::from_utf8_lossy(&pair.name).into_owned(),
                String::from_utf8_lossy(&pair.value).into_owned(),
            ));
        }
        lossy_ranges.push(start..lossy_pairs.len());
    }
    let lossy_flat_pairs: Vec<(&str, &str)> = lossy_pairs
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let batches: Vec<&[(&str, &str)]> = lossy_ranges
        .iter()
        .map(|r| &lossy_flat_pairs[r.clone()])
        .collect();
    deduplicate_raw_query_stream_series(
        &batches,
        raw_series,
        deduplicator,
        query_limiter,
        memory_tracker,
        series,
    )
}

async fn query_one_ingester_stream(
    args: QueryOneIngesterStreamArgs,
) -> Result<SharedIngesterQueryResult, QueryError> {
    let QueryOneIngesterStreamArgs {
        ctx,
        user_id,
        ing,
        cancel,
        req,
        client,
        query_limiter,
        memory_tracker,
        deduplicator,
    } = args;
    let mut stream = tokio::select! {
        biased;
        res = client.query_stream(&ctx, &user_id, &req) => res?,
        _ = ctx.done() => return Err(QueryError::canceled()),
    };
    let mut series: Vec<SharedPromLabels> = Vec::new();

    loop {
        let recv = tokio::select! {
            biased;
            _ = ctx.done() => {
                drop(stream);
                return Err(QueryError::canceled());
            }
            res = stream.recv_raw() => res,
        };
        let resp = match recv {
            Ok(Some(resp)) => resp,
            Ok(None) => {
                return Ok(SharedIngesterQueryResult {
                    streaming_series: SharedSeriesChunksStream {
                        stream_reader: None,
                        series: Vec::new(),
                    },
                });
            }
            Err(e) => return Err(QueryError::from(e)),
        };

        add_raw_query_stream_series(
            &resp,
            &deduplicator,
            &query_limiter,
            &memory_tracker,
            &mut series,
        )?;
        if resp.parsed().is_end_of_series_stream {
            let streaming_series_count = series.len();
            if streaming_series_count == 0 {
                return Ok(SharedIngesterQueryResult {
                    streaming_series: SharedSeriesChunksStream {
                        stream_reader: None,
                        series,
                    },
                });
            }

            let (cancel_tx, cancel_rx) = watch::channel(false);
            let ctx_for_cancel = ctx.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = ctx_for_cancel.done() => {
                        let _ = cancel_tx.send(true);
                    }
                    _ = cancel_tx.closed() => {}
                }
            });
            let cleanup_cancel = cancel.clone();
            let cleanup: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                cleanup_cancel.cancel(Some(Arc::new(SimpleQueryError(
                    ERR_STREAM_CLOSED.to_string(),
                ))));
            });
            let reader = SeriesChunksStreamReader::new(
                cancel_rx,
                stream,
                ing.id.clone(),
                streaming_series_count,
                query_limiter,
                memory_tracker,
                cleanup,
            );
            return Ok(SharedIngesterQueryResult {
                streaming_series: SharedSeriesChunksStream {
                    stream_reader: Some(Arc::new(Mutex::new(reader))),
                    series,
                },
            });
        }
    }
}

#[derive(Debug)]
struct SimpleQueryError(String);
impl fmt::Display for SimpleQueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for SimpleQueryError {}

pub fn compare_prom_labels(a: &PromLabels, b: &PromLabels) -> i32 {
    let min = a.labels.len().min(b.labels.len());
    for i in 0..min {
        match a.labels[i].name.cmp(&b.labels[i].name) {
            std::cmp::Ordering::Less => return -1,
            std::cmp::Ordering::Greater => return 1,
            std::cmp::Ordering::Equal => {}
        }
        match a.labels[i].value.cmp(&b.labels[i].value) {
            std::cmp::Ordering::Less => return -1,
            std::cmp::Ordering::Greater => return 1,
            std::cmp::Ordering::Equal => {}
        }
    }
    a.labels.len().cmp(&b.labels.len()) as i32
}

trait StreamSeriesLabels {
    fn is_empty_set(&self) -> bool;
    fn compare_set(&self, other: &Self) -> i32;
}

impl StreamSeriesLabels for PromLabels {
    fn is_empty_set(&self) -> bool {
        self.labels.is_empty()
    }

    fn compare_set(&self, other: &Self) -> i32 {
        compare_prom_labels(self, other)
    }
}

impl StreamSeriesLabels for SharedPromLabels {
    fn is_empty_set(&self) -> bool {
        self.is_empty()
    }

    fn compare_set(&self, other: &Self) -> i32 {
        self.compare(other)
    }
}

pub fn merge_series_chunk_streams(
    results: &[IngesterQueryResult],
    estimated_ingesters_per_series: usize,
) -> Vec<StreamingSeries> {
    let leaves: Vec<(&Arc<Mutex<SeriesChunksStreamReader>>, &[PromLabels])> = results
        .iter()
        .filter_map(|r| {
            r.streaming_series
                .stream_reader
                .as_ref()
                .map(|reader| (reader, r.streaming_series.series.as_slice()))
        })
        .collect();
    merge_series_chunk_stream_leaves(
        &leaves,
        estimated_ingesters_per_series,
        |existing: &StreamingSeries, cand: &PromLabels| {
            compare_prom_labels(&existing.labels, cand) == 0
        },
        |cand, sources| StreamingSeries {
            labels: cand.clone(),
            sources,
        },
        |s| &mut s.sources,
    )
}

fn merge_shared_series_chunk_streams(
    results: &[SharedIngesterQueryResult],
    estimated_ingesters_per_series: usize,
) -> Vec<SharedStreamingSeries> {
    let leaves: Vec<(&Arc<Mutex<SeriesChunksStreamReader>>, &[SharedPromLabels])> = results
        .iter()
        .filter_map(|r| {
            r.streaming_series
                .stream_reader
                .as_ref()
                .map(|reader| (reader, r.streaming_series.series.as_slice()))
        })
        .collect();
    merge_series_chunk_stream_leaves(
        &leaves,
        estimated_ingesters_per_series,
        |existing: &SharedStreamingSeries, cand: &SharedPromLabels| {
            SharedPromLabels::ptr_eq(&existing.labels, cand) || existing.labels.compare(cand) == 0
        },
        |cand, sources| SharedStreamingSeries {
            labels: cand.clone(),
            sources,
        },
        |s| &mut s.sources,
    )
}

fn merge_series_chunk_stream_leaves<'a, L: StreamSeriesLabels, Out>(
    leaves: &[(&'a Arc<Mutex<SeriesChunksStreamReader>>, &'a [L])],
    estimated_ingesters_per_series: usize,
    same_labels: impl Fn(&Out, &L) -> bool,
    make_out: impl Fn(&L, Vec<StreamingSeriesSource>) -> Out,
    sources_mut: impl Fn(&mut Out) -> &mut Vec<StreamingSeriesSource>,
) -> Vec<Out> {
    let mut tree = match SeriesChunkStreamsTree::new(leaves) {
        Some(t) => t,
        None => return Vec::new(),
    };
    let estimated_cap = leaves.iter().map(|(_, s)| s.len()).max().unwrap_or(0);
    let mut all_series: Vec<Out> = Vec::with_capacity(estimated_cap);
    while tree.next() {
        let Some((reader, labels, series_index)) = tree.winner() else {
            break;
        };
        let is_same = all_series
            .last()
            .is_some_and(|last| same_labels(last, labels));
        if !is_same {
            let mut sources = Vec::with_capacity(estimated_ingesters_per_series.max(1));
            sources.push(StreamingSeriesSource {
                stream_reader: Arc::clone(reader),
                series_index,
            });
            all_series.push(make_out(labels, sources));
        } else if let Some(last) = all_series.last_mut() {
            sources_mut(last).push(StreamingSeriesSource {
                stream_reader: Arc::clone(reader),
                series_index,
            });
        }
    }
    all_series
}

struct SeriesChunkStreamsTree<'a, L> {
    n_ingesters: usize,
    internal: Vec<isize>,
    leaves: Vec<SeriesChunksStreamLeaf<'a, L>>,
}

struct SeriesChunksStreamLeaf<'a, L> {
    stream_reader: &'a Arc<Mutex<SeriesChunksStreamReader>>,
    series: &'a [L],
    next_series_index: usize,
    exhausted: bool,
}

impl<'a, L: StreamSeriesLabels> SeriesChunkStreamsTree<'a, L> {
    fn new(input: &[(&'a Arc<Mutex<SeriesChunksStreamReader>>, &'a [L])]) -> Option<Self> {
        let n_ingesters = input.len();
        if n_ingesters == 0 {
            return None;
        }
        let mut leaves: Vec<SeriesChunksStreamLeaf<'a, L>> = input
            .iter()
            .map(|&(stream_reader, series)| SeriesChunksStreamLeaf {
                stream_reader,
                series,
                next_series_index: 0,
                exhausted: false,
            })
            .collect();
        for leaf in &mut leaves {
            Self::move_next_leaf(leaf);
        }
        let internal = vec![-1; n_ingesters];
        Some(Self {
            n_ingesters,
            internal,
            leaves,
        })
    }

    #[inline]
    fn move_next_leaf(leaf: &mut SeriesChunksStreamLeaf<'a, L>) -> bool {
        leaf.next_series_index += 1;
        if leaf.next_series_index > leaf.series.len() {
            leaf.exhausted = true;
            return false;
        }
        leaf.exhausted = false;
        true
    }

    #[inline]
    fn leaf_value(&self, node_idx: usize) -> Option<&'a L> {
        let leaf = self.leaves.get(node_idx.checked_sub(self.n_ingesters)?)?;
        if leaf.exhausted || leaf.next_series_index == 0 {
            return None;
        }
        let v = leaf.series.get(leaf.next_series_index - 1)?;
        if v.is_empty_set() {
            None
        } else {
            Some(v)
        }
    }

    #[inline]
    fn less_opt(a: Option<&L>, b: Option<&L>) -> bool {
        match (a, b) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(a), Some(b)) => a.compare_set(b) < 0,
        }
    }

    fn winner(&self) -> Option<(&'a Arc<Mutex<SeriesChunksStreamReader>>, &'a L, u64)> {
        let root_idx = *self.internal.first()?;
        if root_idx < 0 {
            return None;
        }
        let leaf_pos = (root_idx as usize).checked_sub(self.n_ingesters)?;
        let leaf = self.leaves.get(leaf_pos)?;
        if leaf.exhausted || leaf.next_series_index == 0 {
            return None;
        }
        let idx = leaf.next_series_index - 1;
        let labels = leaf.series.get(idx)?;
        Some((leaf.stream_reader, labels, idx as u64))
    }

    fn is_winner_active(&self) -> bool {
        let Some(&root_idx) = self.internal.first() else {
            return false;
        };
        if root_idx < 0 {
            return false;
        }
        let Some(leaf_pos) = (root_idx as usize).checked_sub(self.n_ingesters) else {
            return false;
        };
        self.leaves.get(leaf_pos).is_some_and(|l| !l.exhausted)
    }

    fn next(&mut self) -> bool {
        if self.n_ingesters == 0 {
            return false;
        }
        if self.internal[0] == -1 {
            self.initialize();
            return self.is_winner_active();
        }
        let root_idx = self.internal[0];
        if root_idx < 0 {
            return false;
        }
        let root_idx = root_idx as usize;
        let Some(leaf_pos) = root_idx.checked_sub(self.n_ingesters) else {
            return false;
        };
        if self.leaves.get(leaf_pos).is_none_or(|l| l.exhausted) {
            return false;
        }
        Self::move_next_leaf(&mut self.leaves[leaf_pos]);
        self.replay_games(root_idx);
        self.is_winner_active()
    }

    fn initialize(&mut self) {
        let len = self.n_ingesters * 2;
        let mut winners = vec![0usize; len];
        for (i, slot) in winners
            .iter_mut()
            .enumerate()
            .take(len)
            .skip(self.n_ingesters)
        {
            *slot = i;
        }
        let mut i = len.saturating_sub(2);
        while i > 0 {
            let (loser, winner) = self.play_game(winners[i], winners[i + 1]);
            let p = i / 2;
            self.internal[p] = loser as isize;
            winners[p] = winner;
            i = i.saturating_sub(2);
        }
        self.internal[0] = winners[1] as isize;
    }

    fn replay_games(&mut self, mut pos: usize) {
        let mut n = pos / 2;
        while n != 0 {
            let loser_idx = self.internal[n];
            let node_n_val = if loser_idx >= 0 {
                self.leaf_value(loser_idx as usize)
            } else {
                None
            };
            let pos_val = self.leaf_value(pos);
            if Self::less_opt(node_n_val, pos_val) {
                self.internal[n] = pos as isize;
                pos = loser_idx.max(0) as usize;
            }
            n /= 2;
        }
        self.internal[0] = pos as isize;
    }

    fn play_game(&self, a: usize, b: usize) -> (usize, usize) {
        let av = self.leaf_value(a);
        let bv = self.leaf_value(b);
        if Self::less_opt(av, bv) {
            (b, a)
        } else {
            (a, b)
        }
    }
}

// ----------------------------------------------------------------------
// Exemplar merging
// ----------------------------------------------------------------------

pub fn merge_exemplar_sets(
    a: &[cortexpb::Exemplar],
    b: &[cortexpb::Exemplar],
) -> Vec<cortexpb::Exemplar> {
    let mut result = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        if a[i].timestamp_ms < b[j].timestamp_ms {
            result.push(a[i].clone());
            i += 1;
        } else if a[i].timestamp_ms > b[j].timestamp_ms {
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

pub fn merge_exemplar_query_responses(results: &[ExemplarQueryResponse]) -> ExemplarQueryResponse {
    let mut exemplar_results: HashMap<Vec<u8>, TimeSeries> = HashMap::new();
    for r in results {
        for ts in &r.timeseries {
            let adapters: Vec<LabelAdapter> = ts.labels.iter().map(LabelAdapter::from).collect();
            let key = from_label_adapters_to_key_string(&adapters);
            if let Some(existing) = exemplar_results.get_mut(&key) {
                existing.exemplars = merge_exemplar_sets(&existing.exemplars, &ts.exemplars);
            } else {
                exemplar_results.insert(key, ts.clone());
            }
        }
    }
    let mut result: Vec<TimeSeries> = exemplar_results.into_values().collect();
    result.sort_by(|a, b| {
        let aa: Vec<LabelAdapter> = a.labels.iter().map(LabelAdapter::from).collect();
        let bb: Vec<LabelAdapter> = b.labels.iter().map(LabelAdapter::from).collect();
        compare_label_adapters(&aa, &bb).cmp(&0)
    });
    ExemplarQueryResponse { timeseries: result }
}

// ----------------------------------------------------------------------
// LabelNamesAndValues merger
// ----------------------------------------------------------------------

struct LabelNamesAndValuesResponseMerger {
    result: HashMap<String, HashSet<String>>,
    size_limit_bytes: usize,
    current_size_bytes: usize,
}

impl LabelNamesAndValuesResponseMerger {
    fn new(size_limit_bytes: usize) -> Self {
        Self {
            result: HashMap::new(),
            size_limit_bytes,
            current_size_bytes: 0,
        }
    }

    fn put_items_to_map(
        &mut self,
        message: &LabelNamesAndValuesResponse,
    ) -> Result<(), QueryError> {
        for item in &message.items {
            if !self.result.contains_key(&item.label_name) {
                self.current_size_bytes += item.label_name.len();
                self.result.insert(item.label_name.clone(), HashSet::new());
            }
            let values = self
                .result
                .get_mut(&item.label_name)
                .ok_or_else(|| QueryError::message("label name disappeared"))?;
            for val in &item.values {
                if !values.contains(val) {
                    self.current_size_bytes += val.len();
                    if self.current_size_bytes > self.size_limit_bytes {
                        return Err(QueryError::size_limit(format!(
                            "size of distinct label names and values {} bytes exceeds limit {} bytes: {ERR_RESPONSE_TOO_LARGE}",
                            self.current_size_bytes, self.size_limit_bytes
                        )));
                    }
                    values.insert(val.clone());
                }
            }
        }
        Ok(())
    }

    fn into_response(self) -> LabelNamesAndValuesResponse {
        let items = self
            .result
            .into_iter()
            .map(|(label_name, values)| ingesterpb::LabelValues {
                label_name,
                values: values.into_iter().collect(),
            })
            .collect();
        LabelNamesAndValuesResponse { items }
    }
}

fn to_label_names_cardinality_request(
    matchers: &[PromLabelMatcher],
    count_method: CardinalityCountMethod,
) -> Result<LabelNamesAndValuesRequest, QueryError> {
    Ok(LabelNamesAndValuesRequest {
        matchers: to_label_matchers(matchers).map_err(QueryError::message)?,
        count_method: to_ingester_count_method(count_method)? as i32,
    })
}

// ----------------------------------------------------------------------
// LabelValuesCardinality map
// ----------------------------------------------------------------------

type ReplicationSetCardinality = HashMap<String, HashMap<String, HashMap<String, u64>>>;

struct LabelValuesCardinalityMap {
    counts_by_replication_set: Vec<Mutex<ReplicationSetCardinality>>,
}

impl LabelValuesCardinalityMap {
    fn new(num_sets: usize) -> Self {
        Self {
            counts_by_replication_set: (0..num_sets).map(|_| Mutex::new(HashMap::new())).collect(),
        }
    }

    async fn process_message(
        &self,
        set_idx: usize,
        zone: &str,
        message: &LabelValuesCardinalityResponse,
    ) {
        let Some(set) = self.counts_by_replication_set.get(set_idx) else {
            return;
        };
        let mut guard = set.lock().await;
        let zone_map = guard.entry(zone.to_string()).or_default();
        for item in &message.items {
            let values = zone_map.entry(item.label_name.clone()).or_default();
            for (value, count) in &item.label_value_series {
                *values.entry(value.clone()).or_default() += *count;
            }
        }
    }

    async fn to_response<F>(&self, approximate: F) -> LabelValuesCardinalityResponse
    where
        F: Fn(&HashMap<String, u64>) -> u64,
    {
        let mut totals: HashMap<String, HashMap<String, u64>> = HashMap::new();
        for set in &self.counts_by_replication_set {
            let set = set.lock().await;
            let mut zones: Vec<String> = set.keys().cloned().collect();
            zones.sort();
            for (zone_idx, zone) in zones.iter().enumerate() {
                let Some(values_by_name) = set.get(zone) else {
                    continue;
                };
                for (label_name, values) in values_by_name {
                    let total_values = totals.entry(label_name.clone()).or_default();
                    'values: for (label_value, series_count) in values {
                        for earlier in zones.iter().take(zone_idx) {
                            if set
                                .get(earlier)
                                .and_then(|m| m.get(label_name))
                                .and_then(|m| m.get(label_value))
                                .is_some()
                            {
                                continue 'values;
                            }
                        }
                        let mut count_by_zone: HashMap<String, u64> = HashMap::new();
                        count_by_zone.insert(zone.clone(), *series_count);
                        for later in zones.iter().skip(zone_idx + 1) {
                            if let Some(count) = set
                                .get(later)
                                .and_then(|m| m.get(label_name))
                                .and_then(|m| m.get(label_value))
                            {
                                count_by_zone.insert(later.clone(), *count);
                            }
                        }
                        *total_values.entry(label_value.clone()).or_default() +=
                            approximate(&count_by_zone);
                    }
                }
            }
        }
        let items = totals
            .into_iter()
            .map(|(label_name, values)| ingesterpb::LabelValueSeriesCount {
                label_name,
                label_value_series: values,
            })
            .collect();
        LabelValuesCardinalityResponse { items }
    }
}

fn to_label_values_cardinality_request(
    label_names: &[String],
    matchers: &[PromLabelMatcher],
    count_method: CardinalityCountMethod,
) -> Result<LabelValuesCardinalityRequest, QueryError> {
    Ok(LabelValuesCardinalityRequest {
        label_names: label_names.to_vec(),
        matchers: to_label_matchers(matchers).map_err(QueryError::message)?,
        count_method: to_ingester_count_method(count_method)? as i32,
    })
}

#[cfg(test)]
mod stream_lifecycle_tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use mimir_proto::client::streaming::SeriesDeduplicatorMetrics;

    struct StalledStream {
        dropped: Arc<AtomicBool>,
    }

    #[mimir_proto::tonic::async_trait]
    impl QueryStreamClient for StalledStream {
        async fn recv(&mut self) -> Result<Option<ingesterpb::QueryStreamResponse>, StreamError> {
            std::future::pending().await
        }
        fn close_send(&mut self) {}
    }

    impl Drop for StalledStream {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    struct EmptyStream;

    #[mimir_proto::tonic::async_trait]
    impl QueryStreamClient for EmptyStream {
        async fn recv(&mut self) -> Result<Option<ingesterpb::QueryStreamResponse>, StreamError> {
            Ok(None)
        }
        fn close_send(&mut self) {}
    }

    struct TestClient {
        stalled_dropped: Option<Arc<AtomicBool>>,
    }

    macro_rules! unsupported {
        ($name:ident, $req:ty, $resp:ty) => {
            fn $name<'a>(
                &'a self,
                _ctx: &'a RingContext,
                _user_id: &'a str,
                _req: &'a $req,
            ) -> BoxFuture<'a, Result<$resp, QueryError>> {
                async { Err(QueryError::message("unsupported in test")) }.boxed()
            }
        };
    }

    impl IngesterQueryClient for TestClient {
        fn query_stream<'a>(
            &'a self,
            _ctx: &'a RingContext,
            _user_id: &'a str,
            _req: &'a QueryRequest,
        ) -> BoxFuture<'a, Result<Box<dyn QueryStreamClient>, QueryError>> {
            let stream: Box<dyn QueryStreamClient> = match &self.stalled_dropped {
                Some(dropped) => Box::new(StalledStream {
                    dropped: Arc::clone(dropped),
                }),
                None => Box::new(EmptyStream),
            };
            async move { Ok(stream) }.boxed()
        }

        unsupported!(
            query_exemplars,
            ingesterpb::ExemplarQueryRequest,
            ExemplarQueryResponse
        );
        unsupported!(label_values, LabelValuesRequest, LabelValuesResponse);
        unsupported!(label_names, LabelNamesRequest, LabelNamesResponse);
        unsupported!(
            metrics_for_label_matchers,
            MetricsForLabelMatchersRequest,
            MetricsForLabelMatchersResponse
        );
        unsupported!(
            metrics_metadata,
            MetricsMetadataRequest,
            MetricsMetadataResponse
        );
        unsupported!(
            label_names_and_values,
            LabelNamesAndValuesRequest,
            Box<dyn ResponseStream<LabelNamesAndValuesResponse>>
        );
        unsupported!(
            label_values_cardinality,
            LabelValuesCardinalityRequest,
            Box<dyn ResponseStream<LabelValuesCardinalityResponse>>
        );
        unsupported!(
            active_series,
            ActiveSeriesRequest,
            Box<dyn ResponseStream<ActiveSeriesResponse>>
        );
        unsupported!(
            search_label_names,
            ingesterpb::SearchLabelNamesRequest,
            Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>
        );
        unsupported!(
            search_label_values,
            ingesterpb::SearchLabelValuesRequest,
            Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>
        );
        unsupported!(user_stats, UserStatsRequest, UserStatsResponse);
        unsupported!(all_user_stats, UserStatsRequest, UsersStatsResponse);
    }

    fn instance(id: &str) -> InstanceDesc {
        InstanceDesc {
            id: id.to_string(),
            addr: format!("{id}:9095"),
            state: InstanceState::Active as i32,
            ..Default::default()
        }
    }

    async fn wait_for(flag: &AtomicBool, max: Duration) -> bool {
        let start = tokio::time::Instant::now();
        while start.elapsed() < max {
            if flag.load(Ordering::SeqCst) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        flag.load(Ordering::SeqCst)
    }

    fn args(
        ctx: RingContext,
        ing: InstanceDesc,
        cancel: CancelCauseFunc,
        client: Arc<dyn IngesterQueryClient>,
    ) -> QueryOneIngesterStreamArgs {
        QueryOneIngesterStreamArgs {
            ctx,
            user_id: Arc::from("user"),
            ing,
            cancel,
            req: Arc::new(QueryRequest::default()),
            client,
            query_limiter: Arc::new(QueryLimiter::new(0, 0, 0, 0)),
            memory_tracker: Arc::new(MemoryConsumptionTracker::unlimited()),
            deduplicator: Arc::new(SeriesLabelsDeduplicator::new(
                SeriesDeduplicatorMetrics::new(None),
            )),
        }
    }

    #[tokio::test]
    async fn stalled_stream_is_dropped_when_ingester_context_is_cancelled() {
        let dropped = Arc::new(AtomicBool::new(false));
        let (ctx, cancel) = RingContext::background().with_cancel_cause();
        let client: Arc<dyn IngesterQueryClient> = Arc::new(TestClient {
            stalled_dropped: Some(Arc::clone(&dropped)),
        });
        let task = tokio::spawn(query_one_ingester_stream(args(
            ctx,
            instance("ing-0"),
            cancel.clone(),
            client,
        )));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!dropped.load(Ordering::SeqCst));

        cancel.cancel(None);

        assert!(
            wait_for(&dropped, Duration::from_millis(200)).await,
            "stream not dropped"
        );
        let res = task.await.unwrap();
        assert!(matches!(res, Err(ref e) if e.is_canceled()));
    }

    #[tokio::test]
    async fn stalled_third_ingester_stream_is_dropped_once_quorum_is_reached() {
        let dropped = Arc::new(AtomicBool::new(false));
        let stalled_dropped = Arc::clone(&dropped);
        let set = ReplicationSet {
            instances: vec![instance("ing-0"), instance("ing-1"), instance("ing-2")],
            max_errors: 1,
            ..Default::default()
        };

        let f = move |rctx: RingContext,
                      ing: InstanceDesc,
                      cancel: CancelCauseFunc|
              -> BoxFuture<'static, Result<SharedIngesterQueryResult, BoxDynError>> {
            let client: Arc<dyn IngesterQueryClient> = Arc::new(TestClient {
                stalled_dropped: (ing.id == "ing-2").then(|| Arc::clone(&stalled_dropped)),
            });
            async move {
                query_one_ingester_stream(args(rctx, ing, cancel, client))
                    .await
                    .map_err(|e| Arc::new(e) as BoxDynError)
            }
            .boxed()
        };

        let start = tokio::time::Instant::now();
        let results = do_multi_until_quorum_without_successful_context_cancellation(
            &RingContext::background(),
            std::slice::from_ref(&set),
            &DoUntilQuorumConfig::default(),
            f,
            |_res: SharedIngesterQueryResult| {},
        )
        .await
        .map_err(QueryError::from_boxed)
        .expect("quorum must be reached");

        assert_eq!(results.len(), 2);
        assert!(
            wait_for(&dropped, Duration::from_millis(200)).await,
            "stalled stream not dropped"
        );
        assert!(start.elapsed() < Duration::from_millis(400));
    }

    #[test]
    fn active_series_merger_deduplicates_identical_unsorted_replicas() {
        let unsorted_metric = cortexpb::Metric {
            labels: vec![
                cortexpb::LabelPair::from_strs("job", "api"),
                cortexpb::LabelPair::from_strs("__name__", "up"),
            ],
        };
        let expected = PromLabels::from_strings(&["__name__", "up", "job", "api"]);
        let single_series_bytes = expected.byte_size();

        let resp = ActiveSeriesResponse {
            metric: vec![unsorted_metric],
            bucket_count: vec![5],
        };

        // Exact one-series budget must accept both identical unsorted replicas without double-charging.
        let mut merger = ActiveSeriesMerger::new(single_series_bytes, true);
        merger.add(&resp).expect("first unsorted replica must fit");
        merger
            .add(&resp)
            .expect("duplicate unsorted replica must deduplicate");
        let (series, fetched) = merger.result();
        assert_eq!(fetched, 1);
        assert_eq!(series, vec![expected]);

        // Native-histogram bucket aggregation must also count 1 series, not 2.
        let mut hist_merger = ActiveSeriesMerger::new(single_series_bytes, false);
        hist_merger
            .add(&resp)
            .expect("first unsorted replica must fit");
        hist_merger
            .add(&resp)
            .expect("duplicate unsorted replica must deduplicate");
        let (metrics, hist_fetched) = hist_merger.metric_result();
        assert_eq!(hist_fetched, 1);
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].metric, "up");
        assert_eq!(metrics[0].series_count, 1);
        assert_eq!(metrics[0].bucket_count, 5);
        assert_eq!(metrics[0].min_bucket_count, 5);
        assert_eq!(metrics[0].max_bucket_count, 5);

        // Empty-valued label must be charged its exact encoded stringlabels bytes.
        let empty_val_resp = ActiveSeriesResponse {
            metric: vec![cortexpb::Metric {
                labels: vec![cortexpb::LabelPair::from_strs("a", "")],
            }],
            bucket_count: vec![],
        };
        let empty_size = PromLabels::from_strings(&["a", ""]).byte_size();
        assert_eq!(empty_size, 3);
        let mut too_small = ActiveSeriesMerger::new(empty_size - 1, true);
        assert!(too_small.add(&empty_val_resp).is_err());
        let mut exact = ActiveSeriesMerger::new(empty_size, true);
        exact
            .add(&empty_val_resp)
            .expect("exact budget for empty-valued label must fit");
    }
}

#[cfg(test)]
mod shared_merge_tests {
    use super::*;
    use mimir_proto::client::streaming::{
        MemoryConsumptionTracker, QueryLimiter, QueryStreamClient, SeriesChunksStreamReader,
        StreamError,
    };
    use mimir_proto::ingesterpb::QueryStreamResponse;
    use tokio::sync::{watch, Mutex as AsyncMutex};

    fn test_reader() -> Arc<AsyncMutex<SeriesChunksStreamReader>> {
        let (_tx, rx) = watch::channel(false);
        struct Empty;
        #[mimir_proto::tonic::async_trait]
        impl QueryStreamClient for Empty {
            async fn recv(&mut self) -> Result<Option<QueryStreamResponse>, StreamError> {
                Ok(None)
            }
            fn close_send(&mut self) {}
        }
        Arc::new(AsyncMutex::new(SeriesChunksStreamReader::new(
            rx,
            Box::new(Empty),
            "test",
            0,
            Arc::new(QueryLimiter::new(0, 0, 0, 0)),
            Arc::new(MemoryConsumptionTracker::unlimited()),
            Arc::new(|| {}),
        )))
    }

    #[test]
    fn shared_merge_matches_prom_merge() {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};
        let mut rng = StdRng::seed_from_u64(0x7f_3e46);
        for case in 0..200 {
            let n_ingesters = rng.gen_range(1..=5);
            let pool: Vec<PromLabels> = (0..20)
                .map(|i| {
                    let mut labels = Vec::new();
                    for j in 0..rng.gen_range(0..=6) {
                        labels.push(mimir_proto::compat::PromLabel {
                            name: format!("n{}", rng.gen_range(0..8)),
                            value: format!("v{}_{}", i, j),
                        });
                    }
                    labels.sort_by(|a, b| a.name.cmp(&b.name));
                    PromLabels { labels }
                })
                .collect();
            let mut prom_results = Vec::new();
            let mut shared_results = Vec::new();
            let mut shared_pool: Vec<SharedPromLabels> = Vec::new();
            for _ in 0..n_ingesters {
                let reader = test_reader();
                let mut pairs = Vec::new();
                for _ in 0..rng.gen_range(0..=50) {
                    let mut labels = pool[rng.gen_range(0..pool.len())].clone();
                    if rng.gen_ratio(1, 12) {
                        labels = PromLabels::default();
                    }
                    pairs.push(labels);
                }
                pairs.sort_by(|a, b| a.labels.cmp(&b.labels));
                let mut series = Vec::with_capacity(pairs.len());
                let mut shared_series = Vec::with_capacity(pairs.len());
                for labels in pairs {
                    let shared = shared_pool
                        .iter()
                        .find(|s| s.to_prom_labels() == labels)
                        .cloned()
                        .unwrap_or_else(|| {
                            let s = SharedPromLabels::new(labels.clone());
                            shared_pool.push(s.clone());
                            s
                        });
                    series.push(labels);
                    shared_series.push(shared);
                }
                prom_results.push(IngesterQueryResult {
                    streaming_series: SeriesChunksStream {
                        stream_reader: Some(reader.clone()),
                        series,
                    },
                });
                shared_results.push(SharedIngesterQueryResult {
                    streaming_series: SharedSeriesChunksStream {
                        stream_reader: Some(reader),
                        series: shared_series,
                    },
                });
            }
            let prom = merge_series_chunk_streams(&prom_results, 2);
            let shared = merge_shared_series_chunk_streams(&shared_results, 2);
            assert_eq!(prom.len(), shared.len(), "{case}");
            for (i, (p, s)) in prom.iter().zip(shared.iter()).enumerate() {
                assert_eq!(p.labels, s.labels.to_prom_labels(), "{case}/{i}");
                assert_eq!(p.sources.len(), s.sources.len(), "{case}/{i}");
                for (ps, ss) in p.sources.iter().zip(s.sources.iter()) {
                    assert!(
                        Arc::ptr_eq(&ps.stream_reader, &ss.stream_reader),
                        "{case}/{i}"
                    );
                    assert_eq!(ps.series_index, ss.series_index, "{case}/{i}");
                }
            }
        }
    }
}
