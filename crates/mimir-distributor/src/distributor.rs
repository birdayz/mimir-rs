//! Distributor core: write path fan-out, validation, rate limits and query delegation.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/distributor.go.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::errors::{ErrorDetails, ErrorWithStatus};
use mimir_config::{LimitsConfig, ModelDuration, Overrides, ReactiveLimiterConfig};
use mimir_proto::cortexpb::{
    Exemplar, Histogram, LabelPair, MetricMetadata, Sample, TimeSeries, WriteRequest, WriteResponse,
};
use mimir_proto::ingesterpb::{LabelValueSeriesCount, LabelValues, LabelValuesCardinalityResponse};
use mimir_proto::sharding::{shard_by_all_labels, shard_by_metric_name};
use mimir_ring::ring::batch::{do_batch, DoBatchRing};
use mimir_ring::ring::replication_set_tracker::{BoxDynError, RingContext};
use mimir_ring::ring::replication_strategy::{Operation, ReplicationSet, WRITE_NO_EXTEND};
use mimir_ring::ring::RingError;
use prometheus::{Counter, CounterVec, Gauge, GaugeVec, HistogramVec, Opts, Registry};
use rand::Rng;

use crate::errors::HaDedupeError;
use crate::errors::{
    error_cause_to_grpc_status_code, is_ingestion_client_error, to_error_with_grpc_status,
    wrap_deadline_exceeded_push_error, wrap_ingester_push_error, ActiveSeriesLimitedError,
    IngesterPushError, IngestionBurstSizeLimitedError, IngestionRateLimitedError, MessageError,
    RequestRateLimitedError, ValidationError,
};
use crate::ha_dedupe::HaDedupe;
use crate::ha_tracker::{HaTracker, HaTrackerError};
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
    clean_and_validate_metadata, new_validation_config, validate_exemplar,
    validate_exemplar_timestamp, validate_labels, validate_sample, validate_sample_histogram,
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
    pub compartments_enabled: bool,
    pub write_compartment_id: usize,
    pub read_compartments: usize,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("max_recv_msg_size", &self.max_recv_msg_size)
            .field("max_otlp_request_size", &self.max_otlp_request_size)
            .field("max_influx_request_size", &self.max_influx_request_size)
            .field("remote_timeout", &self.remote_timeout)
            .field("ingest_storage_enabled", &self.ingest_storage_enabled)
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
            compartments_enabled: false,
            write_compartment_id: 0,
            read_compartments: 1,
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
        self.retry.validate().map_err(str::to_string)
    }
}

/// Push-specific view of the ingester ring.
pub trait PushRing: Send + Sync {
    fn get_replication_set(&self, key: u32, op: Operation) -> Result<ReplicationSet, RingError>;
    fn replication_factor(&self) -> usize;
    fn instances_count(&self) -> usize;
    fn shuffle_shard(self: Arc<Self>, user_id: &str, shard_size: usize) -> Arc<dyn PushRing>;
}

/// Adapter implementing dskit's DoBatchRing over a type-erased PushRing.
pub struct DoBatchRingAdapter<'a>(pub &'a dyn PushRing);

impl DoBatchRing for DoBatchRingAdapter<'_> {
    fn get_replication_set(&self, key: u32, op: Operation) -> Result<ReplicationSet, RingError> {
        self.0.get_replication_set(key, op)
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

    fn replication_factor(&self) -> usize {
        self.replication_factor()
    }

    fn instances_count(&self) -> usize {
        self.instances_count()
    }
}

pub trait IngesterPushClient: Send + Sync {
    fn push<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a WriteRequest,
        metadata: &'a tonic::metadata::MetadataMap,
    ) -> futures::future::BoxFuture<'a, Result<WriteResponse, BoxDynError>>;
}

pub trait IngesterPushPool: Send + Sync {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a mimir_proto::ringpb::InstanceDesc,
    ) -> futures::future::BoxFuture<'a, Result<Arc<dyn IngesterPushClient>, BoxDynError>>;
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

#[derive(Clone, Debug, Default)]
pub struct RequestState {
    pub httpgrpc_request_size: i64,
    pub write_request_size: i64,
    pub reactive_limiter_permit_acquired: bool,
    pub push_handler_performs_cleanup: bool,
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
    let empty: Vec<&str> = labels.iter().map(|_| "").collect();
    counter.with_label_values(&empty).reset();
    Some(counter)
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
            labels_histogram: histogram_vec(
                reg,
                "cortex_labels_per_sample",
                "Number of labels per sample.",
                &[],
            ),
            sample_delay: histogram_vec(
                reg,
                "cortex_distributor_sample_delay_seconds",
                "Number of seconds by which a sample came in late wrt wallclock.",
                &["user"],
            ),
            incoming_samples_per_request: histogram_vec(
                reg,
                "cortex_distributor_samples_per_request",
                "Number of samples per request before deduplication and validation.",
                &["user"],
            ),
            incoming_exemplars_per_request: histogram_vec(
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
            instance_limits: gauge_vec(
                reg,
                "cortex_distributor_instance_limits",
                "Instance limits used by this distributor.",
                &["limit"],
            ),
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
        }
    }

    fn inc(counter: &Option<CounterVec>, labels: &[&str], value: f64) {
        if let Some(counter) = counter {
            counter.with_label_values(labels).inc_by(value);
        }
    }

    pub fn delete_user_metrics(&self, user: &str) {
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
            let _ = counter.remove_label_values(&[user, "1.0"]);
        }
        if let Some(counter) = &self.deduped_samples {
            let _ = counter.remove_label_values(&[user, ""]);
        }
        if let Some(counter) = &self.latest_seen_sample_timestamp_per_user {
            let _ = counter.remove_label_values(&[user]);
        }
        if let Some(counter) = &self.discarded_samples_rate_limited {
            let _ = counter.remove_label_values(&[user, ""]);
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
    pub limits: Arc<Overrides>,
    pub ingesters_ring: Arc<dyn PushRing>,
    pub ingester_pool: Arc<dyn IngesterPushPool>,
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
    pub sleep: Arc<dyn Fn(Duration) + Send + Sync>,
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
    pub now: Option<Arc<dyn Fn() -> SystemTime + Send + Sync>>,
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
            reg: None,
            ha_tracker: None,
            ha_dedupe: None,
            distributors_ring: None,
            cost_attribution: None,
            query_ring: None,
            query_client_pool: None,
            now: None,
            state: ServiceState::Running,
        }
    }

    pub fn build(self) -> Distributor {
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
        let reactive_limiter = DistributorReactiveLimiter::new(&self.cfg.reactive_limiter)
            .ok()
            .flatten();
        let metrics = Arc::new(DistributorMetrics::new(reg));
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
        let query_pool = self
            .query_client_pool
            .unwrap_or_else(|| Arc::new(EmptyQueryClientPool));
        let query = Arc::new(DistributorQuery::new(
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
        ));
        Distributor {
            cfg: self.cfg,
            limits: self.limits,
            ingesters_ring: self.ring,
            ingester_pool: self.pool,
            distributors_ring: self.distributors_ring,
            healthy_instances_count: healthy,
            healthy_instances_in_zone_count: healthy_zone,
            ring_zones_count: zones,
            ha_tracker: self.ha_tracker,
            ha_dedupe: self.ha_dedupe,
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
            sleep: Arc::new(std::thread::sleep),
            do_batch_push_workers_count: Arc::new(AtomicI64::new(0)),
        }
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
        let mut all = Vec::new();
        for key in 0..=u32::MAX / 16 {
            if let Ok(set) = self.ring.get_replication_set(key, op) {
                if !all
                    .iter()
                    .any(|s: &ReplicationSet| s.instances == set.instances)
                {
                    all.push(set);
                }
            }
        }
        all.into_iter()
            .next()
            .ok_or_else(|| QueryError::message("no ring instances"))
    }

    fn get_all_healthy(&self, _op: Operation) -> Result<ReplicationSet, QueryError> {
        self.get_replication_set_for_operation(crate::query::read_no_extend())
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
            let total = self
                .inflight_push_requests_bytes
                .fetch_add(httpgrpc_request_size, Ordering::AcqRel)
                + httpgrpc_request_size;
            if let Err(err) = self
                .check_inflight_bytes(total + DECOMPRESSION_EST_MULTIPLIER * httpgrpc_request_size)
            {
                self.inflight_push_requests.fetch_sub(1, Ordering::AcqRel);
                return Err(err);
            }
        }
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
        let total = self
            .inflight_push_requests_bytes
            .fetch_add(write_request_size, Ordering::AcqRel)
            + write_request_size;
        self.sync_inflight_gauges();
        self.check_inflight_bytes(total)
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
        self.inflight_push_requests.fetch_sub(1, Ordering::AcqRel);
        let bytes = state.httpgrpc_request_size + state.write_request_size;
        if bytes != 0 {
            self.inflight_push_requests_bytes
                .fetch_sub(bytes, Ordering::AcqRel);
        }
        self.sync_inflight_gauges();
    }

    pub fn finish_push_request(&self, state: &RequestState) {
        if state.push_handler_performs_cleanup {
            return;
        }
        self.decrease_inflight_push_request_counters(state);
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
        for series in &req.timeseries {
            keys.push(token_for_labels(user_id, &series.labels));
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
        let mut state = RequestState::default();
        let result = self.push_with_state(user_id, req, &mut state).await;
        if result.is_ok() {
            self.finish_push_request(&state);
        }
        result
    }

    pub async fn push_with_state(
        &self,
        user_id: &str,
        req: WriteRequest,
        state: &mut RequestState,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        let size = prost::Message::encoded_len(&req) as i64;
        if let Err(err) = self.start_push_request(state, 0) {
            return Err(self.handle_push_error(err.as_ref()));
        }
        state.push_handler_performs_cleanup = false;
        if let Err(err) = self.check_write_request_size(state, size) {
            self.decrease_inflight_push_request_counters(state);
            return Err(self.handle_push_error(err.as_ref()));
        }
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
            self.decrease_inflight_push_request_counters(state);
            return Err(self.handle_push_error(&err));
        }

        let result = self.push_inner(user_id, req, state).await;
        if result.is_err() {
            self.decrease_inflight_push_request_counters(state);
        }
        result
    }

    async fn push_inner(
        &self,
        user_id: &str,
        mut req: WriteRequest,
        _state: &mut RequestState,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        let now_ms = self.now_ms();
        let incoming_samples: usize = req
            .timeseries
            .iter()
            .map(|ts| ts.samples.len() + ts.histograms.len())
            .sum();
        let incoming_exemplars: usize = req.timeseries.iter().map(|ts| ts.exemplars.len()).sum();
        let incoming_metadata = req.metadata.len();
        DistributorMetrics::inc(&self.metrics.incoming_requests, &[user_id, "1.0"], 1.0);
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
                .observe(incoming_samples as f64);
        }
        if let Some(histogram) = &self.metrics.incoming_exemplars_per_request {
            histogram
                .with_label_values(&[user_id])
                .observe(incoming_exemplars as f64);
        }

        if let Some(delay) = self.artificial_delay(user_id) {
            if !delay.is_zero() {
                (self.sleep)(delay);
            }
        }

        if let Some(dedupe) = &self.ha_dedupe {
            let group = crate::ha_dedupe::request_group(&req, "group");
            let mut next = |req: &mut WriteRequest| -> Result<(), HaDedupeError> {
                let _ = req;
                Ok(())
            };
            let result = if dedupe.per_sample_dedupe(user_id) {
                dedupe
                    .dedupe_per_sample(user_id, &mut req, now_ms, &group, &mut next)
                    .await
            } else {
                dedupe
                    .dedupe_per_request(user_id, &mut req, now_ms, &group, &mut next)
                    .await
            };
            if let Err(err) = result {
                let push_err: BoxDynError = match err {
                    HaDedupeError::Tracker(HaTrackerError::ReplicasDidNotMatch(e)) => Arc::new(e),
                    HaDedupeError::Tracker(HaTrackerError::TooManyClusters(e)) => Arc::new(e),
                    other => Arc::new(other),
                };
                return Err(self.handle_push_error(push_err.as_ref()));
            }
        }

        self.drop_labels(user_id, &mut req);
        let outcome = self.validate_request(user_id, &mut req, now_ms)?;
        if let Some(err) = outcome.first_error {
            return Err(self.handle_push_error(err.as_ref()));
        }
        if outcome.validated_samples == 0 && outcome.validated_metadata == 0 {
            if let Some(err) = outcome.no_data_error {
                return Err(self.handle_push_error(err.as_ref()));
            }
            return Ok(WriteResponse::default());
        }

        let limits_key = user_id.to_string();
        let total =
            outcome.validated_samples + outcome.validated_exemplars + outcome.validated_metadata;
        let now = std::time::Instant::now();
        if !self.ingestion_rate_limiter.allow_n(now, &limits_key, total) {
            DistributorMetrics::inc(
                &self.metrics.discarded_samples_rate_limited,
                &[user_id, ""],
                outcome.validated_samples as f64,
            );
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
            let limits = self.limits.for_tenant(user_id);
            let burst = self.ingestion_rate_limiter.burst(now, &limits_key) as i64;
            let err: BoxDynError = if total as i64 > burst {
                Arc::new(IngestionBurstSizeLimitedError::new(burst, total as i64))
            } else {
                Arc::new(IngestionRateLimitedError::new(limits.ingestion_rate, burst))
            };
            return Err(self.handle_push_error(err.as_ref()));
        }
        self.ingestion_rate.add(total as i64);

        if req.timeseries.is_empty() && req.metadata.is_empty() {
            return Ok(WriteResponse::default());
        }

        self.update_received_metrics(user_id, &req);
        let (keys, initial_metadata_index) = Self::get_series_and_metadata_tokens(user_id, &req);
        let subring = self.ingesters_ring.clone().shuffle_shard(
            user_id,
            self.limits
                .for_tenant(user_id)
                .ingestion_tenant_shard_size
                .max(0) as usize,
        );
        let batch =
            self.send_write_request_to_ingesters(subring, &req, &keys, initial_metadata_index);
        if let Err(err) = batch.await {
            return Err(self.handle_push_error(err.as_ref()));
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

    fn drop_labels(&self, user_id: &str, req: &mut WriteRequest) {
        let drop_labels = self.limits.for_tenant(user_id).drop_labels.clone();
        if drop_labels.is_empty() {
            return;
        }
        for series in &mut req.timeseries {
            series.labels.retain(|label| {
                label
                    .name_str()
                    .map(|name| !drop_labels.iter().any(|drop| drop == name))
                    .unwrap_or(true)
            });
        }
        req.timeseries.retain(|series| !series.labels.is_empty());
    }

    fn update_received_metrics(&self, user_id: &str, req: &WriteRequest) {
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
        DistributorMetrics::inc(&self.metrics.received_requests, &[user_id], 1.0);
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
    }

    async fn send_write_request_to_ingesters(
        &self,
        ring: Arc<dyn PushRing>,
        req: &WriteRequest,
        keys: &[u32],
        initial_metadata_index: usize,
    ) -> Result<(), BoxDynError> {
        let req = req.clone();
        let pool = Arc::clone(&self.ingester_pool);
        let remote_timeout = self.cfg.remote_timeout;
        let batch_ring = DoBatchRingAdapter(ring.as_ref());
        do_batch(
            &RingContext::background(),
            WRITE_NO_EXTEND,
            &batch_ring,
            keys,
            move |instance, indexes| {
                let req = req.for_indexes(&indexes, initial_metadata_index);
                let pool = Arc::clone(&pool);
                async move {
                    let client = pool.get_client_for_instance(&instance).await?;
                    let (ctx, cancel) = RingContext::background().with_timeout(remote_timeout);
                    let mut metadata = tonic::metadata::MetadataMap::new();
                    metadata.insert(
                        mimir_proto::grpcutil::METADATA_MESSAGE_SIZE,
                        prost::Message::encoded_len(&req)
                            .to_string()
                            .parse()
                            .unwrap_or_else(|_| tonic::metadata::MetadataValue::from_static("0")),
                    );
                    let result = client.push(&ctx, "", &req, &metadata).await;
                    cancel.cancel(None);
                    match result {
                        Ok(_) => Ok(()),
                        Err(err) => {
                            let wrapped = wrap_ingester_push_error(err.as_ref(), &instance.id);
                            let wrapped = wrap_deadline_exceeded_push_error(wrapped);
                            Err(Arc::new(SharedError(wrapped)) as BoxDynError)
                        }
                    }
                }
            },
            Some(Arc::new(|| {})),
        )
        .await
        .map_err(|err| {
            Arc::new(MessageError(format!("send data to ingesters: {err}"))) as BoxDynError
        })
    }
}

impl Distributor {
    pub fn validate_request(
        &self,
        user_id: &str,
        req: &mut WriteRequest,
        now_ms: i64,
    ) -> Result<ValidationOutcome, ErrorWithStatus> {
        let mut cfg = new_validation_config(user_id, user_id, &self.limits);
        if req.skip_label_validation {
            cfg.labels.max_label_names_per_series = i64::MAX;
            cfg.labels.max_label_name_length = i64::MAX;
            cfg.labels.max_label_value_length = i64::MAX;
        }
        if req.skip_label_count_validation {
            cfg.labels.max_label_names_per_series = i64::MAX;
        }
        self.run_validation(user_id, req, now_ms, cfg)
    }

    fn run_validation(
        &self,
        user_id: &str,
        req: &mut WriteRequest,
        now_ms: i64,
        cfg: ValidationConfig,
    ) -> Result<ValidationOutcome, ErrorWithStatus> {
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
        let native_histograms_enabled = self
            .limits
            .for_tenant(user_id)
            .native_histograms_ingestion_enabled;
        let skip_validation = cfg.labels.max_label_name_length == i64::MAX;

        let mut remove_series = Vec::new();
        let mut outcome = ValidationOutcome::default();
        let mut series_res = ValidationResult::default();
        let mut value_summaries = LabelValueTooLongSummaries::default();
        for idx in 0..req.timeseries.len() {
            let mut ts = req.timeseries[idx].clone();
            if let Some(histogram) = &self.metrics.labels_histogram {
                histogram
                    .with_label_values(&[])
                    .observe(ts.labels.len() as f64);
            }
            series_res.reset_counters();
            let first_err;
            let mut labels = label_adapters(&ts.labels);
            if !validate_labels(
                &mut series_res,
                &cfg.labels,
                &mut labels,
                skip_validation,
                skip_validation,
                Some(&mut value_summaries),
                (ts.samples.len() + ts.histograms.len()) as i64,
            ) {
                ts.samples.clear();
                ts.histograms.clear();
                remove_series.push(idx);
                first_err = series_res.first_err.take();
            } else {
                self.validate_samples(&mut series_res, now_ms, &mut ts, &cfg, user_id);
                self.validate_histograms(&mut series_res, now_ms, &mut ts, &cfg, user_id);
                if series_res.rejected_samples > 0
                    && ts.samples.is_empty()
                    && ts.histograms.is_empty()
                {
                    remove_series.push(idx);
                    first_err = series_res.first_err.take();
                } else {
                    self.validate_exemplars(user_id, &mut ts, min_exemplar_ts, max_exemplar_ts);
                    first_err = series_res.first_err.take();
                    outcome.validated_samples += ts.samples.len() + ts.histograms.len();
                    outcome.validated_exemplars += ts.exemplars.len();
                    if !native_histograms_enabled {
                        outcome.dropped_native_histograms += ts.histograms.len();
                    }
                }
            }
            if let Some(metrics) = &self.metrics.sample_validation {
                metrics.update(&series_res.discarded_samples_by_reason, user_id, "");
            }
            if outcome.first_error.is_none() {
                outcome.first_error = first_err;
            }
            req.timeseries[idx] = ts;
        }
        if !native_histograms_enabled {
            for ts in &mut req.timeseries {
                ts.histograms.clear();
            }
        }
        req.timeseries = remove_indices(&req.timeseries, &remove_series);

        let mut metadata_remove = Vec::new();
        for idx in 0..req.metadata.len() {
            let mut metadata = req.metadata[idx].clone();
            if let Some(metrics) = &self.metrics.metadata_validation {
                if let Some(err) =
                    clean_and_validate_metadata(metrics, &cfg.metadata, user_id, &mut metadata)
                {
                    if outcome.first_error.is_none() {
                        outcome.first_error = Some(err);
                    }
                    metadata_remove.push(idx);
                    continue;
                }
            }
            req.metadata[idx] = metadata;
            outcome.validated_metadata += 1;
        }
        req.metadata = remove_indices(&req.metadata, &metadata_remove);

        if outcome.validated_samples == 0 && outcome.validated_metadata == 0 {
            outcome.no_data_error = outcome.first_error.take();
        }
        Ok(outcome)
    }

    fn validate_samples(
        &self,
        res: &mut ValidationResult,
        now_ms: i64,
        ts: &mut TimeSeries,
        cfg: &ValidationConfig,
        user_id: &str,
    ) {
        if ts.samples.is_empty() {
            return;
        }
        let ascending = ts
            .samples
            .windows(2)
            .all(|pair| pair[0].timestamp_ms < pair[1].timestamp_ms);
        let mut seen = std::collections::HashSet::new();
        let mut write_idx = 0usize;
        let mut observer = self
            .metrics
            .sample_delay
            .as_ref()
            .map(|h| h.with_label_values(&[user_id]));
        for idx in 0..ts.samples.len() {
            let sample = ts.samples[idx];
            if !ascending && !seen.insert(sample.timestamp_ms) {
                res.increment(REASON_DUPLICATE_TIMESTAMP);
                continue;
            }
            if let Some(observer) = &mut observer {
                observer.observe((now_ms - sample.timestamp_ms) as f64 / 1000.0);
            }
            let labels = label_adapters(&ts.labels);
            if !validate_sample(res, now_ms, &cfg.samples, &labels, &sample) {
                continue;
            }
            ts.samples[write_idx] = sample;
            write_idx += 1;
        }
        ts.samples.truncate(write_idx);
    }

    fn validate_histograms(
        &self,
        res: &mut ValidationResult,
        now_ms: i64,
        ts: &mut TimeSeries,
        cfg: &ValidationConfig,
        user_id: &str,
    ) {
        if ts.histograms.is_empty() {
            return;
        }
        let ascending = ts
            .histograms
            .windows(2)
            .all(|pair| pair[0].timestamp < pair[1].timestamp);
        let mut seen = std::collections::HashSet::new();
        let mut write_idx = 0usize;
        let mut updated = false;
        let mut observer = self
            .metrics
            .sample_delay
            .as_ref()
            .map(|h| h.with_label_values(&[user_id]));
        for idx in 0..ts.histograms.len() {
            if !ascending && !seen.insert(ts.histograms[idx].timestamp) {
                res.increment(REASON_DUPLICATE_TIMESTAMP);
                updated = true;
                continue;
            }
            if let Some(observer) = &mut observer {
                observer.observe((now_ms - ts.histograms[idx].timestamp) as f64 / 1000.0);
            }
            let labels = label_adapters(&ts.labels);
            let (changed, valid) = validate_sample_histogram(
                res,
                now_ms,
                &cfg.samples,
                &labels,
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
    }

    fn validate_exemplars(&self, user_id: &str, ts: &mut TimeSeries, min_ts: i64, max_ts: i64) {
        let max_global = self.limits.max_global_exemplars_per_user(user_id);
        if max_global == 0 {
            ts.exemplars.clear();
            return;
        }
        let allowed = self
            .limits
            .for_tenant(user_id)
            .max_exemplars_per_series_per_request;
        if allowed > 0 && ts.exemplars.len() as i64 > allowed {
            if let Some(metrics) = &self.metrics.exemplar_validation {
                metrics
                    .too_many_exemplars
                    .with_label_values(&[user_id])
                    .inc_by((ts.exemplars.len() as i64 - allowed) as f64);
            }
            ts.exemplars.truncate(allowed as usize);
        }
        let Some(metrics) = &self.metrics.exemplar_validation else {
            return;
        };
        let mut idx = 0usize;
        let mut previous = i64::MIN;
        let mut in_order = true;
        while idx < ts.exemplars.len() {
            let exemplar = ts.exemplars[idx].clone();
            let labels = label_adapters(&ts.labels);
            if validate_exemplar(metrics, user_id, &labels, &exemplar).is_some()
                || !validate_exemplar_timestamp(metrics, user_id, min_ts, max_ts, &exemplar)
            {
                ts.exemplars.swap_remove(idx);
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
        }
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
    pub first_error: Option<Box<dyn std::error::Error + Send + Sync>>,
    pub no_data_error: Option<Box<dyn std::error::Error + Send + Sync>>,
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

fn remove_indices<T: Clone>(items: &[T], remove: &[usize]) -> Vec<T> {
    if remove.is_empty() {
        return items.to_vec();
    }
    let mut remove = remove.to_vec();
    remove.sort_unstable();
    remove.dedup();
    items
        .iter()
        .enumerate()
        .filter(|(idx, _)| remove.binary_search(idx).is_err())
        .map(|(_, item)| item.clone())
        .collect()
}

pub fn token_for_labels(user_id: &str, labels: &[LabelPair]) -> u32 {
    shard_by_all_labels(
        user_id,
        labels
            .iter()
            .filter_map(|label| Some((label.name_str().ok()?, label.value_str().ok()?))),
    )
}

pub fn token_for_metadata(user_id: &str, metric_name: &str) -> u32 {
    shard_by_metric_name(user_id, metric_name)
}

pub fn get_tokens_for_series(user_id: &str, series: &[TimeSeries]) -> Vec<u32> {
    series
        .iter()
        .map(|ts| token_for_labels(user_id, &ts.labels))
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

#[allow(dead_code)]
fn random_jitter(max: Duration) -> Duration {
    if max.is_zero() {
        return Duration::ZERO;
    }
    let millis = rand::thread_rng().gen_range(0..=max.as_millis() as u64);
    Duration::from_millis(millis)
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
