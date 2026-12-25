//! Tripperware assembly for the query-frontend.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/roundtrip.go
//! (NewTripperware) and the middleware constructors it wires together.

mod split_dispatch;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_cache::{Cache, CacheContext};
use mimir_proto::client::streaming::InflightMemoryConsumptionTracker;

mod split_memory;
pub use split_memory::split_memory_tracker;
use split_memory::SplitMemory;

use super::codec::{Codec, CodecContext, CodecResponse, LabelsSeriesQueryRequest};
use super::generic_query_cache::{GenericQueryCache, ResultsCacheMetrics};
use super::limits::{new_limits_middleware, Limits};
use super::query_blocker::{is_blocked, BlockedQuery, QueryRequestKind};
use super::query_limiter::{new_query_limiter_middleware, LimitedQuery, QueryLimiterCache};
use super::querysharding::{new_query_sharding_middleware, QuerySharder, QueryShardingCounters};
use super::request_blocker::{
    is_blocked as request_is_blocked, BlockedRequest, HttpRequest as BlockedHttpRequest,
};
use super::request_metrics::QueryMiddlewareMetrics;
use super::request_validation::{
    CardinalityQueryRequestValidationRoundTripper, LabelsQueryRequestValidationRoundTripper,
};
use super::results_cache::{
    self, CacheExtent, DefaultCacheKeyGenerator, PrometheusResponseExtractor,
};
use super::retry::new_retry_middleware;
use super::roundtrip::{
    is_active_native_histogram_metrics_query, is_active_series_query, is_cardinality_query,
    is_instant_query, is_labels_query, is_range_query, is_remote_read_query, is_series_query,
    merge_metrics_query_middlewares, tenant_ids, Context, HandlerResult, MetricsQueryHandler,
    MetricsQueryMiddleware, MetricsQueryMiddlewareFunc, MetricsQueryRequest, MiddlewareError,
    Response, RoundTripper,
};
use super::shard_active_native_histogram_metrics::ShardActiveNativeHistogramMetricsMiddleware;
use super::shard_active_series::ShardActiveSeriesMiddleware;
use super::split_and_cache::{
    split_query_by_interval, SplitAndCacheMiddleware, DEFAULT_MIN_CACHE_EXTENT_MS,
};
use super::stats::{query_stats_middleware, QueryStatsCounters};
use super::step_align::step_align_middleware;

pub type Tripperware = Arc<dyn Fn(Arc<dyn RoundTripper>) -> Arc<dyn RoundTripper> + Send + Sync>;

pub type BlockedQueriesFn = Arc<dyn Fn(&str) -> Vec<BlockedQuery> + Send + Sync>;
pub type BlockedRequestsFn = Arc<dyn Fn(&str) -> Vec<BlockedRequest> + Send + Sync>;
pub type LimitedQueriesFn = Arc<dyn Fn(&str) -> Vec<LimitedQuery> + Send + Sync>;

/// Cache-key generator used by the tripperware. The LBAC wrapper in
/// labelaccess delegates to this trait after mixing its policy hash into the
/// tenant/cache prefix.
pub trait CacheKeyGenerator: Send + Sync {
    fn query_request(
        &self,
        ctx: &Context,
        tenant_id: &str,
        request: &MetricsQueryRequest,
    ) -> String;
    fn query_request_error(
        &self,
        ctx: &Context,
        tenant_id: &str,
        request: &MetricsQueryRequest,
    ) -> String;
    fn query_request_limiter(
        &self,
        ctx: &Context,
        tenant_id: &str,
        request: &MetricsQueryRequest,
    ) -> String;
    fn label_values(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<results_cache::CacheKey, String>;
    fn label_values_cardinality(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<results_cache::CacheKey, String>;
}

/// Default cache key generator, backed by the ported Go algorithms.
#[derive(Clone)]
pub struct DefaultTripperwareCacheKeyGenerator {
    pub codec: Codec,
    pub interval: Duration,
    pub default_lookback_delta: Duration,
}

impl DefaultTripperwareCacheKeyGenerator {
    pub fn new(codec: Codec, interval: Duration) -> Self {
        Self {
            default_lookback_delta: codec.lookback_delta,
            codec,
            interval,
        }
    }

    fn inner(&self) -> DefaultCacheKeyGenerator {
        DefaultCacheKeyGenerator::new(self.interval, self.default_lookback_delta)
    }
}

impl CacheKeyGenerator for DefaultTripperwareCacheKeyGenerator {
    fn query_request(
        &self,
        _ctx: &Context,
        tenant_id: &str,
        request: &MetricsQueryRequest,
    ) -> String {
        self.inner().query_request(tenant_id, request)
    }

    fn query_request_error(
        &self,
        _ctx: &Context,
        tenant_id: &str,
        request: &MetricsQueryRequest,
    ) -> String {
        self.inner().query_request_error(tenant_id, request)
    }

    fn query_request_limiter(
        &self,
        _ctx: &Context,
        tenant_id: &str,
        request: &MetricsQueryRequest,
    ) -> String {
        self.inner().query_request_limiter(tenant_id, request)
    }

    fn label_values(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<results_cache::CacheKey, String> {
        let decoded = self
            .codec
            .decode_labels_series_query_request(request)
            .map_err(|err| err.to_string())?;
        let (is_label_values, label_name, start, end, limit, matchers) = match decoded {
            LabelsSeriesQueryRequest::LabelNames(request) => (
                false,
                String::new(),
                request.get_start_or_default(),
                request.get_end_or_default(),
                request.get_limit(),
                request.get_label_matcher_sets().to_vec(),
            ),
            LabelsSeriesQueryRequest::LabelValues(request) => (
                true,
                request.get_label_name().to_string(),
                request.get_start_or_default(),
                request.get_end_or_default(),
                request.get_limit(),
                request.get_label_matcher_sets().to_vec(),
            ),
            LabelsSeriesQueryRequest::Series(_) => {
                return Err("unsupported request type".to_string())
            }
        };
        super::labels_query_cache::LabelValuesCacheKeyRequest {
            is_label_values,
            start_ms: start,
            end_ms: end,
            label_name,
            matchers,
            limit,
        }
        .cache_key()
    }

    fn label_values_cardinality(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<results_cache::CacheKey, String> {
        let params = request_params(request);
        let first = |name: &str| params.get(name).and_then(|values| values.first()).cloned();
        let cardinality = super::cardinality_query_cache::CardinalityRequestParams {
            selector: first("selector").unwrap_or_default(),
            label_names: params.get("label_names[]").cloned().unwrap_or_default(),
            limit: first("limit").and_then(|value| value.parse::<u64>().ok()),
            count_method: first("count_method"),
        };
        super::cardinality_query_cache::cardinality_cache_key(request.uri().path(), &cardinality)
    }
}

/// Builds the full query-frontend tripperware.
pub const TRACE_CONTEXT_KEY: &str = "querymiddleware.trace_context";
pub const PROPAGATORS_CONTEXT_KEY: &str = "querymiddleware.propagators";

type EncodeTimerFn = Arc<dyn Fn(std::time::Instant) -> Duration + Send + Sync>;

pub struct TripperwareBuilder {
    split_memory_factory: Arc<InflightMemoryConsumptionTracker>,
    encode_timer: Option<EncodeTimerFn>,
    pub engine_handler: Option<Arc<dyn MetricsQueryHandler>>,
    pub config: super::roundtrip::Config,
    pub limits: Arc<dyn Limits>,
    pub codec: Codec,
    pub cache: Option<Arc<dyn Cache>>,
    pub cardinality_cache: Option<Arc<dyn Cache>>,
    logger: Option<Arc<dyn mimir_common::logging::Logger>>,
    metadata_metrics: Option<(ResultsCacheMetrics, ResultsCacheMetrics)>,
    pub cache_key_generator: Arc<dyn CacheKeyGenerator>,
    pub blocked_queries: BlockedQueriesFn,
    rejected_requests: Option<prometheus::IntCounterVec>,
    rejected_queries: Option<prometheus::IntCounterVec>,
    read_fence: Option<Arc<super::read_consistency::ReadConsistencyFence>>,
    pub blocked_requests: BlockedRequestsFn,
    pub limited_queries: LimitedQueriesFn,
    pub query_stats: Arc<parking_lot::Mutex<QueryStatsCounters>>,
    capture_query_stats: bool,
    pub request_metrics: Arc<QueryMiddlewareMetrics>,
    pub sharding_counters: Arc<parking_lot::Mutex<QueryShardingCounters>>,
    pub instrument_metrics: Arc<super::instrumentation::InstrumentMiddlewareMetrics>,
    query_sharding_metrics: Option<super::querysharding::QueryShardingMetrics>,
    spin_off_metrics: Option<super::subqueryspinoff::metrics::Metrics>,
}

impl TripperwareBuilder {
    pub fn new(config: super::roundtrip::Config, limits: Arc<dyn Limits>, codec: Codec) -> Self {
        let cache_key_generator = Arc::new(DefaultTripperwareCacheKeyGenerator::new(
            codec.clone(),
            config.split_queries_by_interval,
        ));
        let request_metrics = Arc::new(QueryMiddlewareMetrics::new(&prometheus::Registry::new()));
        Self {
            split_memory_factory: InflightMemoryConsumptionTracker::new(None, None),
            encode_timer: None,
            engine_handler: None,
            config,
            limits,
            codec,
            cache: None,
            cardinality_cache: None,
            logger: None,
            metadata_metrics: None,
            cache_key_generator,
            blocked_queries: Arc::new(|_| Vec::new()),
            rejected_requests: None,
            rejected_queries: None,
            read_fence: None,
            blocked_requests: Arc::new(|_| Vec::new()),
            limited_queries: Arc::new(|_| Vec::new()),
            query_stats: Arc::new(parking_lot::Mutex::new(QueryStatsCounters::default())),
            sharding_counters: Arc::new(parking_lot::Mutex::new(QueryShardingCounters::default())),
            instrument_metrics: Arc::new(
                super::instrumentation::InstrumentMiddlewareMetrics::registered(
                    request_metrics.middleware_duration.clone(),
                ),
            ),
            request_metrics,
            capture_query_stats: false,
            query_sharding_metrics: None,
            spin_off_metrics: None,
        }
    }

    /// Go `newQueryTripperware` registers the query-sharding and subquery spin-off middleware
    /// metrics on the tripperware registerer, only for the middlewares that run outside MQE.
    pub fn with_middleware_metrics_registry(
        mut self,
        registry: &prometheus::Registry,
    ) -> Result<Self, prometheus::Error> {
        if !self.config.use_mqe_for_splitting_and_caching_results {
            self.spin_off_metrics = Some(super::subqueryspinoff::metrics::Metrics::new(Some(
                registry,
            )));
        }
        if self.config.sharded_queries && !self.config.use_mqe_for_sharding {
            self.query_sharding_metrics =
                Some(super::querysharding::QueryShardingMetrics::new(registry)?);
        }
        Ok(self)
    }

    /// Installs the terminal for remote instant and range queries. Without an
    /// installed engine the builder retains the existing HTTP transport; the
    /// enable flag alone does not create or execute an MQE plan.
    pub fn with_engine_handler(mut self, handler: Arc<dyn MetricsQueryHandler>) -> Self {
        self.engine_handler = Some(handler);
        self
    }

    /// Supply the MQE engine's own factory, or an unlimited factory for the Prometheus engine.
    pub fn with_split_memory_tracker_factory(
        mut self,
        factory: Arc<InflightMemoryConsumptionTracker>,
    ) -> Self {
        self.split_memory_factory = factory;
        self
    }

    pub fn with_encode_timer(
        mut self,
        timer: Arc<dyn Fn(std::time::Instant) -> Duration + Send + Sync>,
    ) -> Self {
        self.encode_timer = Some(timer);
        self
    }

    pub fn with_cache(mut self, cache: Option<Arc<dyn Cache>>) -> Self {
        self.cache = cache;
        self
    }

    pub fn with_logger(mut self, logger: Arc<dyn mimir_common::logging::Logger>) -> Self {
        self.logger = Some(logger);
        self
    }

    pub fn with_cardinality_cache(mut self, cache: Option<Arc<dyn Cache>>) -> Self {
        self.cardinality_cache = cache;
        self
    }

    pub fn with_cache_metrics_registry(
        mut self,
        registry: &prometheus::Registry,
    ) -> Result<Self, String> {
        if self.config.cache_results {
            self.metadata_metrics = Some((
                ResultsCacheMetrics::new("label_names_and_values", Some(registry))?,
                ResultsCacheMetrics::new("cardinality", Some(registry))?,
            ));
        }
        Ok(self)
    }

    pub fn with_cache_key_generator(mut self, generator: Arc<dyn CacheKeyGenerator>) -> Self {
        self.cache_key_generator = generator;
        self
    }

    pub fn with_rejection_metrics(
        mut self,
        registry: &prometheus::Registry,
    ) -> Result<Self, prometheus::Error> {
        self.rejected_requests = Some(prometheus::register_int_counter_vec_with_registry!(
            "cortex_query_frontend_rejected_requests_total",
            "Number of HTTP requests that were rejected by the cluster administrator.",
            &["user"],
            registry
        )?);
        self.rejected_queries = Some(prometheus::register_int_counter_vec_with_registry!(
            "cortex_query_frontend_rejected_queries_total",
            "Number of queries that were rejected by the cluster administrator.",
            &["user", "reason"],
            registry
        )?);
        Ok(self)
    }

    pub fn with_read_consistency_offsets_reader(
        mut self,
        reader: Arc<dyn super::read_consistency::ReadConsistencyOffsetsReader>,
        registry: Option<&prometheus::Registry>,
    ) -> Self {
        let metrics =
            super::read_consistency::new_read_consistency_metrics(registry, reader.as_ref());
        self.read_fence = Some(Arc::new(
            super::read_consistency::ReadConsistencyFence::new(
                reader,
                self.limits.clone(),
                metrics,
            ),
        ));
        self
    }

    pub fn with_blocked_queries(mut self, blocked: BlockedQueriesFn) -> Self {
        self.blocked_queries = blocked;
        self
    }

    pub fn with_blocked_requests(mut self, blocked: BlockedRequestsFn) -> Self {
        self.blocked_requests = blocked;
        self
    }

    pub fn with_limited_queries(mut self, limited: LimitedQueriesFn) -> Self {
        self.limited_queries = limited;
        self
    }

    pub fn with_query_stats(mut self, stats: Arc<parking_lot::Mutex<QueryStatsCounters>>) -> Self {
        self.capture_query_stats = true;
        self.query_stats = stats;
        self
    }

    pub fn with_request_metrics(mut self, metrics: Arc<QueryMiddlewareMetrics>) -> Self {
        self.instrument_metrics = Arc::new(
            super::instrumentation::InstrumentMiddlewareMetrics::registered(
                metrics.middleware_duration.clone(),
            ),
        );
        self.request_metrics = metrics;
        self
    }

    pub fn with_sharding_counters(
        mut self,
        counters: Arc<parking_lot::Mutex<QueryShardingCounters>>,
    ) -> Self {
        self.sharding_counters = counters;
        self
    }

    pub fn build(self) -> Tripperware {
        Arc::new(move |next| {
            let mut builder = self.clone_for_wrap();
            let version = super::results_cache::RESULTS_CACHE_VERSION as u64;
            builder.cache = builder.cache.take().map(|c| {
                Arc::new(mimir_cache::Versioned::new(
                    c,
                    version,
                    builder.logger.clone(),
                )) as Arc<dyn Cache>
            });
            builder.cardinality_cache = builder.cardinality_cache.take().map(|c| {
                Arc::new(mimir_cache::Versioned::new(
                    c,
                    version,
                    builder.logger.clone(),
                )) as Arc<dyn Cache>
            });
            let metrics = builder.instrument_metrics.clone();
            let codec = builder.codec.clone();
            let limits = builder.limits.clone();
            let cache = builder.cache.clone();
            let keys = builder.cache_key_generator.clone();
            let query_stats = query_stats_middleware(
                builder
                    .capture_query_stats
                    .then(|| builder.query_stats.clone()),
                Some(builder.request_metrics.clone()),
            );
            let blocked_queries = builder.blocked_queries.clone();
            let blocked_requests = builder.blocked_requests.clone();
            let rejected_requests = builder.rejected_requests.clone();
            let limited_queries = builder.limited_queries.clone();
            let config = builder.config.clone();

            let mut range_middleware = Vec::new();
            range_middleware.push(query_stats.clone());
            range_middleware.push(new_limits_middleware(limits.clone()));
            range_middleware.push(new_query_blocker(
                blocked_queries.clone(),
                builder.rejected_queries.clone(),
            ));
            if let Some(cache) = &cache {
                range_middleware.push(new_query_limiter_middleware(
                    Arc::new(CacheLimiter {
                        cache: cache.clone(),
                    }),
                    keys.clone(),
                    {
                        let limited_queries = limited_queries.clone();
                        move |tenant| limited_queries(tenant)
                    },
                    builder.rejected_queries.clone(),
                ));
            }
            range_middleware.push(new_block_internal_functions_middleware(
                config.internal_function_names.clone(),
            ));
            range_middleware.push(super::instrumentation::new_instrument_middleware(
                "prom2_compat",
                metrics.clone(),
            ));
            range_middleware.push(super::durations::new_durations_middleware());
            range_middleware.push(new_prom2_range_compat_middleware(limits.clone()));
            range_middleware.push(super::instrumentation::new_instrument_middleware(
                "step_align",
                metrics.clone(),
            ));
            range_middleware.push(step_align_middleware(
                limits.clone(),
                Some(builder.request_metrics.clone()),
            ));

            let error_cache = cache
                .as_ref()
                .filter(|_| config.cache_results && config.cache_errors)
                .map(|cache| {
                    super::error_caching::middleware(cache.clone(), keys.clone(), limits.clone())
                });
            if let Some(error_cache) = &error_cache {
                range_middleware.push(super::instrumentation::new_instrument_middleware(
                    "error_caching",
                    metrics.clone(),
                ));
                range_middleware.push(error_cache.clone());
            }

            range_middleware.push(super::instrumentation::new_instrument_middleware(
                "experimental_functions",
                metrics.clone(),
            ));
            range_middleware.push(new_experimental_features_middleware(limits.clone()));

            let split_and_cache = if !config.use_mqe_for_splitting_and_caching_results
                && (config.split_queries_by_interval > Duration::ZERO || config.cache_results)
            {
                range_middleware.push(super::instrumentation::new_instrument_middleware(
                    "split_by_interval_and_results_cache",
                    metrics.clone(),
                ));
                let middleware = new_split_and_cache_middleware(
                    builder.split_memory_factory.clone(),
                    config.clone(),
                    codec.clone(),
                    limits.clone(),
                    cache.clone(),
                    keys.clone(),
                );
                range_middleware.push(middleware.clone());
                Some(middleware)
            } else {
                None
            };

            let estimation = builder
                .cardinality_cache
                .as_ref()
                .or(cache.as_ref())
                .filter(|_| {
                    config.sharded_queries
                        && config.target_series_per_shard > 0
                        && !config.use_mqe_for_splitting_and_caching_results
                })
                .map(|cache| super::cardinality::middleware(cache.clone()));
            if let Some(estimation) = &estimation {
                range_middleware.push(super::instrumentation::new_instrument_middleware(
                    "cardinality_estimation",
                    metrics.clone(),
                ));
                range_middleware.push(estimation.clone());
            }
            if config.sharded_queries && !config.use_mqe_for_sharding {
                range_middleware.push(super::instrumentation::new_instrument_middleware(
                    "querysharding",
                    metrics.clone(),
                ));
                range_middleware.push(new_query_sharding_middleware(Arc::new(
                    QuerySharder::new(
                        Arc::new(ShardingLimitsAdapter(limits.clone())),
                        config.target_series_per_shard,
                        builder.sharding_counters.clone(),
                    )
                    .with_metrics(builder.query_sharding_metrics.clone())
                    .with_engine_options(config.engine.clone()),
                )));
            }
            if config.max_retries > 0 {
                range_middleware.push(super::instrumentation::new_instrument_middleware(
                    "retry",
                    metrics.clone(),
                ));
                range_middleware.push(new_retry_middleware(
                    config.max_retries,
                    builder.request_metrics.retry_observer(),
                ));
            }

            let mut instant_middleware = Vec::new();
            instant_middleware.push(query_stats.clone());
            instant_middleware.push(new_limits_middleware(limits.clone()));
            instant_middleware.push(new_query_blocker(
                blocked_queries.clone(),
                builder.rejected_queries.clone(),
            ));
            if let Some(cache) = &cache {
                instant_middleware.push(new_query_limiter_middleware(
                    Arc::new(CacheLimiter {
                        cache: cache.clone(),
                    }),
                    keys.clone(),
                    move |tenant| limited_queries(tenant),
                    builder.rejected_queries.clone(),
                ));
            }
            instant_middleware.push(new_block_internal_functions_middleware(
                config.internal_function_names.clone(),
            ));
            instant_middleware.push(super::instrumentation::new_instrument_middleware(
                "prom2_compat",
                metrics.clone(),
            ));
            instant_middleware.push(super::durations::new_durations_middleware());
            instant_middleware.push(new_prom2_range_compat_middleware(limits.clone()));
            if let Some(error_cache) = error_cache {
                instant_middleware.push(super::instrumentation::new_instrument_middleware(
                    "error_caching",
                    metrics.clone(),
                ));
                instant_middleware.push(error_cache);
            }
            instant_middleware.push(super::instrumentation::new_instrument_middleware(
                "experimental_functions",
                metrics.clone(),
            ));
            instant_middleware.push(new_experimental_features_middleware(limits.clone()));
            if !config.use_mqe_for_splitting_and_caching_results {
                instant_middleware.push(super::instrumentation::new_instrument_middleware(
                    "spin_off_subqueries",
                    metrics.clone(),
                ));
                instant_middleware.push(super::spin_off_subqueries::new_middleware_with_engine(
                    limits.clone(),
                    split_and_cache,
                    super::subqueryspinoff::Options {
                        spin_off_simple_subqueries: config.subquery_spin_off_simple_subqueries,
                        spin_off_with_excess_downstream_queries: config
                            .subquery_spin_off_with_excess_downstream_queries,
                    },
                    builder
                        .spin_off_metrics
                        .clone()
                        .unwrap_or_else(|| super::subqueryspinoff::metrics::Metrics::new(None)),
                    config.engine.clone(),
                ));
            }
            if let Some(estimation) = estimation {
                instant_middleware.push(super::instrumentation::new_instrument_middleware(
                    "cardinality_estimation",
                    metrics.clone(),
                ));
                instant_middleware.push(estimation);
            }
            if config.sharded_queries && !config.use_mqe_for_sharding {
                instant_middleware.push(super::instrumentation::new_instrument_middleware(
                    "querysharding",
                    metrics.clone(),
                ));
                instant_middleware.push(new_query_sharding_middleware(Arc::new(
                    QuerySharder::new(
                        Arc::new(ShardingLimitsAdapter(limits.clone())),
                        config.target_series_per_shard,
                        builder.sharding_counters.clone(),
                    )
                    .with_metrics(builder.query_sharding_metrics.clone())
                    .with_engine_options(config.engine.clone()),
                )));
            }
            if config.max_retries > 0 {
                instant_middleware.push(super::instrumentation::new_instrument_middleware(
                    "retry",
                    metrics.clone(),
                ));
                instant_middleware.push(new_retry_middleware(
                    config.max_retries,
                    builder.request_metrics.retry_observer(),
                ));
            }

            let remote_execution_enabled =
                config.enable_remote_execution && builder.engine_handler.is_some();
            let terminal = builder
                .engine_handler
                .clone()
                .filter(|_| config.enable_remote_execution)
                .unwrap_or_else(|| {
                    Arc::new(HttpMetricsHandler {
                        codec: codec.clone(),
                        downstream: next.clone(),
                    })
                });
            let read_fence = builder.read_fence.clone();
            let encode_timer = builder.encode_timer.clone();
            let range = MetricsHttpRoundTripper {
                limits: limits.clone(),
                remote_execution_enabled,
                read_fence: read_fence.clone(),
                codec: codec.clone(),
                middleware: merge_metrics_query_middlewares(&range_middleware),
                terminal: terminal.clone(),
                encode_timer: encode_timer.clone(),
            };
            let instant = MetricsHttpRoundTripper {
                limits: limits.clone(),
                remote_execution_enabled,
                read_fence: read_fence.clone(),
                codec: codec.clone(),
                middleware: merge_metrics_query_middlewares(&instant_middleware),
                terminal,
                encode_timer,
            };
            let http_retry_next = if config.max_retries > 0 {
                super::retry::new_retry_round_tripper(
                    next.clone(),
                    config.max_retries,
                    builder.request_metrics.retry_observer(),
                )
            } else {
                next.clone()
            };
            let metadata_downstream: Arc<dyn RoundTripper> = match read_fence.clone() {
                None => http_retry_next.clone(),
                Some(fence) => {
                    let next = http_retry_next.clone();
                    Arc::new(move |request: &http::Request<Vec<u8>>| {
                        next.round_trip(fenced_request(Some(&fence), request)?.as_ref())
                    })
                }
            };
            let series = build_validated_labels_round_tripper(metadata_downstream.clone());
            let labels = build_labels_round_tripper(&builder, metadata_downstream.clone());
            let cardinality = build_cardinality_round_tripper(
                builder.metadata_metrics.as_ref().map(|m| m.1.clone()),
                cache.clone().filter(|_| config.cache_results),
                keys.clone(),
                limits.clone(),
                metadata_downstream,
            );
            let remote_read = super::remote_read::RemoteReadRoundTripper::new(
                next.clone(),
                merge_metrics_query_middlewares(&[
                    query_stats.clone(),
                    new_limits_middleware(limits.clone()),
                    new_query_blocker(blocked_queries, builder.rejected_queries.clone()),
                ]),
            );

            Arc::new(move |request: &http::Request<Vec<u8>>| {
                let path = request.uri().path();
                for tenant in tenant_ids_or_empty(request) {
                    let blocked = blocked_requests(&tenant);
                    if let Some(err) = request_is_blocked(
                        &blocked,
                        &BlockedHttpRequest::from_url(
                            request.method().as_str(),
                            &request.uri().to_string(),
                        ),
                    ) {
                        if let Some(counter) = &rejected_requests {
                            counter.with_label_values(&[&tenant]).inc();
                        }
                        return Err(MiddlewareError::from_api(super::roundtrip::APIError::new(
                            super::roundtrip::APIErrorType::BadData,
                            err.message,
                        )));
                    }
                }

                if is_range_query(path) {
                    range.round_trip(request)
                } else if is_instant_query(path) {
                    instant.round_trip(request)
                } else if is_cardinality_query(path) {
                    cardinality.round_trip(request)
                } else if is_series_query(path) {
                    series.round_trip(request)
                } else if is_labels_query(path) {
                    labels.round_trip(request)
                } else {
                    let fenced = fenced_request(read_fence.as_deref(), request)?;
                    let request = fenced.as_ref();
                    if is_active_series_query(path) {
                        active_series_round_tripper(
                            request,
                            http_retry_next.clone(),
                            limits.clone(),
                            &config,
                        )
                    } else if is_active_native_histogram_metrics_query(path) {
                        active_native_histogram_round_tripper(
                            request,
                            next.clone(),
                            limits.clone(),
                            &config,
                        )
                    } else if is_remote_read_query(path) {
                        remote_read.round_trip(request)
                    } else {
                        next.round_trip(request)
                    }
                }
            })
        })
    }

    fn clone_for_wrap(&self) -> Self {
        Self {
            split_memory_factory: self.split_memory_factory.clone(),
            encode_timer: self.encode_timer.clone(),
            engine_handler: self.engine_handler.clone(),
            config: self.config.clone(),
            limits: self.limits.clone(),
            codec: self.codec.clone(),
            cache: self.cache.clone(),
            cardinality_cache: self.cardinality_cache.clone(),
            logger: self.logger.clone(),
            metadata_metrics: self.metadata_metrics.clone(),
            cache_key_generator: self.cache_key_generator.clone(),
            blocked_queries: self.blocked_queries.clone(),
            rejected_requests: self.rejected_requests.clone(),
            rejected_queries: self.rejected_queries.clone(),
            read_fence: self.read_fence.clone(),
            blocked_requests: self.blocked_requests.clone(),
            limited_queries: self.limited_queries.clone(),
            query_stats: self.query_stats.clone(),
            request_metrics: self.request_metrics.clone(),
            capture_query_stats: self.capture_query_stats,
            sharding_counters: self.sharding_counters.clone(),
            instrument_metrics: self.instrument_metrics.clone(),
            query_sharding_metrics: self.query_sharding_metrics.clone(),
            spin_off_metrics: self.spin_off_metrics.clone(),
        }
    }
}

struct ShardingLimitsAdapter(Arc<dyn Limits>);

impl super::querysharding::ShardingLimits for ShardingLimitsAdapter {
    fn query_sharding_total_shards(&self, user_id: &str) -> usize {
        self.0.query_sharding_total_shards(user_id)
    }
    fn query_sharding_max_regexp_size_bytes(&self, user_id: &str) -> usize {
        self.0.query_sharding_max_regexp_size_bytes(user_id)
    }
    fn query_sharding_max_sharded_queries(&self, user_id: &str) -> usize {
        self.0.query_sharding_max_sharded_queries(user_id)
    }
    fn max_query_parallelism(&self, user_id: &str) -> usize {
        self.0.max_query_parallelism(user_id)
    }
}

fn tenant_ids_or_empty(request: &http::Request<Vec<u8>>) -> Vec<String> {
    if let Some(tenants) = request.extensions().get::<Vec<String>>() {
        if !tenants.is_empty() {
            return tenants.clone();
        }
    }
    mimir_common::tenant::extract_tenant_ids_from_http_headers(request.headers())
        .unwrap_or_default()
}

pub fn context_from_request(request: &http::Request<Vec<u8>>) -> Context {
    let mut ctx = Context::background().with_tenants(tenant_ids_or_empty(request));
    ctx.cancellation = request
        .extensions()
        .get::<super::roundtrip::Cancellation>()
        .cloned();
    let query_details = Arc::new(parking_lot::Mutex::new(
        super::roundtrip::QueryDetails::default(),
    ));
    ctx = ctx.with_query_details(query_details);
    if let Some(stats) = request
        .extensions()
        .get::<mimir_proto::statspb::SafeStats>()
    {
        ctx = ctx.with_value(crate::v2::frontend::stats_key(), stats.clone());
    }
    if let Some(root) = request.extensions().get::<crate::transport::RootQueryId>() {
        ctx = ctx.with_value(super::engine::ROOT_QUERY_ID_CONTEXT_KEY, root.0.clone());
    }
    if let Some(details) = super::querydetails::query_details_from_extension(request) {
        ctx = ctx.with_value(super::querydetails::QUERY_DETAILS_CONTEXT_KEY, details);
    }
    let explicit_propagators = request
        .extensions()
        .get::<mimir_common::tracing::PropagatorSet>()
        .cloned();
    if let Some(props) = &explicit_propagators {
        ctx = ctx.with_value(PROPAGATORS_CONTEXT_KEY, props.clone());
    }
    let trace_ctx = request
        .extensions()
        .get::<mimir_common::tracing::TraceContext>()
        .filter(|t| t.has_propagation_data())
        .cloned()
        .or_else(|| {
            let extracted = match &explicit_propagators {
                Some(props) => mimir_common::tracing::extract_from_http_headers_with_propagators(
                    request.headers(),
                    props,
                ),
                None => mimir_common::tracing::extract_from_http_headers(request.headers()),
            };
            extracted.has_propagation_data().then_some(extracted)
        });
    if let Some(trace) = trace_ctx {
        ctx = ctx.with_value(TRACE_CONTEXT_KEY, trace);
    }
    ctx.read_consistency = request
        .headers()
        .get(super::codec::READ_CONSISTENCY_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    ctx.read_consistency_max_delay = request
        .headers()
        .get(super::codec::READ_CONSISTENCY_MAX_DELAY_HEADER)
        .and_then(|value| std::str::from_utf8(value.as_bytes()).ok())
        .and_then(super::errors::parse_positive_go_duration);
    if let Some(hash) = request.extensions().get::<String>() {
        ctx = ctx.with_value(
            crate::labelaccess::LABEL_POLICY_HASH_CONTEXT_KEY,
            hash.clone(),
        );
    }
    if let Some(policies) = request
        .extensions()
        .get::<crate::labelaccess::LabelPolicySet>()
    {
        if !policies.is_empty() {
            ctx = ctx.with_value(
                crate::labelaccess::LABEL_POLICY_HASH_CONTEXT_KEY,
                crate::labelaccess::policy_hash(policies),
            );
        }
        ctx = ctx.with_value(
            crate::labelaccess::LABEL_POLICY_CONTEXT_KEY,
            policies.clone(),
        );
    }
    ctx
}

fn fenced_request<'a>(
    fence: Option<&super::read_consistency::ReadConsistencyFence>,
    request: &'a http::Request<Vec<u8>>,
) -> Result<std::borrow::Cow<'a, http::Request<Vec<u8>>>, MiddlewareError> {
    if let Some(fence) = fence {
        let level = request
            .headers()
            .get(super::codec::READ_CONSISTENCY_HEADER)
            .and_then(|v| v.to_str().ok());
        if let Some(offsets) = fence.offsets(&tenant_ids_or_empty(request), level)? {
            let mut fenced = request.clone();
            fenced
                .headers_mut()
                .append(super::codec::READ_CONSISTENCY_OFFSETS_HEADER, offsets);
            return Ok(std::borrow::Cow::Owned(fenced));
        }
    }
    Ok(std::borrow::Cow::Borrowed(request))
}

struct MetricsHttpRoundTripper {
    limits: Arc<dyn Limits>,
    remote_execution_enabled: bool,
    read_fence: Option<Arc<super::read_consistency::ReadConsistencyFence>>,
    codec: Codec,
    middleware: Arc<dyn MetricsQueryMiddleware>,
    terminal: Arc<dyn MetricsQueryHandler>,
    encode_timer: Option<EncodeTimerFn>,
}

impl RoundTripper for MetricsHttpRoundTripper {
    fn round_trip(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        let ctx = context_from_request(request);
        let mut decoded = self.codec.decode_metrics_query_request(request)?;
        if let Some(fence) = &self.read_fence {
            if let Some(offsets) =
                fence.offsets(&ctx.tenant_ids, ctx.read_consistency.as_deref())?
            {
                let options = match &mut decoded {
                    MetricsQueryRequest::Range(r) => &mut r.options,
                    MetricsQueryRequest::Instant(r) => &mut r.options,
                    MetricsQueryRequest::RemoteRead(_) => {
                        return Err(MiddlewareError::internal("unexpected remote read"))
                    }
                };
                options
                    .propagated_headers
                    .entry(super::codec::READ_CONSISTENCY_OFFSETS_HEADER.into())
                    .or_default()
                    .push(
                        offsets
                            .to_str()
                            .map_err(|err| MiddlewareError::internal(err.to_string()))?
                            .to_owned(),
                    );
            }
        }
        let accept = request
            .headers()
            .get(http::header::ACCEPT)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        if !decoded.get_explain().is_empty()
            && !(self.remote_execution_enabled
                && matches!(
                    super::codec::negotiate_content_type(accept),
                    Ok((_, super::codec::FORMAT_JSON))
                ))
        {
            return Err(MiddlewareError::bad_data("query cost information is only supported for JSON responses when MQE remote execution is enabled"));
        }
        // Go limitedParallelismRoundTripper: with remote execution the limit is enforced per
        // remote request in Frontend.DoProtobufRequest, after sharding inside MQE.
        let ctx = if self.remote_execution_enabled {
            let max_parallelism = ctx
                .tenant_ids
                .iter()
                .map(|tenant| self.limits.max_query_parallelism(tenant))
                .min()
                .unwrap_or(0);
            super::limits::context_with_parallelism_limiter(
                &ctx,
                Arc::new(super::limits::ParallelismLimiter::new(max_parallelism)),
            )
        } else {
            match ctx
                .tenant_ids
                .iter()
                .map(|tenant| self.limits.max_query_parallelism(tenant))
                .filter(|limit| *limit > 0)
                .min()
            {
                Some(max_parallelism) => super::querysharding::context_with_shard_fanout_limiter(
                    &ctx,
                    Arc::new(super::querysharding::ShardFanoutLimiter::new(
                        max_parallelism,
                    )),
                ),
                None => ctx,
            }
        };
        let handler = self.middleware.wrap(self.terminal.clone());
        let response = handler.do_req(&ctx, &decoded)?;
        let encode_start = std::time::Instant::now();
        let (content_type, body) = self
            .codec
            .encode_metrics_query_response(&CodecResponse::new(response), accept)?;
        let encode_elapsed = match &self.encode_timer {
            Some(timer) => timer(encode_start),
            None => encode_start.elapsed(),
        };
        let encode_nanos = i64::try_from(encode_elapsed.as_nanos()).unwrap_or(i64::MAX);
        if let Some(stats) =
            ctx.value::<mimir_proto::statspb::SafeStats>(crate::v2::frontend::stats_key())
        {
            stats.add_encode_time(encode_nanos);
        }
        let mut resp = http::Response::builder()
            .status(http::StatusCode::OK)
            .header(http::header::CONTENT_TYPE, content_type)
            .body(body)
            .map_err(|err| MiddlewareError::internal(err.to_string()))?;
        resp.extensions_mut()
            .insert(crate::transport::StreamingResponse);
        Ok(resp)
    }
}

struct HttpMetricsHandler {
    codec: Codec,
    downstream: Arc<dyn RoundTripper>,
}

impl MetricsQueryHandler for HttpMetricsHandler {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        let tenant_ids = tenant_ids(ctx)?;
        let user_id = tenant_ids.join("|");
        let mut codec_ctx = CodecContext::default().with_user_id(user_id);
        if let Some(level) = &ctx.read_consistency {
            codec_ctx = codec_ctx.with_read_consistency(level.clone());
        }
        if let Some(delay) = ctx.read_consistency_max_delay.filter(|d| !d.is_zero()) {
            codec_ctx = codec_ctx.with_read_consistency_max_delay(delay);
        }
        let headers = req
            .get_options()
            .propagated_headers
            .into_iter()
            .collect::<std::collections::HashMap<_, _>>();
        codec_ctx = codec_ctx.with_headers_to_propagate(headers);
        let mut request = self.codec.encode_metrics_query_request(&codec_ctx, req)?;
        if let Some(cancellation) = &ctx.cancellation {
            request.extensions_mut().insert(cancellation.clone());
        }
        if let Some(stats) =
            ctx.value::<mimir_proto::statspb::SafeStats>(crate::v2::frontend::stats_key())
        {
            request.extensions_mut().insert((*stats).clone());
        }
        if let Some(trace) = ctx.value::<mimir_common::tracing::TraceContext>(TRACE_CONTEXT_KEY) {
            request.extensions_mut().insert((*trace).clone());
        }
        if let Some(props) =
            ctx.value::<mimir_common::tracing::PropagatorSet>(PROPAGATORS_CONTEXT_KEY)
        {
            request.extensions_mut().insert((*props).clone());
        }
        if let Some(policies) = ctx.value::<crate::labelaccess::LabelPolicySet>(
            crate::labelaccess::LABEL_POLICY_CONTEXT_KEY,
        ) {
            if !policies.is_empty() {
                crate::labelaccess::inject_label_matchers_http(request.headers_mut(), &policies)
                    .map_err(MiddlewareError::internal)?;
            }
        }
        let response = self.downstream.round_trip(&request)?;
        super::codec::decode_metrics_query_response(
            response.status().as_u16(),
            response.headers(),
            response.body(),
        )
    }
}

fn new_query_blocker(
    blocked: BlockedQueriesFn,
    counter: Option<prometheus::IntCounterVec>,
) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(QueryBlockerMiddleware {
            blocked: blocked.clone(),
            counter: counter.clone(),
            next,
        })
    })))
}

struct QueryBlockerMiddleware {
    counter: Option<prometheus::IntCounterVec>,
    blocked: BlockedQueriesFn,
    next: Arc<dyn MetricsQueryHandler>,
}

impl MetricsQueryHandler for QueryBlockerMiddleware {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        let Ok(tenants) = tenant_ids(ctx) else {
            return self.next.do_req(ctx, req);
        };
        let kind = match req {
            MetricsQueryRequest::Range(request) => QueryRequestKind::from(request),
            MetricsQueryRequest::Instant(request) => QueryRequestKind::from(request),
            MetricsQueryRequest::RemoteRead(request) => QueryRequestKind::RemoteRead {
                query: request.query.clone(),
                start_ms: request.start,
                end_ms: request.end,
            },
        };
        for tenant in tenants {
            let blocked = (self.blocked)(&tenant);
            let result = is_blocked(&blocked, &kind);
            if result.blocked {
                if let Some(counter) = &self.counter {
                    counter
                        .with_label_values(&[tenant.as_str(), "blocked"])
                        .inc();
                }
                return Err(MiddlewareError::from_api(super::roundtrip::APIError::new(
                    super::roundtrip::APIErrorType::BadData,
                    super::query_blocker::new_query_blocked_error(&result.reason).message,
                )));
            }
        }
        self.next.do_req(ctx, req)
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn new_block_internal_functions_middleware(names: Vec<String>) -> Arc<dyn MetricsQueryMiddleware> {
    let mut set = super::block_internal_functions::FunctionNamesSet::default();
    for name in names {
        set.add(name);
    }
    let set = Arc::new(set);
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(BlockInternalMiddleware {
            names: set.clone(),
            next,
        })
    })))
}

struct BlockInternalMiddleware {
    names: Arc<super::block_internal_functions::FunctionNamesSet>,
    next: Arc<dyn MetricsQueryHandler>,
}

impl MetricsQueryHandler for BlockInternalMiddleware {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        let expr = req.get_cloned_parsed_query()?;
        let mut forbidden = None;
        super::block_internal_functions::walk(&expr, &mut |node| {
            if let mimir_promql::Expr::Call(call) = node {
                if self.names.contains(&call.func.name) {
                    forbidden = Some(call.func.name.clone());
                    return true;
                }
            }
            false
        });
        if let Some(name) = forbidden {
            return Err(MiddlewareError::from_api(super::roundtrip::APIError::new(
                super::roundtrip::APIErrorType::BadData,
                format!("expression contains internal function '{name}' not permitted in queries"),
            )));
        }
        self.next.do_req(ctx, req)
    }
}

fn new_prom2_range_compat_middleware(limits: Arc<dyn Limits>) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(Prom2CompatMiddleware {
            limits: limits.clone(),
            next,
        })
    })))
}

struct Prom2CompatMiddleware {
    limits: Arc<dyn Limits>,
    next: Arc<dyn MetricsQueryHandler>,
}

impl super::prom2_range_compat::Prom2RangeCompatLimits for Prom2CompatMiddleware {
    fn prom2_range_compat(&self, tenant_id: &str) -> bool {
        self.limits.prom2_range_compat(tenant_id)
    }
}

impl MetricsQueryHandler for Prom2CompatMiddleware {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        let Ok(tenants) = tenant_ids(ctx) else {
            return self.next.do_req(ctx, req);
        };
        if let Some(expr) =
            super::prom2_range_compat::rewritten_expr(&tenants, self, || req.get_query())
        {
            self.next.do_req(ctx, &req.with_expr(expr)?)
        } else {
            self.next.do_req(ctx, req)
        }
    }
}

fn new_experimental_features_middleware(
    limits: Arc<dyn Limits>,
) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(ExperimentalFeaturesMiddleware {
            limits: limits.clone(),
            next,
        })
    })))
}

struct ExperimentalFeaturesMiddleware {
    limits: Arc<dyn Limits>,
    next: Arc<dyn MetricsQueryHandler>,
}

impl MetricsQueryHandler for ExperimentalFeaturesMiddleware {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        let tenants = tenant_ids(ctx).unwrap_or_default();
        if tenants.is_empty() {
            return Err(MiddlewareError::bad_data("no org id"));
        }
        let mut all_functions_enabled = true;
        let mut all_fill_enabled = true;
        for tenant in &tenants {
            if self
                .limits
                .enabled_promql_experimental_functions(tenant)
                .first()
                .map(String::as_str)
                != Some(super::experimental_features::ALL_EXPERIMENTAL_FEATURES)
            {
                all_functions_enabled = false;
            }
            if self
                .limits
                .enabled_promql_binop_fill_modifiers(tenant)
                .first()
                .map(String::as_str)
                != Some(super::experimental_features::ALL_EXPERIMENTAL_FEATURES)
            {
                all_fill_enabled = false;
            }
        }
        if all_functions_enabled && all_fill_enabled {
            return self.next.do_req(ctx, req);
        }
        let expr = req.get_cloned_parsed_query()?;
        let features = super::experimental_features::contained_experimental_features(&expr);
        if features.is_empty() {
            return self.next.do_req(ctx, req);
        }
        for (feature, feature_type) in features {
            let enabled = match feature_type {
                super::experimental_features::ExperimentalFeatureType::Function
                | super::experimental_features::ExperimentalFeatureType::Aggregation => tenants
                    .iter()
                    .map(|tenant| self.limits.enabled_promql_experimental_functions(tenant))
                    .collect::<Vec<_>>(),
                super::experimental_features::ExperimentalFeatureType::BinopFillModifier => tenants
                    .iter()
                    .map(|tenant| self.limits.enabled_promql_binop_fill_modifiers(tenant))
                    .collect::<Vec<_>>(),
            };
            for enabled in enabled {
                if enabled.first().map(String::as_str)
                    == Some(super::experimental_features::ALL_EXPERIMENTAL_FEATURES)
                {
                    continue;
                }
                if !enabled.contains(&feature) {
                    let err = super::experimental_features::create_experimental_feature_error(
                        feature_type,
                        &feature,
                    );
                    return Err(MiddlewareError::from_api(super::roundtrip::APIError::new(
                        super::roundtrip::APIErrorType::BadData,
                        err.message,
                    )));
                }
            }
        }
        self.next.do_req(ctx, req)
    }
}

fn new_split_and_cache_middleware(
    memory_factory: Arc<InflightMemoryConsumptionTracker>,
    config: super::roundtrip::Config,
    codec: Codec,
    limits: Arc<dyn Limits>,
    cache: Option<Arc<dyn Cache>>,
    keys: Arc<dyn CacheKeyGenerator>,
) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(SplitAndCacheRoundTripper {
            memory_factory: memory_factory.clone(),
            config: config.clone(),
            codec: codec.clone(),
            limits: limits.clone(),
            cache: cache.clone(),
            keys: keys.clone(),
            next,
        })
    })))
}

struct SplitAndCacheRoundTripper {
    memory_factory: Arc<InflightMemoryConsumptionTracker>,
    config: super::roundtrip::Config,
    codec: Codec,
    limits: Arc<dyn Limits>,
    cache: Option<Arc<dyn Cache>>,
    keys: Arc<dyn CacheKeyGenerator>,
    next: Arc<dyn MetricsQueryHandler>,
}

struct SplitState {
    orig: MetricsQueryRequest,
    cache_key: String,
    cached_extents: Vec<CacheExtent>,
    cached_responses: Vec<results_cache::Response>,
    downstream_requests: Vec<MetricsQueryRequest>,
    downstream_responses: Vec<Response>,
}

impl MetricsQueryHandler for SplitAndCacheRoundTripper {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        let tenants = tenant_ids(ctx)?;
        let mut memory = SplitMemory::new(
            &self.memory_factory,
            self.limits.as_ref(),
            &tenants,
            req.get_query(),
        );
        let now_ms = now_ms();
        let max_cache_freshness = max_cache_freshness(self.limits.as_ref(), &tenants);
        let max_cache_time = now_ms - max_cache_freshness.as_millis() as i64;
        let cache_unaligned = tenants.iter().all(|tenant| {
            self.limits
                .results_cache_for_unaligned_query_enabled(tenant)
        });
        let ttl = smallest_positive_duration(
            &tenants
                .iter()
                .map(|tenant| self.limits.results_cache_ttl(tenant))
                .collect::<Vec<_>>(),
        );
        let ttl_ooo = smallest_positive_duration(
            &tenants
                .iter()
                .map(|tenant| {
                    self.limits
                        .results_cache_ttl_for_out_of_order_time_window(tenant)
                })
                .collect::<Vec<_>>(),
        );
        let ooo_window = tenants
            .iter()
            .map(|tenant| self.limits.out_of_order_time_window(tenant))
            .max()
            .unwrap_or_default();
        let cache_enabled = self.config.cache_results && !req.get_options().cache_disabled;

        let mut split_reqs = if self.config.split_queries_by_interval > Duration::ZERO {
            split_query_by_interval(req, self.config.split_queries_by_interval)?
        } else {
            vec![req.clone()]
        };
        let mut states = Vec::with_capacity(split_reqs.len());
        let mut keys = Vec::new();
        for split in split_reqs.drain(..) {
            let (cacheable, _) =
                results_cache::is_request_cachable(&split, max_cache_time, cache_unaligned);
            let cache_key = if cache_enabled && cacheable {
                let key = self.keys.query_request(ctx, &tenants.join("|"), &split);
                keys.push(key.clone());
                key
            } else {
                String::new()
            };
            states.push(SplitState {
                orig: split,
                cache_key,
                cached_extents: Vec::new(),
                cached_responses: Vec::new(),
                downstream_requests: Vec::new(),
                downstream_responses: Vec::new(),
            });
        }

        let fetched = self
            .cache
            .as_ref()
            .map(|cache| {
                let helper = SplitAndCacheMiddleware {
                    split_enabled: true,
                    cache_enabled: true,
                    split_interval: self.config.split_queries_by_interval,
                    cache_unaligned_requests: cache_unaligned,
                    max_cache_freshness,
                    cache_key_generator: DefaultCacheKeyGenerator::new(
                        self.config.split_queries_by_interval,
                        self.codec.lookback_delta,
                    ),
                    cache: Some(cache.clone()),
                    min_cache_extent_ms: DEFAULT_MIN_CACHE_EXTENT_MS,
                };
                block_on(helper.fetch_cache_extents_with_usage(
                    &tenants, &keys, now_ms, ttl, ttl_ooo, ooo_window,
                ))
            })
            .map(|fetched| {
                if let Some(details) = ctx.value::<super::querydetails::SharedQueryDetails>(
                    super::querydetails::QUERY_DETAILS_CONTEXT_KEY,
                ) {
                    if let Ok(mut details) = super::querydetails::details_lock(&details) {
                        details.results_cache_hit_bytes += fetched.used_bytes;
                        details.results_cache_hit_count += fetched.found_keys as i64;
                        details.results_cache_miss_count +=
                            keys.len().saturating_sub(fetched.found_keys) as i64;
                    }
                }
                fetched.extents
            })
            .unwrap_or_else(|| vec![Vec::new(); keys.len()]);

        let mut fetched_iter = fetched.into_iter();
        for state in &mut states {
            if !state.cache_key.is_empty() {
                let extents = fetched_iter.next().unwrap_or_default();
                if extents.is_empty() {
                    state.downstream_requests.push(state.orig.clone());
                    continue;
                }
                let (requests, responses) = results_cache::partition_cache_extents(
                    &state.orig,
                    &extents,
                    DEFAULT_MIN_CACHE_EXTENT_MS,
                    &PrometheusResponseExtractor,
                )
                .map_err(MiddlewareError::internal)?;
                state.downstream_requests = requests;
                for response in &responses {
                    memory.charge_cached(response.encoded_len() as u64)?;
                }
                state.cached_responses = responses;
                state.cached_extents = extents;
            } else {
                state.downstream_requests.push(state.orig.clone());
            }
        }

        let total: usize = states
            .iter()
            .map(|state| state.downstream_requests.len())
            .sum();
        let mut next_id = 1;
        for state in &mut states {
            for request in &mut state.downstream_requests {
                *request = with_id(request, next_id);
                *request = request.with_total_queries_hint(total as i32)?;
                next_id += 1;
            }
            state.downstream_responses =
                vec![Response::Prometheus(Default::default()); state.downstream_requests.len()];
        }
        if let Some(query_stats) =
            ctx.value::<mimir_proto::statspb::SafeStats>(crate::v2::frontend::stats_key())
        {
            query_stats.add_split_queries(total as u32);
        }

        let parallelism = tenants
            .iter()
            .map(|tenant| self.limits.max_query_parallelism(tenant))
            .filter(|limit| *limit > 0)
            .min()
            .unwrap_or(1);
        split_dispatch::execute(ctx, self.next.clone(), &mut states, parallelism, &memory)?;
        if total > 0 {
            if let Some(details) = ctx.value::<super::querydetails::SharedQueryDetails>(
                super::querydetails::QUERY_DETAILS_CONTEXT_KEY,
            ) {
                let miss_bytes: usize = states
                    .iter()
                    .flat_map(|state| &state.downstream_responses)
                    .map(|response| match response {
                        Response::Prometheus(response) => prost::Message::encoded_len(response),
                        _ => 0,
                    })
                    .sum();
                if let Ok(mut details) = super::querydetails::details_lock(&details) {
                    details.results_cache_miss_bytes += miss_bytes as i64;
                }
            }
        }

        if cache_enabled {
            let helper = SplitAndCacheMiddleware {
                split_enabled: true,
                cache_enabled: true,
                split_interval: self.config.split_queries_by_interval,
                cache_unaligned_requests: cache_unaligned,
                max_cache_freshness,
                cache_key_generator: DefaultCacheKeyGenerator::new(
                    self.config.split_queries_by_interval,
                    self.codec.lookback_delta,
                ),
                cache: self.cache.clone(),
                min_cache_extent_ms: DEFAULT_MIN_CACHE_EXTENT_MS,
            };
            for state in &mut states {
                if state.cache_key.is_empty() || state.downstream_requests.is_empty() {
                    continue;
                }
                let mut extents = std::mem::take(&mut state.cached_extents);
                for (index, downstream) in state.downstream_requests.iter().enumerate() {
                    let Response::Prometheus(response) = &mut state.downstream_responses[index]
                    else {
                        continue;
                    };
                    let no_store = response.headers.iter().any(|header| {
                        header
                            .name
                            .eq_ignore_ascii_case(results_cache::CACHE_CONTROL_HEADER)
                            && header
                                .values
                                .iter()
                                .any(|value| value == results_cache::NO_STORE_VALUE)
                    });
                    if no_store {
                        continue;
                    }
                    let trace_id = ctx
                        .value::<mimir_common::tracing::TraceContext>(TRACE_CONTEXT_KEY)
                        .and_then(|trace| trace.extract_trace_id())
                        .unwrap_or_default();
                    extents.push(CacheExtent::from_prometheus_response_without_headers(
                        downstream, response, now_ms, &trace_id,
                    ));
                }
                let trace_id = ctx
                    .value::<mimir_common::tracing::TraceContext>(TRACE_CONTEXT_KEY)
                    .and_then(|trace| trace.extract_trace_id())
                    .unwrap_or_default();
                if let Ok(merged) = results_cache::merge_cache_extents_for_request_with_trace(
                    &state.orig,
                    &PrometheusResponseExtractor,
                    extents,
                    &trace_id,
                ) {
                    if let Ok(filtered) = results_cache::filter_recent_cache_extents(
                        &state.orig,
                        max_cache_freshness,
                        &PrometheusResponseExtractor,
                        merged,
                    ) {
                        helper.store_cache_extents_owned(
                            &state.cache_key,
                            filtered,
                            now_ms,
                            ttl,
                            ttl_ooo,
                            ooo_window,
                        );
                    }
                }
            }
        }

        let mut responses = Vec::new();
        for state in states {
            responses.extend(
                state
                    .cached_responses
                    .into_iter()
                    .filter_map(cache_to_roundtrip),
            );
            responses.extend(state.downstream_responses);
        }
        super::codec::merge_responses_owned(responses)
    }
}

fn cache_to_roundtrip(response: results_cache::Response) -> Option<Response> {
    match response {
        results_cache::Response::Prometheus(response) => Some(Response::Prometheus(response)),
        results_cache::Response::Raw { .. } => None,
    }
}

fn with_id(request: &MetricsQueryRequest, id: i64) -> MetricsQueryRequest {
    match request {
        MetricsQueryRequest::Range(request) => {
            let mut request = request.clone();
            request.id = id;
            MetricsQueryRequest::Range(request)
        }
        MetricsQueryRequest::Instant(request) => {
            let mut request = request.clone();
            request.id = id;
            MetricsQueryRequest::Instant(request)
        }
        MetricsQueryRequest::RemoteRead(_) => request.clone(),
    }
}

fn smallest_positive_duration(values: &[Duration]) -> Duration {
    values
        .iter()
        .copied()
        .filter(|value| !value.is_zero())
        .min()
        .unwrap_or(Duration::ZERO)
}

fn max_cache_freshness(limits: &dyn Limits, tenants: &[String]) -> Duration {
    tenants
        .iter()
        .map(|tenant| limits.max_cache_freshness(tenant))
        .max()
        .unwrap_or(Duration::ZERO)
}

struct CacheLimiter {
    cache: Arc<dyn Cache>,
}

impl QueryLimiterCache for CacheLimiter {
    fn add(&self, key: &str, ttl: Duration) -> Result<(), mimir_cache::CacheError> {
        block_on(
            self.cache
                .add(&CacheContext::background(), key, Vec::new(), ttl),
        )
    }
}

fn build_labels_round_tripper(
    builder: &TripperwareBuilder,
    next: Arc<dyn RoundTripper>,
) -> Arc<dyn RoundTripper> {
    let codec = builder.codec.clone();
    let limits = builder.limits.clone();
    let mut next = next;
    if builder.config.cache_results {
        if let Some(cache) = builder.cache.clone() {
            let cache_keys = builder.cache_key_generator.clone();
            let next_for_cache = next.clone();
            let generic = GenericQueryCache::new(
                cache,
                move |request| cache_keys.label_values(request),
                {
                    let limits = limits.clone();
                    move |tenant: &str| limits.results_cache_ttl_for_labels_query(tenant)
                },
                move |request| {
                    let response = next_for_cache.round_trip(request).map_err(|err| {
                        super::results_cache::ApiError::new("internal", err.to_string())
                    })?;
                    Ok(generic_http_response(response))
                },
                "label_names_and_values",
                None,
            );
            if let Ok(generic) = generic {
                let generic = Arc::new(
                    generic.with_metrics(builder.metadata_metrics.as_ref().map(|m| m.0.clone())),
                );
                next = Arc::new(GenericCacheRoundTripper { cache: generic });
            }
        }
    }
    next = Arc::new(LabelsQueryOptimizerRoundTripper {
        inner: super::labels_query_optimizer::registered_labels_query_optimizer(
            codec.clone(),
            limits.clone(),
            next,
            builder.request_metrics.clone(),
        ),
    });
    build_validated_labels_round_tripper(next)
}

/// Go `NewLabelsQueryRequestValidationRoundTripper`: the downstream response passes through.
fn build_validated_labels_round_tripper(next: Arc<dyn RoundTripper>) -> Arc<dyn RoundTripper> {
    Arc::new(LabelsValidationRoundTripper {
        inner: LabelsQueryRequestValidationRoundTripper { next },
    })
}

fn build_cardinality_round_tripper(
    metrics: Option<ResultsCacheMetrics>,
    cache: Option<Arc<dyn Cache>>,
    keys: Arc<dyn CacheKeyGenerator>,
    limits: Arc<dyn Limits>,
    next: Arc<dyn RoundTripper>,
) -> Arc<dyn RoundTripper> {
    let mut next = next;
    if let Some(cache) = cache {
        let cache_keys = keys.clone();
        let next_for_cache = next.clone();
        if let Ok(generic) = GenericQueryCache::new(
            cache,
            move |request| cache_keys.label_values_cardinality(request),
            {
                let limits = limits.clone();
                move |tenant: &str| limits.results_cache_ttl_for_cardinality_query(tenant)
            },
            move |request| {
                let response = next_for_cache.round_trip(request).map_err(|err| {
                    super::results_cache::ApiError::new("internal", err.to_string())
                })?;
                Ok(generic_http_response(response))
            },
            "cardinality",
            None,
        ) {
            next = Arc::new(GenericCacheRoundTripper {
                cache: Arc::new(generic.with_metrics(metrics)),
            });
        }
    }
    Arc::new(CardinalityHttpRoundTripper {
        next: Arc::new(CardinalityValidationRoundTripper {
            inner: CardinalityQueryRequestValidationRoundTripper { next },
        }),
    })
}

struct LabelsQueryOptimizerRoundTripper {
    inner: super::labels_query_optimizer::LabelsQueryOptimizer,
}

impl RoundTripper for LabelsQueryOptimizerRoundTripper {
    fn round_trip(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        self.inner.round_trip(request)
    }
}

struct LabelsValidationRoundTripper {
    inner: LabelsQueryRequestValidationRoundTripper,
}

impl RoundTripper for LabelsValidationRoundTripper {
    fn round_trip(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        self.inner.round_trip(request)
    }
}

struct CardinalityValidationRoundTripper {
    inner: CardinalityQueryRequestValidationRoundTripper,
}

impl RoundTripper for CardinalityValidationRoundTripper {
    fn round_trip(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        self.inner.round_trip(request)
    }
}

struct GenericCacheRoundTripper {
    cache: Arc<GenericQueryCache<http::Request<Vec<u8>>>>,
}

impl RoundTripper for GenericCacheRoundTripper {
    fn round_trip(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        let tenants = tenant_ids_or_empty(request);
        let response = block_on(self.cache.round_trip(request, &tenants))
            .map_err(|err| MiddlewareError::internal(err.to_string()))?;
        Ok(generic_to_http_response(response))
    }
}

struct CardinalityHttpRoundTripper {
    next: Arc<dyn RoundTripper>,
}

impl RoundTripper for CardinalityHttpRoundTripper {
    fn round_trip(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        self.next.round_trip(request)
    }
}

fn active_series_round_tripper(
    request: &http::Request<Vec<u8>>,
    next: Arc<dyn RoundTripper>,
    limits: Arc<dyn Limits>,
    config: &super::roundtrip::Config,
) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
    let ctx = context_from_request(request);
    let middleware = ShardActiveSeriesMiddleware::new(
        next,
        config.active_series_max_shard_concurrency,
        config.active_series_framed_responses,
        limits,
    );
    middleware.round_trip(&ctx, request)
}

fn active_native_histogram_round_tripper(
    request: &http::Request<Vec<u8>>,
    next: Arc<dyn RoundTripper>,
    limits: Arc<dyn Limits>,
    config: &super::roundtrip::Config,
) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
    let ctx = context_from_request(request);
    let middleware = ShardActiveNativeHistogramMetricsMiddleware::new(
        next,
        config.active_series_max_shard_concurrency,
        limits,
    );
    middleware.round_trip(&ctx, request)
}

fn request_params(request: &http::Request<Vec<u8>>) -> BTreeMap<String, Vec<String>> {
    let mut values: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let content_type = request
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    if !request.body().is_empty() && content_type.starts_with("application/x-www-form-urlencoded") {
        for (key, value) in url::form_urlencoded::parse(request.body()) {
            values
                .entry(key.into_owned())
                .or_default()
                .push(value.into_owned());
        }
    }
    if let Some(query) = request.uri().query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            values
                .entry(key.into_owned())
                .or_default()
                .push(value.into_owned());
        }
    }
    values
}

fn generic_http_response(
    response: http::Response<Vec<u8>>,
) -> super::generic_query_cache::HttpResponse {
    let headers = response
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_string(), value.to_string()))
        })
        .collect();
    super::generic_query_cache::HttpResponse {
        status_code: i32::from(response.status().as_u16()),
        headers,
        body: response.into_body(),
    }
}

fn generic_to_http_response(
    response: super::generic_query_cache::HttpResponse,
) -> http::Response<Vec<u8>> {
    let mut builder = http::Response::builder().status(response.status_code as u16);
    for (name, value) in &response.headers {
        builder = builder.header(name.as_str(), value.as_str());
    }
    builder
        .body(response.body)
        .unwrap_or_else(|_| http::Response::new(Vec::new()))
}

pub fn block_on<F>(future: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(future))
        }
        Ok(_) => std::thread::scope(|scope| {
            let task = scope.spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map(|runtime| runtime.block_on(future))
            });
            match task.join() {
                Ok(Ok(value)) => value,
                Ok(Err(err)) => panic!("query-frontend runtime failed: {err}"),
                Err(_) => panic!("query-frontend runtime thread panicked"),
            }
        }),
        Err(_) => match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime.block_on(future),
            Err(err) => panic!("failed to build query-frontend runtime: {err}"),
        },
    }
}

pub fn new_tripperware(
    config: super::roundtrip::Config,
    limits: Arc<dyn Limits>,
    codec: Codec,
    cache: Option<Arc<dyn Cache>>,
) -> Tripperware {
    TripperwareBuilder::new(config, limits, codec)
        .with_cache(cache)
        .build()
}
#[cfg(test)]
mod prom2_compat_tests {
    use super::*;
    use crate::querymiddleware::roundtrip::{APIError, APIErrorType};

    #[test]
    fn downstream_timeout_is_not_a_query_rewrite_error() {
        for enabled in [false, true] {
            let limits = super::super::limits::MockLimits {
                prom2_range_compat: enabled,
                ..Default::default()
            };
            let timeout = APIError::new(APIErrorType::Timeout, "query timed out");
            let handler = new_prom2_range_compat_middleware(Arc::new(limits)).wrap(Arc::new({
                let timeout = timeout.clone();
                move |_: &Context, _: &MetricsQueryRequest| {
                    Err(MiddlewareError::from_api(timeout.clone()))
                }
            }));
            let ctx = Context::background().with_tenant("demo");
            let expr = mimir_promql::parse_expr("sum(rate(up[1m:1m]))").0.unwrap();
            for req in [
                MetricsQueryRequest::Range(Default::default()),
                MetricsQueryRequest::Instant(Default::default()),
            ] {
                let err = handler
                    .do_req(&ctx, &req.with_expr(expr.clone()).unwrap())
                    .unwrap_err();
                assert_eq!(err.api_error.as_ref(), Some(&timeout));
            }
        }
    }

    #[test]
    fn tripperware_propagates_read_consistency_max_delay_across_http_mqe_and_labels_optimizer() {
        use std::sync::Mutex;

        struct CaptureRt(Mutex<Vec<http::HeaderMap>>);
        impl RoundTripper for CaptureRt {
            fn round_trip(
                &self,
                request: &http::Request<Vec<u8>>,
            ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
                self.0.lock().unwrap().push(request.headers().clone());
                let body = if request.uri().path().contains("/labels") {
                    br#"{"status":"success","data":["__name__"]}"#.to_vec()
                } else {
                    br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec()
                };
                Ok(http::Response::builder()
                    .status(200)
                    .header("Content-Type", "application/json")
                    .body(body)
                    .unwrap())
            }
        }

        let hdr_name = super::super::codec::READ_CONSISTENCY_MAX_DELAY_HEADER;
        let codec = Codec::new(Duration::from_secs(300), "json".to_string(), &[]);

        // 1. HttpMetricsHandler table test matching Go time.ParseDuration + time.Duration.String().
        let cases: &[(&[u8], Option<&str>)] = &[
            (b"30s", Some("30s")),
            (b"1.5s", Some("1.5s")),
            (b"10us", Some("10µs")),
            ("10µs".as_bytes(), Some("10µs")),
            ("10μs".as_bytes(), Some("10µs")),
            (b"1m30.5s", Some("1m30.5s")),
            (b"9007199254740993ns", Some("2501h59m59.254740993s")),
            (b"0s", None),
            (b"-5s", None),
            (b"3000000h", None),
            (b"not-a-duration", None),
        ];
        for &(raw_bytes, expected) in cases {
            let captured = Arc::new(CaptureRt(Mutex::new(Vec::new())));
            let handler = HttpMetricsHandler {
                codec: codec.clone(),
                downstream: captured.clone(),
            };
            let mut req = http::Request::builder()
                .method("GET")
                .uri("/prometheus/api/v1/query?query=up&time=1000")
                .header(mimir_common::tenant::ORG_ID_HEADER_NAME, "tenant-a")
                .header(super::super::codec::READ_CONSISTENCY_HEADER, "eventual")
                .body(Vec::new())
                .unwrap();
            req.headers_mut()
                .insert(hdr_name, http::HeaderValue::from_bytes(raw_bytes).unwrap());
            let ctx = context_from_request(&req);
            let decoded = codec.decode_metrics_query_request(&req).unwrap();
            handler.do_req(&ctx, &decoded).unwrap();

            let headers = captured.0.lock().unwrap();
            assert_eq!(headers.len(), 1);
            assert_eq!(
                headers[0]
                    .get(super::super::codec::READ_CONSISTENCY_HEADER)
                    .and_then(|v| v.to_str().ok()),
                Some("eventual"),
                "HttpMetricsHandler must preserve X-Read-Consistency"
            );
            let got = headers[0]
                .get(hdr_name)
                .and_then(|v| std::str::from_utf8(v.as_bytes()).ok());
            assert_eq!(
                got,
                expected,
                "HttpMetricsHandler mismatch for input {:?}",
                String::from_utf8_lossy(raw_bytes)
            );
        }

        // 2. LabelsQueryOptimizer with rewritten matchers uses canonical codec header (no raw overwrite).
        struct OptEnabledLimits;
        impl super::super::limits::Limits for OptEnabledLimits {
            fn labels_query_optimizer_enabled(&self, _user_id: &str) -> bool {
                true
            }
        }
        for &(raw_bytes, expected) in &[
            (b"1.5s".as_slice(), Some("1.5s")),
            (b"10us".as_slice(), Some("10µs")),
            (b"0s".as_slice(), None),
            (b"invalid".as_slice(), None),
        ] {
            let captured = Arc::new(CaptureRt(Mutex::new(Vec::new())));
            let metrics =
                Arc::new(super::super::labels_query_optimizer::LabelsOptimizerMetrics::default());
            let optimizer = super::super::labels_query_optimizer::new_labels_query_optimizer(
                Arc::new(OptEnabledLimits),
                captured.clone(),
                Arc::clone(&metrics),
            );
            // Redundant foo=~".*" matcher forces optimize_labels_request_matchers to rewrite & re-encode.
            let mut req = http::Request::builder()
                .method("GET")
                .uri("/prometheus/api/v1/labels?match[]=%7Bjob%3D%22a%22%2Cfoo%3D~%22.*%22%7D&start=100&end=200")
                .header(mimir_common::tenant::ORG_ID_HEADER_NAME, "tenant-a")
                .header(super::super::codec::READ_CONSISTENCY_HEADER, "eventual")
                .body(Vec::new())
                .unwrap();
            req.headers_mut()
                .insert(hdr_name, http::HeaderValue::from_bytes(raw_bytes).unwrap());
            let _ = optimizer.round_trip(&req).unwrap();
            assert_eq!(
                metrics.rewritten.load(std::sync::atomic::Ordering::Relaxed),
                1
            );

            let headers = captured.0.lock().unwrap();
            assert_eq!(headers.len(), 1);
            assert_eq!(
                headers[0]
                    .get(super::super::codec::READ_CONSISTENCY_HEADER)
                    .and_then(|v| v.to_str().ok()),
                Some("eventual"),
                "LabelsQueryOptimizer must preserve X-Read-Consistency"
            );
            let got = headers[0]
                .get(hdr_name)
                .and_then(|v| std::str::from_utf8(v.as_bytes()).ok());
            assert_eq!(
                got,
                expected,
                "LabelsQueryOptimizer mismatch for input {:?}",
                String::from_utf8_lossy(raw_bytes)
            );
        }

        // 3. MQE EngineQueryRequestRoundTripperHandler remote execution path captures canonical header.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        type CapturedMqeHeaders = Arc<Mutex<Vec<(Option<String>, Option<String>)>>>;
        let seen_mqe_headers: CapturedMqeHeaders = Arc::new(Mutex::new(Vec::new()));
        struct CaptureProtobufFrontend {
            seen: CapturedMqeHeaders,
        }
        #[async_trait::async_trait]
        impl crate::v2::remoteexec::ProtobufFrontend for CaptureProtobufFrontend {
            async fn do_protobuf_request(
                &self,
                ctx: &crate::v2::frontend::RequestContext,
                _request: mimir_proto::querierpb::EvaluateQueryRequest,
                _min_t: std::time::SystemTime,
                _max_t: std::time::SystemTime,
            ) -> Result<
                Arc<dyn crate::v2::remoteexec::ResponseStream>,
                crate::v2::frontend::FrontendError,
            > {
                let headers = ctx.headers_to_propagate();
                let level = headers
                    .get(super::super::codec::READ_CONSISTENCY_HEADER)
                    .and_then(|v| v.first())
                    .cloned();
                let val = headers
                    .get(super::super::codec::READ_CONSISTENCY_MAX_DELAY_HEADER)
                    .and_then(|v| v.first())
                    .cloned();
                self.seen.lock().unwrap().push((level, val));
                Err(crate::v2::frontend::FrontendError::Api(
                    crate::v2::frontend::ApiError::new(
                        crate::v2::frontend::ApiErrorKind::Internal,
                        "captured",
                    ),
                ))
            }
        }

        let mut planner = mimir_streamingpromql::engine::QueryPlanner::try_new(
            mimir_streamingpromql::EngineOptions::default(),
        )
        .unwrap();
        planner.set_query_plan_version_provider(Arc::new(
            mimir_streamingpromql::planning::passes::maximum_supported_version_query_plan_version_provider(),
        ));
        planner.register_query_plan_optimization_pass(Arc::new(
            mimir_streamingpromql::optimize::plan::remoteexec::OptimizationPass::new(),
        ));
        let engine = mimir_streamingpromql::Engine::new_with_planner(
            mimir_streamingpromql::EngineOptions::default(),
            mimir_streamingpromql::QueryLimits::default(),
            planner,
        )
        .unwrap();
        crate::v2::remoteexec::register_remote_execution_materializers(
            &engine,
            Arc::new(CaptureProtobufFrontend {
                seen: Arc::clone(&seen_mqe_headers),
            }),
            crate::v2::Config::default(),
            rt.handle().clone(),
        )
        .unwrap();
        let mqe_handler = super::super::engine::EngineQueryRequestRoundTripperHandler::new(
            engine,
            codec.clone(),
            false,
            rt.handle().clone(),
        );
        for &(raw_bytes, expected) in &[
            (b"1.5s".as_slice(), Some("1.5s")),
            (b"10us".as_slice(), Some("10µs")),
            (b"0s".as_slice(), None),
        ] {
            let mut req = http::Request::builder()
                .method("GET")
                .uri("/prometheus/api/v1/query?query=up&time=1000")
                .header(mimir_common::tenant::ORG_ID_HEADER_NAME, "tenant-a")
                .header(super::super::codec::READ_CONSISTENCY_HEADER, "eventual")
                .body(Vec::new())
                .unwrap();
            req.headers_mut()
                .insert(hdr_name, http::HeaderValue::from_bytes(raw_bytes).unwrap());
            let ctx = context_from_request(&req);
            let decoded = codec.decode_metrics_query_request(&req).unwrap();
            let _ = mqe_handler.do_req(&ctx, &decoded);
            let seen = seen_mqe_headers.lock().unwrap();
            assert!(!seen.is_empty(), "MQE remote execution path must run");
            let (level, delay) = seen.last().cloned().unwrap();
            assert_eq!(
                level.as_deref(),
                Some("eventual"),
                "MQE remote execution must preserve X-Read-Consistency"
            );
            assert_eq!(
                delay.as_deref(),
                expected,
                "MQE remote execution mismatch for {:?}",
                String::from_utf8_lossy(raw_bytes)
            );
        }
        assert_eq!(seen_mqe_headers.lock().unwrap().len(), 3);
    }
}
