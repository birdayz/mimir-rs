//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/metrics.go.

use mimir_common::native_histogram::{HistogramOpts, HistogramVec};
use prometheus::{Counter, CounterVec, Opts, Registry};

pub const NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE: &str = "unaligned-time-range";
pub const NOT_CACHABLE_REASON_TOO_NEW: &str = "too-new";
pub const NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE: &str = "has-modifiers";

fn register<C: prometheus::core::Collector + Clone + 'static>(
    registry: Option<&Registry>,
    collector: C,
) -> prometheus::Result<C> {
    if let Some(registry) = registry {
        registry.register(Box::new(collector.clone()))?;
    }
    Ok(collector)
}

/// Go `NewQueryResultCacheSkippedCounter`.
pub fn new_query_result_cache_skipped_counter(
    registry: Option<&Registry>,
) -> prometheus::Result<CounterVec> {
    let counter = register(
        registry,
        CounterVec::new(
            Opts::new(
                "cortex_frontend_query_result_cache_skipped_total",
                "Total number of times a query was not cacheable. This metric is tracked for each request when time-splitting is running inside MQE, and for each partial query otherwise.",
            ),
            &["reason"],
        )?,
    )?;
    for reason in [
        NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE,
        NOT_CACHABLE_REASON_TOO_NEW,
        NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE,
    ] {
        counter.with_label_values(&[reason]);
    }
    Ok(counter)
}

/// Go `NewQueryResultCacheAttemptedCounter`.
pub fn new_query_result_cache_attempted_counter(
    registry: Option<&Registry>,
) -> prometheus::Result<Counter> {
    register(
        registry,
        Counter::new(
            "cortex_frontend_query_result_cache_attempted_total",
            "Total number of queries that were attempted to be fetched from cache. This metric is tracked for each request when time-splitting is running inside MQE, and for each partial query otherwise.",
        )?,
    )
}

/// Go `NewSplitQueriesCounter`.
pub fn new_split_queries_counter(registry: Option<&Registry>) -> prometheus::Result<Counter> {
    register(
        registry,
        Counter::new(
            "cortex_frontend_split_queries_total",
            "Total number of underlying query requests after the split by interval is applied.",
        )?,
    )
}

/// Go `NewSplitRequestsCounter`.
pub fn new_split_requests_counter(registry: Option<&Registry>) -> prometheus::Result<Counter> {
    register(
        registry,
        Counter::new(
            "cortex_frontend_split_requests_total",
            r#"Total number of query requests where splitting was applied. This metric is only tracked when time-splitting is running inside MQE. Use cortex_frontend_query_range_duration_seconds{method="split_by_interval_and_results_cache"} when not running inside MQE."#,
        )?,
    )
}

/// Go `ResultsCacheMetrics`.
#[derive(Clone)]
pub struct ResultsCacheMetrics {
    pub cache_requests: Counter,
    pub cache_hits: Counter,
    pub used_extents: Counter,
    pub evaluated_extents: Counter,
    pub unconsumed_series_read: HistogramVec,
}

impl ResultsCacheMetrics {
    /// Go `NewResultsCacheMetrics(requestType, reg)`.
    pub fn new(request_type: &str, registry: Option<&Registry>) -> prometheus::Result<Self> {
        let counter = |name: &str, help: &str| -> prometheus::Result<Counter> {
            register(
                registry,
                Counter::with_opts(
                    Opts::new(name, help).const_label("request_type", request_type),
                )?,
            )
        };
        Ok(Self {
            cache_requests: counter(
                "cortex_frontend_query_result_cache_requests_total",
                "Total number of requests (or partial requests) looked up in the results cache.",
            )?,
            cache_hits: counter(
                "cortex_frontend_query_result_cache_hits_total",
                "Total number of requests (or partial requests) fetched from the results cache.",
            )?,
            used_extents: counter(
                "cortex_frontend_query_result_cache_used_extents_total",
                "Total number of extents used from the results cache. Only emitted if running caching inside MQE is enabled.",
            )?,
            evaluated_extents: counter(
                "cortex_frontend_query_result_cache_evaluated_extents_total",
                "Total number of freshly evaluated extents. Only emitted if running caching inside MQE is enabled.",
            )?,
            unconsumed_series_read: register(
                registry,
                HistogramVec::new(
                    HistogramOpts::new(
                        "cortex_frontend_query_result_cache_unconsumed_series_read",
                        "Number of series per query that were read and cached despite not being consumed by the query, because the query stopped reading before all series were read. Only emitted if running caching inside MQE is enabled.",
                    )
                    .const_label("request_type", request_type)
                    .native(1.1, 0, std::time::Duration::ZERO),
                    &[],
                )?,
            )?,
        })
    }
}
