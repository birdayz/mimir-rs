//! Query-frontend middleware metrics exposed on the query path.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/stats.go,
//! retry.go, step_align.go, labels_query_optimizer.go and roundtrip.go.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use prometheus::core::{Collector, Desc};

use mimir_common::native_histogram::{
    HistogramOpts as NativeHistogramOpts, HistogramVec as NativeHistogramVec,
};
use mimir_promql::extract_selectors;
use mimir_tsdb::matcher::MatchType;
use prometheus::{Counter, CounterVec, Histogram, HistogramOpts, HistogramVec, Opts, Registry};

use super::roundtrip::{query_type_for_path, MetricsQueryRequest};

/// Prometheus collectors created by the query-frontend middleware chain.
pub struct QueryMiddlewareMetrics {
    pub queries_total: CounterVec,
    activity: TenantActivity,
    pub regexp_matchers: Counter,
    pub regexp_matchers_optimized: Counter,
    pub queries_consistency: CounterVec,
    pub query_expression_bytes: NativeHistogramVec,
    pub middleware_duration: HistogramVec,
    pub retries: Histogram,
    pub non_step_aligned: Counter,
    pub non_step_aligned_adjusted: CounterVec,
    pub labels_optimizer_total: Counter,
    pub labels_optimizer_rewritten: Counter,
    pub labels_optimizer_failed: Counter,
}

impl QueryMiddlewareMetrics {
    pub fn new(registry: &Registry) -> Self {
        let queries_total = CounterVec::new(
            Opts::new(
                "cortex_query_frontend_queries_total",
                "Total queries sent per tenant.",
            ),
            &["op", "user"],
        )
        .unwrap_or_else(|_| std::process::abort());
        let regexp_matchers = Counter::with_opts(Opts::new(
            "cortex_query_frontend_regexp_matchers_total",
            "Total number of regexp matchers",
        ))
        .unwrap_or_else(|_| std::process::abort());
        let regexp_matchers_optimized = Counter::with_opts(Opts::new(
            "cortex_query_frontend_regexp_matchers_optimized_total",
            "Total number of optimized regexp matchers",
        ))
        .unwrap_or_else(|_| std::process::abort());
        let queries_consistency = CounterVec::new(
            Opts::new(
                "cortex_query_frontend_queries_consistency_total",
                "Total number of queries that explicitly request a level of consistency.",
            ),
            &["user", "consistency"],
        )
        .unwrap_or_else(|_| std::process::abort());
        let query_expression_bytes = NativeHistogramVec::new(
            NativeHistogramOpts::new(
                "cortex_query_frontend_queries_expression_bytes",
                "Histogram of the length of query expressions requested.",
            )
            .native(1.4, 100, Duration::from_secs(3600)),
            &["user"],
        )
        .unwrap_or_else(|_| std::process::abort());
        let middleware_duration = HistogramVec::new(
            HistogramOpts::new(
                "cortex_frontend_query_range_duration_seconds",
                "Total time spent in seconds doing query range requests.",
            ),
            &["method", "status_code"],
        )
        .unwrap_or_else(|_| std::process::abort());
        let retries = Histogram::with_opts(
            HistogramOpts::new(
                "cortex_query_frontend_retries",
                "Number of times a request is retried.",
            )
            .buckets(vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0]),
        )
        .unwrap_or_else(|_| std::process::abort());
        let non_step_aligned = Counter::with_opts(Opts::new(
            "cortex_query_frontend_non_step_aligned_queries_total",
            "Total queries sent that are not step aligned.",
        ))
        .unwrap_or_else(|_| std::process::abort());
        let non_step_aligned_adjusted = CounterVec::new(
            Opts::new(
                "cortex_query_frontend_non_step_aligned_queries_adjusted_total",
                "Number of queries whose start or end times have been adjusted to be step-aligned.",
            ),
            &["user"],
        )
        .unwrap_or_else(|_| std::process::abort());
        let labels_optimizer_total = Counter::with_opts(Opts::new(
            "cortex_query_frontend_labels_optimizer_queries_total",
            "Total number of label API requests processed by the optimizer when enabled.",
        ))
        .unwrap_or_else(|_| std::process::abort());
        let labels_optimizer_rewritten = Counter::with_opts(Opts::new(
            "cortex_query_frontend_labels_optimizer_queries_rewritten_total",
            "Total number of label API requests that have been optimized.",
        ))
        .unwrap_or_else(|_| std::process::abort());
        let labels_optimizer_failed = Counter::with_opts(Opts::new(
            "cortex_query_frontend_labels_optimizer_queries_failed_total",
            "Total number of label API requests that failed to get optimized.",
        ))
        .unwrap_or_else(|_| std::process::abort());

        let activity = TenantActivity::new(queries_total.clone());
        let _ = registry.register(Box::new(activity.clone()));
        let _ = registry.register(Box::new(regexp_matchers.clone()));
        let _ = registry.register(Box::new(regexp_matchers_optimized.clone()));
        let _ = registry.register(Box::new(queries_consistency.clone()));
        let _ = registry.register(Box::new(query_expression_bytes.clone()));
        let _ = registry.register(Box::new(middleware_duration.clone()));
        let _ = registry.register(Box::new(retries.clone()));
        let _ = registry.register(Box::new(non_step_aligned.clone()));
        let _ = registry.register(Box::new(non_step_aligned_adjusted.clone()));
        let _ = registry.register(Box::new(labels_optimizer_total.clone()));
        let _ = registry.register(Box::new(labels_optimizer_rewritten.clone()));
        let _ = registry.register(Box::new(labels_optimizer_failed.clone()));

        Self {
            activity,
            queries_total,
            regexp_matchers,
            regexp_matchers_optimized,
            queries_consistency,
            query_expression_bytes,
            middleware_duration,
            retries,
            non_step_aligned,
            non_step_aligned_adjusted,
            labels_optimizer_total,
            labels_optimizer_rewritten,
            labels_optimizer_failed,
        }
    }

    pub fn track_request(&self, path: &str, tenant: &str) {
        if tenant.is_empty() {
            return;
        }
        self.activity
            .record(query_type_for_path(path), tenant, Instant::now());
    }

    pub fn track_metrics_query(&self, request: &MetricsQueryRequest, tenant: &str) {
        if tenant.is_empty() {
            return;
        }
        self.query_expression_bytes
            .with_label_values(&[tenant])
            .observe(request.get_query().len() as f64);
        if let Ok(expr) = request.get_cloned_parsed_query() {
            for selector in extract_selectors(&expr) {
                for matcher in selector {
                    if matcher.match_type != MatchType::RegexMatch
                        && matcher.match_type != MatchType::RegexNotMatch
                    {
                        continue;
                    }
                    self.regexp_matchers.inc();
                    if matcher.is_regex_optimized() {
                        self.regexp_matchers_optimized.inc();
                    }
                }
            }
        }
        if request.get_step() > 0
            && (request.get_start() % request.get_step() != 0
                || request.get_end() % request.get_step() != 0)
        {
            self.non_step_aligned.inc();
        }
    }

    pub fn retry_observer(&self) -> Arc<dyn super::retry::RetryObserver> {
        Arc::new(RetryHistogram(self.retries.clone()))
    }
}

const CLEANUP_INTERVAL: Duration = Duration::from_secs(3 * 60);
const IDLE_TIMEOUT: Duration = Duration::from_secs(15 * 60);

#[derive(Clone)]
struct TenantActivity {
    queries: CounterVec,
    epoch: Instant,
    state: Arc<RwLock<ActivityState>>,
}

struct ActivityState {
    last_tick: Instant,
    users: HashMap<String, AtomicU64>,
}

impl TenantActivity {
    fn new(queries: CounterVec) -> Self {
        let epoch = Instant::now();
        Self {
            queries,
            epoch,
            state: Arc::new(RwLock::new(ActivityState {
                last_tick: epoch,
                users: HashMap::new(),
            })),
        }
    }

    fn record(&self, op: &str, tenant: &str, now: Instant) {
        let ts = self.timestamp(now);
        {
            let state = self.state.read();
            if now.saturating_duration_since(state.last_tick) < CLEANUP_INTERVAL {
                if let Some(last_seen) = state.users.get(tenant) {
                    last_seen.fetch_max(ts, Ordering::Relaxed);
                    self.queries.with_label_values(&[op, tenant]).inc();
                    return;
                }
            }
        }
        let mut state = self.state.write();
        self.expire(&mut state, now);
        state
            .users
            .entry(tenant.to_owned())
            .or_default()
            .fetch_max(ts, Ordering::Relaxed);
        self.queries.with_label_values(&[op, tenant]).inc();
    }

    fn timestamp(&self, now: Instant) -> u64 {
        u64::try_from(now.saturating_duration_since(self.epoch).as_nanos()).unwrap_or(u64::MAX)
    }

    // Apply elapsed cleanup ticks before every scrape or update. This also works
    // when the synchronous HTTP frontend is used outside a Tokio runtime.
    fn expire(&self, state: &mut ActivityState, now: Instant) {
        use super::roundtrip::*;
        let ticks =
            now.saturating_duration_since(state.last_tick).as_secs() / CLEANUP_INTERVAL.as_secs();
        if ticks == 0 {
            return;
        }
        state.last_tick += Duration::from_secs(ticks * CLEANUP_INTERVAL.as_secs());
        let tick = self.timestamp(state.last_tick);
        state.users.retain(|tenant, last_seen| {
            if tick.saturating_sub(*last_seen.get_mut()) < IDLE_TIMEOUT.as_nanos() as u64 {
                return true;
            }
            for op in [
                QUERY_TYPE_RANGE,
                QUERY_TYPE_INSTANT,
                QUERY_TYPE_REMOTE_READ,
                QUERY_TYPE_CARDINALITY,
                QUERY_TYPE_ACTIVE_SERIES,
                QUERY_TYPE_ACTIVE_NATIVE_HISTOGRAM_METRICS,
                QUERY_TYPE_LABELS,
                QUERY_TYPE_OTHER,
            ] {
                let _ = self.queries.remove_label_values(&[op, tenant]);
            }
            false
        });
    }

    fn collect_at(&self, now: Instant) -> Vec<prometheus::proto::MetricFamily> {
        self.expire(&mut self.state.write(), now);
        self.queries.collect()
    }
}

impl Collector for TenantActivity {
    fn desc(&self) -> Vec<&Desc> {
        self.queries.desc()
    }
    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.collect_at(Instant::now())
    }
}

struct RetryHistogram(Histogram);

impl super::retry::RetryObserver for RetryHistogram {
    fn observe(&self, retries: f64) {
        self.0.observe(retries);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_query_counts_expire_on_the_next_cleanup_tick() {
        let metrics = QueryMiddlewareMetrics::new(&Registry::new());
        let activity = &metrics.activity;
        let start = activity.epoch;
        let minute = Duration::from_secs(60);
        activity.record("query", "a|b", start + minute);
        activity.record("query_range", "a|b", start + minute);
        activity.record("query", "c", start + 14 * minute);
        assert_eq!(
            activity.collect_at(start + 17 * minute)[0]
                .get_metric()
                .len(),
            3
        );
        let families = activity.collect_at(start + 19 * minute);
        let remaining = families[0].get_metric();
        assert_eq!(remaining.len(), 1);
        assert!(remaining[0]
            .get_label()
            .iter()
            .any(|l| l.get_name() == "user" && l.get_value() == "c"));
        activity.record("query", "a|b", start + 20 * minute);
        assert_eq!(
            metrics
                .queries_total
                .with_label_values(&["query", "a|b"])
                .get(),
            1.0
        );
    }
}
