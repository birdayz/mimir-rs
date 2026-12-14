//! Memcached client Prometheus metrics.
//!
//! Ported from github.com/grafana/dskit/cache/memcached_client_metrics.go.
//!
//! Metric names and labels are preserved verbatim. The Rust `prometheus`
//! crate does not expose native-histogram-only options, so the classic
//! buckets are registered; Go exposes native histograms in addition.

use std::collections::HashMap;

use prometheus::{
    Counter, CounterVec, Gauge, Histogram, HistogramOpts, HistogramVec, Opts, Registry,
};

pub const OP_ADD: &str = "add";
pub const OP_SET: &str = "set";
pub const OP_GET_MULTI: &str = "getmulti";
pub const OP_DELETE: &str = "delete";
pub const OP_DECREMENT: &str = "decrement";
pub const OP_INCREMENT: &str = "increment";
pub const OP_TOUCH: &str = "touch";
pub const OP_FLUSH: &str = "flushall";
pub const OP_COMPARE_AND_SWAP: &str = "compareswap";

pub const REASON_MAX_ITEM_SIZE: &str = "max-item-size";
pub const REASON_ASYNC_BUFFER_FULL: &str = "async-buffer-full";
pub const REASON_MALFORMED_KEY: &str = "malformed-key";
pub const REASON_INVALID_TTL: &str = "invalid-ttl";
pub const REASON_NOT_STORED: &str = "not-stored";
pub const REASON_CAS_CONFLICT: &str = "cas-conflict";
pub const REASON_CACHE_MISS: &str = "cache-miss";
pub const REASON_CONNECT_TIMEOUT: &str = "connect-timeout";
pub const REASON_TIMEOUT: &str = "request-timeout";
pub const REASON_SERVER_ERROR: &str = "server-error";
pub const REASON_NETWORK_ERROR: &str = "network-error";
pub const REASON_CANCELED: &str = "canceled";
pub const REASON_OTHER: &str = "other";

pub const LABEL_CACHE_NAME: &str = "name";
pub const LABEL_CACHE_BACKEND: &str = "backend";
pub const BACKEND_VALUE_MEMCACHED: &str = "memcached";
pub const CACHE_METRIC_NAME_PREFIX: &str = "cache_";
pub const GET_MULTI_METRIC_NAME_PREFIX: &str = "getmulti_";
pub const CLIENT_INFO_METRIC_NAME: &str = "client_info";

const DURATION_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1.0, 3.0, 6.0, 10.0,
];
const DATA_SIZE_BUCKETS: &[f64] = &[
    32.0,
    256.0,
    512.0,
    1024.0,
    32.0 * 1024.0,
    256.0 * 1024.0,
    512.0 * 1024.0,
    1024.0 * 1024.0,
    32.0 * 1024.0 * 1024.0,
    256.0 * 1024.0 * 1024.0,
    512.0 * 1024.0 * 1024.0,
];
const SERVERS_TOUCHED_BUCKETS: &[f64] = &[
    1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0,
];

/// Rust equivalent of a wrapped `prometheus.Registerer`: a registry plus an
/// accumulated metric-name prefix and constant labels.
#[derive(Clone)]
pub struct MetricsRegistry {
    registry: Registry,
    prefix: String,
    labels: HashMap<String, String>,
}

impl MetricsRegistry {
    pub fn new(registry: Registry) -> Self {
        Self {
            registry,
            prefix: String::new(),
            labels: HashMap::new(),
        }
    }

    pub fn wrap_with_prefix(&self, prefix: &str) -> Self {
        let mut out = self.clone();
        // Go: outer prefix + inner prefix + name.
        out.prefix = format!("{}{}", self.prefix, prefix);
        out
    }

    pub fn wrap_with<I, K, V>(&self, labels: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let mut out = self.clone();
        for (k, v) in labels {
            out.labels.insert(k.into(), v.into());
        }
        out
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub fn labels(&self) -> &HashMap<String, String> {
        &self.labels
    }

    fn opts(&self, name: &str, help: &str) -> Opts {
        let mut opts = Opts::new(format!("{}{}", self.prefix, name), help);
        if !self.labels.is_empty() {
            opts = opts.const_labels(self.labels.clone());
        }
        opts
    }

    fn histogram_opts(&self, name: &str, help: &str, buckets: &[f64]) -> HistogramOpts {
        let mut opts = HistogramOpts::new(format!("{}{}", self.prefix, name), help);
        opts.buckets = buckets.to_vec();
        if !self.labels.is_empty() {
            opts.common_opts = opts.common_opts.const_labels(self.labels.clone());
        }
        opts
    }

    pub fn register_counter(&self, name: &str, help: &str) -> Result<Counter, prometheus::Error> {
        let counter = Counter::with_opts(self.opts(name, help))?;
        self.registry.register(Box::new(counter.clone()))?;
        Ok(counter)
    }

    pub fn register_gauge(&self, name: &str, help: &str) -> Result<Gauge, prometheus::Error> {
        let gauge = Gauge::with_opts(self.opts(name, help))?;
        self.registry.register(Box::new(gauge.clone()))?;
        Ok(gauge)
    }

    pub fn register_counter_vec(
        &self,
        name: &str,
        help: &str,
        labels: &[&str],
    ) -> Result<CounterVec, prometheus::Error> {
        let vec = CounterVec::new(self.opts(name, help), labels)?;
        self.registry.register(Box::new(vec.clone()))?;
        Ok(vec)
    }

    pub fn register_histogram_vec(
        &self,
        name: &str,
        help: &str,
        buckets: &[f64],
        labels: &[&str],
    ) -> Result<HistogramVec, prometheus::Error> {
        let vec = HistogramVec::new(self.histogram_opts(name, help, buckets), labels)?;
        self.registry.register(Box::new(vec.clone()))?;
        Ok(vec)
    }

    pub fn register_gauge_vec(
        &self,
        name: &str,
        help: &str,
        labels: &[&str],
    ) -> Result<prometheus::GaugeVec, prometheus::Error> {
        let vec = prometheus::GaugeVec::new(self.opts(name, help), labels)?;
        self.registry.register(Box::new(vec.clone()))?;
        Ok(vec)
    }
}

/// Go `clientMetrics`.
#[derive(Clone)]
pub struct ClientMetrics {
    pub requests: Counter,
    pub hits: Counter,
    pub operations: CounterVec,
    pub failures: CounterVec,
    pub skipped: CounterVec,
    pub duration: HistogramVec,
    pub data_size: HistogramVec,
    pub skipped_data_size: HistogramVec,
    pub servers_touched: HistogramVec,
    op_set: Counter,
    op_get_multi: Counter,
    op_add: Counter,
    duration_set: Histogram,
    duration_get_multi: Histogram,
    duration_add: Histogram,
    data_size_set: Histogram,
    data_size_get_multi: Histogram,
    data_size_add: Histogram,
    skipped_set_async_full: Counter,
    skipped_set_max_size: Counter,
    skipped_data_size_set: Histogram,
    servers_touched_get_multi: Histogram,
}

impl ClientMetrics {
    pub(crate) fn inc_operation(&self, op: &str) {
        match op {
            OP_SET => self.op_set.inc(),
            OP_GET_MULTI => self.op_get_multi.inc(),
            OP_ADD => self.op_add.inc(),
            _ => {
                if let Ok(metric) = self.operations.get_metric_with_label_values(&[op]) {
                    metric.inc();
                }
            }
        }
    }

    pub(crate) fn observe_duration(&self, op: &str, secs: f64) {
        match op {
            OP_SET => self.duration_set.observe(secs),
            OP_GET_MULTI => self.duration_get_multi.observe(secs),
            OP_ADD => self.duration_add.observe(secs),
            _ => {
                if let Ok(metric) = self.duration.get_metric_with_label_values(&[op]) {
                    metric.observe(secs);
                }
            }
        }
    }

    pub(crate) fn observe_data_size(&self, op: &str, bytes: f64) {
        match op {
            OP_SET => self.data_size_set.observe(bytes),
            OP_GET_MULTI => self.data_size_get_multi.observe(bytes),
            OP_ADD => self.data_size_add.observe(bytes),
            _ => {
                if let Ok(metric) = self.data_size.get_metric_with_label_values(&[op]) {
                    metric.observe(bytes);
                }
            }
        }
    }

    pub(crate) fn inc_skipped(&self, op: &str, reason: &str) {
        match (op, reason) {
            (OP_SET, REASON_ASYNC_BUFFER_FULL) => self.skipped_set_async_full.inc(),
            (OP_SET, REASON_MAX_ITEM_SIZE) => self.skipped_set_max_size.inc(),
            _ => {
                if let Ok(metric) = self.skipped.get_metric_with_label_values(&[op, reason]) {
                    metric.inc();
                }
            }
        }
    }

    pub(crate) fn observe_skipped_data_size(&self, op: &str, bytes: f64) {
        match op {
            OP_SET => self.skipped_data_size_set.observe(bytes),
            _ => {
                if let Ok(metric) = self.skipped_data_size.get_metric_with_label_values(&[op]) {
                    metric.observe(bytes);
                }
            }
        }
    }

    pub(crate) fn observe_servers_touched(&self, op: &str, count: f64) {
        match op {
            OP_GET_MULTI => self.servers_touched_get_multi.observe(count),
            _ => {
                if let Ok(metric) = self.servers_touched.get_metric_with_label_values(&[op]) {
                    metric.observe(count);
                }
            }
        }
    }
}

fn touch_counter(vec: &CounterVec, labels: &[&str]) -> Result<(), prometheus::Error> {
    vec.get_metric_with_label_values(labels).map(|_| ())
}

fn touch_histogram(vec: &HistogramVec, labels: &[&str]) -> Result<(), prometheus::Error> {
    vec.get_metric_with_label_values(labels).map(|_| ())
}

pub fn new_client_metrics(reg: &MetricsRegistry) -> Result<ClientMetrics, prometheus::Error> {
    let requests =
        reg.register_counter("requests_total", "Total number of items requests to cache.")?;
    let hits = reg.register_counter(
        "hits_total",
        "Total number of items requests to the cache that were a hit.",
    )?;

    let operations = reg.register_counter_vec(
        "operations_total",
        "Total number of operations against cache.",
        &["operation"],
    )?;
    for op in [
        OP_GET_MULTI,
        OP_ADD,
        OP_SET,
        OP_DELETE,
        OP_INCREMENT,
        OP_DECREMENT,
        OP_TOUCH,
        OP_COMPARE_AND_SWAP,
        OP_FLUSH,
    ] {
        touch_counter(&operations, &[op])?;
    }

    let failures = reg.register_counter_vec(
        "operation_failures_total",
        "Total number of operations against cache that failed.",
        &["operation", "reason"],
    )?;
    for op in [
        OP_GET_MULTI,
        OP_ADD,
        OP_SET,
        OP_DELETE,
        OP_INCREMENT,
        OP_DECREMENT,
        OP_FLUSH,
        OP_TOUCH,
        OP_COMPARE_AND_SWAP,
    ] {
        for reason in [
            REASON_CONNECT_TIMEOUT,
            REASON_TIMEOUT,
            REASON_MALFORMED_KEY,
            REASON_INVALID_TTL,
            REASON_NOT_STORED,
            REASON_SERVER_ERROR,
            REASON_NETWORK_ERROR,
            REASON_CANCELED,
            REASON_OTHER,
        ] {
            touch_counter(&failures, &[op, reason])?;
        }
    }
    touch_counter(&failures, &[OP_TOUCH, REASON_CACHE_MISS])?;
    touch_counter(&failures, &[OP_COMPARE_AND_SWAP, REASON_CAS_CONFLICT])?;
    touch_counter(&failures, &[OP_COMPARE_AND_SWAP, REASON_CACHE_MISS])?;

    let skipped = reg.register_counter_vec(
        "operation_skipped_total",
        "Total number of operations against cache that have been skipped.",
        &["operation", "reason"],
    )?;
    touch_counter(&skipped, &[OP_GET_MULTI, REASON_MAX_ITEM_SIZE])?;
    touch_counter(&skipped, &[OP_ADD, REASON_MAX_ITEM_SIZE])?;
    touch_counter(&skipped, &[OP_SET, REASON_MAX_ITEM_SIZE])?;
    touch_counter(&skipped, &[OP_SET, REASON_ASYNC_BUFFER_FULL])?;

    let duration = reg.register_histogram_vec(
        "operation_duration_seconds",
        "Duration of operations against cache.",
        DURATION_BUCKETS,
        &["operation"],
    )?;
    for op in [
        OP_GET_MULTI,
        OP_ADD,
        OP_SET,
        OP_DELETE,
        OP_INCREMENT,
        OP_DECREMENT,
        OP_FLUSH,
        OP_TOUCH,
        OP_COMPARE_AND_SWAP,
    ] {
        touch_histogram(&duration, &[op])?;
    }

    let data_size = reg.register_histogram_vec(
        "operation_data_size_bytes",
        "Tracks the size of the data stored in and fetched from cache.",
        DATA_SIZE_BUCKETS,
        &["operation"],
    )?;
    for op in [OP_GET_MULTI, OP_ADD, OP_SET, OP_COMPARE_AND_SWAP] {
        touch_histogram(&data_size, &[op])?;
    }

    let skipped_data_size = reg.register_histogram_vec(
        "operation_skipped_data_size_bytes",
        "Tracks the size of data not stored in the cache because it exceeds the maximum size limit.",
        DATA_SIZE_BUCKETS,
        &["operation"],
    )?;
    for op in [OP_ADD, OP_SET, OP_COMPARE_AND_SWAP] {
        touch_histogram(&skipped_data_size, &[op])?;
    }

    let servers_touched = reg.register_histogram_vec(
        "operation_servers_touched",
        "The number of servers requests were made to during a batched operation.",
        SERVERS_TOUCHED_BUCKETS,
        &["operation"],
    )?;
    touch_histogram(&servers_touched, &[OP_GET_MULTI])?;

    Ok(ClientMetrics {
        op_set: operations.get_metric_with_label_values(&[OP_SET])?,
        op_get_multi: operations.get_metric_with_label_values(&[OP_GET_MULTI])?,
        op_add: operations.get_metric_with_label_values(&[OP_ADD])?,
        duration_set: duration.get_metric_with_label_values(&[OP_SET])?,
        duration_get_multi: duration.get_metric_with_label_values(&[OP_GET_MULTI])?,
        duration_add: duration.get_metric_with_label_values(&[OP_ADD])?,
        data_size_set: data_size.get_metric_with_label_values(&[OP_SET])?,
        data_size_get_multi: data_size.get_metric_with_label_values(&[OP_GET_MULTI])?,
        data_size_add: data_size.get_metric_with_label_values(&[OP_ADD])?,
        skipped_set_async_full: skipped
            .get_metric_with_label_values(&[OP_SET, REASON_ASYNC_BUFFER_FULL])?,
        skipped_set_max_size: skipped.get_metric_with_label_values(&[OP_SET, REASON_MAX_ITEM_SIZE])?,
        skipped_data_size_set: skipped_data_size.get_metric_with_label_values(&[OP_SET])?,
        servers_touched_get_multi: servers_touched.get_metric_with_label_values(&[OP_GET_MULTI])?,
        requests,
        hits,
        operations,
        failures,
        skipped,
        duration,
        data_size,
        skipped_data_size,
        servers_touched,
    })
}
