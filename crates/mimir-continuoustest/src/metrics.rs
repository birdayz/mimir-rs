//! Prometheus metrics shared by all continuous tests.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/metrics.go

use std::collections::HashMap;
use std::time::Duration;

use mimir_common::native_histogram::{HistogramOpts, HistogramVec as NativeHistogramVec};
use prometheus::{CounterVec, Gauge, HistogramVec, Opts, Registry};

fn register_counter_vec(
    reg: Option<&Registry>,
    name: &str,
    help: &str,
    const_labels: &HashMap<String, String>,
    labels: &[&str],
) -> CounterVec {
    let mut opts = Opts::new(name, help);
    for (k, v) in const_labels {
        opts = opts.const_label(k.clone(), v.clone());
    }
    let cv =
        CounterVec::new(opts, labels).unwrap_or_else(|_| unreachable!("static metric definition"));
    if let Some(reg) = reg {
        let _ = reg.register(Box::new(cv.clone()));
    }
    cv
}

fn register_histogram_vec(
    reg: Option<&Registry>,
    name: &str,
    help: &str,
    const_labels: &HashMap<String, String>,
    labels: &[&str],
) -> NativeHistogramVec {
    let opts = HistogramOpts::new(name, help)
        .native(1.1, 100, Duration::from_secs(3600))
        .const_labels(const_labels.clone());
    let hv = NativeHistogramVec::new(opts, labels)
        .unwrap_or_else(|_| unreachable!("static metric definition"));
    if let Some(reg) = reg {
        let _ = reg.register(Box::new(hv.clone()));
    }
    hv
}

fn register_gauge(reg: Option<&Registry>, name: &str, help: &str) -> Gauge {
    let g = Gauge::with_opts(Opts::new(name, help))
        .unwrap_or_else(|_| unreachable!("static metric definition"));
    if let Some(reg) = reg {
        let _ = reg.register(Box::new(g.clone()));
    }
    g
}

fn register_counter(reg: Option<&Registry>, name: &str, help: &str) -> prometheus::Counter {
    let c = prometheus::Counter::with_opts(Opts::new(name, help))
        .unwrap_or_else(|_| unreachable!("static metric definition"));
    if let Some(reg) = reg {
        let _ = reg.register(Box::new(c.clone()));
    }
    c
}

pub struct TestMetrics {
    pub writes_total: CounterVec,
    pub writes_failed_total: CounterVec,
    pub writes_latency: NativeHistogramVec,
    pub queries_total: CounterVec,
    pub queries_failed_total: CounterVec,
    pub queries_latency: NativeHistogramVec,
    pub query_result_checks_total: CounterVec,
    pub query_result_checks_failed_total: CounterVec,
}

impl TestMetrics {
    pub fn new(test_name: &str, reg: Option<&Registry>) -> Self {
        let mut const_labels = HashMap::new();
        const_labels.insert("test".to_string(), test_name.to_string());
        Self {
            writes_total: register_counter_vec(
                reg,
                "mimir_continuous_test_writes_total",
                "Total number of attempted write requests.",
                &const_labels,
                &["type"],
            ),
            writes_failed_total: register_counter_vec(
                reg,
                "mimir_continuous_test_writes_failed_total",
                "Total number of failed write requests.",
                &const_labels,
                &["status_code", "type"],
            ),
            writes_latency: register_histogram_vec(
                reg,
                "mimir_continuous_test_writes_request_duration_seconds",
                "Duration of the write requests.",
                &const_labels,
                &["type"],
            ),
            queries_total: register_counter_vec(
                reg,
                "mimir_continuous_test_queries_total",
                "Total number of attempted query requests.",
                &const_labels,
                &["type"],
            ),
            queries_failed_total: register_counter_vec(
                reg,
                "mimir_continuous_test_queries_failed_total",
                "Total number of failed query requests.",
                &const_labels,
                &["type"],
            ),
            queries_latency: register_histogram_vec(
                reg,
                "mimir_continuous_test_queries_request_duration_seconds",
                "Duration of the read requests.",
                &const_labels,
                &["type", "results_cache"],
            ),
            query_result_checks_total: register_counter_vec(
                reg,
                "mimir_continuous_test_query_result_checks_total",
                "Total number of query results checked for correctness.",
                &const_labels,
                &["type"],
            ),
            query_result_checks_failed_total: register_counter_vec(
                reg,
                "mimir_continuous_test_query_result_checks_failed_total",
                "Total number of query results failed when checking for correctness.",
                &const_labels,
                &["type"],
            ),
        }
    }

    pub fn initialize_counters_to_zero(&self, test_type: &str) {
        let _ = self.writes_total.with_label_values(&[test_type]);
        let _ = self.queries_total.with_label_values(&[test_type]);
        let _ = self.queries_failed_total.with_label_values(&[test_type]);
        let _ = self
            .query_result_checks_total
            .with_label_values(&[test_type]);
        let _ = self
            .query_result_checks_failed_total
            .with_label_values(&[test_type]);
    }
}

pub struct IngestStorageRecordTestMetrics {
    pub batches_processed_total: prometheus::Counter,
    pub batches_failed_total: prometheus::Counter,
    pub records_processed_total: CounterVec,
    pub metadata_processed_total: CounterVec,
    pub timeseries_processed_total: CounterVec,
    pub samples_processed_total: CounterVec,
    pub exemplars_processed_total: CounterVec,
    pub histograms_processed_total: CounterVec,
    pub avg_compression_ratio: Gauge,
    pub throughput_bytes: prometheus::Counter,
    pub records_with_growth: prometheus::Counter,
}

impl IngestStorageRecordTestMetrics {
    pub fn new(reg: Option<&Registry>) -> Self {
        let per_tenant = |name: &str, help: &str| {
            register_counter_vec(reg, name, help, &HashMap::new(), &["user"])
        };
        Self {
            batches_processed_total: register_counter(
                reg,
                "mimir_continuous_test_ingest_storage_batches_total",
                "Number of batches analyzed by the tool.",
            ),
            batches_failed_total: register_counter(
                reg,
                "mimir_continuous_test_ingest_storage_batches_failed_total",
                "Number of batches that failed the test.",
            ),
            records_processed_total: per_tenant(
                "mimir_continuous_test_ingest_storage_records_processed_total",
                "Number of records analyzed by the tool per tenant.",
            ),
            metadata_processed_total: per_tenant(
                "mimir_continuous_test_ingest_storage_metadata_processed_total",
                "Number of metadata analyzed by the tool per tenant.",
            ),
            timeseries_processed_total: per_tenant(
                "mimir_continuous_test_ingest_storage_timeseries_processed_total",
                "Number of timeseries analyzed by the tool per tenant.",
            ),
            samples_processed_total: per_tenant(
                "mimir_continuous_test_ingest_storage_samples_processed_total",
                "Number of samples analyzed by the tool per tenant.",
            ),
            exemplars_processed_total: per_tenant(
                "mimir_continuous_test_ingest_storage_exemplars_processed_total",
                "Number of exemplars analyzed by the tool per tenant.",
            ),
            histograms_processed_total: per_tenant(
                "mimir_continuous_test_ingest_storage_histograms_processed_total",
                "Number of histograms analyzed by the tool per tenant.",
            ),
            avg_compression_ratio: register_gauge(
                reg,
                "mimir_continuous_test_ingest_storage_avg_compression_ratio",
                "Gauge of the average compression ratio by batch of records.",
            ),
            throughput_bytes: register_counter(
                reg,
                "mimir_continuous_test_ingest_storage_v2_throughput_bytes_total",
                "The total number of bytes of v2 records generated.",
            ),
            records_with_growth: register_counter(
                reg,
                "mimir_continuous_test_ingest_storage_records_processed_with_v2_growth_total",
                "The number of records processed that were larger in the V2 format than they were in V1.",
            ),
        }
    }
}

pub fn classic_histogram_vec(
    reg: Option<&Registry>,
    name: &str,
    help: &str,
    labels: &[&str],
) -> HistogramVec {
    let hv = HistogramVec::new(prometheus::HistogramOpts::new(name, help), labels)
        .unwrap_or_else(|_| unreachable!("static metric definition"));
    if let Some(reg) = reg {
        let _ = reg.register(Box::new(hv.clone()));
    }
    hv
}
