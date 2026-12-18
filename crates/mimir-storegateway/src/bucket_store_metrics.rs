//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_store_metrics.go

use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{Counter, CounterVec, Histogram, HistogramOpts, Opts, Registry};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_ring::kv::Registerer;

use crate::summary::{Summary, SummaryVec};

#[derive(Clone, Copy, Debug)]
pub enum Stage {
    FetchPostings,
    FetchSeries,
    FetchChunks,
    Merge,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FetchPostings => "fetch_postings",
            Self::FetchSeries => "fetch_series",
            Self::FetchChunks => "fetch_chunks",
            Self::Merge => "merge",
        }
    }
}

/// Go: BucketStoreMetrics.
pub struct BucketStoreMetrics {
    pub block_loads: Counter,
    pub block_load_failures: Counter,
    pub block_drops: Counter,
    pub block_drop_failures: Counter,
    pub block_discovery_latency: mimir_common::native_histogram::SingleHistogram,
    pub series_data_touched: SummaryVec,
    pub series_data_fetched: SummaryVec,
    pub series_data_size_touched: SummaryVec,
    pub series_data_size_fetched: SummaryVec,
    pub series_blocks_queried: SummaryVec,
    pub result_series_count: Summary,
    pub chunk_size_bytes: Histogram,
    pub chunk_size_estimate_type: CounterVec,
    pub queries_dropped: CounterVec,
    pub series_refetches: Counter,
    pub bucket_index_version_diff_seconds: mimir_common::native_histogram::SingleHistogram,
    pub streaming_series_request_duration_by_stage: prometheus::HistogramVec,
    pub streaming_series_batch_preloading_load_duration: Histogram,
    pub streaming_series_batch_preloading_wait_duration: Histogram,
    pub cached_postings_compressions: CounterVec,
    pub cached_postings_compression_errors: CounterVec,
    pub cached_postings_compression_time_seconds: CounterVec,
    pub cached_postings_original_size_bytes: Counter,
    pub cached_postings_compressed_size_bytes: Counter,
    pub series_hash_cache_requests: Counter,
    pub series_hash_cache_hits: Counter,
    pub series_fetch_duration: Histogram,
    pub postings_fetch_duration: Histogram,
    pub index_header_reader_metrics: Arc<mimir_storage::indexheader::ReaderPoolMetrics>,
}

fn register<T: prometheus::core::Collector + Clone + 'static>(
    metric: &T,
    registry: Option<&Registerer>,
) {
    if let Some(reg) = registry {
        let _ = reg.register(Box::new(metric.clone()));
    }
}

fn counter(name: &str, help: &str, registry: Option<&Registerer>) -> Counter {
    let c = Counter::with_opts(Opts::new(name, help)).unwrap_or_else(|_| {
        Counter::new(name, help).unwrap_or_else(|_| panic!("invalid metric {name}"))
    });
    register(&c, registry);
    c
}

fn histogram(
    name: &str,
    help: &str,
    buckets: Vec<f64>,
    registry: Option<&Registerer>,
) -> Histogram {
    let opts = HistogramOpts::new(name, help).buckets(buckets);
    let h = Histogram::with_opts(opts).unwrap_or_else(|_| {
        crate::must(
            Histogram::with_opts(HistogramOpts::new(name, help)),
            "histogram",
        )
    });
    register(&h, registry);
    h
}

fn native_histogram(
    name: &str,
    help: &str,
    registry: Option<&Registerer>,
) -> mimir_common::native_histogram::SingleHistogram {
    let h = mimir_common::native_histogram::SingleHistogram::new(
        mimir_common::native_histogram::HistogramOpts::new(name, help).native(
            1.1,
            100,
            Duration::from_secs(3600),
        ),
    )
    .unwrap_or_else(|_| panic!("invalid metric {name}"));
    register(&h, registry);
    h
}

fn counter_vec(
    name: &str,
    help: &str,
    labels: &[&str],
    registry: Option<&Registerer>,
) -> CounterVec {
    let c = CounterVec::new(Opts::new(name, help), labels)
        .unwrap_or_else(|_| panic!("invalid metric {name}"));
    register(&c, registry);
    c
}

fn summary(name: &str, help: &str, registry: Option<&Registerer>) -> Summary {
    let s = Summary::with_opts(Opts::new(name, help))
        .unwrap_or_else(|_| panic!("invalid metric {name}"));
    register(&s, registry);
    s
}

fn summary_vec(
    name: &str,
    help: &str,
    labels: &[&str],
    registry: Option<&Registerer>,
) -> SummaryVec {
    let s = SummaryVec::new(Opts::new(name, help), labels)
        .unwrap_or_else(|_| panic!("invalid metric {name}"));
    register(&s, registry);
    s
}

impl BucketStoreMetrics {
    /// Go: NewBucketStoreMetrics. `reg` is Mimir's registerer: index-header
    /// readers get the `cortex_bucket_store_` prefix and everything else its
    /// own `cortex_bucket_store_` name.
    pub fn new(registry: Option<&Registry>) -> Self {
        Self::new_with_index_header_prefix(registry, "cortex_bucket_store_")
    }

    fn new_with_index_header_prefix(
        registry: Option<&Registry>,
        index_header_prefix: &str,
    ) -> Self {
        let registry =
            registry.map(|r| Registerer::new(r).wrap_with([("component", "store-gateway")]));
        let registry = registry.as_ref();
        let duration = vec![
            0.001, 0.01, 0.1, 0.3, 0.6, 1.0, 3.0, 6.0, 9.0, 20.0, 30.0, 60.0, 90.0, 120.0,
        ];
        let touch_labels = &["data_type", "stage"];
        let queried_labels = &["source", "level", "out_of_order"];
        let m = Self {
            block_loads: counter("cortex_bucket_store_block_loads_total", "Total number of remote block loading attempts.", registry),
            block_load_failures: counter("cortex_bucket_store_block_load_failures_total", "Total number of failed remote block loading attempts.", registry),
            block_drops: counter("cortex_bucket_store_block_drops_total", "Total number of local blocks that were dropped.", registry),
            block_drop_failures: counter("cortex_bucket_store_block_drop_failures_total", "Total number of local blocks that failed to be dropped.", registry),
            block_discovery_latency: native_histogram("cortex_bucket_store_block_discovery_latency_seconds", "Time elapsed from when a block was created, based on its ULID timestamp, to when it was discovered.", registry),
            bucket_index_version_diff_seconds: native_histogram("cortex_bucket_store_bucket_index_version_diff_seconds", "Difference in seconds between the store-gateway's and the querier's bucket index version (updated_at). Negative values mean the store-gateway has an older version.", registry),
            series_data_touched: summary_vec("cortex_bucket_store_series_data_touched", "How many items of a data type in a block were touched for a single Series/LabelValues/LabelNames request.", touch_labels, registry),
            series_data_fetched: summary_vec("cortex_bucket_store_series_data_fetched", "How many items of a data type in a block were fetched for a single Series/LabelValues/LabelNames request. This includes chunks from the cache and the object storage.", touch_labels, registry),
            series_data_size_touched: summary_vec("cortex_bucket_store_series_data_size_touched_bytes", "Size of all items of a data type in a block were touched for a single Series/LabelValues/LabelNames request.", touch_labels, registry),
            series_data_size_fetched: summary_vec("cortex_bucket_store_series_data_size_fetched_bytes", "Size of all items of a data type in a block were fetched for a single Series/LabelValues/LabelNames request. This includes chunks from the cache and the object storage.", touch_labels, registry),
            series_blocks_queried: summary_vec("cortex_bucket_store_series_blocks_queried", "Number of blocks in a bucket store that were touched to satisfy a query. level|source=unknown/old_block means that the block was created before we started collecting these statistics in 2.12.0.", queried_labels, registry),
            series_refetches: counter("cortex_bucket_store_series_refetches_total", "Total number of cases where the built-in max series size was not enough to fetch series from index, resulting in refetch.", registry),
            result_series_count: summary("cortex_bucket_store_series_result_series", "Number of series observed in the final result of a query after merging identical series from different blocks.", registry),
            queries_dropped: counter_vec("cortex_bucket_store_queries_dropped_total", "Number of queries that were dropped due to the max chunks per query limit.", &["reason"], registry),
            cached_postings_compressions: counter_vec("cortex_bucket_store_cached_postings_compressions_total", "Number of postings compressions (op=encode) and decompressions (op=decode) when interacting with the index cache.", &["op"], registry),
            cached_postings_compression_errors: counter_vec("cortex_bucket_store_cached_postings_compression_errors_total", "Number of postings compression and decompression errors.", &["op"], registry),
            cached_postings_compression_time_seconds: counter_vec("cortex_bucket_store_cached_postings_compression_time_seconds_total", "Time spent compressing and decompressing postings when storing to / reading from postings cache.", &["op"], registry),
            cached_postings_original_size_bytes: counter("cortex_bucket_store_cached_postings_original_size_bytes_total", "Original size of postings stored into cache.", registry),
            cached_postings_compressed_size_bytes: counter("cortex_bucket_store_cached_postings_compressed_size_bytes_total", "Compressed size of postings stored into cache.", registry),
            series_fetch_duration: histogram("cortex_bucket_store_cached_series_fetch_duration_seconds", "Time it takes to fetch series to respond a request sent to store-gateway. It includes both the time to fetch it from cache and from storage in case of cache misses.", duration.clone(), registry),
            postings_fetch_duration: histogram("cortex_bucket_store_cached_postings_fetch_duration_seconds", "Time it takes to fetch postings to respond a request sent to store-gateway. It includes both the time to fetch it from cache and from storage in case of cache misses.", duration.clone(), registry),
            series_hash_cache_requests: counter("cortex_bucket_store_series_hash_cache_requests_total", "Total number of fetch attempts to the in-memory series hash cache.", registry),
            series_hash_cache_hits: counter("cortex_bucket_store_series_hash_cache_hits_total", "Total number of fetch hits to the in-memory series hash cache.", registry),
            chunk_size_bytes: histogram("cortex_bucket_store_sent_chunk_size_bytes", "Size in bytes of the chunks for the single series, which is adequate to the gRPC message size sent to querier.", vec![32.0, 256.0, 512.0, 1024.0, 32.0*1024.0, 256.0*1024.0, 512.0*1024.0, 1024.0*1024.0, 32.0*1024.0*1024.0, 256.0*1024.0*1024.0, 512.0*1024.0*1024.0], registry),
            chunk_size_estimate_type: counter_vec("cortex_bucket_store_chunk_size_estimate_type_total", "Number of time we estimated the size of a chunk with a given type.", &["type"], registry),
            streaming_series_request_duration_by_stage: prometheus::HistogramVec::new(HistogramOpts::new("cortex_bucket_store_series_request_stage_duration_seconds", "Time it takes to process a Series, LabelNames or LabelValues request split by stages.").buckets(duration.clone()), &["route", "stage"]).unwrap_or_else(|_| crate::must(prometheus::HistogramVec::new(HistogramOpts::new("cortex_bucket_store_series_request_stage_duration_seconds_fallback", "fallback"), &["route", "stage"]), "histogram vec")),
            streaming_series_batch_preloading_load_duration: histogram("cortex_bucket_store_series_batch_preloading_load_duration_seconds", "Time spent by store-gateway to load batches for a single request. This metric is tracked only if the request is split into 2+ batches.", duration.clone(), registry),
            streaming_series_batch_preloading_wait_duration: histogram("cortex_bucket_store_series_batch_preloading_wait_duration_seconds", "Time spent by store-gateway waiting until the next batch is loaded, once the store-gateway is ready to send it. This metric is tracked only if the request is split into 2+ batches.", duration.clone(), registry),
            index_header_reader_metrics: {
                let sub_registry = Registry::new();
                let metrics = mimir_storage::indexheader::ReaderPoolMetrics::new_with_prefix(
                    registry.is_some().then_some(&sub_registry),
                    index_header_prefix,
                );
                if let Some(reg) = registry {
                    let _ = reg.register(Box::new(SubRegistryCollector::new(
                        sub_registry,
                        index_header_prefix,
                    )));
                }
                Arc::new(metrics)
            },
        };
        m.cached_postings_compressions
            .with_label_values(&["encode"]);
        m.cached_postings_compressions
            .with_label_values(&["decode"]);
        m.cached_postings_compression_errors
            .with_label_values(&["encode"]);
        m.cached_postings_compression_errors
            .with_label_values(&["decode"]);
        m.cached_postings_compression_time_seconds
            .with_label_values(&["encode"]);
        m.cached_postings_compression_time_seconds
            .with_label_values(&["decode"]);
        m.queries_dropped.with_label_values(&["chunks"]);
        m.queries_dropped.with_label_values(&["series"]);
        if let Some(reg) = registry {
            let _ = reg.register(Box::new(
                m.streaming_series_request_duration_by_stage.clone(),
            ));
        }
        m
    }

    pub fn observe_postings(&self, s: &crate::stats::QueryStats) {
        self.cached_postings_compressions
            .with_label_values(&["encode"])
            .inc_by(s.cached_postings_compressions as f64);
        self.cached_postings_compression_errors
            .with_label_values(&["encode"])
            .inc_by(s.cached_postings_compression_errors as f64);
        self.cached_postings_compression_time_seconds
            .with_label_values(&["encode"])
            .inc_by(s.cached_postings_compression_time_sum.as_secs_f64());
        self.cached_postings_compressions
            .with_label_values(&["decode"])
            .inc_by(s.cached_postings_decompressions as f64);
        self.cached_postings_compression_errors
            .with_label_values(&["decode"])
            .inc_by(s.cached_postings_decompression_errors as f64);
        self.cached_postings_compression_time_seconds
            .with_label_values(&["decode"])
            .inc_by(s.cached_postings_decompression_time_sum.as_secs_f64());
        self.cached_postings_original_size_bytes
            .inc_by(s.cached_postings_original_size_sum as f64);
        self.cached_postings_compressed_size_bytes
            .inc_by(s.cached_postings_compressed_size_sum as f64);
    }

    pub fn observe_series(&self, s: &crate::stats::QueryStats) {
        self.series_refetches.inc_by(s.series_refetches as f64);
        self.series_hash_cache_requests
            .inc_by(s.series_hash_cache_requests as f64);
        self.series_hash_cache_hits
            .inc_by(s.series_hash_cache_hits as f64);
    }

    /// Go `recordPostingsStats` + `recordSeriesStats` (bucket.go): shared by Series, LabelNames
    /// and LabelValues. Chunk stats are Series-only, see `record_series_only`.
    pub fn record_postings(&self, s: &crate::stats::QueryStats) {
        self.series_data_touched
            .with_label_values(&["postings", ""])
            .observe(s.postings_touched as f64);
        self.series_data_fetched
            .with_label_values(&["postings", ""])
            .observe(s.postings_fetched as f64);
        self.series_data_size_touched
            .with_label_values(&["postings", ""])
            .observe(s.postings_touched_size_sum as f64);
        self.series_data_size_fetched
            .with_label_values(&["postings", ""])
            .observe(s.postings_fetched_size_sum as f64);
        self.series_data_touched
            .with_label_values(&["series", "processed"])
            .observe(s.series_processed as f64);
        self.series_data_touched
            .with_label_values(&["series", "returned"])
            .observe(s.series_processed.saturating_sub(s.series_omitted) as f64);
        self.series_data_fetched
            .with_label_values(&["series", ""])
            .observe(s.series_fetched as f64);
        self.series_data_size_touched
            .with_label_values(&["series", ""])
            .observe(s.series_processed_size_sum as f64);
        self.series_data_size_fetched
            .with_label_values(&["series", ""])
            .observe(s.series_fetched_size_sum as f64);
    }

    pub fn record_blocks_queried(&self, s: &crate::stats::QueryStats) {
        for (meta, count) in &s.blocks_queried_by_block_meta {
            self.series_blocks_queried
                .with_label_values(&[
                    &meta.source,
                    &meta.level,
                    if meta.out_of_order { "true" } else { "false" },
                ])
                .observe(*count as f64);
        }
    }

    pub fn record_streaming(&self, route: &str, s: &crate::stats::QueryStats) {
        if s.streaming_series_batch_count > 1 {
            self.streaming_series_batch_preloading_load_duration
                .observe(s.streaming_series_batch_load_duration.as_secs_f64());
            self.streaming_series_batch_preloading_wait_duration
                .observe(s.streaming_series_wait_batch_loaded_duration.as_secs_f64());
        }
        let categorized = s.streaming_series_expand_postings_duration
            + s.streaming_series_batch_load_duration
            + s.streaming_series_index_header_load_duration
            + s.streaming_series_concurrency_limit_wait_duration
            + s.streaming_series_encode_response_duration
            + s.streaming_series_send_response_duration;
        for (stage, duration) in [
            (
                "expand_postings",
                s.streaming_series_expand_postings_duration,
            ),
            (
                "fetch_series_and_chunks",
                s.streaming_series_batch_load_duration,
            ),
            (
                "load_index_header",
                s.streaming_series_index_header_load_duration,
            ),
            (
                "other",
                s.streaming_series_ambient_time.saturating_sub(categorized),
            ),
        ] {
            self.streaming_series_request_duration_by_stage
                .with_label_values(&[route, stage])
                .observe(duration.as_secs_f64());
        }
    }

    pub fn record_series_only(&self, route: &str, s: &crate::stats::QueryStats) {
        self.series_data_fetched
            .with_label_values(&["chunks", "fetched"])
            .observe(s.chunks_fetched as f64);
        self.series_data_size_fetched
            .with_label_values(&["chunks", "fetched"])
            .observe(s.chunks_fetched_size_sum as f64);
        self.series_data_fetched
            .with_label_values(&["chunks", "refetched"])
            .observe(s.chunks_refetched as f64);
        self.series_data_size_fetched
            .with_label_values(&["chunks", "refetched"])
            .observe(s.chunks_refetched_size_sum as f64);
        for stage in ["processed", "returned"] {
            self.series_data_touched
                .with_label_values(&["chunks", stage])
                .observe(s.chunks_touched as f64);
            self.series_data_size_touched
                .with_label_values(&["chunks", stage])
                .observe(s.chunks_touched_size_sum as f64);
        }
        self.streaming_series_request_duration_by_stage
            .with_label_values(&[route, "encode"])
            .observe(s.streaming_series_encode_response_duration.as_secs_f64());
        self.streaming_series_request_duration_by_stage
            .with_label_values(&[route, "send"])
            .observe(s.streaming_series_send_response_duration.as_secs_f64());
        self.streaming_series_request_duration_by_stage
            .with_label_values(&[route, "wait_max_concurrent"])
            .observe(
                s.streaming_series_concurrency_limit_wait_duration
                    .as_secs_f64(),
            );
        self.chunk_size_estimate_type
            .with_label_values(&["inferred"])
            .inc_by(s.chunks_inferred_size_count as f64);
        self.chunk_size_estimate_type
            .with_label_values(&["fallback"])
            .inc_by(s.chunks_fallback_size_count as f64);
        self.result_series_count
            .observe(s.merged_series_count as f64);
    }
}

impl Default for BucketStoreMetrics {
    fn default() -> Self {
        Self::new(None)
    }
}

struct SubRegistryCollector {
    registry: Registry,
    descs: Vec<Desc>,
}

impl SubRegistryCollector {
    fn new(registry: Registry, index_header_prefix: &str) -> Self {
        let mut descs: Vec<Desc> = registry
            .gather()
            .into_iter()
            .filter_map(|mf| {
                Desc::new(
                    mf.get_name().to_string(),
                    mf.get_help().to_string(),
                    Vec::new(),
                    HashMap::new(),
                )
                .ok()
            })
            .collect();
        if let Ok(on_disk_desc) = Desc::new(
            format!("{index_header_prefix}indexheader_on_disk"),
            "Number of index-header files present on local disk, by on-disk format version."
                .to_string(),
            vec!["version".to_string()],
            HashMap::new(),
        ) {
            descs.push(on_disk_desc);
        }
        Self { registry, descs }
    }
}

impl Collector for SubRegistryCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.registry.gather()
    }
}

#[cfg(test)]
mod indexheader_component_label_tests {
    use super::*;

    #[test]
    fn indexheader_metrics_have_store_gateway_component_label() {
        let reg = Registry::new();
        let metrics = BucketStoreMetrics::new(Some(&reg));
        metrics
            .index_header_reader_metrics
            .lazy_reader
            .load_count
            .inc();
        metrics
            .index_header_reader_metrics
            .stream_reader
            .file_pool
            .open_count
            .inc();
        metrics.index_header_reader_metrics.on_disk_version.inc(2);

        let families = reg.gather();
        let expected = [
            "cortex_bucket_store_indexheader_file_handle_pooled_close_total",
            "cortex_bucket_store_indexheader_file_handle_pooled_open_total",
            "cortex_bucket_store_indexheader_file_handle_unpooled_close_total",
            "cortex_bucket_store_indexheader_file_handle_unpooled_open_total",
            "cortex_bucket_store_indexheader_lazy_load_duration_seconds",
            "cortex_bucket_store_indexheader_lazy_load_failed_total",
            "cortex_bucket_store_indexheader_lazy_load_total",
            "cortex_bucket_store_indexheader_lazy_unload_failed_total",
            "cortex_bucket_store_indexheader_lazy_unload_total",
            "cortex_bucket_store_indexheader_on_disk",
        ];
        for name in expected {
            let family = families
                .iter()
                .find(|mf| mf.get_name() == name)
                .unwrap_or_else(|| panic!("missing metric family {name}"));
            assert!(
                !family.get_metric().is_empty(),
                "metric family {name} should have at least one metric"
            );
            for m in family.get_metric() {
                let has_component = m
                    .get_label()
                    .iter()
                    .any(|lp| lp.get_name() == "component" && lp.get_value() == "store-gateway");
                assert!(
                    has_component,
                    "metric {name} missing component=\"store-gateway\" label: {:?}",
                    m.get_label()
                );
            }
        }

        let lazy_load = families
            .iter()
            .find(|mf| mf.get_name() == "cortex_bucket_store_indexheader_lazy_load_total")
            .unwrap();
        assert_eq!(lazy_load.get_metric()[0].get_counter().get_value(), 1.0);

        let unpooled_open = families
            .iter()
            .find(|mf| {
                mf.get_name() == "cortex_bucket_store_indexheader_file_handle_unpooled_open_total"
            })
            .unwrap();
        assert_eq!(unpooled_open.get_metric()[0].get_counter().get_value(), 1.0);

        let on_disk = families
            .iter()
            .find(|mf| mf.get_name() == "cortex_bucket_store_indexheader_on_disk")
            .unwrap();
        let v2 = on_disk
            .get_metric()
            .iter()
            .find(|m| {
                m.get_label()
                    .iter()
                    .any(|lp| lp.get_name() == "version" && lp.get_value() == "2")
            })
            .expect("missing version=2 sample on cortex_bucket_store_indexheader_on_disk");
        assert!(v2
            .get_label()
            .iter()
            .any(|lp| lp.get_name() == "component" && lp.get_value() == "store-gateway"));
        assert_eq!(v2.get_gauge().get_value(), 1.0);
    }
}

#[cfg(test)]
mod perf_w3_metrics_tests {
    use super::*;
    use crate::stats::QueryStats;

    fn samples(registry: &Registry, name: &str, labels: &[(&str, &str)]) -> (u64, f64) {
        let mut count = 0;
        let mut sum = 0.0;
        for family in registry.gather().iter().filter(|f| f.get_name() == name) {
            for metric in family.get_metric() {
                let matches = labels.iter().all(|(k, v)| {
                    metric
                        .get_label()
                        .iter()
                        .any(|l| l.get_name() == *k && l.get_value() == *v)
                });
                if matches {
                    count += metric.get_summary().get_sample_count();
                    sum += metric.get_summary().get_sample_sum();
                }
            }
        }
        (count, sum)
    }

    fn stats() -> QueryStats {
        QueryStats {
            postings_touched: 3,
            postings_fetched: 2,
            series_processed: 9,
            series_omitted: 1,
            series_fetched: 4,
            chunks_touched: 7,
            chunks_fetched: 5,
            chunks_refetched: 1,
            merged_series_count: 8,
            ..Default::default()
        }
    }

    fn series_call(metrics: &BucketStoreMetrics, s: &QueryStats) {
        metrics.observe_series(s);
        metrics.record_postings(s);
        metrics.record_streaming("/gatewaypb.StoreGateway/Series", s);
        metrics.record_series_only("/gatewaypb.StoreGateway/Series", s);
    }

    fn label_call(metrics: &BucketStoreMetrics, s: &QueryStats) {
        metrics.observe_series(s);
        metrics.record_postings(s);
        metrics.record_streaming("/gatewaypb.StoreGateway/LabelValues", s);
    }

    #[test]
    fn series_result_series_is_observed_once_and_only_by_series() {
        let registry = Registry::new();
        let metrics = BucketStoreMetrics::new(Some(&registry));
        let s = stats();
        series_call(&metrics, &s);
        assert_eq!(
            (1, 8.0),
            samples(&registry, "cortex_bucket_store_series_result_series", &[])
        );
        label_call(&metrics, &s);
        label_call(&metrics, &s);
        assert_eq!(
            (1, 8.0),
            samples(&registry, "cortex_bucket_store_series_result_series", &[])
        );
    }

    #[test]
    fn series_data_fetched_uses_the_go_stage_labels_and_chunks_are_series_only() {
        let registry = Registry::new();
        let metrics = BucketStoreMetrics::new(Some(&registry));
        let s = stats();
        label_call(&metrics, &s);
        let fetched = "cortex_bucket_store_series_data_fetched";
        assert_eq!(
            (1, 2.0),
            samples(
                &registry,
                fetched,
                &[("data_type", "postings"), ("stage", "")]
            )
        );
        assert_eq!(
            (1, 4.0),
            samples(
                &registry,
                fetched,
                &[("data_type", "series"), ("stage", "")]
            )
        );
        assert_eq!(
            (0, 0.0),
            samples(
                &registry,
                fetched,
                &[("data_type", "series"), ("stage", "processed")]
            )
        );
        assert_eq!(
            (0, 0.0),
            samples(
                &registry,
                fetched,
                &[("data_type", "series"), ("stage", "returned")]
            )
        );
        assert_eq!(
            (0, 0.0),
            samples(&registry, fetched, &[("data_type", "chunks")])
        );
        let touched = "cortex_bucket_store_series_data_touched";
        assert_eq!(
            (1, 9.0),
            samples(
                &registry,
                touched,
                &[("data_type", "series"), ("stage", "processed")]
            )
        );
        assert_eq!(
            (1, 8.0),
            samples(
                &registry,
                touched,
                &[("data_type", "series"), ("stage", "returned")]
            )
        );
        assert_eq!(
            (0, 0.0),
            samples(&registry, touched, &[("data_type", "chunks")])
        );

        series_call(&metrics, &s);
        assert_eq!(
            (1, 5.0),
            samples(
                &registry,
                fetched,
                &[("data_type", "chunks"), ("stage", "fetched")]
            )
        );
        assert_eq!(
            (1, 1.0),
            samples(
                &registry,
                fetched,
                &[("data_type", "chunks"), ("stage", "refetched")]
            )
        );
        assert_eq!(
            (1, 7.0),
            samples(
                &registry,
                touched,
                &[("data_type", "chunks"), ("stage", "processed")]
            )
        );
        assert_eq!(
            (1, 7.0),
            samples(
                &registry,
                touched,
                &[("data_type", "chunks"), ("stage", "returned")]
            )
        );
        assert_eq!(
            (2, 4.0 * 2.0),
            samples(
                &registry,
                fetched,
                &[("data_type", "series"), ("stage", "")]
            )
        );
    }
}
