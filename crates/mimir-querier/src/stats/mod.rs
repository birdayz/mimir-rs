//! Ported from github.com/grafana/mimir/pkg/querier/stats/stats.go,
//! github.com/grafana/mimir/pkg/querier/stats/query_metrics.go, and
//! github.com/grafana/mimir/pkg/querier/stats/time_middleware.go

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const REJECT_REASON_MAX_SERIES: &str = "max-fetched-series-per-query";
pub const REJECT_REASON_MAX_CHUNK_BYTES: &str = "max-fetched-chunk-bytes-per-query";
pub const REJECT_REASON_MAX_CHUNKS: &str = "max-fetched-chunks-per-query";
pub const REJECT_REASON_MAX_ESTIMATED_CHUNKS: &str = "max-estimated-fetched-chunks-per-query";
pub const REJECT_REASON_MAX_ESTIMATED_QUERY_MEMORY_CONSUMPTION: &str =
    "max-estimated-memory-consumption-per-query";
pub const REJECT_REASONS: [&str; 5] = [
    REJECT_REASON_MAX_SERIES,
    REJECT_REASON_MAX_CHUNK_BYTES,
    REJECT_REASON_MAX_CHUNKS,
    REJECT_REASON_MAX_ESTIMATED_CHUNKS,
    REJECT_REASON_MAX_ESTIMATED_QUERY_MEMORY_CONSUMPTION,
];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LabelMatcher {
    pub matcher_type: i32,
    pub name: String,
    pub value: String,
}

impl From<&mimir_proto::statspb::SelectorCardinality> for SelectorCardinality {
    fn from(cardinality: &mimir_proto::statspb::SelectorCardinality) -> Self {
        Self {
            matchers: cardinality
                .matchers
                .iter()
                .map(|matcher| LabelMatcher {
                    matcher_type: matcher.r#type as i32,
                    name: matcher.name.clone(),
                    value: matcher.value.clone(),
                })
                .collect(),
            min_t: cardinality.min_t,
            max_t: cardinality.max_t,
            series_count: cardinality.series_count,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SelectorCardinality {
    pub matchers: Vec<LabelMatcher>,
    pub min_t: i64,
    pub max_t: i64,
    pub series_count: u64,
}

#[derive(Debug, Default)]
pub struct Stats {
    pub wall_time: AtomicU64,
    pub fetched_series_count: AtomicU64,
    pub fetched_chunk_bytes: AtomicU64,
    pub fetched_chunks_count: AtomicU64,
    pub sharded_queries: AtomicU32,
    pub split_queries: AtomicU32,
    pub fetched_index_bytes: AtomicU64,
    pub estimated_series_count: AtomicU64,
    pub queue_time: AtomicU64,
    pub encode_time: AtomicU64,
    pub samples_processed: AtomicU64,
    pub spun_off_subqueries: AtomicU32,
    pub remote_execution_request_count: AtomicU32,
    pub split_range_vectors: AtomicU32,
    pub equivalent_samples_read: AtomicU64,
    pub physical_samples_read: AtomicU64,
    pub retries: AtomicU32,
}

#[derive(Debug, Default)]
pub struct SafeStats {
    pub stats: Stats,
    seen_selector_cardinalities: Mutex<Vec<SelectorCardinality>>,
    estimated_selector_cardinalities: Mutex<Vec<SelectorCardinality>>,
}

impl SafeStats {
    pub fn add_wall_time(&self, duration: Duration) {
        self.stats
            .wall_time
            .fetch_add(duration.as_nanos() as u64, Ordering::Relaxed);
    }
    pub fn load_wall_time(&self) -> Duration {
        Duration::from_nanos(self.stats.wall_time.load(Ordering::Relaxed))
    }
    pub fn add_fetched_series(&self, value: u64) {
        self.stats
            .fetched_series_count
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_fetched_series(&self) -> u64 {
        self.stats.fetched_series_count.load(Ordering::Relaxed)
    }
    pub fn add_fetched_chunk_bytes(&self, value: u64) {
        self.stats
            .fetched_chunk_bytes
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_fetched_chunk_bytes(&self) -> u64 {
        self.stats.fetched_chunk_bytes.load(Ordering::Relaxed)
    }
    pub fn add_fetched_chunks(&self, value: u64) {
        self.stats
            .fetched_chunks_count
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_fetched_chunks(&self) -> u64 {
        self.stats.fetched_chunks_count.load(Ordering::Relaxed)
    }
    pub fn add_fetched_index_bytes(&self, value: u64) {
        self.stats
            .fetched_index_bytes
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_fetched_index_bytes(&self) -> u64 {
        self.stats.fetched_index_bytes.load(Ordering::Relaxed)
    }
    pub fn add_sharded_queries(&self, value: u32) {
        self.stats
            .sharded_queries
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_sharded_queries(&self) -> u32 {
        self.stats.sharded_queries.load(Ordering::Relaxed)
    }
    pub fn add_split_queries(&self, value: u32) {
        self.stats.split_queries.fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_split_queries(&self) -> u32 {
        self.stats.split_queries.load(Ordering::Relaxed)
    }
    pub fn add_estimated_series_count(&self, value: u64) {
        self.stats
            .estimated_series_count
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_estimated_series_count(&self) -> u64 {
        self.stats.estimated_series_count.load(Ordering::Relaxed)
    }
    pub fn add_queue_time(&self, duration: Duration) {
        self.stats
            .queue_time
            .fetch_add(duration.as_nanos() as u64, Ordering::Relaxed);
    }
    pub fn load_queue_time(&self) -> Duration {
        Duration::from_nanos(self.stats.queue_time.load(Ordering::Relaxed))
    }
    pub fn add_encode_time(&self, duration: Duration) {
        self.stats
            .encode_time
            .fetch_add(duration.as_nanos() as u64, Ordering::Relaxed);
    }
    pub fn load_encode_time(&self) -> Duration {
        Duration::from_nanos(self.stats.encode_time.load(Ordering::Relaxed))
    }
    pub fn add_samples_processed(&self, value: u64) {
        self.stats
            .samples_processed
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_samples_processed(&self) -> u64 {
        self.stats.samples_processed.load(Ordering::Relaxed)
    }
    pub fn add_spun_off_subqueries(&self, value: u32) {
        self.stats
            .spun_off_subqueries
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_spun_off_subqueries(&self) -> u32 {
        self.stats.spun_off_subqueries.load(Ordering::Relaxed)
    }
    pub fn add_remote_execution_requests(&self, value: u32) {
        self.stats
            .remote_execution_request_count
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_remote_execution_request_count(&self) -> u32 {
        self.stats
            .remote_execution_request_count
            .load(Ordering::Relaxed)
    }
    pub fn add_split_range_vectors(&self, value: u32) {
        self.stats
            .split_range_vectors
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_split_range_vectors(&self) -> u32 {
        self.stats.split_range_vectors.load(Ordering::Relaxed)
    }
    pub fn add_equivalent_samples_read(&self, value: u64) {
        self.stats
            .equivalent_samples_read
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_equivalent_samples_read(&self) -> u64 {
        self.stats.equivalent_samples_read.load(Ordering::Relaxed)
    }
    pub fn add_physical_samples_read(&self, value: u64) {
        self.stats
            .physical_samples_read
            .fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_physical_samples_read(&self) -> u64 {
        self.stats.physical_samples_read.load(Ordering::Relaxed)
    }
    pub fn add_retries(&self, value: u32) {
        self.stats.retries.fetch_add(value, Ordering::Relaxed);
    }
    pub fn load_retries(&self) -> u32 {
        self.stats.retries.load(Ordering::Relaxed)
    }

    pub fn add_seen_selector_cardinality(&self, cardinality: SelectorCardinality) {
        self.seen_selector_cardinalities
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(cardinality);
    }

    pub fn load_seen_selector_cardinalities(&self) -> Option<Vec<SelectorCardinality>> {
        let values = self
            .seen_selector_cardinalities
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if values.is_empty() {
            None
        } else {
            Some(values.clone())
        }
    }

    pub fn add_estimated_selector_cardinality(&self, cardinality: SelectorCardinality) {
        self.estimated_selector_cardinalities
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(cardinality);
    }

    pub fn load_estimated_selector_cardinalities(&self) -> Option<Vec<SelectorCardinality>> {
        let values = self
            .estimated_selector_cardinalities
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if values.is_empty() {
            None
        } else {
            Some(values.clone())
        }
    }

    pub fn merge(&self, other: &SafeStats) {
        self.add_wall_time(other.load_wall_time());
        self.add_fetched_series(other.load_fetched_series());
        self.add_fetched_chunk_bytes(other.load_fetched_chunk_bytes());
        self.add_fetched_chunks(other.load_fetched_chunks());
        self.add_sharded_queries(other.load_sharded_queries());
        self.add_split_queries(other.load_split_queries());
        self.add_fetched_index_bytes(other.load_fetched_index_bytes());
        self.add_estimated_series_count(other.load_estimated_series_count());
        self.add_queue_time(other.load_queue_time());
        self.add_encode_time(other.load_encode_time());
        self.add_samples_processed(other.load_samples_processed());
        self.add_spun_off_subqueries(other.load_spun_off_subqueries());
        self.add_remote_execution_requests(other.load_remote_execution_request_count());
        self.add_split_range_vectors(other.load_split_range_vectors());
        self.add_equivalent_samples_read(other.load_equivalent_samples_read());
        self.add_physical_samples_read(other.load_physical_samples_read());
        self.add_retries(other.load_retries());
        for cardinality in other.load_seen_selector_cardinalities().unwrap_or_default() {
            self.add_seen_selector_cardinality(cardinality);
        }
        for cardinality in other
            .load_estimated_selector_cardinalities()
            .unwrap_or_default()
        {
            self.add_estimated_selector_cardinality(cardinality);
        }
    }

    pub fn copy(&self) -> SafeStats {
        let copy = SafeStats::default();
        copy.merge(self);
        copy
    }
}

#[derive(Clone, Debug, Default)]
pub struct StatsContext {
    stats: Option<Arc<SafeStats>>,
}

impl StatsContext {
    pub fn from_option(stats: Option<Arc<SafeStats>>) -> Self {
        Self { stats }
    }

    pub fn stats(&self) -> Option<Arc<SafeStats>> {
        self.stats.clone()
    }

    pub fn with_empty_stats() -> (Arc<SafeStats>, Self) {
        let stats = Arc::new(SafeStats::default());
        (stats.clone(), Self { stats: Some(stats) })
    }

    pub fn from_context(ctx: &Self) -> Option<Arc<SafeStats>> {
        ctx.stats.clone()
    }
    pub fn is_enabled(ctx: &Self) -> bool {
        ctx.stats.is_some()
    }
}

pub fn should_track_httpgrpc_response(status: u16) -> bool {
    status < 500
}

#[derive(Debug, Default)]
pub struct QueryMetrics;

impl QueryMetrics {
    pub fn new() -> Self {
        Self
    }
    pub fn reject_reasons() -> &'static [&'static str] {
        &REJECT_REASONS
    }
}
