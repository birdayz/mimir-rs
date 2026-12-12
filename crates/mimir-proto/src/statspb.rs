//! Ported from github.com/grafana/mimir/pkg/querier/stats/stats.proto

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

#[derive(Clone, PartialEq, prost::Message)]
pub struct Stats {
    #[prost(message, required, tag = "1")]
    pub wall_time: crate::well_known::GoDuration,
    #[prost(uint64, tag = "2")]
    pub fetched_series_count: u64,
    #[prost(uint64, tag = "3")]
    pub fetched_chunk_bytes: u64,
    #[prost(uint64, tag = "4")]
    pub fetched_chunks_count: u64,
    #[prost(uint32, tag = "5")]
    pub sharded_queries: u32,
    #[prost(uint32, tag = "6")]
    pub split_queries: u32,
    #[prost(uint64, tag = "7")]
    pub fetched_index_bytes: u64,
    #[prost(uint64, tag = "8")]
    pub estimated_series_count: u64,
    #[prost(message, required, tag = "9")]
    pub queue_time: crate::well_known::GoDuration,
    #[prost(message, required, tag = "10")]
    pub encode_time: crate::well_known::GoDuration,
    #[prost(uint64, tag = "11")]
    pub samples_processed: u64,
    #[prost(uint32, tag = "12")]
    pub spun_off_subqueries: u32,
    #[prost(uint32, tag = "14")]
    pub remote_execution_request_count: u32,
    #[prost(uint32, tag = "15")]
    pub split_range_vectors: u32,
    #[prost(uint64, tag = "16")]
    pub equivalent_samples_read: u64,
    #[prost(uint64, tag = "17")]
    pub physical_samples_read: u64,
    #[prost(uint32, tag = "18")]
    pub retries: u32,
    #[prost(message, repeated, tag = "19")]
    pub seen_selector_cardinalities: Vec<crate::statspb::SelectorCardinality>,
    #[prost(message, repeated, tag = "20")]
    pub estimated_selector_cardinalities: Vec<crate::statspb::SelectorCardinality>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SelectorCardinality {
    #[prost(message, repeated, tag = "1")]
    pub matchers: Vec<crate::statspb::LabelMatcher>,
    #[prost(int64, tag = "2")]
    pub min_t: i64,
    #[prost(int64, tag = "3")]
    pub max_t: i64,
    #[prost(uint64, tag = "4")]
    pub series_count: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelMatcher {
    #[prost(int64, tag = "1")]
    pub r#type: i64,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub value: String,
}

/// Concurrent-safe wrapper around [`Stats`], ported from `stats.SafeStats` in
/// `pkg/querier/stats/stats.go`. Go embeds `Stats` directly and mutates fields
/// atomically; this Rust equivalent guards the whole snapshot with a read-write
/// lock so the same call surface (Add*/Load*/Merge/Copy) is safe across threads.
#[derive(Clone, Debug, Default)]
pub struct SafeStats {
    inner: std::sync::Arc<std::sync::RwLock<Stats>>,
}

impl SafeStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> Stats {
        self.inner.read().expect("stats lock poisoned").clone()
    }

    fn with_mut(&self, f: impl FnOnce(&mut Stats)) {
        f(&mut self.inner.write().expect("stats lock poisoned"));
    }

    pub fn add_wall_time(&self, nanos: i64) {
        self.with_mut(|s| s.wall_time.0 += nanos);
    }

    pub fn load_wall_time(&self) -> i64 {
        self.inner.read().expect("stats lock poisoned").wall_time.0
    }

    pub fn add_fetched_series(&self, series: u64) {
        self.with_mut(|s| s.fetched_series_count += series);
    }

    pub fn load_fetched_series(&self) -> u64 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .fetched_series_count
    }

    pub fn add_fetched_chunk_bytes(&self, bytes: u64) {
        self.with_mut(|s| s.fetched_chunk_bytes += bytes);
    }

    pub fn load_fetched_chunk_bytes(&self) -> u64 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .fetched_chunk_bytes
    }

    pub fn add_fetched_chunks(&self, chunks: u64) {
        self.with_mut(|s| s.fetched_chunks_count += chunks);
    }

    pub fn load_fetched_chunks(&self) -> u64 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .fetched_chunks_count
    }

    pub fn add_fetched_index_bytes(&self, index_bytes: u64) {
        self.with_mut(|s| s.fetched_index_bytes += index_bytes);
    }

    pub fn load_fetched_index_bytes(&self) -> u64 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .fetched_index_bytes
    }

    pub fn add_sharded_queries(&self, num: u32) {
        self.with_mut(|s| s.sharded_queries += num);
    }

    pub fn load_sharded_queries(&self) -> u32 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .sharded_queries
    }

    pub fn add_split_queries(&self, num: u32) {
        self.with_mut(|s| s.split_queries += num);
    }

    pub fn load_split_queries(&self) -> u32 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .split_queries
    }

    pub fn add_estimated_series_count(&self, count: u64) {
        self.with_mut(|s| s.estimated_series_count += count);
    }

    pub fn load_estimated_series_count(&self) -> u64 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .estimated_series_count
    }

    pub fn add_queue_time(&self, nanos: i64) {
        self.with_mut(|s| s.queue_time.0 += nanos);
    }

    pub fn load_queue_time(&self) -> i64 {
        self.inner.read().expect("stats lock poisoned").queue_time.0
    }

    pub fn add_encode_time(&self, nanos: i64) {
        self.with_mut(|s| s.encode_time.0 += nanos);
    }

    pub fn load_encode_time(&self) -> i64 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .encode_time
            .0
    }

    pub fn add_samples_processed(&self, count: u64) {
        self.with_mut(|s| s.samples_processed += count);
    }

    pub fn load_samples_processed(&self) -> u64 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .samples_processed
    }

    pub fn add_spun_off_subqueries(&self, num: u32) {
        self.with_mut(|s| s.spun_off_subqueries += num);
    }

    pub fn load_spun_off_subqueries(&self) -> u32 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .spun_off_subqueries
    }

    pub fn add_remote_execution_requests(&self, count: u32) {
        self.with_mut(|s| s.remote_execution_request_count += count);
    }

    pub fn load_remote_execution_request_count(&self) -> u32 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .remote_execution_request_count
    }

    pub fn add_split_range_vectors(&self, count: u32) {
        self.with_mut(|s| s.split_range_vectors += count);
    }

    pub fn load_split_range_vectors(&self) -> u32 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .split_range_vectors
    }

    pub fn add_equivalent_samples_read(&self, count: u64) {
        self.with_mut(|s| s.equivalent_samples_read += count);
    }

    pub fn load_equivalent_samples_read(&self) -> u64 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .equivalent_samples_read
    }

    pub fn add_physical_samples_read(&self, count: u64) {
        self.with_mut(|s| s.physical_samples_read += count);
    }

    pub fn load_physical_samples_read(&self) -> u64 {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .physical_samples_read
    }

    pub fn add_retries(&self, count: u32) {
        self.with_mut(|s| s.retries += count);
    }

    pub fn load_retries(&self) -> u32 {
        self.inner.read().expect("stats lock poisoned").retries
    }

    pub fn add_seen_selector_cardinality(&self, sc: SelectorCardinality) {
        self.with_mut(|s| s.seen_selector_cardinalities.push(sc));
    }

    pub fn load_seen_selector_cardinalities(&self) -> Vec<SelectorCardinality> {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .seen_selector_cardinalities
            .clone()
    }

    pub fn add_estimated_selector_cardinality(&self, sc: SelectorCardinality) {
        self.with_mut(|s| s.estimated_selector_cardinalities.push(sc));
    }

    pub fn load_estimated_selector_cardinalities(&self) -> Vec<SelectorCardinality> {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .estimated_selector_cardinalities
            .clone()
    }

    /// Merges `other` into `self` (`stats.SafeStats.Merge`).
    pub fn merge(&self, other: &SafeStats) {
        let other = other.snapshot();
        self.with_mut(|s| {
            s.wall_time.0 += other.wall_time.0;
            s.fetched_series_count += other.fetched_series_count;
            s.fetched_chunk_bytes += other.fetched_chunk_bytes;
            s.fetched_chunks_count += other.fetched_chunks_count;
            s.sharded_queries += other.sharded_queries;
            s.split_queries += other.split_queries;
            s.fetched_index_bytes += other.fetched_index_bytes;
            s.estimated_series_count += other.estimated_series_count;
            s.queue_time.0 += other.queue_time.0;
            s.encode_time.0 += other.encode_time.0;
            s.samples_processed += other.samples_processed;
            s.spun_off_subqueries += other.spun_off_subqueries;
            s.remote_execution_request_count += other.remote_execution_request_count;
            s.split_range_vectors += other.split_range_vectors;
            s.equivalent_samples_read += other.equivalent_samples_read;
            s.physical_samples_read += other.physical_samples_read;
            s.retries += other.retries;
            s.seen_selector_cardinalities
                .extend(other.seen_selector_cardinalities);
            s.estimated_selector_cardinalities
                .extend(other.estimated_selector_cardinalities);
        });
    }

    /// Returns an independent copy (`stats.SafeStats.Copy`).
    pub fn copy(&self) -> SafeStats {
        SafeStats {
            inner: std::sync::Arc::new(std::sync::RwLock::new(self.snapshot())),
        }
    }
}

impl prost::Message for SafeStats {
    fn encode_raw(&self, buf: &mut impl bytes::BufMut) {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .encode_raw(buf);
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut impl bytes::Buf,
        ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError> {
        self.inner
            .write()
            .expect("stats lock poisoned")
            .merge_field(tag, wire_type, buf, ctx)
    }

    fn encoded_len(&self) -> usize {
        self.inner
            .read()
            .expect("stats lock poisoned")
            .encoded_len()
    }

    fn clear(&mut self) {
        self.inner.write().expect("stats lock poisoned").clear();
    }
}

impl PartialEq for SafeStats {
    fn eq(&self, other: &Self) -> bool {
        self.snapshot() == other.snapshot()
    }
}

impl From<Stats> for SafeStats {
    fn from(stats: Stats) -> Self {
        Self {
            inner: std::sync::Arc::new(std::sync::RwLock::new(stats)),
        }
    }
}

impl From<SafeStats> for Stats {
    fn from(stats: SafeStats) -> Self {
        stats.snapshot()
    }
}

/// Ported from `ShouldTrackHTTPGRPCResponse` in `stats.go`.
pub fn should_track_http_grpc_response(code: i32) -> bool {
    code < 500
}
