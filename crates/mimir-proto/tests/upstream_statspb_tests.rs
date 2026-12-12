//! Ported upstream tests for `pkg/querier/stats/stats_test.go`.

use mimir_proto::statspb::{
    should_track_http_grpc_response, LabelMatcher, SafeStats, SelectorCardinality,
};

fn sc(name: &str, value: &str, min_t: i64, max_t: i64, series_count: u64) -> SelectorCardinality {
    SelectorCardinality {
        matchers: vec![LabelMatcher {
            r#type: 0,
            name: name.to_string(),
            value: value.to_string(),
        }],
        min_t,
        max_t,
        series_count,
    }
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_WallTime
#[test]
fn upstream_stats_test_stats_wall_time() {
    let stats = SafeStats::new();
    stats.add_wall_time(1_000_000_000);
    stats.add_wall_time(1_000_000_000);
    assert_eq!(stats.load_wall_time(), 2_000_000_000);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddFetchedSeries
#[test]
fn upstream_stats_test_stats_add_fetched_series() {
    let stats = SafeStats::new();
    stats.add_fetched_series(100);
    stats.add_fetched_series(50);
    assert_eq!(stats.load_fetched_series(), 150);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddFetchedChunkBytes
#[test]
fn upstream_stats_test_stats_add_fetched_chunk_bytes() {
    let stats = SafeStats::new();
    stats.add_fetched_chunk_bytes(4096);
    stats.add_fetched_chunk_bytes(4096);
    assert_eq!(stats.load_fetched_chunk_bytes(), 8192);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddFetchedChunks
#[test]
fn upstream_stats_test_stats_add_fetched_chunks() {
    let stats = SafeStats::new();
    stats.add_fetched_chunks(20);
    stats.add_fetched_chunks(22);
    assert_eq!(stats.load_fetched_chunks(), 42);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddShardedQueries
#[test]
fn upstream_stats_test_stats_add_sharded_queries() {
    let stats = SafeStats::new();
    stats.add_sharded_queries(20);
    stats.add_sharded_queries(22);
    assert_eq!(stats.load_sharded_queries(), 42);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddSplitQueries
#[test]
fn upstream_stats_test_stats_add_split_queries() {
    let stats = SafeStats::new();
    stats.add_split_queries(10);
    stats.add_split_queries(11);
    assert_eq!(stats.load_split_queries(), 21);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_QueueTime
#[test]
fn upstream_stats_test_stats_queue_time() {
    let stats = SafeStats::new();
    stats.add_queue_time(5_000_000_000);
    stats.add_queue_time(7_000_000_000);
    assert_eq!(stats.load_queue_time(), 12_000_000_000);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_SamplesProcessed
#[test]
fn upstream_stats_test_stats_samples_processed() {
    let stats = SafeStats::new();
    stats.add_samples_processed(10);
    stats.add_samples_processed(20);
    assert_eq!(stats.load_samples_processed(), 30);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddRemoteExecutionRequests
#[test]
fn upstream_stats_test_stats_add_remote_execution_requests() {
    let stats = SafeStats::new();
    stats.add_remote_execution_requests(2);
    stats.add_remote_execution_requests(3);
    assert_eq!(stats.load_remote_execution_request_count(), 5);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_EquivalentSamplesRead
#[test]
fn upstream_stats_test_stats_equivalent_samples_read() {
    let stats = SafeStats::new();
    stats.add_equivalent_samples_read(11);
    stats.add_equivalent_samples_read(12);
    assert_eq!(stats.load_equivalent_samples_read(), 23);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_PhysicalSamplesRead
#[test]
fn upstream_stats_test_stats_physical_samples_read() {
    let stats = SafeStats::new();
    stats.add_physical_samples_read(13);
    stats.add_physical_samples_read(14);
    assert_eq!(stats.load_physical_samples_read(), 27);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddRetries
#[test]
fn upstream_stats_test_stats_add_retries() {
    let stats = SafeStats::new();
    stats.add_retries(2);
    stats.add_retries(3);
    assert_eq!(stats.load_retries(), 5);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_SelectorCardinalities
#[test]
fn upstream_stats_test_stats_selector_cardinalities() {
    let stats = SafeStats::new();
    let sc1 = sc("__name__", "foo", 1, 2, 10);
    let sc2 = sc("__name__", "bar", 3, 4, 20);

    stats.add_seen_selector_cardinality(sc1.clone());
    stats.add_seen_selector_cardinality(sc2.clone());
    assert_eq!(
        stats.load_seen_selector_cardinalities(),
        vec![sc1.clone(), sc2.clone()]
    );

    let esc1 = sc("__name__", "foo", 1, 2, 100);
    let esc2 = sc("__name__", "bar", 3, 4, 200);
    stats.add_estimated_selector_cardinality(esc2.clone());
    stats.add_estimated_selector_cardinality(esc1.clone());
    assert_eq!(
        stats.load_estimated_selector_cardinalities(),
        vec![esc2, esc1]
    );
    assert_eq!(
        stats.load_seen_selector_cardinalities(),
        vec![sc1, sc2],
        "adding estimated cardinalities must not affect seen cardinalities"
    );
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_Merge
#[test]
fn upstream_stats_test_stats_merge() {
    let stats1 = SafeStats::new();
    stats1.add_wall_time(1_000_000);
    stats1.add_fetched_series(50);
    stats1.add_fetched_chunk_bytes(42);
    stats1.add_fetched_chunks(10);
    stats1.add_sharded_queries(20);
    stats1.add_split_queries(10);
    stats1.add_queue_time(5_000_000_000);
    stats1.add_samples_processed(10);
    stats1.add_remote_execution_requests(12);
    stats1.add_equivalent_samples_read(13);
    stats1.add_physical_samples_read(14);
    stats1.add_retries(2);
    let sc1 = sc("__name__", "foo", 1, 2, 10);
    let esc1 = sc("__name__", "foo", 1, 2, 100);
    stats1.add_seen_selector_cardinality(sc1.clone());
    stats1.add_estimated_selector_cardinality(esc1.clone());

    let stats2 = SafeStats::new();
    stats2.add_wall_time(1_000_000_000);
    stats2.add_fetched_series(60);
    stats2.add_fetched_chunk_bytes(100);
    stats2.add_fetched_chunks(11);
    stats2.add_sharded_queries(21);
    stats2.add_split_queries(11);
    stats2.add_queue_time(10_000_000_000);
    stats2.add_samples_processed(20);
    stats2.add_remote_execution_requests(14);
    stats2.add_equivalent_samples_read(15);
    stats2.add_physical_samples_read(16);
    stats2.add_retries(3);
    let sc2 = sc("__name__", "bar", 3, 4, 20);
    let esc2 = sc("__name__", "bar", 3, 4, 200);
    stats2.add_seen_selector_cardinality(sc2.clone());
    stats2.add_estimated_selector_cardinality(esc2.clone());

    stats1.merge(&stats2);
    assert_eq!(stats1.load_wall_time(), 1_001_000_000);
    assert_eq!(stats1.load_fetched_series(), 110);
    assert_eq!(stats1.load_fetched_chunk_bytes(), 142);
    assert_eq!(stats1.load_fetched_chunks(), 21);
    assert_eq!(stats1.load_sharded_queries(), 41);
    assert_eq!(stats1.load_split_queries(), 21);
    assert_eq!(stats1.load_queue_time(), 15_000_000_000);
    assert_eq!(stats1.load_samples_processed(), 30);
    assert_eq!(stats1.load_remote_execution_request_count(), 26);
    assert_eq!(stats1.load_equivalent_samples_read(), 28);
    assert_eq!(stats1.load_physical_samples_read(), 30);
    assert_eq!(stats1.load_retries(), 5);
    assert_eq!(stats1.load_seen_selector_cardinalities(), vec![sc1, sc2]);
    assert_eq!(
        stats1.load_estimated_selector_cardinalities(),
        vec![esc1, esc2]
    );
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_Copy
#[test]
fn upstream_stats_test_stats_copy() {
    let stats = SafeStats::new();
    stats.add_wall_time(1);
    stats.add_fetched_series(2);
    stats.add_fetched_chunk_bytes(3);
    stats.add_fetched_chunks(4);
    stats.add_sharded_queries(5);
    stats.add_split_queries(6);
    stats.add_fetched_index_bytes(7);
    stats.add_estimated_series_count(8);
    stats.add_queue_time(9);
    stats.add_encode_time(10);
    stats.add_samples_processed(11);
    stats.add_spun_off_subqueries(12);
    stats.add_remote_execution_requests(13);
    stats.add_split_range_vectors(14);
    stats.add_equivalent_samples_read(15);
    stats.add_physical_samples_read(16);
    stats.add_retries(17);
    stats.add_seen_selector_cardinality(sc("__name__", "foo", 100, 200, 18));
    stats.add_estimated_selector_cardinality(sc("__name__", "foo", 100, 200, 19));

    let copy = stats.copy();
    assert_eq!(copy, stats);
    assert_eq!(copy.load_fetched_series(), 2);
    assert_eq!(copy.load_retries(), 17);
    assert_eq!(
        copy.load_seen_selector_cardinalities(),
        stats.load_seen_selector_cardinalities()
    );
    assert_eq!(
        copy.load_estimated_selector_cardinalities(),
        stats.load_estimated_selector_cardinalities()
    );

    let copy2 = copy.copy();
    assert_eq!(copy2, copy);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_ConcurrentMerge
#[test]
fn upstream_stats_test_stats_concurrent_merge() {
    use std::sync::Arc;

    let parent = Arc::new(SafeStats::new());
    let mut handles = Vec::new();
    for _ in 0..10 {
        let parent = Arc::clone(&parent);
        handles.push(std::thread::spawn(move || {
            let child = SafeStats::new();
            child.add_wall_time(100_000_000);
            child.add_fetched_series(50);
            child.add_fetched_chunk_bytes(1000);
            child.add_fetched_chunks(25);
            child.add_sharded_queries(5);
            child.add_split_queries(10);
            child.add_queue_time(200_000_000);
            child.add_samples_processed(100);
            child.add_remote_execution_requests(12);
            child.add_equivalent_samples_read(13);
            child.add_physical_samples_read(14);
            child.add_retries(2);
            parent.merge(&child);
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }

    assert_eq!(parent.load_wall_time(), 1_000_000_000);
    assert_eq!(parent.load_fetched_series(), 500);
    assert_eq!(parent.load_fetched_chunk_bytes(), 10_000);
    assert_eq!(parent.load_fetched_chunks(), 250);
    assert_eq!(parent.load_sharded_queries(), 50);
    assert_eq!(parent.load_split_queries(), 100);
    assert_eq!(parent.load_queue_time(), 2_000_000_000);
    assert_eq!(parent.load_samples_processed(), 1000);
    assert_eq!(parent.load_remote_execution_request_count(), 120);
    assert_eq!(parent.load_equivalent_samples_read(), 130);
    assert_eq!(parent.load_physical_samples_read(), 140);
    assert_eq!(parent.load_retries(), 20);
}

// Upstream: pkg/querier/stats/stats.go::ShouldTrackHTTPGRPCResponse (custom helper coverage)
#[test]
fn upstream_stats_custom_should_track_http_grpc_response() {
    assert!(should_track_http_grpc_response(200));
    assert!(should_track_http_grpc_response(499));
    assert!(!should_track_http_grpc_response(500));
    assert!(!should_track_http_grpc_response(503));
}
