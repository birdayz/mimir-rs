//! Legacy split-and-cache: per-request stats surfaced by Server-Timing and `@ start()`/`@ end()`
//! resolution against the step-aligned bounds (split_and_cache.go).

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{Cache, InstrumentedMockCache};
use mimir_frontend::querymiddleware::durations::rewrite_durations;
use mimir_frontend::querymiddleware::querydetails::{context_with_empty_details, details_read};
use mimir_frontend::querymiddleware::results_cache::{CacheExtent, DefaultCacheKeyGenerator};
use mimir_frontend::querymiddleware::roundtrip::{Config, Context, MetricsQueryRequest};
use mimir_frontend::querymiddleware::split_and_cache::{
    split_query_by_interval, SplitAndCacheMiddleware,
};
use mimir_frontend::querymiddleware::step_align::aligned_start_end;
use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;
use mimir_frontend::querymiddleware::{Codec, MockLimits, PrometheusRangeQueryRequest};
use mimir_proto::prost_types::Any;
use prost::Message;

fn range(start: i64, end: i64, step: i64, query: &str) -> MetricsQueryRequest {
    MetricsQueryRequest::Range(PrometheusRangeQueryRequest::new(
        String::new(),
        vec![],
        start,
        end,
        step,
        Duration::ZERO,
        mimir_promql::parse_expr(query).0,
        Default::default(),
        None,
        String::new(),
        vec![],
    ))
}

// Go runs the durations middleware (promql.PreprocessExpr keeps StartOrEnd) before step alignment,
// so split-and-cache must still resolve start()/end() against the aligned bounds.
#[test]
fn at_modifier_uses_step_aligned_start_and_end() {
    let req = range(
        1_700_000_013_000,
        1_700_003_613_000,
        60_000,
        "sum(rate(foo[5m] offset 1h @ start())) + foo @ end() + sum_over_time(foo[10m:1m] @ start())",
    );
    let req = rewrite_durations(&req, &Context::background()).unwrap();
    let (start, end) = aligned_start_end(req.get_start(), req.get_end(), req.get_step());
    assert_eq!(1_699_999_980_000, start);
    let aligned = req.with_start_end(start, end).unwrap();

    let split = split_query_by_interval(&aligned, Duration::from_secs(3600)).unwrap();
    assert!(!split.is_empty());
    for sub in &split {
        let query = sub.get_query();
        assert!(query.contains("@ 1699999980.000"), "{query}");
        assert!(query.contains(&format!("@ {}.000", end / 1000)), "{query}");
        assert!(!query.contains("1700000013"), "{query}");
        assert!(
            query.contains("[10m:1m] @ 1699999980.000"),
            "the subquery must carry the aligned timestamp too: {query}"
        );
    }
}

#[test]
fn split_and_cache_populates_query_details_and_stats() {
    let cache = Arc::new(InstrumentedMockCache::new());
    let config = Config {
        cache_results: true,
        split_queries_by_interval: Duration::from_secs(3600),
        max_retries: 0,
        ..Default::default()
    };
    let limits = MockLimits {
        results_cache_ttl: Duration::from_secs(3600),
        results_cache_out_of_order_window_ttl: Duration::from_secs(3600),
        ..Default::default()
    };
    let transport = TripperwareBuilder::new(config, Arc::new(limits), Codec::default())
        .with_cache(Some(cache))
        .build()(Arc::new(|_: &http::Request<Vec<u8>>| {
        Ok(http::Response::builder()
            .header("content-type", "application/json")
            .body(MATRIX.as_bytes().to_vec())
            .unwrap())
    }));

    let run = || {
        let mut req = http::Request::builder()
            .uri("/api/v1/query_range?query=up&start=0&end=14400&step=60")
            .header("X-Scope-OrgID", "test")
            .body(vec![])
            .unwrap();
        let details = context_with_empty_details(&mut req);
        transport.round_trip(&req).unwrap();
        let d = details_read(&details).unwrap().clone();
        d
    };

    let first = run();
    assert_eq!(4, first.querier_stats.load_split_queries());
    assert_eq!(0, first.results_cache_hit_bytes);
    assert!(first.results_cache_miss_bytes > 0, "{first:?}");
    assert_eq!(4, first.results_cache_miss_count);

    std::thread::sleep(Duration::from_millis(200));
    let second = run();
    assert_eq!(0, second.querier_stats.load_split_queries());
    assert!(second.results_cache_hit_bytes > 0, "{second:?}");
    assert_eq!(0, second.results_cache_miss_bytes);
    assert!(second.results_cache_hit_count > 0, "{second:?}");
}

const MATRIX: &str = r#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#;

fn extent_of_size(value_len: usize, query_timestamp_ms: i64) -> CacheExtent {
    CacheExtent {
        start: 0,
        end: 1,
        response: Some(Any {
            type_url: "type.googleapis.com/test".to_string(),
            value: vec![7u8; value_len],
        }),
        trace_id: String::new(),
        query_timestamp_ms,
    }
}

fn used_bytes_of(extent: &CacheExtent) -> i64 {
    // Go's Extent.Response.Size() is the full Any message (type_url + value).
    extent.response.as_ref().unwrap().encoded_len() as i64
}

// Go iterates the entries the cache returned: each is one hit with its retained extents' bytes, a
// duplicated request key does not double count, extents outside the TTL are filtered but their key
// still counts as found, and the remaining requested keys are misses.
#[tokio::test]
async fn fetch_cache_extents_accounts_every_returned_entry_once() {
    let cache = Arc::new(InstrumentedMockCache::new());
    let middleware = SplitAndCacheMiddleware {
        split_enabled: true,
        cache_enabled: true,
        split_interval: Duration::from_secs(3600),
        cache_unaligned_requests: false,
        max_cache_freshness: Duration::ZERO,
        cache_key_generator: DefaultCacheKeyGenerator::new(
            Duration::from_secs(3600),
            Duration::from_secs(300),
        ),
        cache: Some(Arc::clone(&cache) as Arc<dyn Cache>),
        min_cache_extent_ms: 0,
    };
    let now_ms = 1_700_000_000_000i64;
    let ttl = Duration::from_secs(3600);
    let fresh_small = extent_of_size(40, now_ms);
    let fresh_large = extent_of_size(300, now_ms);
    let expired = extent_of_size(500, now_ms - 2 * 3600 * 1000);
    let store = |key: &'static str, extents: Vec<CacheExtent>| {
        let middleware = &middleware;
        async move {
            middleware
                .store_cache_extents(key, &[], &extents, now_ms, ttl, ttl, Duration::ZERO)
                .await
        }
    };
    store("key-small", vec![fresh_small.clone()]).await;
    store("key-large", vec![fresh_large.clone(), fresh_small.clone()]).await;
    store("key-expired", vec![expired]).await;

    let keys: Vec<String> = [
        "key-small",
        "key-small",
        "key-large",
        "key-expired",
        "key-missing",
    ]
    .iter()
    .map(|k| k.to_string())
    .collect();
    let mut fetched = None;
    for _ in 0..100 {
        let got = middleware
            .fetch_cache_extents_with_usage(&[], &keys, now_ms, ttl, ttl, Duration::ZERO)
            .await;
        if got.found_keys == 3 {
            fetched = Some(got);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let fetched = fetched.expect("the stored entries were never found");

    assert_eq!(
        3, fetched.found_keys,
        "distinct returned entries, not requested keys"
    );
    assert_eq!(
        used_bytes_of(&fresh_small) + used_bytes_of(&fresh_large) + used_bytes_of(&fresh_small),
        fetched.used_bytes,
        "bytes of retained extents, each entry once; the expired extent is not used"
    );
    assert!(
        fetched.extents[0].is_empty(),
        "the last index owns a repeated key"
    );
    assert_eq!(1, fetched.extents[1].len());
    assert_eq!(2, fetched.extents[2].len());
    assert!(
        fetched.extents[3].is_empty(),
        "found but fully filtered out by the TTL"
    );
    assert!(fetched.extents[4].is_empty());
}

// Cold, warm and partially cached requests through the whole middleware: exact hit/miss counts and
// byte totals for the same query.
#[test]
fn split_and_cache_stats_are_exact_for_cold_warm_and_partial_requests() {
    let cache = Arc::new(InstrumentedMockCache::new());
    let config = Config {
        cache_results: true,
        split_queries_by_interval: Duration::from_secs(3600),
        max_retries: 0,
        ..Default::default()
    };
    let limits = MockLimits {
        results_cache_ttl: Duration::from_secs(3600),
        results_cache_out_of_order_window_ttl: Duration::from_secs(3600),
        ..Default::default()
    };
    let transport = TripperwareBuilder::new(config, Arc::new(limits), Codec::default())
        .with_cache(Some(Arc::clone(&cache) as Arc<dyn Cache>))
        .build()(Arc::new(|_: &http::Request<Vec<u8>>| {
        Ok(http::Response::builder()
            .header("content-type", "application/json")
            .body(MATRIX.as_bytes().to_vec())
            .unwrap())
    }));
    let run = |end: i64| {
        let mut req = http::Request::builder()
            .uri(format!(
                "/api/v1/query_range?query=up&start=0&end={end}&step=60"
            ))
            .header("X-Scope-OrgID", "test")
            .body(vec![])
            .unwrap();
        let details = context_with_empty_details(&mut req);
        transport.round_trip(&req).unwrap();
        let d = details_read(&details).unwrap().clone();
        d
    };

    let cold = run(7200 - 1);
    assert_eq!(2, cold.results_cache_miss_count);
    assert_eq!(0, cold.results_cache_hit_count);
    assert_eq!(0, cold.results_cache_hit_bytes);
    assert!(cold.results_cache_miss_bytes > 0);

    std::thread::sleep(Duration::from_millis(200));
    let warm = run(7200 - 1);
    assert_eq!(2, warm.results_cache_hit_count);
    assert_eq!(0, warm.results_cache_miss_count);
    assert_eq!(0, warm.results_cache_miss_bytes);
    let warm_hit_bytes = warm.results_cache_hit_bytes;
    assert!(warm_hit_bytes > 0);

    let partial = run(3 * 3600 - 1);
    assert_eq!(
        2, partial.results_cache_hit_count,
        "two of three splits are cached"
    );
    assert_eq!(1, partial.results_cache_miss_count);
    assert_eq!(warm_hit_bytes, partial.results_cache_hit_bytes);
    assert_eq!(1, partial.querier_stats.load_split_queries());
}
