//! Legacy split-and-cache: per-request stats surfaced by Server-Timing and `@ start()`/`@ end()`
//! resolution against the step-aligned bounds (split_and_cache.go).

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::InstrumentedMockCache;
use mimir_frontend::querymiddleware::durations::rewrite_durations;
use mimir_frontend::querymiddleware::querydetails::{context_with_empty_details, details_read};
use mimir_frontend::querymiddleware::roundtrip::{Config, Context, MetricsQueryRequest};
use mimir_frontend::querymiddleware::split_and_cache::split_query_by_interval;
use mimir_frontend::querymiddleware::step_align::aligned_start_end;
use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;
use mimir_frontend::querymiddleware::{Codec, MockLimits, PrometheusRangeQueryRequest};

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
        "sum(rate(foo[5m] offset 1h @ start())) + foo @ end()",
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
