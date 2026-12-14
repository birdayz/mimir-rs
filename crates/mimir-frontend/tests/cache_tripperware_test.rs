//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/{roundtrip,split_and_cache,generic_query_cache,error_caching}.go.

use async_trait::async_trait;
use http::{Request, Response};
use mimir_cache::InstrumentedMockCache;
use mimir_cache::{Cache, CacheContext, CacheError};
use mimir_frontend::querymiddleware::{
    codec::Codec,
    limits::Limits,
    roundtrip::{APIError, APIErrorType, Config, MiddlewareError},
    tripperware::TripperwareBuilder,
};
use prometheus::Registry;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct TestLimits;
impl Limits for TestLimits {
    fn results_cache_ttl_for_cardinality_query(&self, _: &str) -> Duration {
        Duration::from_secs(3600)
    }
    fn results_cache_ttl_for_labels_query(&self, _: &str) -> Duration {
        Duration::from_secs(3600)
    }
    fn results_cache_ttl_for_errors(&self, t: &str) -> Duration {
        Duration::from_secs(if t == "a" { 3600 } else { 30 })
    }
    fn results_cache_ttl(&self, _: &str) -> Duration {
        Duration::from_secs(3600)
    }
    fn results_cache_ttl_for_out_of_order_time_window(&self, _: &str) -> Duration {
        Duration::from_secs(60)
    }
    fn out_of_order_time_window(&self, t: &str) -> Duration {
        Duration::from_secs(if t == "a" { 3600 } else { 86400 })
    }
}
fn builder(cache: Arc<InstrumentedMockCache>, enable: bool) -> TripperwareBuilder {
    TripperwareBuilder::new(
        Config {
            cache_results: enable,
            split_queries_by_interval: Duration::from_secs(86400),
            ..Default::default()
        },
        Arc::new(TestLimits),
        Codec::default(),
    )
    .with_cache(Some(cache))
}
fn request(uri: &str) -> Request<Vec<u8>> {
    Request::builder()
        .uri(uri)
        .header("x-scope-orgid", "a")
        .body(vec![])
        .unwrap()
}
fn json(body: &str) -> Response<Vec<u8>> {
    Response::builder()
        .header("content-type", "application/json")
        .body(body.as_bytes().to_vec())
        .unwrap()
}
#[test]
fn cardinality_estimates_use_dedicated_cache_or_results_fallback() {
    use mimir_proto::{queryrangepb::QueryStatistics, statspb::SafeStats};
    use prost::Message;
    for dedicated in [true, false] {
        let results = Arc::new(InstrumentedMockCache::new());
        let estimates = Arc::new(InstrumentedMockCache::new());
        let mut b = builder(results.clone(), false).with_cardinality_cache(
            dedicated.then(|| estimates.clone() as Arc<dyn mimir_cache::Cache>),
        );
        b.config.sharded_queries = true;
        b.config.target_series_per_shard = 10;
        let rt = b.build()(Arc::new(|r: &Request<Vec<u8>>| {
            r.extensions()
                .get::<SafeStats>()
                .unwrap()
                .add_fetched_series(42);
            Ok(json(MATRIX))
        }));
        for uri in [
            "/api/v1/query?query=up&time=300",
            "/api/v1/query_range?query=down&start=0&end=600&step=60",
        ] {
            rt.round_trip(&request(uri)).unwrap();
            rt.round_trip(&request(uri)).unwrap();
        }
        let (used, unused) = if dedicated {
            (&estimates, &results)
        } else {
            (&results, &estimates)
        };
        assert_eq!(used.count_fetch_calls(), 4);
        assert_eq!(used.count_store_calls(), 2);
        for (key, value) in used.get_items() {
            assert!(key.starts_with("1@QS:"));
            let entry = QueryStatistics::decode(value.data.as_slice()).unwrap();
            assert_eq!(
                (entry.user_id.as_str(), entry.estimated_series_count),
                ("a", 42)
            );
        }
        assert_eq!(unused.count_fetch_calls(), 0);
    }
}
struct FailingWrites(AtomicUsize);

#[async_trait]
impl Cache for FailingWrites {
    async fn get_multi(
        &self,
        _ctx: &CacheContext,
        _keys: &[String],
        _opts: &[mimir_cache::Option],
    ) -> HashMap<String, Vec<u8>> {
        HashMap::new()
    }

    async fn get_multi_with_error(
        &self,
        _ctx: &CacheContext,
        _keys: &[String],
        _opts: &[mimir_cache::Option],
    ) -> (HashMap<String, Vec<u8>>, Option<CacheError>) {
        (HashMap::new(), None)
    }

    fn set_async(&self, _key: String, _value: Vec<u8>, _ttl: Duration) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn set_multi_async(&self, _data: HashMap<String, Vec<u8>>, _ttl: Duration) {}

    async fn set(
        &self,
        _ctx: &CacheContext,
        _key: &str,
        _value: Vec<u8>,
        _ttl: Duration,
    ) -> Result<(), CacheError> {
        Err(CacheError::ItemTooLarge)
    }

    async fn add(
        &self,
        _ctx: &CacheContext,
        _key: &str,
        _value: Vec<u8>,
        _ttl: Duration,
    ) -> Result<(), CacheError> {
        Err(CacheError::ItemTooLarge)
    }

    async fn delete(&self, _ctx: &CacheContext, _key: &str) -> Result<(), CacheError> {
        Err(CacheError::ItemTooLarge)
    }

    fn stop(&self) {}

    fn name(&self) -> String {
        "failing-writes".into()
    }
}

#[test]
fn metadata_write_failure_does_not_fail_downstream_response() {
    let cache = Arc::new(FailingWrites(AtomicUsize::new(0)));
    let rt = builder(Arc::new(InstrumentedMockCache::new()), true)
        .with_cache(Some(cache.clone()))
        .build()(Arc::new(|_: &Request<Vec<u8>>| Ok(json("metadata"))));
    assert_eq!(rt.round_trip(&request(CARD)).unwrap().body(), b"metadata");
    assert_eq!(cache.0.load(Ordering::SeqCst), 1);
}

const MATRIX: &str = r#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#;
const RANGE: &str = "/api/v1/query_range?query=up&start=0&end=600&step=60";
const CARD: &str = "/api/v1/cardinality/label_names";

#[test]
fn metadata_cache_preserves_request_and_keys_by_query_parameters() {
    let registry = Registry::new();
    let cache = Arc::new(InstrumentedMockCache::new());
    let rt = builder(cache.clone(), true)
        .with_cache_metrics_registry(&registry)
        .unwrap()
        .build()(Arc::new(|r: &Request<Vec<u8>>| {
        assert_eq!(r.extensions().get::<u64>(), Some(&123));
        let limit = r.uri().query().unwrap();
        assert!(matches!(limit, "limit=1" | "limit=2"));
        Ok(if r.uri().path().ends_with("labels") {
            json(r#"{"status":"success","data":["job"]}"#)
        } else {
            json(limit)
        })
    }));
    for path in ["/api/v1/labels", CARD] {
        for limit in [1, 2, 1] {
            let mut r = request(&format!("{path}?limit={limit}"));
            r.extensions_mut().insert(123_u64);
            let res = rt.round_trip(&r).unwrap();
            if path == CARD {
                assert_eq!(res.body(), format!("limit={limit}").as_bytes());
            }
        }
    }
    assert_eq!(cache.count_store_calls(), 4);
    for (name, expected) in [
        ("cortex_frontend_query_result_cache_requests_total", 3.),
        ("cortex_frontend_query_result_cache_hits_total", 1.),
    ] {
        let m = registry
            .gather()
            .into_iter()
            .find(|f| f.get_name() == name)
            .unwrap();
        let mut types = vec![];
        for sample in m.get_metric() {
            assert_eq!(sample.get_counter().get_value(), expected);
            let label = &sample.get_label()[0];
            assert_eq!(label.get_name(), "request_type");
            types.push(label.get_value());
        }
        types.sort();
        assert_eq!(types, ["cardinality", "label_names_and_values"]);
    }
}
#[test]
fn metadata_cache_bypasses_compound_no_store_and_respects_enable_switch() {
    for enabled in [true, false] {
        let cache = Arc::new(InstrumentedMockCache::new());
        let calls = Arc::new(AtomicUsize::default());
        let rt = builder(cache.clone(), enabled).build()(Arc::new({
            let calls = calls.clone();
            move |_: &Request<Vec<u8>>| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(json("{}"))
            }
        }));
        let mut r = request(CARD);
        rt.round_trip(&r).unwrap();
        rt.round_trip(&r).unwrap();
        r.headers_mut()
            .append("cache-control", "other".parse().unwrap());
        r.headers_mut()
            .append("cache-control", "private, no-store".parse().unwrap());
        rt.round_trip(&r).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), if enabled { 2 } else { 3 });
        assert_eq!(cache.count_store_calls(), i32::from(enabled));
    }
}
#[test]
fn range_no_store_bypasses_reads_and_writes() {
    for response_no_store in [false, true] {
        let cache = Arc::new(InstrumentedMockCache::new());
        let calls = Arc::new(AtomicUsize::default());
        let rt = builder(cache.clone(), true).build()(Arc::new({
            let calls = calls.clone();
            move |_: &Request<Vec<u8>>| {
                calls.fetch_add(1, Ordering::SeqCst);
                let mut res = json(MATRIX);
                if response_no_store {
                    res.headers_mut()
                        .insert("cache-control", "no-store".parse().unwrap());
                }
                Ok(res)
            }
        }));
        let mut r = request(RANGE);
        rt.round_trip(&r).unwrap();
        rt.round_trip(&r).unwrap();
        let (fetch, store) = (cache.count_fetch_calls(), cache.count_store_calls());
        r.headers_mut()
            .insert("cache-control", "no-store".parse().unwrap());
        rt.round_trip(&r).unwrap();
        assert_eq!(
            (cache.count_fetch_calls(), cache.count_store_calls()),
            (fetch, store)
        );
        assert_eq!(store, i32::from(!response_no_store));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            if response_no_store { 3 } else { 2 }
        );
    }
}
#[test]
fn federated_window_uses_longest_window_for_cached_extent() {
    let cache = Arc::new(InstrumentedMockCache::new());
    let rt =
        builder(cache.clone(), true).build()(Arc::new(|_: &Request<Vec<u8>>| Ok(json(MATRIX))));
    let end = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        - 7200)
        / 60
        * 60;
    let mut r = request(&format!(
        "/api/v1/query_range?query=up&start={}&end={end}&step=60",
        end - 600
    ));
    r.extensions_mut()
        .insert(vec!["a".to_string(), "b".to_string()]);
    rt.round_trip(&r).unwrap();
    cache.advance(Duration::from_secs(120));
    let stores = cache.count_store_calls();
    assert!(stores > 0);
    rt.round_trip(&r).unwrap();
    assert!(cache.count_store_calls() > stores);
}
#[test]
fn error_cache_on_range_and_instant_uses_request_tenants_ttl_and_options() {
    for uri in [RANGE, "/api/v1/query?query=up&time=300"] {
        let cache = Arc::new(InstrumentedMockCache::new());
        let calls = Arc::new(AtomicUsize::default());
        let mut b = builder(cache.clone(), true);
        b.config.cache_errors = true;
        let rt = b.build()(Arc::new({
            let calls = calls.clone();
            move |_: &Request<Vec<u8>>| {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(MiddlewareError::from_api(APIError::new(
                    APIErrorType::Exec,
                    "query failed",
                )))
            }
        }));
        let mut r = request(uri);
        r.extensions_mut()
            .insert(vec!["a".to_string(), "b".to_string()]);
        for n in [1, 1] {
            assert_eq!(
                rt.round_trip(&r).unwrap_err().api_error.unwrap().error_type,
                APIErrorType::Exec
            );
            assert_eq!(calls.load(Ordering::SeqCst), n);
        }
        cache.advance(Duration::from_secs(31));
        rt.round_trip(&r).unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        r.headers_mut()
            .insert("cache-control", "no-store".parse().unwrap());
        rt.round_trip(&r).unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}

#[test]
fn middleware_cache_keys_are_versioned_exactly_once() {
    let assert_versioned = |cache: &InstrumentedMockCache| {
        let items = cache.get_items();
        assert!(!items.is_empty());
        for key in items.keys() {
            assert!(key.starts_with("1@"), "unversioned key {key}");
            assert!(!key.starts_with("1@1@"), "double-versioned key {key}");
        }
    };

    let results = Arc::new(InstrumentedMockCache::new());
    let rt = builder(results.clone(), true).build()(Arc::new(|r: &Request<Vec<u8>>| {
        Ok(if r.uri().path().ends_with("labels") {
            json(r#"{"status":"success","data":["job"]}"#)
        } else if r.uri().path().ends_with("query_range") {
            json(MATRIX)
        } else {
            json("{}")
        })
    }));
    let card = format!("{CARD}?limit=1");
    for uri in [RANGE, "/api/v1/labels?limit=1", card.as_str()] {
        rt.round_trip(&request(uri)).unwrap();
    }
    assert_versioned(&results);

    let errors = Arc::new(InstrumentedMockCache::new());
    let mut b = builder(errors.clone(), true);
    b.config.cache_errors = true;
    let rt = b.build()(Arc::new(|_: &Request<Vec<u8>>| {
        Err(MiddlewareError::from_api(APIError::new(
            APIErrorType::Exec,
            "query failed",
        )))
    }));
    rt.round_trip(&request(RANGE)).unwrap_err();
    assert_versioned(&errors);

    for dedicated in [true, false] {
        let results = Arc::new(InstrumentedMockCache::new());
        let estimates = Arc::new(InstrumentedMockCache::new());
        let mut b = builder(results.clone(), false).with_cardinality_cache(
            dedicated.then(|| estimates.clone() as Arc<dyn mimir_cache::Cache>),
        );
        b.config.sharded_queries = true;
        b.config.target_series_per_shard = 10;
        let rt = b.build()(Arc::new(|r: &Request<Vec<u8>>| {
            r.extensions()
                .get::<mimir_proto::statspb::SafeStats>()
                .unwrap()
                .add_fetched_series(42);
            Ok(json(MATRIX))
        }));
        rt.round_trip(&request("/api/v1/query?query=up&time=300"))
            .unwrap();
        assert_versioned(if dedicated { &estimates } else { &results });
    }

    let limiter_cache = Arc::new(InstrumentedMockCache::new());
    let rt = builder(limiter_cache.clone(), false)
        .with_limited_queries(Arc::new(|_| {
            vec![mimir_frontend::querymiddleware::query_limiter::LimitedQuery {
                query: "up".to_string(),
                allowed_frequency: Duration::from_secs(60),
                reason: "too frequent".to_string(),
                id: "rule-1".to_string(),
            }]
        }))
        .build()(Arc::new(|_: &Request<Vec<u8>>| Ok(json(MATRIX))));
    rt.round_trip(&request(RANGE)).unwrap();
    let limiter_items = limiter_cache.get_items();
    assert!(!limiter_items.is_empty());
    for key in limiter_items.keys() {
        assert!(key.starts_with("1@QL:"), "expected 1@QL: prefix, got {key}");
    }
}
