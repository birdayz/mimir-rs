//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/stats_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_frontend::querymiddleware::roundtrip::{
    new_empty_prometheus_response, Context, MetricsQueryHandler, MetricsQueryRequest, Response,
};
use mimir_frontend::querymiddleware::stats::{
    extract_min_max_time, new_query_details, new_query_stats_middleware, QueryStatsCounters,
};
use mimir_proto::cortexpb::{FloatHistogram, FloatHistogramPair, FloatSample};
use mimir_proto::queryrangepb::{PrometheusData, PrometheusResponse, SampleStream};

fn range_request(query: &str) -> MetricsQueryRequest {
    MetricsQueryRequest::Range(
        mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
            path: "/query_range".to_string(),
            start: 0,
            end: 30 * 60 * 1000,
            step: 30 * 1000,
            lookback_delta: Duration::from_secs(5 * 60),
            query_expr: mimir_frontend::querymiddleware::parse_query(query).ok(),
            ..Default::default()
        },
    )
}

struct Handler(Option<Response>);

impl MetricsQueryHandler for Handler {
    fn do_req(
        &self,
        _ctx: &Context,
        _req: &MetricsQueryRequest,
    ) -> mimir_frontend::querymiddleware::roundtrip::HandlerResult {
        Ok(self.0.clone().unwrap_or_else(new_empty_prometheus_response))
    }
}

// Upstream: pkg/frontend/querymiddleware/stats_test.go::Test_queryStatsMiddleware_Do
#[test]
fn test_query_stats_middleware_do() {
    let counters = Arc::new(parking_lot::Mutex::new(QueryStatsCounters::default()));
    let details = new_query_details();
    let middleware = new_query_stats_middleware(counters.clone());
    let handler = middleware.wrap(Arc::new(Handler(None)));
    let ctx = Context::background()
        .with_tenant("test")
        .with_query_details(details.clone());
    let request = range_request(r#"sum(sum_over_time(metric{app="test",namespace=~"short"}[5m]))"#);
    assert!(handler.do_req(&ctx, &request).is_ok());

    let counters = counters.lock();
    assert_eq!(counters.regexp_matchers, 1);
    assert_eq!(counters.regexp_matchers_optimized, 1);
    assert_eq!(counters.expression_bytes, vec![("test".to_string(), 61)]);
    drop(counters);

    let details = details.lock();
    assert_eq!(details.start, 0);
    assert_eq!(details.end, 30 * 60 * 1000);
    assert_eq!(details.step_ms, 30 * 1000);
    assert_eq!(details.lookback_delta, Duration::from_secs(5 * 60));
}

// Upstream: pkg/frontend/querymiddleware/stats_test.go::Test_queryStatsMiddleware_ResponseDetails
#[test]
fn test_query_stats_middleware_response_details() {
    for (response, expected_series, expected_samples) in [
        (None, 0, 0),
        (
            Some(PrometheusResponse {
                status: "success".to_string(),
                data: Some(PrometheusData {
                    result_type: "matrix".to_string(),
                    result: vec![],
                }),
                ..Default::default()
            }),
            0,
            0,
        ),
        (
            Some(PrometheusResponse {
                status: "success".to_string(),
                data: Some(PrometheusData {
                    result_type: "matrix".to_string(),
                    result: vec![
                        SampleStream {
                            samples: vec![
                                FloatSample {
                                    value: 1.0,
                                    timestamp_ms: 0,
                                },
                                FloatSample {
                                    value: 2.0,
                                    timestamp_ms: 1000,
                                },
                            ],
                            ..Default::default()
                        },
                        SampleStream {
                            samples: vec![FloatSample {
                                value: 3.0,
                                timestamp_ms: 0,
                            }],
                            ..Default::default()
                        },
                    ],
                }),
                ..Default::default()
            }),
            2,
            3,
        ),
        (
            Some(PrometheusResponse {
                status: "success".to_string(),
                data: Some(PrometheusData {
                    result_type: "vector".to_string(),
                    result: vec![
                        SampleStream {
                            histograms: vec![FloatHistogramPair {
                                histogram: Some(FloatHistogram::default()),
                                timestamp_ms: 0,
                            }],
                            ..Default::default()
                        },
                        SampleStream {
                            histograms: vec![FloatHistogramPair {
                                histogram: Some(FloatHistogram::default()),
                                timestamp_ms: 0,
                            }],
                            ..Default::default()
                        },
                    ],
                }),
                ..Default::default()
            }),
            2,
            2,
        ),
        (
            Some(PrometheusResponse {
                status: "success".to_string(),
                data: Some(PrometheusData {
                    result_type: "matrix".to_string(),
                    result: vec![SampleStream {
                        samples: vec![FloatSample {
                            value: 1.0,
                            timestamp_ms: 0,
                        }],
                        histograms: vec![FloatHistogramPair {
                            histogram: Some(FloatHistogram::default()),
                            timestamp_ms: 1000,
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }),
            1,
            2,
        ),
    ] {
        let counters = Arc::new(parking_lot::Mutex::new(QueryStatsCounters::default()));
        let details = new_query_details();
        let middleware = new_query_stats_middleware(counters);
        let handler = middleware.wrap(Arc::new(Handler(response.map(Response::Prometheus))));
        let ctx = Context::background()
            .with_tenant("test")
            .with_query_details(details.clone());
        assert!(handler.do_req(&ctx, &range_request("metric")).is_ok());
        let details = details.lock();
        assert_eq!(details.response_series_count, expected_series);
        assert_eq!(details.response_samples_count, expected_samples);
    }
}

// Upstream: pkg/frontend/querymiddleware/stats_test.go::Test_queryStatsMiddleware_Do
#[test]
fn test_extract_min_max_time_remote_read() {
    let request = MetricsQueryRequest::RemoteRead(
        mimir_frontend::querymiddleware::roundtrip::RemoteReadQueryRequest {
            start: 1000,
            end: 2000,
            ..Default::default()
        },
    );
    assert_eq!(
        extract_min_max_time(&request, Duration::ZERO),
        (1001, 2000, true)
    );
}

#[test]
fn test_query_stats_middleware_populates_shared_query_details_and_encode_time() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::UNIX_EPOCH;
    use mimir_frontend::querymiddleware::limits::MockLimits;
    use mimir_frontend::querymiddleware::querydetails::{
        context_with_empty_details, details_read, QueryDetailsContext,
    };
    use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;
    use mimir_frontend::querymiddleware::{Codec, Config, RoundTripper};
    use mimir_proto::statspb::SafeStats;

    struct CountingJsonRoundTripper(AtomicUsize);
    impl RoundTripper for CountingJsonRoundTripper {
        fn round_trip(
            &self,
            _request: &http::Request<Vec<u8>>,
        ) -> Result<http::Response<Vec<u8>>, mimir_frontend::querymiddleware::MiddlewareError> {
            let call = self.0.fetch_add(1, Ordering::SeqCst);
            let body: &[u8] = if call == 0 {
                br#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"up","instance":"a"},"values":[[100,"1"],[160,"2"]]},{"metric":{"__name__":"up","instance":"b"},"values":[[100,"3"],[160,"4"],[220,"5"]]}]}}"#
            } else {
                br#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"up","instance":"c"},"values":[[20,"6"],[100,"7"]]}]}}"#
            };
            Ok(http::Response::builder()
                .status(http::StatusCode::OK)
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(body.to_vec())
                .unwrap())
        }
    }

    let lookback = Duration::from_secs(300);
    let codec = Codec::new(lookback, "json".to_string(), &[]);
    let tripperware = TripperwareBuilder::new(
        Config::default(),
        Arc::new(MockLimits::default()),
        codec,
    )
    .with_encode_timer(Arc::new(|_| Duration::from_millis(12)))
    .build();
    let rt = tripperware(Arc::new(CountingJsonRoundTripper(AtomicUsize::new(0))));

    // Request 1: pre-epoch start (-10s = -10_000ms), end 50s, step 10s.
    // min_t = -10_000 - (300_000 - 1) = -309_999ms (pre-epoch).
    let mut req1 = http::Request::builder()
        .method("GET")
        .uri("/prometheus/api/v1/query_range?query=up&start=-10&end=50&step=10")
        .header("X-Scope-OrgID", "tenant-1")
        .body(Vec::new())
        .unwrap();
    let shared_details = context_with_empty_details(&mut req1);

    let resp1 = rt.round_trip(&req1).expect("req1 round_trip must succeed");
    assert_eq!(resp1.status(), http::StatusCode::OK);
    assert!(
        resp1
            .extensions()
            .get::<mimir_frontend::transport::StreamingResponse>()
            .is_some(),
        "metrics query response must carry StreamingResponse marker"
    );

    {
        let details = details_read(&shared_details).unwrap();
        assert_eq!(details.response_series_count, 2);
        assert_eq!(details.response_samples_count, 5);
        assert_eq!(details.start, Some(UNIX_EPOCH - Duration::from_secs(10)));
        assert_eq!(details.end, Some(UNIX_EPOCH + Duration::from_secs(50)));
        assert_eq!(
            details.min_t,
            Some(UNIX_EPOCH - Duration::from_millis(309_999))
        );
        assert_eq!(details.max_t, Some(UNIX_EPOCH + Duration::from_secs(50)));
        assert_eq!(details.step, Duration::from_secs(10));
        assert_eq!(details.lookback_delta, lookback);
        let stats: &SafeStats = &details.querier_stats;
        assert_eq!(stats.load_encode_time(), 12_000_000);
    }

    // Request 2 shares the same SharedQueryDetails with a later window [20s, 100s] step 15s:
    // start/min_t must stay at the earlier pre-epoch bounds, end/max_t must advance to 100s,
    // and series/samples/encode_time must accumulate.
    let mut req2 = http::Request::builder()
        .method("GET")
        .uri("/prometheus/api/v1/query_range?query=up&start=20&end=100&step=15")
        .header("X-Scope-OrgID", "tenant-1")
        .body(Vec::new())
        .unwrap();
    req2.extensions_mut().insert(QueryDetailsContext {
        details: Arc::clone(&shared_details),
    });
    req2.extensions_mut()
        .insert(shared_details.read().unwrap().querier_stats.clone());
    let resp2 = rt.round_trip(&req2).expect("req2 round_trip must succeed");
    assert_eq!(resp2.status(), http::StatusCode::OK);

    let details = details_read(&shared_details).unwrap();
    assert_eq!(details.response_series_count, 3);
    assert_eq!(details.response_samples_count, 7);
    assert_eq!(details.start, Some(UNIX_EPOCH - Duration::from_secs(10)));
    assert_eq!(details.end, Some(UNIX_EPOCH + Duration::from_secs(100)));
    assert_eq!(
        details.min_t,
        Some(UNIX_EPOCH - Duration::from_millis(309_999))
    );
    assert_eq!(details.max_t, Some(UNIX_EPOCH + Duration::from_secs(100)));
    assert_eq!(details.step, Duration::from_secs(15));
    assert_eq!(details.lookback_delta, lookback);
    assert_eq!(details.querier_stats.load_encode_time(), 24_000_000);
}

#[test]
fn test_query_stats_middleware_populates_shared_bounds_for_info_without_explicit_selector() {
    use std::time::UNIX_EPOCH;
    use mimir_frontend::querymiddleware::querydetails::{
        details_read, QueryDetailsContext, QUERY_DETAILS_CONTEXT_KEY,
    };

    let lookback = Duration::from_secs(5 * 60);
    let eval_time_ms: i64 = 1_700_000_000_000;
    let query = "info(vector(1))";
    let (expr, res) = mimir_promql::promqlext::parse_expr(query);
    assert!(res.is_ok(), "info(vector(1)) must parse with experimental functions enabled");
    let req = MetricsQueryRequest::Instant(
        mimir_frontend::querymiddleware::PrometheusInstantQueryRequest {
            path: "/prometheus/api/v1/query".to_string(),
            time: eval_time_ms,
            query_expr: expr,
            lookback_delta: lookback,
            ..Default::default()
        },
    );

    let (min_t, max_t, ok) = extract_min_max_time(&req, lookback);
    assert!(ok);
    let expected_min_t = eval_time_ms - (lookback.as_millis() as i64 - 1);
    assert_eq!(min_t, expected_min_t);
    assert_eq!(max_t, eval_time_ms);

    let counters = Arc::new(parking_lot::Mutex::new(QueryStatsCounters::default()));
    let middleware = new_query_stats_middleware(counters);
    let handler = middleware.wrap(Arc::new(Handler(None)));
    let shared = QueryDetailsContext::new_empty().details;
    let ctx = Context::background()
        .with_tenant("tenant-1")
        .with_value(QUERY_DETAILS_CONTEXT_KEY, Arc::clone(&shared));
    assert!(handler.do_req(&ctx, &req).is_ok());

    let details = details_read(&shared).unwrap();
    assert_eq!(
        details.min_t,
        Some(UNIX_EPOCH + Duration::from_millis(expected_min_t as u64))
    );
    assert_eq!(
        details.max_t,
        Some(UNIX_EPOCH + Duration::from_millis(eval_time_ms as u64))
    );
}

#[test]
fn test_metrics_query_omits_encode_time_from_server_timing_but_logs_it() {
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use mimir_common::logging::{LogLevel, Logger};
    use mimir_frontend::querymiddleware::limits::MockLimits;
    use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;
    use mimir_frontend::querymiddleware::{Codec, Config, RoundTripper};
    use mimir_frontend::transport::{
        handler_response_from_http, BoxError, Handler, HandlerConfig, HandlerResponse,
        RoundTripper as TransportRoundTripper, TenantIds, RESPONSE_QUERY_STATS_HEADER_NAME,
        SERVICE_TIMING_HEADER_NAME,
    };

    struct StaticJsonRoundTripper;
    impl RoundTripper for StaticJsonRoundTripper {
        fn round_trip(
            &self,
            _request: &http::Request<Vec<u8>>,
        ) -> Result<http::Response<Vec<u8>>, mimir_frontend::querymiddleware::MiddlewareError> {
            let body = br#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"up"},"values":[[100,"1"],[160,"2"]]}]}}"#;
            Ok(http::Response::builder()
                .status(http::StatusCode::OK)
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(body.to_vec())
                .unwrap())
        }
    }

    struct Adapter(Arc<dyn RoundTripper>);
    impl TransportRoundTripper for Adapter {
        fn round_trip(&self, request: http::Request<Vec<u8>>) -> Result<HandlerResponse, BoxError> {
            let resp = self
                .0
                .round_trip(&request)
                .map_err(|err| Box::new(err) as BoxError)?;
            Ok(handler_response_from_http(resp))
        }
    }

    struct CaptureLogger(Arc<Mutex<Vec<BTreeMap<String, String>>>>);
    impl Logger for CaptureLogger {
        fn log(&self, _level: LogLevel, fields: &[(&str, &str)]) {
            let mut map = BTreeMap::new();
            for (k, v) in fields {
                map.insert((*k).to_string(), (*v).to_string());
            }
            self.0.lock().unwrap().push(map);
        }
    }

    let tripperware = TripperwareBuilder::new(
        Config::default(),
        Arc::new(MockLimits::default()),
        Codec::default(),
    )
    .with_encode_timer(Arc::new(|_| Duration::from_millis(12)))
    .build();
    let rt = tripperware(Arc::new(StaticJsonRoundTripper));
    let logs = Arc::new(Mutex::new(Vec::new()));
    let handler = Handler::new(
        HandlerConfig {
            query_stats_enabled: true,
            ..HandlerConfig::default()
        },
        Arc::new(Adapter(rt)),
        Arc::new(CaptureLogger(Arc::clone(&logs))),
        None,
    );

    let mut req = http::Request::builder()
        .method("GET")
        .uri("/prometheus/api/v1/query_range?query=up&start=100&end=160&step=60")
        .header("X-Scope-OrgID", "tenant-1")
        .header(RESPONSE_QUERY_STATS_HEADER_NAME, "true")
        .body(Vec::new())
        .unwrap();
    req.extensions_mut()
        .insert(TenantIds(vec!["tenant-1".to_string()]));

    let resp = handler.serve_http(req);
    assert_eq!(resp.status(), http::StatusCode::OK);

    let server_timing = resp
        .headers()
        .get(SERVICE_TIMING_HEADER_NAME)
        .and_then(|v| v.to_str().ok())
        .expect("Server-Timing header must be present");
    assert!(
        !server_timing.contains("encode_time_seconds"),
        "streamed metrics query Server-Timing must omit encode_time_seconds, got: {server_timing}"
    );
    assert!(
        server_timing.contains("response_size_bytes;val=-1"),
        "streamed metrics query Server-Timing must report response_size_bytes;val=-1, got: {server_timing}"
    );

    let logged = logs.lock().unwrap();
    let stats_log = logged
        .iter()
        .find(|m| m.get("msg").map(String::as_str) == Some("query stats"))
        .expect("expected query stats log line");
    let logged_encode: f64 = stats_log
        .get("encode_time_seconds")
        .expect("query stats log must record encode_time_seconds")
        .parse()
        .expect("encode_time_seconds must be a float");
    assert!(
        (logged_encode - 0.012).abs() < 1e-9,
        "query stats log must record exact 12ms encode_time_seconds (0.012), got {logged_encode}"
    );
    let logged_size: usize = stats_log
        .get("response_size_bytes")
        .expect("query stats log must record response_size_bytes")
        .parse()
        .expect("response_size_bytes must be an integer");
    assert_eq!(logged_size, resp.body().len());
}
