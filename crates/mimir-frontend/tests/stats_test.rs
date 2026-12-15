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
    use mimir_frontend::querymiddleware::limits::MockLimits;
    use mimir_frontend::querymiddleware::querydetails::{
        context_with_empty_details, details_read, QUERY_DETAILS_CONTEXT_KEY,
    };
    use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;
    use mimir_frontend::querymiddleware::{Codec, Config, RoundTripper};
    use mimir_proto::statspb::SafeStats;

    struct StaticJsonRoundTripper;
    impl RoundTripper for StaticJsonRoundTripper {
        fn round_trip(
            &self,
            _request: &http::Request<Vec<u8>>,
        ) -> Result<http::Response<Vec<u8>>, mimir_frontend::querymiddleware::MiddlewareError> {
            let body = br#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"up","instance":"a"},"values":[[100,"1"],[160,"2"]]},{"metric":{"__name__":"up","instance":"b"},"values":[[100,"3"],[160,"4"],[220,"5"]]}]}}"#;
            Ok(http::Response::builder()
                .status(http::StatusCode::OK)
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(body.to_vec())
                .unwrap())
        }
    }

    let tripperware = TripperwareBuilder::new(
        Config::default(),
        Arc::new(MockLimits::default()),
        Codec::default(),
    )
    .build();
    let rt = tripperware(Arc::new(StaticJsonRoundTripper));

    let mut req = http::Request::builder()
        .method("GET")
        .uri("/prometheus/api/v1/query_range?query=up&start=100&end=220&step=60")
        .header("X-Scope-OrgID", "tenant-1")
        .body(Vec::new())
        .unwrap();
    let shared_details = context_with_empty_details(&mut req);
    let _ = QUERY_DETAILS_CONTEXT_KEY;

    let resp = rt.round_trip(&req).expect("round_trip must succeed");
    assert_eq!(resp.status(), http::StatusCode::OK);

    let details = details_read(&shared_details).unwrap();
    assert_eq!(details.response_series_count, 2);
    assert_eq!(details.response_samples_count, 5);
    assert!(details.start.is_some());
    assert!(details.end.is_some());
    assert!(details.min_t.is_some());
    assert!(details.max_t.is_some());
    let stats: &SafeStats = &details.querier_stats;
    assert!(
        stats.load_encode_time() > 0,
        "encode_time must be recorded (> 0 ns), got {}",
        stats.load_encode_time()
    );
    assert!(
        resp.extensions()
            .get::<mimir_frontend::transport::StreamingResponse>()
            .is_some(),
        "metrics query response must carry StreamingResponse marker so Server-Timing omits encode_time_seconds"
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
        BoxError, Handler, HandlerConfig, HandlerResponse, RoundTripper as TransportRoundTripper,
        StreamingResponse, TenantIds, RESPONSE_QUERY_STATS_HEADER_NAME, SERVICE_TIMING_HEADER_NAME,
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
            let (parts, body) = resp.into_parts();
            let is_streaming = parts.extensions.get::<StreamingResponse>().is_some();
            let mut out = HandlerResponse::new(parts.status, body);
            if is_streaming {
                out.content_length = -1;
            }
            out.headers = parts.headers;
            Ok(out)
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
        logged_encode > 0.0,
        "query stats log must record non-zero encode_time_seconds, got {logged_encode}"
    );
    let logged_size: usize = stats_log
        .get("response_size_bytes")
        .expect("query stats log must record response_size_bytes")
        .parse()
        .expect("response_size_bytes must be an integer");
    assert_eq!(logged_size, resp.body().len());
}
