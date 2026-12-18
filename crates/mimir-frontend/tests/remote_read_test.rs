//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/remote_read_test.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_frontend::querymiddleware::remote_read::{
    marshal_remote_read_request, parse_remote_read_request_values,
    parse_remote_read_request_values_without_consuming_body, remote_read_max_t, remote_read_min_t,
    remote_read_query_with_start_end, remote_read_to_metrics_query_request,
    unmarshal_remote_read_request, PromLabelMatcher, PromQuery, ReadHints, ReadRequest,
    RemoteReadRoundTripper,
};
use mimir_frontend::querymiddleware::roundtrip::{
    APIErrorType, Context, MetricsQueryHandler, MetricsQueryMiddleware, MetricsQueryRequest,
    MiddlewareError, RemoteReadQueryRequest, Response, RoundTripper,
};
use parking_lot::Mutex;

fn matcher(r#type: i32, name: &str, value: &str) -> PromLabelMatcher {
    PromLabelMatcher {
        r#type,
        name: name.to_string(),
        value: value.to_string(),
    }
}

fn make_test_remote_read_request() -> ReadRequest {
    ReadRequest {
        accepted_response_types: vec![1, 0],
        queries: vec![
            PromQuery {
                start_timestamp_ms: 0,
                end_timestamp_ms: 42,
                matchers: vec![
                    matcher(0, "__name__", "some_metric"),
                    matcher(2, "foo", ".*bar.*"),
                ],
                hints: None,
            },
            PromQuery {
                start_timestamp_ms: 10,
                end_timestamp_ms: 20,
                matchers: vec![matcher(0, "__name__", "up")],
                hints: Some(ReadHints {
                    step_ms: 1000,
                    start_ms: 10,
                    end_ms: 20,
                    ..Default::default()
                }),
            },
        ],
    }
}

fn make_test_http_request_from_remote_read(read_req: &ReadRequest) -> http::Request<Vec<u8>> {
    let body = marshal_remote_read_request(read_req).unwrap_or_default();
    http::Request::builder()
        .method("GET")
        .uri("/api/v1/read")
        .header("User-Agent", "test-user-agent")
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(body)
        .unwrap_or_else(|_| http::Request::new(Vec::new()))
}

// Upstream: pkg/frontend/querymiddleware/remote_read_test.go::TestParseRemoteReadRequestWithoutConsumingBody
#[test]
fn test_parse_remote_read_request_without_consuming_body() {
    let empty: http::Request<Vec<u8>> = http::Request::builder()
        .uri("/api/v1/read")
        .body(Vec::new())
        .unwrap_or_else(|_| http::Request::new(Vec::new()));
    assert_eq!(
        parse_remote_read_request_values_without_consuming_body(&empty)
            .unwrap_err()
            .to_string(),
        "getting snappy decoded length: snappy: corrupt input"
    );
    let second_empty: http::Request<Vec<u8>> = http::Request::builder()
        .uri("/api/v1/read")
        .body(Vec::new())
        .unwrap_or_else(|_| http::Request::new(Vec::new()));
    assert_eq!(second_empty.body(), &Vec::<u8>::new());

    let request = make_test_http_request_from_remote_read(&make_test_remote_read_request());
    let expected: BTreeMap<String, Vec<String>> = BTreeMap::from([
        ("start_0".to_string(), vec!["0".to_string()]),
        ("end_0".to_string(), vec!["42".to_string()]),
        (
            "matchers_0".to_string(),
            vec!["{__name__=\"some_metric\",foo=~\".*bar.*\"}".to_string()],
        ),
        ("start_1".to_string(), vec!["10".to_string()]),
        ("end_1".to_string(), vec!["20".to_string()]),
        (
            "matchers_1".to_string(),
            vec!["{__name__=\"up\"}".to_string()],
        ),
        (
            "hints_1".to_string(),
            vec!["{\"step_ms\":1000,\"start_ms\":10,\"end_ms\":20}".to_string()],
        ),
    ]);
    let params = parse_remote_read_request_values_without_consuming_body(&request)
        .ok()
        .flatten();
    assert_eq!(params, Some(expected.clone()));
    assert!(!request.body().is_empty());

    let direct = parse_remote_read_request_values(&make_test_remote_read_request()).ok();
    assert_eq!(direct, Some(expected));
}

#[test]
fn remote_read_snappy_errors_and_limits_match_go() {
    use mimir_frontend::querymiddleware::remote_read::{
        decode_remote_read_snappy, MAX_REMOTE_READ_QUERY_SIZE,
    };

    let err = decode_remote_read_snappy(b"\xff\xff", 2).unwrap_err();
    assert_eq!(
        err.to_string(),
        "getting snappy decoded length: snappy: corrupt input"
    );
    let err = decode_remote_read_snappy(&[], 0).unwrap_err();
    assert_eq!(
        err.to_string(),
        "getting snappy decoded length: snappy: corrupt input"
    );

    // 1048577 (MAX_REMOTE_READ_QUERY_SIZE + 1) as a Snappy decoded-length varint.
    let mut oversized = vec![0x81, 0x80, 0x40];
    oversized.extend_from_slice(&[0; 16]);
    let err = decode_remote_read_snappy(&oversized, oversized.len() as i64).unwrap_err();
    assert_eq!(
        err.to_string(),
        format!(
            "the request has been rejected because its size of {} bytes (uncompressed) exceeds the limit of {MAX_REMOTE_READ_QUERY_SIZE} bytes",
            MAX_REMOTE_READ_QUERY_SIZE + 1
        )
    );

    let err = decode_remote_read_snappy(&[], MAX_REMOTE_READ_QUERY_SIZE as i64 + 1).unwrap_err();
    assert_eq!(
        err.to_string(),
        format!(
            "the request has been rejected because its size of {} bytes (compressed) exceeds the limit of {MAX_REMOTE_READ_QUERY_SIZE} bytes",
            MAX_REMOTE_READ_QUERY_SIZE + 1
        )
    );
}

fn response() -> Response {
    Response::Prometheus(mimir_proto::queryrangepb::new_empty_prometheus_response())
}

fn counting_downstream(calls: Arc<Mutex<usize>>) -> Arc<dyn RoundTripper> {
    Arc::new(move |_req: &http::Request<Vec<u8>>| {
        *calls.lock() += 1;
        Ok(http::Response::builder()
            .status(200)
            .body(Vec::new())
            .unwrap_or_else(|_| http::Response::new(Vec::new())))
    })
}

// Upstream: pkg/frontend/querymiddleware/remote_read_test.go::TestRemoteReadRoundTripperCallsDownstreamOnAll
#[test]
fn test_remote_read_round_tripper_calls_downstream_on_all() {
    let downstream_calls = Arc::new(Mutex::new(0));
    let middleware_calls = Arc::new(Mutex::new(0));
    let middleware = Arc::new({
        let middleware_calls = middleware_calls.clone();
        mimir_frontend::querymiddleware::roundtrip::MetricsQueryMiddlewareFunc(Arc::new(
            move |next: Arc<dyn MetricsQueryHandler>| {
                *middleware_calls.lock() += 1;
                next
            },
        ))
    });
    let round_tripper =
        RemoteReadRoundTripper::new(counting_downstream(downstream_calls.clone()), middleware);
    let result = round_tripper.round_trip(&make_test_http_request_from_remote_read(
        &make_test_remote_read_request(),
    ));
    assert!(result.is_ok());
    assert_eq!(*downstream_calls.lock(), 1);
    assert_eq!(*middleware_calls.lock(), 2);

    let error_middleware = Arc::new(
        mimir_frontend::querymiddleware::roundtrip::MetricsQueryMiddlewareFunc(Arc::new(
            |_next: Arc<dyn MetricsQueryHandler>| {
                Arc::new(|_ctx: &Context, _req: &MetricsQueryRequest| {
                    Err(MiddlewareError::bad_data("TestErrorMiddleware"))
                }) as Arc<dyn MetricsQueryHandler>
            },
        )),
    );
    let downstream_calls = Arc::new(Mutex::new(0));
    let round_tripper = RemoteReadRoundTripper::new(
        counting_downstream(downstream_calls.clone()),
        error_middleware,
    );
    let err = round_tripper
        .round_trip(&make_test_http_request_from_remote_read(
            &make_test_remote_read_request(),
        ))
        .err()
        .unwrap_or_else(|| panic!("expected middleware error"));
    let expected = "remote read error (matchers_0: {__name__=\"some_metric\",foo=~\".*bar.*\"}): TestErrorMiddleware";
    assert_eq!(err.to_string(), expected);
    let api = err.into_api_error(APIErrorType::Internal);
    assert_eq!(api.error_type, APIErrorType::BadData);
    assert_eq!(api.message, expected);
    assert_eq!(api.status_code(), 400);
    assert_eq!(*downstream_calls.lock(), 0);
}

#[test]
fn remote_read_uses_request_tenants_for_limits() {
    use mimir_frontend::querymiddleware::limits::{
        new_limits_middleware, MockLimits, MultiTenantMockLimits,
    };

    let limits = MultiTenantMockLimits {
        by_tenant: [(
            "restricted".to_owned(),
            MockLimits {
                max_total_query_length: std::time::Duration::from_millis(1),
                ..Default::default()
            },
        )]
        .into(),
    };
    let calls = Arc::new(Mutex::new(0));
    let rt = RemoteReadRoundTripper::new(
        counting_downstream(calls.clone()),
        new_limits_middleware(Arc::new(limits)),
    );
    let mut req = make_test_http_request_from_remote_read(&make_test_remote_read_request());
    req.headers_mut()
        .insert("X-Scope-OrgID", "allowed".parse().unwrap());
    assert!(rt.round_trip(&req).is_ok());
    assert_eq!(*calls.lock(), 1);

    req.extensions_mut()
        .insert(vec![String::from("restricted")]);
    let err = rt.round_trip(&req).unwrap_err();
    assert!(
        err.to_string()
            .contains("query time range exceeds the limit"),
        "{err}"
    );
    assert_eq!(*calls.lock(), 1);
}

#[test]
fn remote_read_forwards_response_preferences_in_wire_order() {
    let rt = RemoteReadRoundTripper::new(
        Arc::new(|req: &http::Request<Vec<u8>>| Ok(http::Response::new(req.body().clone()))),
        capturing_middleware(1, 2),
    );
    for wire in [&[0x12, 1, 1][..], &[0x12, 3, 17, 1, 0], &[]] {
        let body = snap::raw::Encoder::new().compress_vec(wire).unwrap();
        let req = http::Request::builder()
            .method("POST")
            .uri("/api/v1/read")
            .body(body)
            .unwrap();
        let forwarded = rt.round_trip(&req).unwrap();
        assert_eq!(
            snap::raw::Decoder::new()
                .decompress_vec(forwarded.body())
                .unwrap(),
            wire
        );
    }
}

fn capturing_middleware(expected_start: i64, expected_end: i64) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(
        mimir_frontend::querymiddleware::roundtrip::MetricsQueryMiddlewareFunc(Arc::new(
            move |next: Arc<dyn MetricsQueryHandler>| {
                Arc::new(TimeClampingHandler {
                    next,
                    start: expected_start,
                    end: expected_end,
                })
            },
        )),
    )
}

struct TimeClampingHandler {
    next: Arc<dyn MetricsQueryHandler>,
    start: i64,
    end: i64,
}

impl MetricsQueryHandler for TimeClampingHandler {
    fn do_req(
        &self,
        ctx: &Context,
        req: &MetricsQueryRequest,
    ) -> Result<Response, MiddlewareError> {
        let updated = req.with_start_end(self.start, self.end)?;
        self.next.do_req(ctx, &updated)
    }
}

// Upstream: pkg/frontend/querymiddleware/remote_read_test.go::TestRemoteReadRoundTripper_ShouldAllowMiddlewaresToManipulateRequest
#[test]
fn test_remote_read_round_tripper_should_allow_middlewares_to_manipulate_request() {
    const EXPECTED_START_MS: i64 = 11;
    const EXPECTED_END_MS: i64 = 19;

    let original = make_test_remote_read_request();
    let downstream_request: Arc<Mutex<Option<http::Request<Vec<u8>>>>> = Arc::new(Mutex::new(None));
    let downstream = {
        let downstream_request = downstream_request.clone();
        Arc::new(move |req: &http::Request<Vec<u8>>| {
            *downstream_request.lock() = Some(req.clone());
            Ok(http::Response::builder()
                .status(200)
                .body(Vec::new())
                .unwrap_or_else(|_| http::Response::new(Vec::new())))
        }) as Arc<dyn RoundTripper>
    };
    let round_tripper = RemoteReadRoundTripper::new(
        downstream,
        capturing_middleware(EXPECTED_START_MS, EXPECTED_END_MS),
    );
    let result = round_tripper.round_trip(&make_test_http_request_from_remote_read(&original));
    assert!(result.is_ok());

    let downstream_request = downstream_request
        .lock()
        .clone()
        .unwrap_or_else(|| panic!("downstream not called"));
    let content_length = downstream_request
        .headers()
        .get("Content-Length")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert_eq!(content_length, downstream_request.body().len().to_string());
    assert_eq!(
        downstream_request
            .headers()
            .get("Content-Encoding")
            .and_then(|value| value.to_str().ok()),
        Some("snappy")
    );

    let mut decoded = unmarshal_remote_read_request(downstream_request.body())
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(decoded.queries.len(), original.queries.len());
    for query in &decoded.queries {
        assert_eq!(query.start_timestamp_ms, EXPECTED_START_MS);
        assert_eq!(query.end_timestamp_ms, EXPECTED_END_MS);
        if let Some(query_hints) = &query.hints {
            assert_eq!(query_hints.start_ms, EXPECTED_START_MS);
            assert_eq!(query_hints.end_ms, EXPECTED_END_MS);
        }
    }

    for query in &mut decoded.queries {
        query.start_timestamp_ms = 0;
        query.end_timestamp_ms = 0;
        if let Some(query_hints) = &mut query.hints {
            query_hints.start_ms = 0;
            query_hints.end_ms = 0;
        }
    }
    let mut expected = original;
    for query in &mut expected.queries {
        query.start_timestamp_ms = 0;
        query.end_timestamp_ms = 0;
        if let Some(query_hints) = &mut query.hints {
            query_hints.start_ms = 0;
            query_hints.end_ms = 0;
        }
    }
    assert_eq!(decoded, expected);
}

// Upstream: pkg/frontend/querymiddleware/remote_read_test.go::TestRemoteReadRoundTripper_ShouldAllowMiddlewaresToReturnEmptyResponse
#[test]
fn test_remote_read_round_tripper_should_allow_middlewares_to_return_empty_response() {
    let middleware = Arc::new(
        mimir_frontend::querymiddleware::roundtrip::MetricsQueryMiddlewareFunc(Arc::new(
            |_next: Arc<dyn MetricsQueryHandler>| {
                Arc::new(|_ctx: &Context, _req: &MetricsQueryRequest| Ok(response()))
                    as Arc<dyn MetricsQueryHandler>
            },
        )),
    );
    let downstream_request: Arc<Mutex<Option<http::Request<Vec<u8>>>>> = Arc::new(Mutex::new(None));
    let downstream = {
        let downstream_request = downstream_request.clone();
        Arc::new(move |req: &http::Request<Vec<u8>>| {
            *downstream_request.lock() = Some(req.clone());
            Ok(http::Response::builder()
                .status(200)
                .body(Vec::new())
                .unwrap_or_else(|_| http::Response::new(Vec::new())))
        }) as Arc<dyn RoundTripper>
    };
    let round_tripper = RemoteReadRoundTripper::new(downstream, middleware);
    let original = make_test_remote_read_request();
    let result = round_tripper.round_trip(&make_test_http_request_from_remote_read(&original));
    assert!(result.is_ok());
    let downstream_request = downstream_request
        .lock()
        .clone()
        .unwrap_or_else(|| panic!("downstream not called"));
    let decoded = unmarshal_remote_read_request(downstream_request.body())
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(decoded, original);
}

fn query_with_hints(start_ms: i64, end_ms: i64) -> PromQuery {
    PromQuery {
        start_timestamp_ms: 1000,
        end_timestamp_ms: 1300,
        matchers: vec![matcher(0, "pod", "pod-1")],
        hints: Some(ReadHints {
            step_ms: 123,
            func: "series".to_string(),
            start_ms,
            end_ms,
            grouping: vec!["cluster".to_string()],
            by: true,
            range_ms: 0,
        }),
    }
}

// Upstream: pkg/frontend/querymiddleware/remote_read_test.go::TestRemoteReadQueryRequest_WithStartEnd
#[test]
fn test_remote_read_query_request_with_start_end() {
    const UPDATED_START_MS: i64 = 1100;
    const UPDATED_END_MS: i64 = 1200;

    let mut query = query_with_hints(UPDATED_START_MS - 100, UPDATED_END_MS + 100);
    query.hints = None;
    let updated = remote_read_query_with_start_end(&query, UPDATED_START_MS, UPDATED_END_MS);
    assert_eq!(updated.start_timestamp_ms, UPDATED_START_MS);
    assert_eq!(updated.end_timestamp_ms, UPDATED_END_MS);
    assert_eq!(updated.matchers, query.matchers);
    assert!(updated.hints.is_none());

    let query = query_with_hints(UPDATED_START_MS - 100, UPDATED_END_MS + 100);
    let updated = remote_read_query_with_start_end(&query, UPDATED_START_MS, UPDATED_END_MS);
    let updated_hints = updated.hints.unwrap_or_default();
    assert_eq!(updated.start_timestamp_ms, UPDATED_START_MS);
    assert_eq!(updated.end_timestamp_ms, UPDATED_END_MS);
    assert_eq!(updated_hints.start_ms, UPDATED_START_MS);
    assert_eq!(updated_hints.end_ms, UPDATED_END_MS);
    assert_eq!(updated_hints.step_ms, 123);
    assert_eq!(updated_hints.func, "series");
    assert_eq!(updated_hints.grouping, vec!["cluster".to_string()]);
    assert!(updated_hints.by);

    let query = query_with_hints(UPDATED_START_MS + 10, UPDATED_END_MS - 10);
    let updated = remote_read_query_with_start_end(&query, UPDATED_START_MS, UPDATED_END_MS);
    let updated_hints = updated.hints.unwrap_or_default();
    assert_eq!(updated_hints.start_ms, UPDATED_START_MS + 10);
    assert_eq!(updated_hints.end_ms, UPDATED_END_MS - 10);

    let remote = RemoteReadQueryRequest {
        path: "/api/v1/read".to_string(),
        start: query.start_timestamp_ms,
        end: query.end_timestamp_ms,
        query: "{pod=\"pod-1\"}".to_string(),
        matchers: vec![(0, "pod".to_string(), "pod-1".to_string())],
        ..Default::default()
    };
    let via_request = MetricsQueryRequest::RemoteRead(remote)
        .with_start_end(UPDATED_START_MS, UPDATED_END_MS)
        .unwrap_or_else(|err| panic!("{err}"));
    let MetricsQueryRequest::RemoteRead(via_request) = via_request else {
        panic!("expected remote read request");
    };
    assert_eq!(via_request.start, UPDATED_START_MS);
    assert_eq!(via_request.end, UPDATED_END_MS);
    assert_eq!(via_request.query, "{pod=\"pod-1\"}");
}

// Upstream: pkg/frontend/querymiddleware/remote_read_test.go::TestRemoteReadToMetricsQueryRequest
#[test]
fn test_remote_read_to_metrics_query_request() {
    for (name, query, expected_query, expected_min_t, expected_max_t) in [
        (
            "query without hints",
            PromQuery {
                start_timestamp_ms: 10,
                end_timestamp_ms: 20,
                matchers: vec![
                    matcher(0, "__name__", "some_metric"),
                    matcher(2, "foo", ".*bar.*"),
                ],
                hints: None,
            },
            "{__name__=\"some_metric\",foo=~\".*bar.*\"}",
            10,
            20,
        ),
        (
            "query with hints",
            PromQuery {
                start_timestamp_ms: 10,
                end_timestamp_ms: 20,
                matchers: vec![matcher(0, "__name__", "up")],
                hints: Some(ReadHints {
                    start_ms: 5,
                    end_ms: 25,
                    step_ms: 1000,
                    ..Default::default()
                }),
            },
            "{__name__=\"up\"}",
            5,
            25,
        ),
        (
            "query with zero-value hints",
            PromQuery {
                start_timestamp_ms: 10,
                end_timestamp_ms: 20,
                matchers: vec![matcher(0, "__name__", "up")],
                hints: Some(ReadHints::default()),
            },
            "{__name__=\"up\"}",
            10,
            20,
        ),
    ] {
        let request = remote_read_to_metrics_query_request("something", &query)
            .unwrap_or_else(|err| panic!("{name}: {err}"));
        assert_eq!(request.get_query(), expected_query, "{name}");
        assert_eq!(request.get_step(), 0, "{name}");
        assert_eq!(request.get_start(), 10, "{name}");
        assert_eq!(request.get_end(), 20, "{name}");
        assert_eq!(remote_read_min_t(&query), expected_min_t, "{name}");
        assert_eq!(remote_read_max_t(&query), expected_max_t, "{name}");
        assert_eq!(request.get_min_t(), 10, "{name}");
        assert_eq!(request.get_max_t(), 20, "{name}");
    }
}
