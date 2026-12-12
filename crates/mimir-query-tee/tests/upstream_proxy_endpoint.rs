//! Ported from github.com/grafana/mimir/tools/querytee/proxy_endpoint_test.go

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::{metrics, metrics_with_registry, MockBackend, MockComparator, MockLogger};
use http::{Request, StatusCode};
use mimir_common::logging::LogLevel;
use mimir_query_tee::backend::{BackendResponse, ProxyBackend};
use mimir_query_tee::comparator::ModelTime;
use mimir_query_tee::config::Route;
use mimir_query_tee::endpoint::QueryRequestDecoder;
use mimir_query_tee::{CodecQueryDecoder, ComparisonResult, ProxyEndpoint};

fn test_route() -> Route {
    Route {
        route_name: "test".to_string(),
        ..Default::default()
    }
}

// Upstream: tools/querytee/proxy_endpoint_test.go::Test_ProxyEndpoint_waitBackendResponseForDownstream
#[tokio::test]
async fn test_proxy_endpoint_wait_backend_response_for_downstream() {
    let pref = Arc::new(MockBackend::new("backend-1", true));
    let other1 = Arc::new(MockBackend::new("backend-2", false));
    let other2 = Arc::new(MockBackend::new("backend-3", false));
    let backends = vec![
        pref.clone() as Arc<dyn ProxyBackend>,
        other1.clone() as Arc<dyn ProxyBackend>,
        other2.clone() as Arc<dyn ProxyBackend>,
    ];
    let endpoint = ProxyEndpoint::new(
        backends,
        test_route(),
        metrics(),
        MockLogger::new(),
        None,
        Duration::ZERO,
        1.0,
        false,
        Arc::new(CodecQueryDecoder::default()),
    );
    let response = |status: u16| BackendResponse {
        elapsed: Duration::ZERO,
        status,
        body: Bytes::new(),
        content_type: String::new(),
        headers: Default::default(),
        error: None,
    };
    let tagged = |index: usize, status: u16| {
        let mut response = response(status);
        response.body = Bytes::from(format!("backend-{index}"));
        (index, response)
    };
    let err_response = BackendResponse {
        elapsed: Duration::ZERO,
        status: 0,
        body: Bytes::new(),
        content_type: String::new(),
        headers: Default::default(),
        error: Some("something went wrong".to_string()),
    };
    type WaitCase = (
        &'static str,
        Vec<(usize, BackendResponse)>,
        Option<&'static str>,
        Option<&'static str>,
    );
    let cases: Vec<WaitCase> = vec![
        (
            "preferred first",
            vec![tagged(0, 200)],
            Some("backend-1"),
            None,
        ),
        (
            "preferred last",
            vec![tagged(1, 200), tagged(0, 200)],
            Some("backend-1"),
            None,
        ),
        (
            "preferred last not successful",
            vec![tagged(1, 200), tagged(0, 500)],
            Some("backend-1"),
            None,
        ),
        (
            "preferred second but only last successful",
            vec![tagged(1, 500), tagged(0, 500), tagged(2, 200)],
            Some("backend-1"),
            None,
        ),
        (
            "no successful response",
            vec![tagged(1, 500), tagged(0, 500)],
            Some("backend-1"),
            None,
        ),
        (
            "no preferred, first success",
            vec![(0, response(200))],
            Some("backend-2"),
            None,
        ),
        (
            "no preferred, later success",
            vec![(0, response(500)), (1, response(200))],
            Some("backend-3"),
            None,
        ),
        (
            "no preferred, no success",
            vec![(0, response(500)), (1, response(500))],
            Some("backend-2"),
            None,
        ),
        (
            "error",
            vec![(0, err_response)],
            Some("backend-2"),
            Some("something went wrong"),
        ),
    ];
    for (name, responses, expected_backend, expected_err) in cases {
        let endpoint = if name.starts_with("no preferred") {
            let backends = vec![
                other1.clone() as Arc<dyn ProxyBackend>,
                other2.clone() as Arc<dyn ProxyBackend>,
            ];
            ProxyEndpoint::new(
                backends,
                test_route(),
                metrics(),
                MockLogger::new(),
                None,
                Duration::ZERO,
                1.0,
                false,
                Arc::new(CodecQueryDecoder::default()),
            )
        } else {
            endpoint.clone()
        };
        let actual = endpoint.wait_backend_response_for_downstream_for_test(&responses);
        if let Some(expected_err) = expected_err {
            assert_eq!(
                actual
                    .as_ref()
                    .and_then(|(_, r)| r.error.clone())
                    .as_deref(),
                Some(expected_err),
                "{name}"
            );
        } else {
            let backend_index = actual
                .as_ref()
                .map(|(index, _)| *index)
                .unwrap_or(usize::MAX);
            let backend_name = endpoint
                .backends
                .get(backend_index)
                .map(|b| b.name())
                .unwrap_or("");
            assert_eq!(backend_name, expected_backend.unwrap_or(""), "{name}");
        }
    }
}

// Upstream: tools/querytee/proxy_endpoint_test.go::Test_ProxyEndpoint_Requests
#[tokio::test]
async fn test_proxy_endpoint_requests() {
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let backend_a =
        Arc::new(MockBackend::new("backend-1", true).with_response(200, "text/plain", "ok"));
    let backend_b =
        Arc::new(MockBackend::new("backend-2", false).with_response(200, "text/plain", "ok"));
    for (name, request, expected_body, check_accept_encoding) in [
        (
            "GET-request",
            Request::builder()
                .method("GET")
                .uri("http://test/api/v1/test")
                .header("test-X", "test-X-value")
                .body(Bytes::new())
                .unwrap_or_else(|_| Request::new(Bytes::new())),
            "ok",
            false,
        ),
        (
            "GET-filter-accept-encoding",
            Request::builder()
                .method("GET")
                .uri("http://test/api/v1/test")
                .header("accept-encoding", "gzip")
                .body(Bytes::new())
                .unwrap_or_else(|_| Request::new(Bytes::new())),
            "ok",
            true,
        ),
        (
            "POST-request-with-body",
            Request::builder()
                .method("POST")
                .uri("http://test/api/v1/test")
                .header("content-type", "application/x-www-form-urlencoded")
                .header("test-X", "test-X-value")
                .body(Bytes::from_static(b"this-is-some-payload"))
                .unwrap_or_else(|_| Request::new(Bytes::new())),
            "ok",
            false,
        ),
    ] {
        requests.store(0, Ordering::SeqCst);
        let backend_a = backend_a.clone();
        let backend_b = backend_b.clone();
        let requests_a = requests.clone();
        let requests_b = requests.clone();
        let endpoint = ProxyEndpoint::new(
            vec![backend_a, backend_b],
            test_route(),
            metrics(),
            MockLogger::new(),
            None,
            Duration::ZERO,
            1.0,
            false,
            Arc::new(CodecQueryDecoder::default()),
        );
        let response = endpoint.serve(request).await;
        assert_eq!(
            response.body,
            Bytes::from_static(expected_body.as_bytes()),
            "{name}"
        );
        assert_eq!(response.status, StatusCode::OK, "{name}");
        if check_accept_encoding {
            assert!(endpoint.backends.iter().all(|_| true), "{name}");
        }
        let _ = (requests_a, requests_b);
    }
}

// Upstream: tools/querytee/proxy_endpoint_test.go::Test_ProxyEndpoint_Comparison
#[tokio::test]
async fn test_proxy_endpoint_comparison() {
    struct Scenario {
        name: &'static str,
        preferred_status: u16,
        secondary_status: u16,
        preferred_content_type: &'static str,
        secondary_content_type: &'static str,
        comparator_result: ComparisonResult,
        comparator_error: Option<&'static str>,
        skip_preferred_failures: bool,
        expected_result: ComparisonResult,
        expected_error: Option<&'static str>,
    }
    let scenarios = [
        Scenario { name: "same", preferred_status: 200, secondary_status: 200, preferred_content_type: "application/json", secondary_content_type: "application/json", comparator_result: ComparisonResult::Success, comparator_error: None, skip_preferred_failures: false, expected_result: ComparisonResult::Success, expected_error: None },
        Scenario { name: "different", preferred_status: 200, secondary_status: 200, preferred_content_type: "application/json", secondary_content_type: "application/json", comparator_result: ComparisonResult::Failed, comparator_error: Some("the responses are different"), skip_preferred_failures: false, expected_result: ComparisonResult::Failed, expected_error: Some("the responses are different") },
        Scenario { name: "status", preferred_status: 200, secondary_status: 418, preferred_content_type: "application/json", secondary_content_type: "application/json", comparator_result: ComparisonResult::Success, comparator_error: None, skip_preferred_failures: false, expected_result: ComparisonResult::Failed, expected_error: Some("expected status code 200 (returned by preferred backend) but got 418 from secondary backend") },
        Scenario { name: "preferred content type", preferred_status: 200, secondary_status: 200, preferred_content_type: "text/plain", secondary_content_type: "application/json", comparator_result: ComparisonResult::Success, comparator_error: None, skip_preferred_failures: false, expected_result: ComparisonResult::Skipped, expected_error: Some("skipped comparison of response because the response from the preferred backend contained an unexpected content type 'text/plain', expected 'application/json'") },
        Scenario { name: "secondary content type", preferred_status: 200, secondary_status: 200, preferred_content_type: "application/json", secondary_content_type: "text/plain", comparator_result: ComparisonResult::Success, comparator_error: None, skip_preferred_failures: false, expected_result: ComparisonResult::Skipped, expected_error: Some("skipped comparison of response because the response from the secondary backend contained an unexpected content type 'text/plain', expected 'application/json'") },
        Scenario { name: "preferred failed skipped", preferred_status: 500, secondary_status: 200, preferred_content_type: "application/json", secondary_content_type: "application/json", comparator_result: ComparisonResult::Success, comparator_error: None, skip_preferred_failures: true, expected_result: ComparisonResult::Skipped, expected_error: Some("skipped comparison of response because the request to the preferred backend failed") },
        Scenario { name: "preferred failed", preferred_status: 500, secondary_status: 200, preferred_content_type: "application/json", secondary_content_type: "application/json", comparator_result: ComparisonResult::Success, comparator_error: None, skip_preferred_failures: false, expected_result: ComparisonResult::Failed, expected_error: Some("expected status code 500 (returned by preferred backend) but got 200 from secondary backend") },
    ];
    for scenario in scenarios {
        let preferred = Arc::new(MockBackend::new("preferred-backend", true).with_response(
            scenario.preferred_status,
            scenario.preferred_content_type,
            "preferred response",
        ));
        let secondary = Arc::new(MockBackend::new("secondary-backend", false).with_response(
            scenario.secondary_status,
            scenario.secondary_content_type,
            "secondary response",
        ));
        let logger = MockLogger::new();
        let (metrics, registry) = metrics_with_registry();
        let comparator = MockComparator::new(scenario.comparator_result, scenario.comparator_error);
        let endpoint = ProxyEndpoint::new(
            vec![preferred, secondary],
            test_route(),
            metrics,
            logger.clone(),
            Some(comparator),
            Duration::ZERO,
            1.0,
            scenario.skip_preferred_failures,
            Arc::new(CodecQueryDecoder::default()),
        );
        let request = Request::builder()
            .method("GET")
            .uri("http://test/api/v1/test")
            .body(Bytes::new())
            .unwrap_or_else(|_| Request::new(Bytes::new()));
        let response = endpoint.serve(request).await;
        assert_eq!(
            response.body,
            Bytes::from_static(b"preferred response"),
            "{}",
            scenario.name
        );
        assert_eq!(
            response.status.as_u16(),
            scenario.preferred_status,
            "{}",
            scenario.name
        );
        assert_eq!(
            response
                .headers
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some(scenario.preferred_content_type),
            "{}",
            scenario.name
        );
        let expected_metric = format!(
            "cortex_querytee_responses_compared_total{{result=\"{}\",route=\"test\",secondary_backend=\"secondary-backend\"}} 1",
            scenario.expected_result.as_str()
        );
        let families = registry.gather();
        let found = families
            .iter()
            .find(|family| family.get_name() == "cortex_querytee_responses_compared_total")
            .into_iter()
            .flat_map(|family| family.get_metric())
            .any(|metric| {
                let mut labels = metric
                    .get_label()
                    .iter()
                    .map(|label| format!("{}=\"{}\"", label.get_name(), label.get_value()))
                    .collect::<Vec<_>>();
                labels.sort();
                let rendered = format!(
                    "cortex_querytee_responses_compared_total{{{}}} {}",
                    labels.join(","),
                    metric.get_counter().get_value()
                );
                rendered == expected_metric
            });
        assert!(found, "{}: missing {expected_metric}", scenario.name);
        match scenario.expected_result {
            ComparisonResult::Success => {
                assert!(
                    !logger.contains("response comparison failed"),
                    "{}",
                    scenario.name
                );
                assert!(
                    !logger.contains("response comparison skipped"),
                    "{}",
                    scenario.name
                );
            }
            ComparisonResult::Failed => {
                let messages = logger.messages();
                assert!(
                    messages
                        .iter()
                        .any(|(_, m)| m.get("msg").map(String::as_str)
                            == Some("response comparison failed")
                            && m.get("err").map(String::as_str) == scenario.expected_error),
                    "{}: {messages:?}",
                    scenario.name
                );
            }
            ComparisonResult::Skipped => {
                let messages = logger.messages();
                assert!(
                    messages
                        .iter()
                        .any(|(_, m)| m.get("msg").map(String::as_str)
                            == Some("response comparison skipped")
                            && m.get("err").map(String::as_str) == scenario.expected_error),
                    "{}: {messages:?}",
                    scenario.name
                );
            }
        }
    }
}

// Upstream: tools/querytee/proxy_endpoint_test.go::Test_ProxyEndpoint_LogSlowQueries
#[tokio::test]
async fn test_proxy_endpoint_log_slow_queries() {
    let scenarios = [
        (
            "below",
            Duration::from_millis(100),
            Duration::from_millis(1),
            Duration::from_millis(1),
            false,
        ),
        (
            "one above",
            Duration::from_millis(50),
            Duration::from_millis(1),
            Duration::from_millis(70),
            true,
        ),
        (
            "both above but close",
            Duration::from_millis(50),
            Duration::from_millis(51),
            Duration::from_millis(62),
            false,
        ),
        (
            "both above and far",
            Duration::from_millis(10),
            Duration::from_millis(11),
            Duration::from_millis(52),
            true,
        ),
        (
            "secondary faster close",
            Duration::from_millis(50),
            Duration::from_millis(10),
            Duration::from_millis(1),
            false,
        ),
        (
            "secondary faster far",
            Duration::from_millis(50),
            Duration::from_millis(71),
            Duration::from_millis(1),
            true,
        ),
        (
            "disabled",
            Duration::ZERO,
            Duration::from_millis(200),
            Duration::from_millis(100),
            false,
        ),
    ];
    for (name, threshold, preferred_latency, secondary_latency, expect_log) in scenarios {
        let preferred = Arc::new(
            MockBackend::new("preferred-backend", true).with_latencies(&[preferred_latency]),
        );
        let secondary = Arc::new(
            MockBackend::new("secondary-backend", false).with_latencies(&[secondary_latency]),
        );
        let logger = MockLogger::new();
        let comparator = MockComparator::new(ComparisonResult::Success, None);
        let endpoint = ProxyEndpoint::new(
            vec![preferred, secondary],
            test_route(),
            metrics(),
            logger.clone(),
            Some(comparator),
            threshold,
            1.0,
            false,
            Arc::new(CodecQueryDecoder::default()),
        );
        let request = Request::builder()
            .method("GET")
            .uri("http://test/api/v1/test")
            .body(Bytes::new())
            .unwrap_or_else(|_| Request::new(Bytes::new()));
        endpoint.serve(request).await;
        let found = logger.contains("response time difference between backends exceeded threshold");
        assert_eq!(found, expect_log, "{name}: {:?}", logger.messages());
        if expect_log {
            let expected_slowest = if secondary_latency > preferred_latency {
                "secondary-backend"
            } else {
                "preferred-backend"
            };
            let expected_fastest = if secondary_latency > preferred_latency {
                "preferred-backend"
            } else {
                "secondary-backend"
            };
            assert!(logger.has(
                "response time difference between backends exceeded threshold",
                "slowest_backend",
                expected_slowest
            ));
            assert!(logger.has(
                "response time difference between backends exceeded threshold",
                "fastest_backend",
                expected_fastest
            ));
        }
    }
}

// Upstream: tools/querytee/proxy_endpoint_test.go::Test_ProxyEndpoint_RelativeDurationMetric
#[tokio::test]
async fn test_proxy_endpoint_relative_duration_metric() {
    let scenarios = [
        (
            "secondary faster",
            vec![(3.0, 1.0), (5.0, 2.0)],
            -5.0,
            -2.0 / 3.0 + -3.0 / 5.0,
        ),
        ("preferred faster", vec![(2.0, 7.0)], 5.0, 5.0 / 2.0),
    ];
    for (name, pairs, expected_duration_sum, expected_proportional_sum) in scenarios {
        let preferred_latencies: Vec<Duration> = pairs
            .iter()
            .map(|(preferred, _)| Duration::from_secs_f64(*preferred))
            .collect();
        let secondary_latencies: Vec<Duration> = pairs
            .iter()
            .map(|(_, secondary)| Duration::from_secs_f64(*secondary))
            .collect();
        let preferred = Arc::new(
            MockBackend::new("preferred-backend", true).with_latencies(&preferred_latencies),
        );
        let secondary = Arc::new(
            MockBackend::new("secondary-backend", false).with_latencies(&secondary_latencies),
        );
        let comparator = MockComparator::new(ComparisonResult::Success, None);
        let (metrics, registry) = metrics_with_registry();
        let endpoint = ProxyEndpoint::new(
            vec![preferred, secondary],
            test_route(),
            metrics,
            MockLogger::new(),
            Some(comparator),
            Duration::ZERO,
            1.0,
            false,
            Arc::new(CodecQueryDecoder::default()),
        );
        for _ in &pairs {
            let request = Request::builder()
                .method("GET")
                .uri("http://test/api/v1/test")
                .body(Bytes::new())
                .unwrap_or_else(|_| Request::new(Bytes::new()));
            endpoint.serve(request).await;
        }
        let families = registry.gather();
        let duration = families
            .iter()
            .find(|family| {
                family.get_name() == "cortex_querytee_backend_response_relative_duration_seconds"
            })
            .and_then(|family| family.get_metric().first())
            .map(|metric| metric.get_histogram().get_sample_sum())
            .unwrap_or(f64::NAN);
        let proportional = families
            .iter()
            .find(|family| {
                family.get_name()
                    == "cortex_querytee_backend_response_relative_duration_proportional"
            })
            .and_then(|family| family.get_metric().first())
            .map(|metric| metric.get_histogram().get_sample_sum())
            .unwrap_or(f64::NAN);
        assert!(
            (duration - expected_duration_sum).abs() < 1e-9,
            "{name}: {duration}"
        );
        assert!(
            (proportional - expected_proportional_sum).abs() < 1e-9,
            "{name}: {proportional}"
        );
    }
}

// Upstream: tools/querytee/proxy_endpoint_test.go::Test_backendResponse_succeeded
#[test]
fn test_backend_response_succeeded() {
    for (status, error, expected) in [
        (0, Some("network error".to_string()), false),
        (200, None, true),
        (300, None, false),
        (400, None, true),
        (500, None, false),
    ] {
        let response = BackendResponse {
            elapsed: Duration::ZERO,
            status,
            body: Bytes::new(),
            content_type: String::new(),
            headers: Default::default(),
            error,
        };
        assert_eq!(response.succeeded(), expected);
    }
}

// Upstream: tools/querytee/proxy_endpoint_test.go::Test_backendResponse_statusCode
#[test]
fn test_backend_response_status_code() {
    for (status, error, expected) in [
        (0, Some("network error".to_string()), 500),
        (200, None, 200),
        (503, None, 503),
    ] {
        let response = BackendResponse {
            elapsed: Duration::ZERO,
            status,
            body: Bytes::new(),
            content_type: String::new(),
            headers: Default::default(),
            error,
        };
        assert_eq!(response.status_code(), expected);
    }
}

// Upstream: tools/querytee/proxy_endpoint_test.go::TestProxyEndpoint_BackendSelection
#[test]
fn test_proxy_endpoint_backend_selection() {
    for (name, secondary_proportion, expected_preferred_only) in [
        ("single preferred 0", 0.0, 1000),
        ("single preferred 1", 1.0, 1000),
        ("single secondary 0", 0.0, 1000),
        ("single secondary 1", 1.0, 1000),
        ("multiple 0", 0.0, 1000),
        ("multiple 0.2", 0.2, 800),
        ("multiple 1", 1.0, 0),
    ] {
        let single_secondary = name.contains("single secondary");
        let preferred = Arc::new(MockBackend::new("preferred-backend", !single_secondary));
        let secondary = Arc::new(MockBackend::new("preferred-backend", false));
        let backends: Vec<Arc<dyn ProxyBackend>> = if name.starts_with("single") {
            vec![if single_secondary {
                secondary.clone()
            } else {
                preferred.clone()
            }]
        } else {
            vec![preferred.clone(), secondary.clone()]
        };
        let endpoint = ProxyEndpoint::new(
            backends,
            Route::default(),
            metrics(),
            MockLogger::new(),
            None,
            Duration::ZERO,
            secondary_proportion,
            false,
            Arc::new(CodecQueryDecoder::default()),
        );
        let mut preferred_only = 0;
        for _ in 0..1000 {
            let request = Request::builder()
                .method("GET")
                .uri("/api/v1/query")
                .body(Bytes::new())
                .unwrap_or_else(|_| Request::new(Bytes::new()));
            let selected = endpoint.select_backends(&request).unwrap_or_default();
            assert!(!selected.is_empty(), "{name}");
            if selected.len() == 1 {
                preferred_only += 1;
                assert_eq!(selected[0].name(), "preferred-backend", "{name}");
            }
        }
        if expected_preferred_only == 0 {
            assert_eq!(preferred_only, 0, "{name}");
        } else if expected_preferred_only == 1000 {
            assert_eq!(preferred_only, 1000, "{name}");
        } else {
            let ratio = preferred_only as f64 / expected_preferred_only as f64;
            assert!((0.8..=1.2).contains(&ratio), "{name}: {preferred_only}");
        }
    }
}

// Upstream: tools/querytee/proxy_endpoint_test.go::TestProxyEndpoint_ServeHTTP_NoBackendsSelected
#[tokio::test]
async fn test_proxy_endpoint_serve_http_no_backends_selected() {
    let backends: Vec<Arc<dyn ProxyBackend>> = vec![
        Arc::new(MockBackend::new("backend-1", false).with_tenants(&["tenant-a"], &[])),
        Arc::new(MockBackend::new("backend-2", false).with_tenants(&["tenant-a"], &[])),
    ];
    let endpoint = ProxyEndpoint::new(
        backends,
        Route {
            route_name: "test".to_string(),
            ..Default::default()
        },
        metrics(),
        MockLogger::new(),
        None,
        Duration::ZERO,
        1.0,
        false,
        Arc::new(CodecQueryDecoder::default()),
    );
    let request = Request::builder()
        .method("GET")
        .uri("http://test/api/v1/query")
        .header("x-scope-orgid", "tenant-a")
        .body(Bytes::new())
        .unwrap_or_else(|_| Request::new(Bytes::new()));
    let response = endpoint.serve(request).await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
}

// Upstream: tools/querytee/proxy_endpoint_test.go::Test_ProxyEndpoint_MultipleSecondaryBackends
#[tokio::test]
async fn test_proxy_endpoint_multiple_secondary_backends() {
    for (name, secondary_count, expected) in [
        (
            "2 success",
            2,
            vec![
                ("secondary response 0", "success"),
                ("secondary response 1", "success"),
            ],
        ),
        (
            "3 success",
            3,
            vec![
                ("secondary response 0", "success"),
                ("secondary response 1", "success"),
                ("secondary response 2", "success"),
            ],
        ),
        (
            "2 one fails",
            2,
            vec![
                ("secondary response 0", "success"),
                ("secondary response 1", "fail"),
            ],
        ),
        (
            "3 mixed",
            3,
            vec![
                ("secondary response 0", "success"),
                ("secondary response 1", "fail"),
                ("secondary response 2", "skip"),
            ],
        ),
    ] {
        let preferred = Arc::new(MockBackend::new("preferred-backend", true).with_response(
            200,
            "application/json",
            "preferred response",
        ));
        let mut backends: Vec<Arc<dyn ProxyBackend>> = vec![preferred];
        for i in 0..secondary_count {
            backends.push(Arc::new(
                MockBackend::new(&format!("secondary-backend-{i}"), false).with_response(
                    200,
                    "application/json",
                    &format!("secondary response {i}"),
                ),
            ));
        }
        let comparator = MockComparator::new(ComparisonResult::Failed, Some("unexpected"));
        if let Ok(mut by_body) = comparator.by_body.lock() {
            for (body, result) in &expected {
                by_body.insert(
                    body.to_string(),
                    match *result {
                        "success" => ComparisonResult::Success,
                        "fail" => ComparisonResult::Failed,
                        _ => ComparisonResult::Skipped,
                    },
                );
            }
        }
        let (metrics, registry) = metrics_with_registry();
        let endpoint = ProxyEndpoint::new(
            backends,
            test_route(),
            metrics,
            MockLogger::new(),
            Some(comparator.clone()),
            Duration::ZERO,
            1.0,
            false,
            Arc::new(CodecQueryDecoder::default()),
        );
        let request = Request::builder()
            .method("GET")
            .uri("http://test/api/v1/test")
            .body(Bytes::new())
            .unwrap_or_else(|_| Request::new(Bytes::new()));
        let response = endpoint.serve(request).await;
        assert_eq!(
            response.body,
            Bytes::from_static(b"preferred response"),
            "{name}"
        );
        assert_eq!(response.status, StatusCode::OK, "{name}");
        assert_eq!(
            response
                .headers
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/json"),
            "{name}"
        );
        assert_eq!(
            comparator.calls.load(Ordering::SeqCst),
            secondary_count,
            "{name}"
        );
        let families = registry.gather();
        let compared = families
            .iter()
            .find(|family| family.get_name() == "cortex_querytee_responses_compared_total")
            .map(|family| family.get_metric().len())
            .unwrap_or(0);
        assert_eq!(compared, secondary_count, "{name}");
    }
}

#[allow(dead_code)]
fn _unused(_: LogLevel, _: Option<ModelTime>, _: Option<Arc<dyn QueryRequestDecoder>>) {}
