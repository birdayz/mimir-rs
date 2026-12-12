//! Ported from github.com/grafana/mimir/tools/querytee/proxy_test.go

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::any;
use axum::Router;
use bytes::Bytes;
use http::Request as HttpRequest;
use mimir_common::logging::LogLevel;
use mimir_proto::httpgrpcpb::http_client::HttpClient;
use mimir_query_tee::backend::{HttpProxyBackend, ProxyBackend};
use mimir_query_tee::comparator::SamplesComparator;
use mimir_query_tee::config::{BackendConfig, ProxyConfig, ResponsesComparator, Route};
use mimir_query_tee::endpoint::QueryRequestDecoder;
use mimir_query_tee::{
    mimir_read_routes, validate_backend_config, CodecQueryDecoder, ComparisonResult, Proxy,
    ProxyMetrics,
};
use reqwest::Url;

fn test_routes() -> Vec<Route> {
    vec![
        Route {
            path: "/api/v1/query".to_string(),
            route_name: "api_v1_query".to_string(),
            methods: vec!["GET".to_string()],
            response_comparator: Some(Arc::new(SamplesComparator::new(Default::default()))),
            request_transformers: Vec::new(),
        },
        Route {
            path: "/api/v1/query_with_transform".to_string(),
            route_name: "api_v1_query_with_transform".to_string(),
            methods: vec!["POST".to_string()],
            response_comparator: Some(Arc::new(SamplesComparator::new(Default::default()))),
            request_transformers: vec![
                Arc::new(|mut req: HttpRequest<Bytes>, mut body: Vec<u8>, _| {
                    *req.uri_mut() = format!("{}/transformed_1", req.uri().path())
                        .parse()
                        .map_err(|e| format!("{e}"))?;
                    body.extend_from_slice(b"from 1\n");
                    Ok((req, body))
                }),
                Arc::new(|mut req: HttpRequest<Bytes>, mut body: Vec<u8>, _| {
                    *req.uri_mut() = format!("{}/transformed_2", req.uri().path())
                        .parse()
                        .map_err(|e| format!("{e}"))?;
                    body.extend_from_slice(b"from 2\n");
                    Ok((req, body))
                }),
            ],
        },
    ]
}

// Upstream: tools/querytee/proxy_test.go::Test_NewProxy
#[test]
fn test_new_proxy() {
    let cases = [
        ("empty", "", "", 1.0, "at least 1 backend is required"),
        ("one preferred", "http://blah", "blah", 1.0, ""),
        (
            "subdir",
            "http://blah.com:1234/some-sub-dir/and-another",
            "blah.com",
            1.0,
            "",
        ),
        (
            "preferred missing",
            "http://blah",
            "blah-2",
            1.0,
            "the preferred backend (hostname) has not been found among the list of configured backends",
        ),
        (
            "multiple preferred",
            "http://blah,http://other-blah",
            "blah",
            1.0,
            "",
        ),
        (
            "multiple preferred missing",
            "http://blah,http://other-blah",
            "blah-2",
            1.0,
            "the preferred backend (hostname) has not been found among the list of configured backends",
        ),
        (
            "invalid endpoint",
            "://blah",
            "",
            1.0,
            "invalid backend endpoint ://blah: relative URL without a base",
        ),
        (
            "negative proportion",
            "http://blah,http://other-blah",
            "blah",
            -0.1,
            "secondary request proportion must be between 0 and 1 (inclusive)",
        ),
        (
            "large proportion",
            "http://blah,http://other-blah",
            "blah",
            1.1,
            "secondary request proportion must be between 0 and 1 (inclusive)",
        ),
        (
            "proportion no preferred",
            "http://blah,http://other-blah",
            "",
            0.7,
            "preferred backend must be set when secondary backends request proportion is not 1",
        ),
    ];
    for (name, endpoints, preferred, proportion, expected_error) in cases {
        let cfg = ProxyConfig {
            backend_endpoints: endpoints.to_string(),
            preferred_backend: preferred.to_string(),
            secondary_backends_request_proportion: proportion,
            ..Default::default()
        };
        let result = Proxy::new(cfg, common::MockLogger::new(), test_routes(), None);
        match result {
            Ok(_) => assert!(
                expected_error.is_empty(),
                "{name}: expected error {expected_error}"
            ),
            Err(err) => assert_eq!(err, expected_error, "{name}"),
        }
    }
}

// Upstream: tools/querytee/proxy_test.go::Test_NewProxy_BackendConfigPath
#[test]
fn test_new_proxy_backend_config_path() {
    for (name, content, expected_error, expected_backends) in [
        ("empty", "", "", vec![]),
        (
            "invalid yaml",
            "- item1\n- item2",
            "failed to parse backend YAML config:",
            vec![],
        ),
        (
            "valid",
            "backend1:\n  request_headers:\n    X-Custom-Header: [\"value1\", \"value2\"]\n    Cache-Control: [\"no-store\"]\nbackend2:\n  request_headers:\n    Authorization: [\"Bearer token123\"]\n",
            "",
            vec!["backend1", "backend2"],
        ),
        (
            "missing backend",
            "backend1:\n  request_headers:\n    X-Custom-Header: [\"value1\"]\nbackend3:\n  request_headers:\n    Authorization: [\"Bearer token123\"]\n",
            "backend3 does not exist in the list of actual backends",
            vec![],
        ),
        (
            "proportions",
            "backend1:\n  request_headers:\n    X-Custom-Header: [\"value1\"]\n  request_proportion: 0.8\nbackend2:\n  request_headers:\n    Authorization: [\"Bearer token123\"]\n  request_proportion: 0.5\n",
            "",
            vec!["backend1", "backend2"],
        ),
        (
            "negative proportion",
            "backend1:\n  request_proportion: -0.1\n",
            "backend backend1: request_proportion must be between 0.0 and 1.0, got -0.100000",
            vec![],
        ),
        (
            "large proportion",
            "backend1:\n  request_proportion: 1.5\n",
            "backend backend1: request_proportion must be between 0.0 and 1.0, got 1.500000",
            vec![],
        ),
    ] {
        let file = tempfile::NamedTempFile::new().unwrap_or_else(|_| panic!("tempfile: {name}"));
        std::fs::write(file.path(), content).unwrap_or_else(|_| panic!("write: {name}"));
        let cfg = ProxyConfig {
            backend_endpoints: "http://backend1:9090,http://backend2:9090".to_string(),
            backend_config_file: file.path().to_string_lossy().to_string(),
            secondary_backends_request_proportion: 1.0,
            ..Default::default()
        };
        let result = Proxy::new(cfg, common::MockLogger::new(), test_routes(), None);
        if !expected_error.is_empty() {
            let err = result.as_ref().err().cloned().unwrap_or_default();
            assert!(err.contains(expected_error), "{name}: {err}");
            assert!(result.is_err(), "{name}");
        } else {
            let proxy = result.unwrap_or_else(|e| panic!("{name}: {e}"));
            for backend in expected_backends {
                assert!(
                    proxy.cfg.parsed_backend_config.contains_key(backend),
                    "{name}"
                );
            }
        }
    }
    let cfg = ProxyConfig {
        backend_endpoints: "http://backend1:9090,http://backend2:9090".to_string(),
        backend_config_file: "/nonexistent/path".to_string(),
        secondary_backends_request_proportion: 1.0,
        ..Default::default()
    };
    let err = Proxy::new(cfg, common::MockLogger::new(), test_routes(), None)
        .err()
        .unwrap_or_default();
    assert!(
        err.contains("failed to read backend config file (/nonexistent/path)"),
        "{err}"
    );
}

async fn spawn_backend(status: u16, body: String) -> String {
    let app = Router::new().fallback(any(move || {
        let body = body.clone();
        async move {
            Response::builder()
                .status(StatusCode::from_u16(status).unwrap_or(StatusCode::OK))
                .body(Body::from(body))
                .unwrap_or_else(|_| Response::new(Body::empty()))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|_| panic!("bind backend"));
    let addr = listener
        .local_addr()
        .unwrap_or_else(|_| panic!("addr backend"));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

// Upstream: tools/querytee/proxy_test.go::Test_Proxy_RequestsForwarding
#[tokio::test]
async fn test_proxy_requests_forwarding() {
    let query1 = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"cortex_build_info"},"value":[1583320883,"1"]}]}}"#;
    let query2 = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"cortex_build_info"},"value":[1583320883,"2"]}]}}"#;
    for (name, path, method, prefix, statuses, bodies, expected_status, expected_body) in [
        (
            "one 2xx",
            "/api/v1/query",
            "GET",
            "",
            vec![200],
            vec![query1],
            200,
            query1,
        ),
        (
            "one 5xx",
            "/api/v1/query",
            "GET",
            "",
            vec![500],
            vec![""],
            500,
            "",
        ),
        (
            "two no prefix",
            "/api/v1/query",
            "GET",
            "",
            vec![200, 200],
            vec![query1, query2],
            200,
            query1,
        ),
        (
            "two same prefix",
            "/api/v1/query",
            "GET",
            "/prometheus",
            vec![200, 200],
            vec![query1, query2],
            200,
            query1,
        ),
        (
            "preferred 4xx",
            "/api/v1/query",
            "GET",
            "",
            vec![400, 200],
            vec!["", query1],
            400,
            "",
        ),
        (
            "preferred 5xx",
            "/api/v1/query",
            "GET",
            "",
            vec![500, 200],
            vec![query1, query2],
            500,
            query1,
        ),
        (
            "non-preferred 5xx",
            "/api/v1/query",
            "GET",
            "",
            vec![200, 500],
            vec![query1, ""],
            200,
            query1,
        ),
        (
            "all 5xx",
            "/api/v1/query",
            "GET",
            "",
            vec![500, 500],
            vec![query1, ""],
            500,
            query1,
        ),
    ] {
        let mut urls = Vec::new();
        for (status, body) in statuses.iter().zip(bodies.iter()) {
            urls.push(format!(
                "{}{}",
                spawn_backend(*status, (*body).to_string()).await,
                prefix
            ));
        }
        let cfg = ProxyConfig {
            backend_endpoints: urls.join(","),
            preferred_backend: "0".to_string(),
            backend_read_timeout: mimir_config::GoDuration::from_secs(1),
            secondary_backends_request_proportion: 1.0,
            compare_responses: urls.len() == 2,
            deprecated_server_http_service_address: "127.0.0.1".to_string(),
            deprecated_server_http_service_port: 0,
            deprecated_server_grpc_service_address: "127.0.0.1".to_string(),
            deprecated_server_grpc_service_port: 0,
            ..Default::default()
        };
        let mut proxy = Proxy::new(cfg, common::MockLogger::new(), test_routes(), None)
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        proxy
            .start()
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let addr = proxy
            .http_addr()
            .unwrap_or_else(|| panic!("http addr {name}"));
        let client = reqwest::Client::new();
        let response = client
            .request(
                reqwest::Method::from_bytes(method.as_bytes()).unwrap_or(reqwest::Method::GET),
                format!("http://{addr}{path}"),
            )
            .send()
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(response.status().as_u16(), expected_status, "{name}");
        let body = response.text().await.unwrap_or_default();
        assert_eq!(body, expected_body, "{name}");
        proxy.stop().await;
    }
}

// Upstream: tools/querytee/proxy_test.go::TestProxy_Passthrough
#[tokio::test]
async fn test_proxy_passthrough() {
    for preferred in [0usize, 1] {
        let mut urls = Vec::new();
        for index in 0..2 {
            let app = Router::new().fallback(any(move |request: Request| {
                let path = request.uri().path().to_string();
                async move {
                    let body = match (index, path.as_str()) {
                        (0, "/common") => "common-0",
                        (0, "/zero") => "zero",
                        (1, "/common") => "common-1",
                        (1, "/one") => "one",
                        _ => {
                            return Response::builder()
                                .status(404)
                                .body(Body::from("404 page not found\n"))
                                .unwrap_or_else(|_| Response::new(Body::empty()))
                        }
                    };
                    Response::builder()
                        .status(200)
                        .body(Body::from(body))
                        .unwrap_or_else(|_| Response::new(Body::empty()))
                }
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .unwrap_or_else(|_| panic!("bind passthrough"));
            let addr = listener
                .local_addr()
                .unwrap_or_else(|_| panic!("addr passthrough"));
            tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            urls.push(format!("http://{addr}"));
        }
        let cfg = ProxyConfig {
            backend_endpoints: urls.join(","),
            preferred_backend: preferred.to_string(),
            backend_read_timeout: mimir_config::GoDuration::from_secs(1),
            secondary_backends_request_proportion: 1.0,
            pass_through_non_registered_routes: true,
            deprecated_server_http_service_address: "127.0.0.1".to_string(),
            deprecated_server_http_service_port: 0,
            deprecated_server_grpc_service_address: "127.0.0.1".to_string(),
            deprecated_server_grpc_service_port: 0,
            ..Default::default()
        };
        let mut proxy = Proxy::new(cfg, common::MockLogger::new(), test_routes(), None)
            .unwrap_or_else(|e| panic!("passthrough {preferred}: {e}"));
        proxy
            .start()
            .await
            .unwrap_or_else(|e| panic!("passthrough start {preferred}: {e}"));
        let addr = proxy.http_addr().unwrap_or_else(|| panic!("addr"));
        let client = reqwest::Client::new();
        for (path, expected_status, expected_body) in [
            (
                "/common",
                200,
                if preferred == 0 {
                    "common-0"
                } else {
                    "common-1"
                },
            ),
            (
                "/zero",
                if preferred == 0 { 200 } else { 404 },
                if preferred == 0 {
                    "zero"
                } else {
                    "404 page not found\n"
                },
            ),
            (
                "/one",
                if preferred == 1 { 200 } else { 404 },
                if preferred == 1 {
                    "one"
                } else {
                    "404 page not found\n"
                },
            ),
        ] {
            let response = client
                .get(format!("http://{addr}{path}"))
                .send()
                .await
                .unwrap_or_else(|e| panic!("passthrough {preferred}: {e}"));
            assert_eq!(response.status().as_u16(), expected_status, "{path}");
            assert_eq!(
                response.text().await.unwrap_or_default(),
                expected_body,
                "{path}"
            );
        }
        proxy.stop().await;
    }
}

// Upstream: tools/querytee/proxy_test.go::TestProxyHTTPGRPC
#[tokio::test]
async fn test_proxy_http_grpc() {
    let query1 = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"cortex_build_info"},"value":[1583320883,"1"]}]}}"#;
    let mut urls = Vec::new();
    for _ in 0..2 {
        urls.push(format!(
            "{}/api/v1/query",
            spawn_backend(200, query1.to_string()).await
        ));
    }
    let cfg = ProxyConfig {
        backend_endpoints: urls.join(","),
        preferred_backend: "0".to_string(),
        backend_read_timeout: mimir_config::GoDuration::from_secs(1),
        secondary_backends_request_proportion: 1.0,
        deprecated_server_http_service_address: "127.0.0.1".to_string(),
        deprecated_server_http_service_port: 0,
        deprecated_server_grpc_service_address: "127.0.0.1".to_string(),
        deprecated_server_grpc_service_port: 0,
        ..Default::default()
    };
    let mut proxy = Proxy::new(cfg, common::MockLogger::new(), test_routes(), None)
        .unwrap_or_else(|e| panic!("grpc proxy: {e}"));
    proxy
        .start()
        .await
        .unwrap_or_else(|e| panic!("grpc start: {e}"));
    let grpc_addr = proxy.grpc_addr().unwrap_or_else(|| panic!("grpc addr"));
    let mut client = HttpClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap_or_else(|e| panic!("grpc connect: {e}"));
    let response = client
        .handle(mimir_proto::httpgrpcpb::HttpRequest {
            method: "GET".to_string(),
            url: "/api/v1/query".to_string(),
            headers: Vec::new(),
            body: Bytes::new(),
        })
        .await
        .unwrap_or_else(|e| panic!("grpc handle: {e}"))
        .into_inner();
    assert_eq!(response.code, 200);
    assert_eq!(String::from_utf8_lossy(&response.body), query1);
    proxy.stop().await;
}

// Upstream: tools/querytee/proxy_test.go::TestProxyEndpoint_TimeBasedBackendSelection
#[test]
fn test_time_based_backend_selection() {
    struct BackendSpec {
        name: &'static str,
        preferred: bool,
        min_age: &'static str,
    }
    let now = chrono::Utc::now();
    let now_secs = now.timestamp().to_string();
    let old_48h = (now - chrono::Duration::hours(48)).timestamp().to_string();
    let old_2h = (now - chrono::Duration::hours(2)).timestamp().to_string();
    let old_25h = (now - chrono::Duration::hours(25)).timestamp().to_string();
    let recent_30m = (now - chrono::Duration::minutes(30))
        .timestamp()
        .to_string();
    let cases = [
        (
            "instant no time",
            "/api/v1/query",
            vec![("query", "up")],
            vec!["preferred"],
        ),
        (
            "instant current",
            "/api/v1/query",
            vec![("query", "up"), ("time", now_secs.as_str())],
            vec!["preferred"],
        ),
        (
            "instant old",
            "/api/v1/query",
            vec![("query", "up"), ("time", old_48h.as_str())],
            vec!["preferred", "recent", "old"],
        ),
        (
            "range old",
            "/api/v1/query_range",
            vec![
                ("query", "up"),
                ("start", old_48h.as_str()),
                ("end", now_secs.as_str()),
                ("step", "1h"),
            ],
            vec!["preferred", "recent", "old"],
        ),
        (
            "range recent",
            "/api/v1/query_range",
            vec![
                ("query", "up"),
                ("start", recent_30m.as_str()),
                ("end", now_secs.as_str()),
                ("step", "1m"),
            ],
            vec!["preferred"],
        ),
        (
            "zero threshold",
            "/api/v1/query",
            vec![("query", "up"), ("time", now_secs.as_str())],
            vec!["preferred", "recent"],
        ),
        (
            "preferred always",
            "/api/v1/query",
            vec![("query", "up"), ("time", recent_30m.as_str())],
            vec!["preferred"],
        ),
        (
            "two of three",
            "/api/v1/query",
            vec![("query", "up"), ("time", old_2h.as_str())],
            vec!["preferred", "short-term"],
        ),
        (
            "mixed thresholds",
            "/api/v1/query",
            vec![("query", "up"), ("time", old_25h.as_str())],
            vec!["preferred", "medium", "long"],
        ),
    ];
    for (name, path, params, expected) in cases {
        let specs = match name {
            "zero threshold" => vec![
                BackendSpec {
                    name: "preferred",
                    preferred: true,
                    min_age: "0s",
                },
                BackendSpec {
                    name: "recent",
                    preferred: false,
                    min_age: "0s",
                },
            ],
            "preferred always" => vec![BackendSpec {
                name: "preferred",
                preferred: true,
                min_age: "1h",
            }],
            "two of three" => vec![
                BackendSpec {
                    name: "preferred",
                    preferred: true,
                    min_age: "0s",
                },
                BackendSpec {
                    name: "short-term",
                    preferred: false,
                    min_age: "1h",
                },
                BackendSpec {
                    name: "long-term",
                    preferred: false,
                    min_age: "72h",
                },
            ],
            "mixed thresholds" => vec![
                BackendSpec {
                    name: "preferred",
                    preferred: true,
                    min_age: "0s",
                },
                BackendSpec {
                    name: "medium",
                    preferred: false,
                    min_age: "6h",
                },
                BackendSpec {
                    name: "long",
                    preferred: false,
                    min_age: "24h",
                },
            ],
            _ => vec![
                BackendSpec {
                    name: "preferred",
                    preferred: true,
                    min_age: "0s",
                },
                BackendSpec {
                    name: "recent",
                    preferred: false,
                    min_age: "1h",
                },
                BackendSpec {
                    name: "old",
                    preferred: false,
                    min_age: "24h",
                },
            ],
        };
        let backends: Vec<Arc<dyn ProxyBackend>> = specs
            .iter()
            .map(|spec| {
                Arc::new(HttpProxyBackend::new(
                    spec.name.to_string(),
                    Url::parse("http://localhost:9090")
                        .unwrap_or_else(|_| unreachable!("valid url")),
                    Duration::from_secs(1),
                    spec.preferred,
                    false,
                    String::new(),
                    BackendConfig {
                        min_data_queried_age: spec.min_age.to_string(),
                        ..Default::default()
                    },
                )) as Arc<dyn ProxyBackend>
            })
            .collect();
        let endpoint = mimir_query_tee::ProxyEndpoint::new(
            backends,
            Route {
                route_name: "test".to_string(),
                ..Default::default()
            },
            Arc::new(ProxyMetrics::new(None)),
            common::MockLogger::new(),
            None,
            Duration::ZERO,
            1.0,
            false,
            Arc::new(CodecQueryDecoder::default()),
        );
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (key, value) in params {
            serializer.append_pair(key, value);
        }
        let request = HttpRequest::builder()
            .method("GET")
            .uri(format!("{path}?{}", serializer.finish()))
            .body(Bytes::new())
            .unwrap_or_else(|_| HttpRequest::new(Bytes::new()));
        let selected = endpoint
            .select_backends(&request)
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let mut names: Vec<&str> = selected.iter().map(|b| b.name()).collect();
        names.sort();
        let mut expected = expected;
        expected.sort();
        assert_eq!(names, expected, "{name}");
    }
}

// Upstream: tools/querytee/proxy_test.go::TestProxyEndpoint_TenantBasedBackendSelection
#[test]
fn test_tenant_based_backend_selection() {
    struct Spec {
        name: &'static str,
        preferred: bool,
        exclude: &'static [&'static str],
        include: &'static [&'static str],
    }
    let cases = [
        (
            "no tenant",
            "",
            vec![
                Spec {
                    name: "preferred",
                    preferred: true,
                    exclude: &[],
                    include: &[],
                },
                Spec {
                    name: "secondary",
                    preferred: false,
                    exclude: &["23"],
                    include: &[],
                },
            ],
            vec!["preferred", "secondary"],
        ),
        (
            "excluded tenant",
            "23",
            vec![
                Spec {
                    name: "preferred",
                    preferred: true,
                    exclude: &[],
                    include: &[],
                },
                Spec {
                    name: "excluding",
                    preferred: false,
                    exclude: &["23", "432"],
                    include: &[],
                },
                Spec {
                    name: "other",
                    preferred: false,
                    exclude: &["42"],
                    include: &[],
                },
            ],
            vec!["preferred", "other"],
        ),
        (
            "non-excluded tenant",
            "12345",
            vec![
                Spec {
                    name: "preferred",
                    preferred: true,
                    exclude: &[],
                    include: &[],
                },
                Spec {
                    name: "excluding",
                    preferred: false,
                    exclude: &["23", "432"],
                    include: &[],
                },
            ],
            vec!["preferred", "excluding"],
        ),
        (
            "preferred always",
            "23",
            vec![
                Spec {
                    name: "preferred",
                    preferred: true,
                    exclude: &[],
                    include: &[],
                },
                Spec {
                    name: "excluding",
                    preferred: false,
                    exclude: &["23"],
                    include: &[],
                },
            ],
            vec!["preferred"],
        ),
        (
            "multi all excluded",
            "23|432",
            vec![
                Spec {
                    name: "preferred",
                    preferred: true,
                    exclude: &[],
                    include: &[],
                },
                Spec {
                    name: "excluding",
                    preferred: false,
                    exclude: &["23", "432"],
                    include: &[],
                },
            ],
            vec!["preferred"],
        ),
        (
            "multi some excluded",
            "23|12345",
            vec![
                Spec {
                    name: "preferred",
                    preferred: true,
                    exclude: &[],
                    include: &[],
                },
                Spec {
                    name: "excluding",
                    preferred: false,
                    exclude: &["23", "432"],
                    include: &[],
                },
            ],
            vec!["preferred", "excluding"],
        ),
        (
            "included tenant",
            "23",
            vec![
                Spec {
                    name: "preferred",
                    preferred: true,
                    exclude: &[],
                    include: &[],
                },
                Spec {
                    name: "including",
                    preferred: false,
                    exclude: &[],
                    include: &["23"],
                },
                Spec {
                    name: "other",
                    preferred: false,
                    exclude: &[],
                    include: &["42"],
                },
            ],
            vec!["preferred", "including"],
        ),
        (
            "no tenant with include",
            "",
            vec![
                Spec {
                    name: "preferred",
                    preferred: true,
                    exclude: &[],
                    include: &[],
                },
                Spec {
                    name: "including",
                    preferred: false,
                    exclude: &[],
                    include: &["23"],
                },
            ],
            vec!["preferred"],
        ),
        (
            "multi some not included",
            "23|12345",
            vec![
                Spec {
                    name: "preferred",
                    preferred: true,
                    exclude: &[],
                    include: &[],
                },
                Spec {
                    name: "including",
                    preferred: false,
                    exclude: &[],
                    include: &["23"],
                },
            ],
            vec!["preferred"],
        ),
    ];
    for (name, org_id, specs, expected) in cases {
        let backends: Vec<Arc<dyn ProxyBackend>> = specs
            .iter()
            .map(|spec| {
                Arc::new(HttpProxyBackend::new(
                    spec.name.to_string(),
                    Url::parse("http://localhost:9090")
                        .unwrap_or_else(|_| unreachable!("valid url")),
                    Duration::from_secs(1),
                    spec.preferred,
                    false,
                    String::new(),
                    BackendConfig {
                        exclude_tenants: spec.exclude.iter().map(|s| s.to_string()).collect(),
                        include_tenants: spec.include.iter().map(|s| s.to_string()).collect(),
                        ..Default::default()
                    },
                )) as Arc<dyn ProxyBackend>
            })
            .collect();
        let endpoint = mimir_query_tee::ProxyEndpoint::new(
            backends,
            Route {
                route_name: "test".to_string(),
                ..Default::default()
            },
            Arc::new(ProxyMetrics::new(None)),
            common::MockLogger::new(),
            None,
            Duration::ZERO,
            1.0,
            false,
            Arc::new(CodecQueryDecoder::default()),
        );
        let mut request = HttpRequest::builder()
            .method("GET")
            .uri("/api/v1/query?query=up")
            .body(Bytes::new())
            .unwrap_or_else(|_| HttpRequest::new(Bytes::new()));
        if !org_id.is_empty() {
            request.headers_mut().insert(
                "x-scope-orgid",
                http::HeaderValue::from_str(org_id)
                    .unwrap_or_else(|_| http::HeaderValue::from_static("")),
            );
        }
        let selected = endpoint.select_backends(&request).unwrap_or_default();
        let mut names: Vec<&str> = selected.iter().map(|b| b.name()).collect();
        names.sort();
        let mut expected = expected;
        expected.sort();
        assert_eq!(names, expected, "{name}");
    }
}

// Upstream: tools/querytee/proxy_test.go::TestBackendConfig_TenantsValidation
#[test]
fn test_backend_config_tenants_validation() {
    for (name, content, expected_error) in [
        (
            "exclude secondary",
            "backend1:\n  exclude_tenants: [\"23\", \"432\"]\n",
            "",
        ),
        (
            "exclude preferred",
            "backend2:\n  exclude_tenants: [\"23\"]\n",
            "backend backend2: exclude_tenants cannot be set on the preferred backend",
        ),
        (
            "include secondary",
            "backend1:\n  include_tenants: [\"23\", \"432\"]\n",
            "",
        ),
        (
            "include preferred",
            "backend2:\n  include_tenants: [\"23\"]\n",
            "backend backend2: include_tenants cannot be set on the preferred backend",
        ),
        (
            "both",
            "backend1:\n  exclude_tenants: [\"23\"]\n  include_tenants: [\"432\"]\n",
            "backend backend1: exclude_tenants and include_tenants cannot both be set",
        ),
    ] {
        let file = tempfile::NamedTempFile::new().unwrap_or_else(|_| panic!("tempfile {name}"));
        std::fs::write(file.path(), content).unwrap_or_else(|_| panic!("write {name}"));
        let cfg = ProxyConfig {
            backend_endpoints: "http://backend1:9090,http://backend2:9090".to_string(),
            preferred_backend: "backend2".to_string(),
            backend_config_file: file.path().to_string_lossy().to_string(),
            secondary_backends_request_proportion: 1.0,
            ..Default::default()
        };
        let result = Proxy::new(cfg, common::MockLogger::new(), test_routes(), None);
        if expected_error.is_empty() {
            assert!(result.is_ok(), "{name}: {:?}", result.err());
        } else {
            let err = result.as_ref().err().cloned().unwrap_or_default();
            assert!(err.contains(expected_error), "{name}: {err}");
        }
    }
}

// Upstream: tools/querytee/proxy_test.go::TestBackendConfig_TimeThresholdValidation
#[test]
fn test_backend_config_time_threshold_validation() {
    for (name, configs, expect_error, error_contains) in [
        ("valid", vec![("backend1", "24h")], false, ""),
        (
            "multiple",
            vec![
                ("backend1", "1h30m"),
                ("backend2", "168h"),
                ("backend3", "0s"),
            ],
            false,
            "",
        ),
        (
            "invalid",
            vec![("backend1", "invalid-duration")],
            true,
            "invalid min_data_queried_age format",
        ),
        ("empty", vec![("backend1", "")], false, ""),
    ] {
        let backends: Vec<Arc<dyn ProxyBackend>> = configs
            .iter()
            .map(|(name, age)| {
                Arc::new(HttpProxyBackend::new(
                    name.to_string(),
                    Url::parse("http://localhost:9090")
                        .unwrap_or_else(|_| unreachable!("valid url")),
                    Duration::from_secs(1),
                    false,
                    false,
                    String::new(),
                    BackendConfig {
                        min_data_queried_age: age.to_string(),
                        ..Default::default()
                    },
                )) as Arc<dyn ProxyBackend>
            })
            .collect();
        let mut config = BTreeMap::new();
        for (name, age) in configs {
            config.insert(
                name.to_string(),
                BackendConfig {
                    min_data_queried_age: age.to_string(),
                    ..Default::default()
                },
            );
        }
        let result = validate_backend_config(&backends, &config);
        if expect_error {
            let err = result.as_ref().err().cloned().unwrap_or_default();
            assert!(err.contains(error_contains), "{name}: {err}");
        } else {
            assert!(result.is_ok(), "{name}: {:?}", result.err());
        }
    }
}

async fn start_test_proxy(routes: Vec<Route>) -> Proxy {
    let backend = spawn_backend(418, String::new()).await;
    let cfg = ProxyConfig {
        backend_endpoints: backend,
        backend_read_timeout: mimir_config::GoDuration::from_secs(1),
        secondary_backends_request_proportion: 1.0,
        deprecated_server_http_service_address: "127.0.0.1".to_string(),
        deprecated_server_http_service_port: 0,
        deprecated_server_grpc_service_address: "127.0.0.1".to_string(),
        deprecated_server_grpc_service_port: 0,
        ..Default::default()
    };
    let mut proxy = Proxy::new(cfg, common::MockLogger::new(), routes, None)
        .unwrap_or_else(|e| panic!("test proxy: {e}"));
    proxy
        .start()
        .await
        .unwrap_or_else(|e| panic!("test proxy start: {e}"));
    proxy
}

// Upstream: tools/querytee/proxy_test.go::TestProxy_ReadyEndpoint
#[tokio::test]
async fn test_proxy_ready_endpoint() {
    let mut proxy = start_test_proxy(mimir_read_routes(&ProxyConfig::default())).await;
    let addr = proxy.http_addr().unwrap_or_else(|| panic!("addr"));
    let response = reqwest::get(format!("http://{addr}/ready"))
        .await
        .unwrap_or_else(|e| panic!("ready get: {e}"));
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("text/plain")
    );
    assert_eq!(response.text().await.unwrap_or_default(), "ready");
    proxy.stop().await;
}

// Upstream: tools/querytee/proxy_test.go::TestProxy_Pprof
#[tokio::test]
async fn test_proxy_pprof() {
    let mut proxy = start_test_proxy(mimir_read_routes(&ProxyConfig::default())).await;
    let addr = proxy.http_addr().unwrap_or_else(|| panic!("addr"));
    let response = reqwest::get(format!("http://{addr}/debug/pprof/cmdline"))
        .await
        .unwrap_or_else(|e| panic!("pprof get: {e}"));
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("text/plain")
    );
    assert!(!response.text().await.unwrap_or_default().is_empty());
    proxy.stop().await;
}

#[allow(dead_code)]
fn _unused(
    _: LogLevel,
    _: Option<&dyn QueryRequestDecoder>,
    _: Option<&dyn ResponsesComparator>,
    _: Option<ComparisonResult>,
) {
}
