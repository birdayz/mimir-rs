//! Ported from github.com/grafana/mimir/tools/querytee/proxy_backend_test.go

mod common;

use std::time::Duration;

use bytes::Bytes;
use http::{header, Request};
use mimir_query_tee::backend::{HttpProxyBackend, ProxyBackend};
use mimir_query_tee::config::BackendConfig;
use reqwest::Url;

fn basic_auth_header(user: &str, pass: &str) -> String {
    use base64::Engine as _;
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"))
    )
}

fn basic_user(request: &reqwest::Request) -> (String, String) {
    use base64::Engine as _;
    let value = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let encoded = value.strip_prefix("Basic ").unwrap_or("");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()
        .and_then(|b| String::from_utf8(b).ok())
        .unwrap_or_default();
    let mut parts = decoded.splitn(2, ':');
    (
        parts.next().unwrap_or("").to_string(),
        parts.next().unwrap_or("").to_string(),
    )
}

// Upstream: tools/querytee/proxy_backend_test.go::Test_ProxyBackend_createBackendRequest_HTTPBasicAuthentication
#[test]
fn test_proxy_backend_basic_auth() {
    struct Case {
        name: &'static str,
        client_auth: bool,
        tenant: Option<&'static str>,
        backend_user: &'static str,
        backend_pass: &'static str,
        expected_user: &'static str,
        expected_pass: &'static str,
    }
    let cases = [
        Case {
            name: "no auth",
            client_auth: false,
            tenant: None,
            backend_user: "",
            backend_pass: "",
            expected_user: "",
            expected_pass: "",
        },
        Case {
            name: "request auth forwarded",
            client_auth: true,
            tenant: None,
            backend_user: "",
            backend_pass: "",
            expected_user: "marco",
            expected_pass: "marco-secret",
        },
        Case {
            name: "endpoint username keeps request password",
            client_auth: true,
            tenant: None,
            backend_user: "backend",
            backend_pass: "",
            expected_user: "backend",
            expected_pass: "marco-secret",
        },
        Case {
            name: "endpoint auth wins",
            client_auth: true,
            tenant: None,
            backend_user: "backend",
            backend_pass: "backend-secret",
            expected_user: "backend",
            expected_pass: "backend-secret",
        },
        Case {
            name: "endpoint auth without request auth",
            client_auth: false,
            tenant: None,
            backend_user: "backend",
            backend_pass: "backend-secret",
            expected_user: "backend",
            expected_pass: "backend-secret",
        },
        Case {
            name: "tenant placeholder username",
            client_auth: false,
            tenant: Some("123"),
            backend_user: "__REQUEST_HEADER_X_SCOPE_ORGID__",
            backend_pass: "123-secret",
            expected_user: "123",
            expected_pass: "123-secret",
        },
    ];
    for case in cases {
        let endpoint = if case.backend_user.is_empty() {
            "http://test".to_string()
        } else {
            format!("http://{}:{}@test", case.backend_user, case.backend_pass)
        };
        let endpoint = Url::parse(&endpoint).unwrap_or_else(|_| unreachable!("valid test URL"));
        let backend = HttpProxyBackend::new(
            "test".to_string(),
            endpoint,
            Duration::from_secs(1),
            false,
            false,
            String::new(),
            BackendConfig::default(),
        );
        let mut request = Request::builder()
            .method("GET")
            .uri("/test")
            .body(Bytes::new())
            .unwrap_or_else(|_| Request::new(Bytes::new()));
        if case.client_auth {
            let auth = basic_auth_header("marco", "marco-secret");
            request.headers_mut().insert(
                header::AUTHORIZATION,
                header::HeaderValue::from_str(&auth)
                    .unwrap_or_else(|_| header::HeaderValue::from_static("")),
            );
        }
        if let Some(tenant) = case.tenant {
            request.headers_mut().insert(
                "x-scope-orgid",
                header::HeaderValue::from_str(tenant)
                    .unwrap_or_else(|_| header::HeaderValue::from_static("")),
            );
        }
        let request = backend.create_backend_request(&request);
        let (user, pass) = basic_user(&request);
        assert_eq!(user, case.expected_user, "{}", case.name);
        assert_eq!(pass, case.expected_pass, "{}", case.name);
    }
}

// Upstream: tools/querytee/proxy_backend_test.go::Test_ProxyBackend_RequestProportion
#[test]
fn test_proxy_backend_request_proportion() {
    for (configured, expected, set_to, final_expected) in [
        (None, 1.0, None, 1.0),
        (Some(0.7), 0.7, None, 0.7),
        (None, 1.0, Some(0.3), 0.3),
        (Some(1.0), 1.0, None, 1.0),
    ] {
        let config = BackendConfig {
            request_proportion: configured,
            ..Default::default()
        };
        let backend = HttpProxyBackend::new(
            "test".to_string(),
            Url::parse("http://localhost:9090").unwrap_or_else(|_| unreachable!("valid test URL")),
            Duration::from_secs(1),
            false,
            false,
            String::new(),
            config,
        );
        assert_eq!(backend.request_proportion(), expected);
        assert_eq!(backend.has_configured_proportion(), configured.is_some());
        if let Some(value) = set_to {
            backend.set_request_proportion(value);
            assert_eq!(backend.request_proportion(), final_expected);
        }
    }
}

// Upstream: tools/querytee/proxy_backend_test.go::Test_ProxyBackend_ClusterValidationLabel
#[test]
fn test_proxy_backend_cluster_validation_label() {
    for (cluster_label, expected) in [("", None), ("test-cluster", Some("test-cluster"))] {
        let backend = HttpProxyBackend::new(
            "test".to_string(),
            Url::parse("http://test").unwrap_or_else(|_| unreachable!("valid test URL")),
            Duration::from_secs(1),
            false,
            false,
            cluster_label.to_string(),
            BackendConfig::default(),
        );
        let request = Request::builder()
            .method("GET")
            .uri("/api/v1/query")
            .body(Bytes::new())
            .unwrap_or_else(|_| Request::new(Bytes::new()));
        let request = backend.create_backend_request(&request);
        assert_eq!(
            request
                .headers()
                .get("x-cluster")
                .and_then(|v| v.to_str().ok()),
            expected
        );
    }
}

// Upstream: tools/querytee/proxy_backend_test.go::Test_ProxyBackend_ShouldHandleTenants
#[test]
fn test_proxy_backend_should_handle_tenants() {
    struct Case {
        exclude: &'static [&'static str],
        include: &'static [&'static str],
        tenants: &'static [&'static str],
        expected: bool,
    }
    let cases = [
        Case {
            exclude: &[],
            include: &[],
            tenants: &["23"],
            expected: true,
        },
        Case {
            exclude: &["23"],
            include: &[],
            tenants: &[],
            expected: true,
        },
        Case {
            exclude: &["23", "432"],
            include: &[],
            tenants: &["23"],
            expected: false,
        },
        Case {
            exclude: &["23", "432"],
            include: &[],
            tenants: &["12345"],
            expected: true,
        },
        Case {
            exclude: &["23", "432"],
            include: &[],
            tenants: &["23", "432"],
            expected: false,
        },
        Case {
            exclude: &["23", "432"],
            include: &[],
            tenants: &["23", "12345"],
            expected: true,
        },
        Case {
            exclude: &[],
            include: &["23", "432"],
            tenants: &["23"],
            expected: true,
        },
        Case {
            exclude: &[],
            include: &["23", "432"],
            tenants: &["12345"],
            expected: false,
        },
        Case {
            exclude: &[],
            include: &["23"],
            tenants: &[],
            expected: false,
        },
        Case {
            exclude: &[],
            include: &["23", "432"],
            tenants: &["23", "432"],
            expected: true,
        },
        Case {
            exclude: &[],
            include: &["23", "432"],
            tenants: &["23", "12345"],
            expected: false,
        },
    ];
    for case in cases {
        let backend = HttpProxyBackend::new(
            "test".to_string(),
            Url::parse("http://localhost:9090").unwrap_or_else(|_| unreachable!("valid test URL")),
            Duration::from_secs(1),
            false,
            false,
            String::new(),
            BackendConfig {
                exclude_tenants: case.exclude.iter().map(|s| s.to_string()).collect(),
                include_tenants: case.include.iter().map(|s| s.to_string()).collect(),
                ..Default::default()
            },
        );
        let tenants: Vec<String> = case.tenants.iter().map(|s| s.to_string()).collect();
        assert_eq!(backend.should_handle_tenants(&tenants), case.expected);
    }
}
