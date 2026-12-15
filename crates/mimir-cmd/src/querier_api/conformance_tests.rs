//! Targeted conformance regressions for querier_api CORS boundaries, cardinality httpgrpc
//! propagation, and remote-read handler metrics isolation.

use axum::body::to_bytes;
use axum::http::header;
use mimir_config::{LimitsConfig, MimirConfig};
use mimir_distributor::query::QueryError;
use mimir_proto::httpgrpcpb::HttpResponse;
use prometheus::Registry;

use super::cardinality::distributor_error;
use super::tests::{harness, harness_with, worker};

#[tokio::test(flavor = "multi_thread")]
async fn vary_origin_is_set_only_on_prometheus_router_routes_not_custom_or_auth_errors() {
    let h = harness();

    // Prometheus promRouter routes emit Vary: Origin on both 200 and 400.
    for path in [
        "/prometheus/api/v1/query?query=1&time=1000",
        "/prometheus/api/v1/query?query=invalid(((",
        "/prometheus/api/v1/labels",
    ] {
        let resp = worker(&h, "GET", path, Some("tenant-a")).await;
        assert!(
            resp.headers
                .get_all(header::VARY)
                .iter()
                .any(|v| v.to_str().ok() == Some("Origin")),
            "expected Vary: Origin on promRouter route {path}, headers: {:?}",
            resp.headers
        );
    }

    // Custom Mimir handlers (/metadata, /read, /cardinality/*) MUST NOT emit Vary: Origin.
    for (method, path) in [
        ("GET", "/prometheus/api/v1/metadata"),
        ("POST", "/prometheus/api/v1/read"),
        ("GET", "/prometheus/api/v1/cardinality/label_values?label_names[]=job"),
    ] {
        let resp = worker(&h, method, path, Some("tenant-a")).await;
        assert!(
            resp.headers.get(header::VARY).is_none(),
            "custom Mimir route {method} {path} must not emit Vary: Origin, got {:?}",
            resp.headers
        );
    }

    // Auth rejection (missing X-Scope-OrgID) happens before dispatch and must NOT emit Vary: Origin.
    let unauth = worker(&h, "GET", "/prometheus/api/v1/query?query=1&time=1000", None).await;
    assert_eq!(unauth.status, 401);
    assert!(
        unauth.headers.get(header::VARY).is_none(),
        "auth rejection must not emit Vary: Origin, got {:?}",
        unauth.headers
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cardinality_distributor_error_uses_typed_httpgrpc_and_never_matches_plain_strings() {
    // 1. Typed httpgrpc error with non-limit body -> exact HTTP code and body bytes preserved.
    let status = mimir_proto::grpcutilpb::status_with_http_response(
        &HttpResponse {
            code: 422,
            headers: Vec::new(),
            body: b"custom httpgrpc body".to_vec().into(),
        },
        "custom httpgrpc body",
    );
    let resp = distributor_error(QueryError::from(status), "hint");
    assert_eq!(resp.status().as_u16(), 422);
    let body = to_bytes(resp.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(body.as_ref(), b"custom httpgrpc body");

    // 2. Untyped plain QueryError with identical limit-looking text MUST stay HTTP 500
    // (proving no brittle string-matching fallback exists).
    let plain = QueryError::message(
        "label values cardinality request label names limit (limit: 1 actual: 2) exceeded",
    );
    let plain_resp = distributor_error(plain, "hint");
    assert_eq!(plain_resp.status().as_u16(), 500);
}

#[tokio::test(flavor = "multi_thread")]
async fn mimir_remote_read_route_does_not_observe_prometheus_vendor_gate_metrics() {
    let reg = Registry::new();
    let _ops = crate::targets_querier::register_querier_operational_metrics(&reg, None, true)
        .expect("register querier operational metrics");

    let mut limits = LimitsConfig::default();
    limits.cardinality_analysis_enabled = true;
    let h = harness_with(MimirConfig::default(), limits, "mimir", None, false);

    // Send a malformed POST /read request through Mimir's custom handler.
    let resp = worker(&h, "POST", "/prometheus/api/v1/read", Some("tenant-a")).await;
    assert_eq!(resp.status, 400);

    let families = reg.gather();
    let queries = families
        .iter()
        .find(|mf| mf.get_name() == "prometheus_remote_read_handler_queries")
        .unwrap();
    assert_eq!(queries.get_metric()[0].get_gauge().get_value(), 0.0);

    let gate = families
        .iter()
        .find(|mf| mf.get_name() == "prometheus_remote_read_handler_gate_wait_duration_seconds")
        .unwrap();
    assert_eq!(gate.get_metric()[0].get_histogram().get_sample_count(), 0);
    assert!(gate.get_metric()[0].get_histogram().get_bucket().is_empty());
}
