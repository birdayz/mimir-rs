//! HTTP router integration tests for remote-write wire decoding.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use mimir_distributor::distributor_test_support::{make_write_request, prepare, PrepConfig};
use mimir_distributor::http_server::{router, HttpPushHandler};
use mimir_distributor::push::{PushMetrics, RetryConfig};
use mimir_proto::cortexpb::WriteRequest;
use mimir_proto::zerocopy::from_write_request_to_rw2;
use prost::Message;
use tower::ServiceExt;

fn snappy(body: &[u8]) -> Vec<u8> {
    snap::raw::Encoder::new()
        .compress_vec(body)
        .expect("snappy encode")
}

fn push_request(body: Vec<u8>, content_type: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/api/v1/push")
        .header("x-scope-orgid", "tenant-a")
        .header("content-type", content_type)
        .body(Body::from(body))
        .expect("request")
}

async fn response_body(response: axum::response::Response) -> String {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    String::from_utf8_lossy(&bytes).into_owned()
}

fn rw2_wire(req: &WriteRequest) -> Vec<u8> {
    from_write_request_to_rw2(req, 0, None)
        .expect("convert RW1 to RW2")
        .encode_to_vec()
}

async fn assert_remote_write_reaches_ingester(content_type: &str, wire: Vec<u8>) {
    let prepared = prepare(PrepConfig::default());
    let handler = HttpPushHandler {
        distributor: Arc::new(prepared[0].distributor.clone()),
        metrics: Arc::new(PushMetrics::new(None)),
        retry: RetryConfig::default(),
        max_request_size: 1024 * 1024,
    };
    let response = router(handler)
        .oneshot(push_request(snappy(&wire), content_type))
        .await
        .expect("router response");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "body: {}",
        response_body(response).await
    );
    let stored = prepared[0].ingesters[0].series();
    let series = stored.values().next().expect("ingested series");
    assert_eq!(series.samples.len(), 1);
    assert_eq!(series.samples[0].value, 42.0);
}

#[tokio::test]
async fn router_decodes_snappy_rw1_without_proto_parameter() {
    let req = make_write_request(1_000, 1, 0, false, false, "http_rw1");
    let mut req = req;
    req.timeseries[0].samples[0].value = 42.0;
    assert_remote_write_reaches_ingester("application/x-protobuf", req.encode_to_vec()).await;
}

#[tokio::test]
async fn router_decodes_snappy_rw2_from_proto_parameter() {
    let mut req = make_write_request(2_000, 1, 0, false, false, "http_rw2");
    req.timeseries[0].samples[0].value = 42.0;
    assert_remote_write_reaches_ingester(
        "application/x-protobuf; proto=io.prometheus.write.v2.Request",
        rw2_wire(&req),
    )
    .await;
}

#[tokio::test]
async fn router_rejects_snappy_payload_above_request_limit() {
    let prepared = prepare(PrepConfig::default());
    let handler = HttpPushHandler {
        distributor: Arc::new(prepared[0].distributor.clone()),
        metrics: Arc::new(PushMetrics::new(None)),
        retry: RetryConfig::default(),
        max_request_size: 16,
    };
    let req = make_write_request(3_000, 1, 0, false, false, "too_large");
    let response = router(handler)
        .oneshot(push_request(
            snappy(&req.encode_to_vec()),
            "application/x-protobuf",
        ))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(response_body(response)
        .await
        .contains("allowed limit of 16 bytes"));
    assert_eq!(prepared[0].ingesters[0].count_calls("Push"), 0);
}
