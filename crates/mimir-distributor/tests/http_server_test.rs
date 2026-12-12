//! HTTP router integration tests for remote-write wire decoding.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use mimir_distributor::distributor_test_support::{make_write_request, prepare, PrepConfig};
use mimir_distributor::http_server::{router, HttpPushHandler};
use mimir_distributor::push::{
    PushMetrics, RetryConfig, RW20_WRITTEN_EXEMPLARS_HEADER, RW20_WRITTEN_HISTOGRAMS_HEADER,
    RW20_WRITTEN_SAMPLES_HEADER,
};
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
    push_request_with_headers(body, content_type, &[])
}

fn push_request_with_headers(
    body: Vec<u8>,
    content_type: &str,
    headers: &[(&str, &str)],
) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/api/v1/push")
        .header("x-scope-orgid", "tenant-a")
        .header("content-type", content_type);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(Body::from(body)).expect("request")
}

fn test_handler(
    prepared: &mimir_distributor::distributor_test_support::Prepared,
) -> HttpPushHandler {
    HttpPushHandler {
        distributor: Arc::new(prepared.distributor.clone()),
        metrics: Arc::new(PushMetrics::new(None)),
        retry: RetryConfig::default(),
        max_request_size: 1024 * 1024,
        allow_skip_label_name_validation: false,
        allow_skip_label_count_validation: false,
    }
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
        allow_skip_label_name_validation: false,
        allow_skip_label_count_validation: false,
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
async fn router_emits_rw2_written_headers_and_honors_skip_validation_policy() {
    let mut req = make_write_request(4_000, 2, 0, true, true, "http_rw2_headers");
    req.timeseries[0].samples[0].value = 42.0;
    let prepared = prepare(PrepConfig::default());
    let response = router(test_handler(&prepared[0]))
        .oneshot(push_request(
            snappy(&rw2_wire(&req)),
            "application/x-protobuf; proto=io.prometheus.write.v2.Request",
        ))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::OK);
    let headers = response.headers();
    assert_eq!(
        headers
            .get(RW20_WRITTEN_SAMPLES_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("2")
    );
    assert_eq!(
        headers
            .get(RW20_WRITTEN_HISTOGRAMS_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("2")
    );
    assert_eq!(
        headers
            .get(RW20_WRITTEN_EXEMPLARS_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("2")
    );

    let invalid_label_name = |skip: bool| {
        let mut req = make_write_request(5_000, 1, 0, false, false, "valid_metric");
        req.timeseries[0].labels = vec![
            mimir_proto::cortexpb::LabelPair::from_strs("__name__", "valid_metric"),
            mimir_proto::cortexpb::LabelPair::from_strs("bad-label!", "value"),
        ];
        req.skip_label_validation = skip;
        req
    };

    let response = router(test_handler(&prepared[0]))
        .oneshot(push_request_with_headers(
            snappy(&invalid_label_name(true).encode_to_vec()),
            "application/x-protobuf",
            &[(mimir_distributor::push::SKIP_LABEL_NAME_VALIDATION_HEADER, "true")],
        ))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let mut handler = test_handler(&prepared[0]);
    handler.allow_skip_label_name_validation = true;
    let response = router(handler)
        .oneshot(push_request(snappy(&invalid_label_name(true).encode_to_vec()), "application/x-protobuf"))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = router(test_handler(&prepared[0]))
        .oneshot(push_request_with_headers(
            snappy(&invalid_label_name(false).encode_to_vec()),
            "application/x-protobuf",
            &[(mimir_distributor::push::SKIP_LABEL_NAME_VALIDATION_HEADER, "true")],
        ))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let mut handler = test_handler(&prepared[0]);
    handler.allow_skip_label_name_validation = true;
    let response = router(handler)
        .oneshot(push_request_with_headers(
            snappy(&invalid_label_name(true).encode_to_vec()),
            "application/x-protobuf",
            &[(mimir_distributor::push::SKIP_LABEL_NAME_VALIDATION_HEADER, "true")],
        ))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::OK);

    let mut too_many_labels = make_write_request(5_000, 1, 0, false, false, "too_many");
    too_many_labels.timeseries[0].labels = vec![
        mimir_proto::cortexpb::LabelPair::from_strs("__name__", "too_many"),
        mimir_proto::cortexpb::LabelPair::from_strs("a", "1"),
    ];
    too_many_labels.skip_label_count_validation = true;
    let limits = mimir_config::LimitsConfig {
        max_label_names_per_series: 1,
        ..Default::default()
    };
    let prepared_count = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let mut handler = test_handler(&prepared_count[0]);
    handler.allow_skip_label_count_validation = true;
    let response = router(handler)
        .oneshot(push_request_with_headers(
            snappy(&too_many_labels.encode_to_vec()),
            "application/x-protobuf",
            &[(mimir_distributor::push::SKIP_LABEL_COUNT_VALIDATION_HEADER, "true")],
        ))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn rw2_written_headers_are_emitted_on_error_responses() {
    let limits = mimir_config::LimitsConfig {
        max_label_value_length: 4,
        ..Default::default()
    };
    let prepared = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let mut req = make_write_request(5_000, 2, 0, false, false, "too_long_metric");
    req.timeseries[0].labels = vec![
        mimir_proto::cortexpb::LabelPair::from_strs("__name__", "too_long_metric"),
        mimir_proto::cortexpb::LabelPair::from_strs("bad-label!", "value"),
    ];
    let response = router(test_handler(&prepared[0]))
        .oneshot(push_request(
            snappy(&rw2_wire(&req)),
            "application/x-protobuf; proto=io.prometheus.write.v2.Request",
        ))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let headers = response.headers();
    assert_eq!(
        headers
            .get(RW20_WRITTEN_SAMPLES_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("2")
    );
    assert_eq!(
        headers
            .get(RW20_WRITTEN_HISTOGRAMS_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );
    assert_eq!(
        headers
            .get(RW20_WRITTEN_EXEMPLARS_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );
}

#[tokio::test]
async fn router_accepts_valid_body_larger_than_2mib() {
    let mut seed = 0x1234_5678_9abc_def0u64;
    let mut value = String::with_capacity(3 * 1024 * 1024);
    for _ in 0..3 * 1024 * 1024 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        value.push((b'a' + (seed % 26) as u8) as char);
    }

    let limits = mimir_config::LimitsConfig {
        max_label_value_length: value.len() as i64,
        ..Default::default()
    };
    let prepared = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let mut req = make_write_request(6_000, 1, 0, false, false, "big");
    req.timeseries[0].labels = vec![
        mimir_proto::cortexpb::LabelPair::from_strs("__name__", "big"),
        mimir_proto::cortexpb::LabelPair::from_strs("payload", &value),
    ];
    let wire = req.encode_to_vec();
    assert!(wire.len() > 2 * 1024 * 1024);
    let mut handler = test_handler(&prepared[0]);
    handler.max_request_size = 8 * 1024 * 1024;
    let response = router(handler)
        .oneshot(push_request(snappy(&wire), "application/x-protobuf"))
        .await
        .expect("router response");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "body: {}",
        response_body(response).await
    );
}

fn streaming_body(chunks: Vec<Vec<u8>>) -> Body {
    Body::from_stream(futures::stream::iter(
        chunks.into_iter().map(Ok::<_, std::io::Error>),
    ))
}

#[tokio::test]
async fn router_accepts_valid_streaming_body_larger_than_2mib() {
    let mut seed = 0x0bad_f00d_dead_beefu64;
    let mut value = String::with_capacity(3 * 1024 * 1024);
    for _ in 0..3 * 1024 * 1024 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        value.push((b'a' + (seed % 26) as u8) as char);
    }
    let limits = mimir_config::LimitsConfig {
        max_label_value_length: value.len() as i64,
        ..Default::default()
    };
    let prepared = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let mut req = make_write_request(6_500, 1, 0, false, false, "big_stream");
    req.timeseries[0].labels = vec![
        mimir_proto::cortexpb::LabelPair::from_strs("__name__", "big_stream"),
        mimir_proto::cortexpb::LabelPair::from_strs("payload", &value),
    ];
    let wire = snappy(&req.encode_to_vec());
    assert!(wire.len() > 2 * 1024 * 1024, "compressed body must exceed 2 MiB");
    let split = wire.len() / 2;
    let body = streaming_body(vec![wire[..split].to_vec(), wire[split..].to_vec()]);
    let mut request = push_request(Vec::new(), "application/x-protobuf");
    *request.body_mut() = body;
    let mut handler = test_handler(&prepared[0]);
    handler.max_request_size = 8 * 1024 * 1024;
    let response = router(handler).oneshot(request).await.expect("router response");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "body: {}",
        response_body(response).await
    );
}

#[tokio::test]
async fn router_rejects_streaming_body_above_request_limit() {
    let prepared = prepare(PrepConfig::default());
    let req = make_write_request(3_500, 1, 0, false, false, "too_large_stream");
    let wire = snappy(&req.encode_to_vec());
    let body = streaming_body(vec![wire[..1].to_vec(), wire[1..].to_vec()]);
    let mut request = push_request(Vec::new(), "application/x-protobuf");
    *request.body_mut() = body;
    let mut handler = test_handler(&prepared[0]);
    handler.max_request_size = 16;
    let response = router(handler).oneshot(request).await.expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(response_body(response).await.contains("allowed limit of 16 bytes"));
    assert_eq!(prepared[0].ingesters[0].count_calls("Push"), 0);
}

#[tokio::test]
async fn router_rejects_snappy_payload_above_request_limit() {
    let prepared = prepare(PrepConfig::default());
    let handler = HttpPushHandler {
        distributor: Arc::new(prepared[0].distributor.clone()),
        metrics: Arc::new(PushMetrics::new(None)),
        retry: RetryConfig::default(),
        max_request_size: 16,
        allow_skip_label_name_validation: false,
        allow_skip_label_count_validation: false,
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

const RW2_CONTENT_TYPE: &str = "application/x-protobuf; proto=io.prometheus.write.v2.Request";

fn assert_rw2_zero_written(response: &axum::response::Response, case: &str) {
    for name in [
        RW20_WRITTEN_SAMPLES_HEADER,
        RW20_WRITTEN_HISTOGRAMS_HEADER,
        RW20_WRITTEN_EXEMPLARS_HEADER,
    ] {
        assert_eq!(
            response.headers().get(name).and_then(|v| v.to_str().ok()),
            Some("0"),
            "{case}: {name}"
        );
    }
}

#[tokio::test]
async fn rw2_pre_admission_rejections_report_zero_written_counts() {
    let req = make_write_request(7_000, 2, 0, false, false, "rw2_rejected");
    let wire = snappy(&rw2_wire(&req));

    let prepared = prepare(PrepConfig::default());
    let mut handler = test_handler(&prepared[0]);
    handler.max_request_size = 16;
    let response = router(handler)
        .oneshot(push_request(wire.clone(), RW2_CONTENT_TYPE))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_rw2_zero_written(&response, "oversized body");
    assert!(response_body(response).await.contains("allowed limit of 16 bytes"));

    let mut request = push_request(Vec::new(), RW2_CONTENT_TYPE);
    *request.body_mut() = streaming_body(vec![wire[..1].to_vec(), wire[1..].to_vec()]);
    let mut handler = test_handler(&prepared[0]);
    handler.max_request_size = 16;
    let response = router(handler).oneshot(request).await.expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_rw2_zero_written(&response, "oversized streaming body");

    let raw = rw2_wire(&req);
    let mut handler = test_handler(&prepared[0]);
    handler.max_request_size = raw.len() - 1;
    let compressed = snappy(&raw);
    assert!(compressed.len() <= handler.max_request_size);
    let response = router(handler)
        .oneshot(push_request(compressed, RW2_CONTENT_TYPE))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_rw2_zero_written(&response, "decoded size above limit");

    let response = router(test_handler(&prepared[0]))
        .oneshot(push_request(b"\xff\xff\xff\xff not snappy".to_vec(), RW2_CONTENT_TYPE))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_rw2_zero_written(&response, "bad snappy");

    let response = router(test_handler(&prepared[0]))
        .oneshot(push_request(snappy(&[0x0a, 0xff, 0x01]), RW2_CONTENT_TYPE))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_rw2_zero_written(&response, "bad protobuf");
    assert_eq!(prepared[0].ingesters[0].count_calls("Push"), 0);

    let response = router(test_handler(&prepared[0]))
        .oneshot(push_request(b"\xff not snappy".to_vec(), "application/x-protobuf"))
        .await
        .expect("router response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(
        response.headers().get(RW20_WRITTEN_SAMPLES_HEADER).is_none(),
        "RW1 must not carry RW2 written headers"
    );
}

#[tokio::test]
async fn rw2_inflight_limit_rejection_reports_zero_written_counts() {
    let prepared = prepare(PrepConfig {
        configure: Some(Box::new(|cfg| {
            cfg.default_limits.max_inflight_push_requests = 1;
        })),
        ..Default::default()
    });
    let handler = test_handler(&prepared[0]);
    handler
        .distributor
        .inflight_push_requests
        .store(1, std::sync::atomic::Ordering::SeqCst);
    let req = make_write_request(8_000, 2, 0, false, false, "rw2_inflight");
    let response = router(handler)
        .oneshot(push_request(snappy(&rw2_wire(&req)), RW2_CONTENT_TYPE))
        .await
        .expect("router response");
    assert!(
        response.status().is_client_error() || response.status().is_server_error(),
        "{}",
        response.status()
    );
    assert_rw2_zero_written(&response, "inflight limit");
    assert!(response_body(response).await.contains("inflight"));
    assert_eq!(prepared[0].ingesters[0].count_calls("Push"), 0);
}
