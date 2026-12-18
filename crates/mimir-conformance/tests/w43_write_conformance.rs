//! Wave 43 write-path and gRPC inflight conformance.
//!
//! Upstream:
//! - pkg/mimirpb/series_sharding.go
//! - pkg/distributor/distributor.go
//! - pkg/distributor/otel.go
//! - pkg/mimir/grpc_call_check.go
//! - vendor/github.com/grafana/dskit/server/limits.go
//! - pkg/ingester/client/ingester.go (pool client gauge)

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::routing::post;
use axum::Router;
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use bytes::{Bytes, BytesMut};
use mimir_cmd::grpc::{HealthService, HttpGrpcBridge};
use mimir_cmd::grpc_call_check::{
    DskitGrpcMethodLimiter, FinishFn, GrpcInflightLimitCheck, InflightGuard, MimirCallCtx,
    MimirGrpcMethodLimiter, HTTPGRPC_HANDLE_METHOD, HTTPGRPC_METADATA_METHOD,
    HTTPGRPC_METADATA_URL, METADATA_MESSAGE_SIZE, PROMETHEUS_PUSH_ENDPOINT,
};
use mimir_cmd::ingester_query_client::IngesterPoolHealthConfig;
use mimir_cmd::mimir_distributor as md;
use mimir_cmd::mimir_distributor::distributor::IngesterPushPool as _;
use mimir_cmd::modules::ModuleStates;
use mimir_cmd::targets_distributor::GrpcIngesterPushPool;
use mimir_common::logging::{LogFormat, LogLevel, LogSink};
use mimir_config::{LimitsConfig, Overrides};
use mimir_conformance::oracle::{ensure_go_oracle_built, invoke_oracle};
use mimir_proto::cortexpb::{LabelPair, TimeSeries, WriteRequest};
use mimir_proto::httpgrpcpb::http_server::Http;
use mimir_proto::httpgrpcpb::{HttpRequest, HttpResponse};
use mimir_proto::prost::Message as _;
use mimir_storage::ingest::compression::compress_record_batch;
use prometheus::Registry;
use serde::{Deserialize, Serialize};
use tonic::metadata::MetadataMap;

type RawLabel<'a> = (&'a [u8], &'a [u8]);
type RawLabelCase<'a> = (&'a [RawLabel<'a>], &'a str);

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn counter_value(registry: &Registry, family: &str, label: &str, value: &str) -> f64 {
    registry
        .gather()
        .into_iter()
        .find(|f| f.get_name() == family)
        .into_iter()
        .flat_map(|f| f.get_metric().to_vec())
        .find(|m| {
            m.get_label()
                .iter()
                .any(|l| l.get_name() == label && l.get_value() == value)
        })
        .map(|m| m.get_counter().get_value())
        .unwrap_or(0.0)
}

#[derive(Serialize)]
struct HashSeriesBytesIn<'a> {
    user_id: &'a str,
    labels: Vec<LabelBytes>,
}

#[derive(Serialize)]
struct LabelBytes {
    name_b64: String,
    value_b64: String,
}

#[derive(Deserialize)]
struct HashSeriesBytesOut {
    token: u32,
}

#[test]
fn w43_hash_series_raw_bytes_go_oracle_parity() {
    ensure_go_oracle_built().unwrap();
    let cases: &[RawLabelCase<'_>] = &[
        (
            &[
                (b"__name__", b"requests_total"),
                (b"job", "api-ß".as_bytes()),
                (b"instance", b"host-1"),
            ],
            "tenant-a",
        ),
        (
            &[
                (b"__name__", b"bad_utf8"),
                (b"job", &[0xff, 0xfe, b'x']),
                (&[0x80, b'z'], b"value"),
            ],
            "tenant-b",
        ),
        (
            &[(b"z", b"last"), (b"a", b"first"), (b"m", &[0, 255])],
            "tenant-c",
        ),
    ];

    for (labels, user) in cases {
        let oracle_labels = labels
            .iter()
            .map(|(name, value)| LabelBytes {
                name_b64: B64.encode(name),
                value_b64: B64.encode(value),
            })
            .collect();
        let go: HashSeriesBytesOut = invoke_oracle(
            "hash-series-bytes",
            &HashSeriesBytesIn {
                user_id: user,
                labels: oracle_labels,
            },
        )
        .unwrap();

        let rust_labels: Vec<LabelPair> = labels
            .iter()
            .map(|(name, value)| LabelPair {
                name: Bytes::copy_from_slice(name),
                value: Bytes::copy_from_slice(value),
            })
            .collect();
        assert_eq!(
            md::distributor::token_for_labels(user, &rust_labels),
            go.token,
            "raw-byte FNV-1 mismatch for user={user:?} labels={labels:?}"
        );
    }
}

#[tokio::test]
async fn w43_inflight_admission_is_idempotent_and_recovers_after_limit_raise() {
    let limit = Arc::new(AtomicI64::new(i64::MAX));
    let limit_for_cfg = Arc::clone(&limit);
    let prepared =
        md::distributor_test_support::prepare(md::distributor_test_support::PrepConfig {
            configure: Some(Box::new(move |cfg| {
                let limit_for_fn = Arc::clone(&limit_for_cfg);
                cfg.instance_limits_fn =
                    Some(Arc::new(move || md::instance_limits::InstanceLimits {
                        max_inflight_push_requests_bytes: limit_for_fn.load(Ordering::SeqCst),
                        ..Default::default()
                    }));
            })),
            ..Default::default()
        });
    let distributor = &prepared[0].distributor;

    let mut admitted = md::distributor::RequestState::default();
    distributor.start_push_request(&mut admitted, 100).unwrap();
    distributor.start_push_request(&mut admitted, 100).unwrap();
    assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        distributor
            .inflight_push_requests_bytes
            .load(Ordering::SeqCst),
        100
    );
    distributor.finish_push_request(&admitted);
    assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 0);
    assert_eq!(
        distributor
            .inflight_push_requests_bytes
            .load(Ordering::SeqCst),
        0
    );

    limit.store(1, Ordering::SeqCst);
    let req = md::distributor_test_support::make_write_request(now_ms(), 1, 0, false, false, "foo");
    assert!(distributor.push_request("user", req.clone()).await.is_err());
    assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 0);
    assert_eq!(
        distributor
            .inflight_push_requests_bytes
            .load(Ordering::SeqCst),
        0
    );
    for family in [
        "cortex_distributor_inflight_push_requests",
        "cortex_distributor_inflight_push_requests_bytes",
    ] {
        let value = prepared[0]
            .registry
            .gather()
            .into_iter()
            .find(|f| f.get_name() == family)
            .and_then(|f| f.get_metric().first().map(|m| m.get_gauge().get_value()))
            .unwrap_or(0.0);
        assert_eq!(value, 0.0, "{family} leaked after rejected push");
    }

    limit.store(i64::MAX, Ordering::SeqCst);
    assert!(distributor.push_request("user", req).await.is_ok());
    assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn w43_limiter_early_error_does_not_double_release() {
    let limit = Arc::new(AtomicI64::new(1));
    let limit_for_cfg = Arc::clone(&limit);
    let prepared =
        md::distributor_test_support::prepare(md::distributor_test_support::PrepConfig {
            configure: Some(Box::new(move |cfg| {
                let limit_for_fn = Arc::clone(&limit_for_cfg);
                cfg.instance_limits_fn =
                    Some(Arc::new(move || md::instance_limits::InstanceLimits {
                        max_inflight_push_requests_bytes: limit_for_fn.load(Ordering::SeqCst),
                        ..Default::default()
                    }));
            })),
            ..Default::default()
        });
    let distributor = Arc::new(prepared[0].distributor.clone());
    let limiter = Arc::new(MimirGrpcMethodLimiter::new(
        None,
        Some(Arc::clone(&distributor)),
    ));
    let check = Arc::new(GrpcInflightLimitCheck::new(Arc::clone(&limiter)));

    let mut metadata = MetadataMap::new();
    metadata.insert(HTTPGRPC_METADATA_METHOD, "POST".parse().unwrap());
    metadata.insert(
        HTTPGRPC_METADATA_URL,
        PROMETHEUS_PUSH_ENDPOINT.parse().unwrap(),
    );
    metadata.insert(METADATA_MESSAGE_SIZE, "0".parse().unwrap());
    let state = check
        .tap_handle(HTTPGRPC_HANDLE_METHOD, &metadata, Arc::new(|| false))
        .unwrap()
        .unwrap();
    let shared = match &state.call_ctx {
        MimirCallCtx::Distributor(shared) => shared.clone(),
        _ => panic!("expected distributor call context"),
    };
    assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 1);

    check.handle_rpc_in_header(&state);
    check.handle_rpc_in_header(&state);
    let req = md::distributor_test_support::make_write_request(now_ms(), 1, 0, false, false, "foo");
    assert!(distributor
        .push_with_state_shared("user", req, shared.clone())
        .await
        .is_err());
    assert!(shared.cleanup_released());
    assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 0);
    assert_eq!(
        distributor
            .inflight_push_requests_bytes
            .load(Ordering::SeqCst),
        0
    );

    // The gRPC method limiter must observe the handler's cleanup and do nothing.
    check.handle_rpc_end(&state);
    assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 0);
    assert_eq!(
        distributor
            .inflight_push_requests_bytes
            .load(Ordering::SeqCst),
        0
    );
}

#[derive(Clone)]
struct CountingCallCtx {
    finished: Arc<AtomicUsize>,
}

struct CountingLimiter;

impl DskitGrpcMethodLimiter for CountingLimiter {
    type CallCtx = CountingCallCtx;

    fn rpc_call_starting(
        &self,
        _method_name: &str,
        _md: &MetadataMap,
    ) -> Result<Self::CallCtx, tonic::Status> {
        Ok(CountingCallCtx {
            finished: Arc::new(AtomicUsize::new(0)),
        })
    }

    fn tracks_call(_ctx: &Self::CallCtx) -> bool {
        false
    }

    fn rpc_call_processing(
        &self,
        _ctx: &Self::CallCtx,
        _method_name: &str,
    ) -> Result<Option<FinishFn>, tonic::Status> {
        Ok(None)
    }

    fn rpc_call_finished(&self, ctx: &Self::CallCtx) {
        ctx.finished.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn w43_grpc_inflight_guard_finishes_exactly_once() {
    let check = Arc::new(GrpcInflightLimitCheck::new(Arc::new(CountingLimiter)));
    let done = Arc::new(AtomicBool::new(false));
    let state = check
        .tap_handle(
            "/test.Service/Unary",
            &MetadataMap::new(),
            Arc::new(|| false),
        )
        .unwrap()
        .unwrap();
    let finished = state.call_ctx.finished.clone();

    let guard = InflightGuard::new(Arc::clone(&check), Arc::clone(&state), Arc::clone(&done));
    drop(guard);
    assert_eq!(finished.load(Ordering::SeqCst), 1);
    check.handle_rpc_end(&state);
    check.handle_rpc_end(&state);
    assert_eq!(finished.load(Ordering::SeqCst), 1);

    let state2 = check
        .tap_handle(
            "/test.Service/Unary",
            &MetadataMap::new(),
            Arc::new(|| false),
        )
        .unwrap()
        .unwrap();
    let finished2 = state2.call_ctx.finished.clone();
    let guard = InflightGuard::new(Arc::clone(&check), Arc::clone(&state2), done);
    guard.finish();
    check.handle_rpc_end(&state2);
    assert_eq!(finished2.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn w43_grpc_metadata_selects_distributor_state_and_http_bridge_preserves_it() {
    let prepared = md::distributor_test_support::prepare(Default::default());
    let distributor = Arc::new(prepared[0].distributor.clone());
    let limiter = Arc::new(MimirGrpcMethodLimiter::new(
        None,
        Some(Arc::clone(&distributor)),
    ));
    let check = Arc::new(GrpcInflightLimitCheck::new(Arc::clone(&limiter)));

    let mut md = MetadataMap::new();
    md.insert(HTTPGRPC_METADATA_METHOD, "POST".parse().unwrap());
    md.insert(
        HTTPGRPC_METADATA_URL,
        PROMETHEUS_PUSH_ENDPOINT.parse().unwrap(),
    );
    md.insert(METADATA_MESSAGE_SIZE, "123".parse().unwrap());
    let state = check
        .tap_handle(HTTPGRPC_HANDLE_METHOD, &md, Arc::new(|| false))
        .unwrap()
        .expect("distributor path must be admitted");
    let shared = match &state.call_ctx {
        MimirCallCtx::Distributor(shared) => shared.clone(),
        _ => panic!("httpgrpc push metadata did not select distributor"),
    };
    assert!(shared.lock().inflight_started);
    assert_eq!(shared.lock().httpgrpc_request_size, 123);
    check.handle_rpc_in_header(&state);
    check.handle_rpc_in_header(&state);

    let seen = Arc::new(parking_lot::Mutex::new(false));
    let seen_by_route = Arc::clone(&seen);
    let app = Router::new().route(
        "/probe",
        post(move |req: axum::extract::Request| {
            let seen = Arc::clone(&seen_by_route);
            async move {
                let state = req
                    .extensions()
                    .get::<md::distributor::SharedRequestState>()
                    .expect("bridge must forward request state")
                    .clone();
                state.lock().uncompressed_body_size = 321;
                *seen.lock() = true;
                "ok"
            }
        }),
    );
    let bridge = HttpGrpcBridge::new(app);
    let mut grpc_req = tonic::Request::new(HttpRequest {
        method: "POST".to_string(),
        url: "/probe".to_string(),
        headers: Vec::new(),
        body: Bytes::new(),
    });
    grpc_req.extensions_mut().insert(shared.clone());
    let response: HttpResponse = Http::handle(&bridge, grpc_req).await.unwrap().into_inner();
    assert_eq!(response.code, 200);
    assert!(*seen.lock());
    assert_eq!(shared.lock().uncompressed_body_size, 321);

    let guard = InflightGuard::new(
        Arc::clone(&check),
        Arc::clone(&state),
        Arc::new(AtomicBool::new(false)),
    );
    drop(guard);
    check.handle_rpc_end(&state);
    check.handle_rpc_end(&state);
    assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 0);
    assert_eq!(
        distributor
            .inflight_push_requests_bytes
            .load(Ordering::SeqCst),
        0
    );
}

#[tokio::test]
async fn w43_received_requests_counts_validation_rejected_push() {
    let prepared = md::distributor_test_support::prepare(Default::default());
    let mut ts = md::distributor_test_support::make_timeseries(
        &[("job", "api")],
        &[(now_ms(), 1.0)],
        &[],
        &[],
    );
    ts.labels.retain(|l| l.name.as_ref() != b"__name__");
    let req = WriteRequest {
        timeseries: vec![ts],
        ..Default::default()
    };
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_err());
    assert_eq!(
        counter_value(
            &prepared[0].registry,
            "cortex_distributor_received_requests_total",
            "user",
            "user"
        ),
        1.0
    );
}

#[tokio::test]
async fn w43_ingester_clients_gauge_tracks_pool_cleanup() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let health = HealthService::new(Arc::new(AtomicBool::new(false)), ModuleStates::new());
        tonic::transport::Server::builder()
            .add_service(health)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let pool =
        GrpcIngesterPushPool::new(mimir_config::IngesterClientConfig::default(), "user".into());
    let gauge = prometheus::Gauge::new(
        "cortex_distributor_ingester_clients",
        "The current number of ingester clients.",
    )
    .unwrap();
    pool.attach_client_metrics(md::distributor::IngesterClientMetrics {
        ingester_clients: Some(gauge.clone()),
        ..Default::default()
    });

    let instance = mimir_proto::ringpb::InstanceDesc {
        id: "ingester-0".to_string(),
        addr: addr.to_string(),
        ..Default::default()
    };
    let mut connected = false;
    for _ in 0..100 {
        if pool.get_client_for_instance(&instance).await.is_ok() {
            connected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(connected, "client must connect to loopback health server");
    assert_eq!(gauge.get(), 1.0);

    let logger = LogSink::new(
        LogFormat::Logfmt,
        LogLevel::Error,
        Box::new(std::io::sink()),
    );
    let cfg = IngesterPoolHealthConfig {
        health_check_enabled: false,
        ..Default::default()
    };
    pool.run_cleanup_iteration(&|| Ok(Vec::new()), &cfg, &logger)
        .await;
    assert_eq!(gauge.get(), 0.0);
    server.abort();
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut input = BytesMut::from(data);
    let mut output = BytesMut::new();
    compress_record_batch(
        &mut input,
        &mut output,
        kafka_protocol::records::Compression::Gzip,
    )
    .unwrap();
    output.to_vec()
}

fn otlp_response(body: Vec<u8>, content_encoding: Option<&str>, limit: usize) -> (u16, String) {
    let mut builder = http::Request::builder()
        .method("POST")
        .uri("/otlp/v1/metrics")
        .header("content-type", md::otel::PB_CONTENT_TYPE);
    if let Some(encoding) = content_encoding {
        builder = builder.header("content-encoding", encoding);
    }
    let request = builder.body(body).unwrap();
    let handler = md::otel::otlp_handler(
        md::otel::OtlpHandlerConfig {
            max_recv_msg_size: limit,
            ..Default::default()
        },
        |_: &mut md::otel::OtlpPushRequest| Ok(()),
    );
    let response = handler(request);
    let status = mimir_proto::grpcutilpb::google_rpc::Status::decode(response.body().as_slice())
        .expect("OTLP error response carries google.rpc.Status");
    (response.status().as_u16(), status.message)
}

#[test]
fn w43_otlp_413_reports_the_sizes_go_reports() {
    let (code, message) = otlp_response(vec![0; 100], None, 64);
    assert_eq!(code, 413);
    assert!(
        message.contains(
            "message size of 100 bytes (uncompressed) is larger than the allowed limit of 64 bytes"
        ),
        "{message}"
    );

    let (code, message) = otlp_response(vec![0; 100], Some("gzip"), 64);
    assert_eq!(code, 413);
    assert!(
        message.contains(
            "message size of 100 bytes (compressed) is larger than the allowed limit of 64 bytes"
        ),
        "{message}"
    );

    let compressed = gzip(&vec![0; 4096]);
    assert!(compressed.len() < 64);
    let (code, message) = otlp_response(compressed, Some("gzip"), 64);
    assert_eq!(code, 413);
    assert!(
        message.contains("message size is larger than the allowed limit of 64 bytes"),
        "{message}"
    );
    assert!(!message.contains("of 4096 bytes"), "{message}");
}

#[test]
fn w43_distributor_histogram_bucket_layout_matches_go() {
    let prepared = md::distributor_test_support::prepare(Default::default());
    let metrics = &prepared[0].distributor.metrics;
    for histogram in [
        &metrics.sample_delay,
        &metrics.incoming_samples_per_request,
        &metrics.incoming_exemplars_per_request,
    ] {
        histogram
            .as_ref()
            .expect("histogram registered")
            .with_label_values(&["user"]);
    }
    metrics
        .labels_histogram
        .as_ref()
        .expect("labels histogram registered")
        .with_label_values(&[]);

    let families = prepared[0].registry.gather();
    for name in [
        "cortex_distributor_sample_delay_seconds",
        "cortex_distributor_samples_per_request",
        "cortex_distributor_exemplars_per_request",
    ] {
        let family = families
            .iter()
            .find(|family| family.get_name() == name)
            .unwrap_or_else(|| panic!("missing {name}"));
        for metric in family.get_metric() {
            assert!(
                metric.get_histogram().get_bucket().is_empty(),
                "{name} must have no classic buckets (native-only in Go)"
            );
        }
    }

    let labels = families
        .iter()
        .find(|family| family.get_name() == "cortex_labels_per_sample")
        .expect("labels-per-sample histogram");
    let bounds: Vec<f64> = labels.get_metric()[0]
        .get_histogram()
        .get_bucket()
        .iter()
        .map(|bucket| bucket.get_upper_bound())
        .collect();
    assert_eq!(bounds, vec![5.0, 10.0, 15.0, 20.0, 25.0]);
}

fn run_validation(
    native_histograms_ingestion_enabled: bool,
) -> (Result<(), String>, Vec<TimeSeries>, Registry) {
    let now = now_ms();
    let limits = LimitsConfig {
        native_histograms_ingestion_enabled,
        ..md::distributor_test_support::prepare_default_limits()
    };
    let registry = Registry::new();
    let mut middleware = md::distributor_middleware::ValidationMiddleware::new(
        Arc::new(Overrides::new(limits)),
        "user",
    )
    .with_registry(&registry)
    .unwrap();
    middleware.now_ms = now;

    let mut ts = md::distributor_test_support::make_timeseries(
        &[("__name__", "native_histogram")],
        &[],
        &[],
        &[],
    );
    ts.histograms
        .push(md::distributor_test_support::generate_test_histogram(
            now, 0, false,
        ));
    let request = WriteRequest {
        timeseries: vec![ts],
        ..Default::default()
    };

    let forwarded = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let forwarded_by_next = Arc::clone(&forwarded);
    let next = Arc::new(move |req: &mut md::request::Request| {
        *forwarded_by_next.lock() = req
            .request_mut()
            .map(|r| r.timeseries.clone())
            .unwrap_or_default();
        Ok(())
    });
    let mut request = md::request::Request::new_parsed(request, 0);
    let result = middleware.wrap(next)(&mut request).map_err(|e| e.to_string());
    let forwarded = forwarded.lock().clone();
    (result, forwarded, registry)
}

#[test]
fn w43_validation_middleware_counts_native_histograms_but_forwards_them() {
    for (enabled, expected_counter) in [(false, 1.0), (true, 0.0)] {
        let (result, forwarded, registry) = run_validation(enabled);
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(forwarded.len(), 1);
        assert_eq!(forwarded[0].histograms.len(), 1);
        assert_eq!(
            counter_value(
                &registry,
                "cortex_distributor_dropped_native_histograms_total",
                "user",
                "user"
            ),
            expected_counter
        );
    }
}
