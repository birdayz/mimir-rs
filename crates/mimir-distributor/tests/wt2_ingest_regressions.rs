//! Regression tests for PR #96 (WT2 OTLP, InfluxDB, -0.0, Distributor Metrics, QueryError).

use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use mimir_distributor::distributor_test_support::{make_write_request, prepare, PrepConfig};
use mimir_distributor::http_server::{router, HttpPushHandler};
use mimir_distributor::otel::{
    self, influx_handler, otlp_handler, InfluxHandlerConfig, NameValidationScheme,
    OtlpHandlerConfig, OtlpLimits, OtlpPushRequest, RetryConfig, TranslationStrategy,
};
use mimir_distributor::query::QueryError;
use mimir_proto::cortexpb;
use prometheus::{Encoder, Registry, TextEncoder};
use prost::Message as _;
use tower::ServiceExt;

fn render_metrics(reg: &Registry) -> String {
    let mut buf = Vec::new();
    TextEncoder::new().encode(&reg.gather(), &mut buf).unwrap();
    String::from_utf8(buf).unwrap()
}

fn make_otlp_number_metric(
    name: &str,
    unit: &str,
    is_counter: bool,
    with_exemplar: bool,
    attr_val: Option<&str>,
) -> otel::otlp::Metric {
    let exemplars = if with_exemplar {
        vec![otel::otlp::Exemplar {
            filtered_attributes: vec![otel::otlp::KeyValue {
                key: "ex_k".to_string(),
                value: Some(otel::otlp::AnyValue {
                    value: Some(otel::otlp::AnyValueValue::StringValue("ex_v".to_string())),
                }),
            }],
            time_unix_nano: 1_797_333_636_000_000_000,
            span_id: vec![0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18],
            trace_id: vec![
                0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
                0x0f, 0x10,
            ],
            value: Some(otel::otlp::ExemplarValue::AsDouble(1.25)),
        }]
    } else {
        vec![]
    };
    let attributes = attr_val
        .map(|v| {
            vec![otel::otlp::KeyValue {
                key: "tag".to_string(),
                value: Some(otel::otlp::AnyValue {
                    value: Some(otel::otlp::AnyValueValue::StringValue(v.to_string())),
                }),
            }]
        })
        .unwrap_or_default();
    let dp = otel::otlp::NumberDataPoint {
        attributes,
        start_time_unix_nano: 1_797_333_573_000_000_000,
        time_unix_nano: 1_797_333_636_000_000_000,
        exemplars,
        flags: 0,
        value: Some(otel::otlp::NumberValue::AsDouble(42.5)),
    };
    let data = if is_counter {
        otel::otlp::MetricData::Sum(otel::otlp::Sum {
            data_points: vec![dp],
            aggregation_temporality: otel::otlp::AggregationTemporality::Cumulative as i32,
            is_monotonic: true,
        })
    } else {
        otel::otlp::MetricData::Gauge(otel::otlp::Gauge {
            data_points: vec![dp],
        })
    };
    otel::otlp::Metric {
        name: name.to_string(),
        description: "desc".to_string(),
        unit: unit.to_string(),
        metadata: vec![],
        data: Some(data),
    }
}

fn wrap_metrics(metrics: Vec<otel::otlp::Metric>) -> otel::otlp::MetricsData {
    otel::otlp::MetricsData {
        resource_metrics: vec![otel::otlp::ResourceMetrics {
            resource: None,
            scope_metrics: vec![otel::otlp::ScopeMetrics {
                scope: None,
                metrics,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

#[test]
fn otlp_no_utf8_escaping_with_suffixes_preserves_go_defer_order() {
    let md = wrap_metrics(vec![
        make_otlp_number_metric("wt2.otlp.sum.cum.mono.utf8pb", "By", true, false, None),
        make_otlp_number_metric("net.io.rate", "By/s", true, false, None),
        make_otlp_number_metric("cpu.util", "1", false, false, None),
        make_otlp_number_metric("mem.used", "By", false, false, None),
    ]);
    let captured: Arc<Mutex<Option<cortexpb::WriteRequest>>> = Arc::new(Mutex::new(None));
    let cap_clone = Arc::clone(&captured);
    let handler = otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "tenant-utf8".to_string(),
            limits: OtlpLimits {
                suffixes_enabled: true,
                name_validation_scheme: NameValidationScheme::Utf8,
                translation_strategy: TranslationStrategy::NoUTF8EscapingWithSuffixes,
                ..OtlpLimits::default()
            },
            ..OtlpHandlerConfig::default()
        },
        move |req: &mut OtlpPushRequest| {
            *cap_clone.lock().unwrap() = Some(req.write_request());
            Ok(())
        },
    );
    let resp = handler(
        http::Request::builder()
            .method("POST")
            .uri("/otlp/v1/metrics")
            .header("content-type", otel::PB_CONTENT_TYPE)
            .body(md.encode_to_vec())
            .unwrap(),
    );
    assert_eq!(resp.status(), 200);
    let wr = captured.lock().unwrap().take().expect("captured push");
    let names: Vec<String> = wr
        .timeseries
        .iter()
        .filter_map(|ts| {
            ts.labels
                .iter()
                .find(|l| l.name_str() == Ok("__name__"))
                .and_then(|l| l.value_str().ok().map(str::to_owned))
        })
        .collect();
    assert_eq!(
        names,
        vec![
            "wt2.otlp.sum.cum.mono.utf8pb_bytes_total",
            "net.io.rate_bytes_per_second_total",
            "cpu.util_ratio",
            "mem.used_bytes",
        ]
    );
    let meta_names: Vec<&str> = wr
        .metadata
        .iter()
        .map(|m| m.metric_family_name.as_str())
        .collect();
    assert_eq!(
        meta_names,
        vec![
            "wt2.otlp.sum.cum.mono.utf8pb_bytes_total",
            "net.io.rate_bytes_per_second_total",
            "cpu.util_ratio",
            "mem.used_bytes",
        ]
    );
}

#[test]
fn otlp_gauge_strips_exemplars_while_sum_keeps_them() {
    let md = wrap_metrics(vec![
        make_otlp_number_metric("wt2_otlp_gauge", "ms", false, true, None),
        make_otlp_number_metric("wt2_otlp_sum", "By", true, true, None),
    ]);
    let captured: Arc<Mutex<Option<cortexpb::WriteRequest>>> = Arc::new(Mutex::new(None));
    let cap_clone = Arc::clone(&captured);
    let handler = otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "tenant-ex".to_string(),
            limits: OtlpLimits {
                suffixes_enabled: true,
                name_validation_scheme: NameValidationScheme::Legacy,
                translation_strategy: TranslationStrategy::UnderscoreEscapingWithSuffixes,
                ..OtlpLimits::default()
            },
            ..OtlpHandlerConfig::default()
        },
        move |req: &mut OtlpPushRequest| {
            *cap_clone.lock().unwrap() = Some(req.write_request());
            Ok(())
        },
    );
    let resp = handler(
        http::Request::builder()
            .method("POST")
            .uri("/otlp/v1/metrics")
            .header("content-type", otel::PB_CONTENT_TYPE)
            .body(md.encode_to_vec())
            .unwrap(),
    );
    assert_eq!(resp.status(), 200);
    let wr = captured.lock().unwrap().take().expect("captured push");
    let gauge = wr
        .timeseries
        .iter()
        .find(|ts| {
            ts.labels
                .iter()
                .any(|l| l.name_str() == Ok("__name__") && l.value_str() == Ok("wt2_otlp_gauge_milliseconds"))
        })
        .expect("gauge series");
    assert!(
        gauge.exemplars.is_empty(),
        "gauge must not carry exemplars, got {:?}",
        gauge.exemplars
    );
    let sum = wr
        .timeseries
        .iter()
        .find(|ts| {
            ts.labels
                .iter()
                .any(|l| l.name_str() == Ok("__name__") && l.value_str() == Ok("wt2_otlp_sum_bytes_total"))
        })
        .expect("sum series");
    assert_eq!(sum.exemplars.len(), 1, "sum must preserve exemplars");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn otlp_label_value_too_long_rewrites_to_otel_400_on_partial_and_full_batches() {
    let mut prep_cfg = PrepConfig::default();
    prep_cfg.limits.max_label_value_length = 16;
    let prepared = prepare(prep_cfg);
    let dist = Arc::new(prepared[0].distributor.clone());
    let rt = tokio::runtime::Handle::current();

    // Partial batch: 1 valid + 1 too-long attribute value -> Go returns HTTP 400 (not 200 partial_success).
    let partial_md = wrap_metrics(vec![
        make_otlp_number_metric("wt2_ok", "", false, false, Some("ok")),
        make_otlp_number_metric(
            "wt2_bad",
            "",
            false,
            false,
            Some("this_value_is_definitely_longer_than_sixteen_chars"),
        ),
    ]);
    for content_type in [otel::PB_CONTENT_TYPE, otel::JSON_CONTENT_TYPE] {
        let d = Arc::clone(&dist);
        let h = rt.clone();
        let handler = otlp_handler(
            OtlpHandlerConfig {
                tenant_id: "tenant-otlp-partial".to_string(),
                ..OtlpHandlerConfig::default()
            },
            move |req: &mut OtlpPushRequest| {
                let wr = req.write_request();
                tokio::task::block_in_place(|| {
                    h.block_on(d.push_request("tenant-otlp-partial", wr))
                })
                .map(|_| ())
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
            },
        );
        let body = if content_type == otel::JSON_CONTENT_TYPE {
            serde_json::json!({
                "resourceMetrics": [{
                    "scopeMetrics": [{
                        "metrics": [
                            {
                                "name": "wt2_ok",
                                "gauge": {
                                    "dataPoints": [{
                                        "timeUnixNano": "1797333636000000000",
                                        "asDouble": 1.0,
                                        "attributes": [{"key": "tag", "value": {"stringValue": "ok"}}]
                                    }]
                                }
                            },
                            {
                                "name": "wt2_bad",
                                "gauge": {
                                    "dataPoints": [{
                                        "timeUnixNano": "1797333636000000000",
                                        "asDouble": 2.0,
                                        "attributes": [{"key": "tag", "value": {"stringValue": "this_value_is_definitely_longer_than_sixteen_chars"}}]
                                    }]
                                }
                            }
                        ]
                    }]
                }]
            })
            .to_string()
            .into_bytes()
        } else {
            partial_md.encode_to_vec()
        };
        let resp = handler(
            http::Request::builder()
                .method("POST")
                .uri("/otlp/v1/metrics")
                .header("content-type", content_type)
                .body(body)
                .unwrap(),
        );
        assert_eq!(resp.status(), 400, "partial label-value-too-long must be HTTP 400 for {content_type}");
        if content_type == otel::JSON_CONTENT_TYPE {
            let v: serde_json::Value = serde_json::from_slice(resp.body()).unwrap();
            assert_eq!(v["code"], 3);
            let msg = v["message"].as_str().unwrap();
            assert!(
                msg.starts_with("received a metric whose attribute value length of 50 exceeds the limit of 16, attribute: 'tag'"),
                "unexpected JSON error message: {msg}"
            );
            assert!(
                msg.ends_with("See: https://grafana.com/docs/grafana-cloud/send-data/otlp/otlp-format-considerations/#metrics-ingestion-limits"),
                "missing Grafana OTLP docs URL: {msg}"
            );
        } else {
            let st = mimir_proto::grpcutilpb::google_rpc::Status::decode(resp.body().as_slice()).unwrap();
            assert_eq!(st.code, 3);
            assert!(
                st.message.starts_with("received a metric whose attribute value length of 50 exceeds the limit of 16, attribute: 'tag'"),
                "unexpected protobuf error message: {}",
                st.message
            );
            assert!(st.message.contains("metric: '"));
            assert!(!st.message.contains("err-mimir-label-value-too-long"));
        }
    }
}

#[test]
fn otlp_json_partial_success_matches_go_encoding_json_schema() {
    let resp = otel::otlp::ExportMetricsServiceResponse {
        partial_success: Some(otel::otlp::ExportMetricsPartialSuccess {
            rejected_data_points: 2,
            error_message: "too old".to_string(),
        }),
    };
    let (bytes, is_json) = otel::marshal_export_response(Some(otel::JSON_CONTENT_TYPE), &resp);
    assert!(is_json);
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        r#"{"partial_success":{"rejected_data_points":2,"error_message":"too old"}}"#
    );

    // Empty partial_success omits zero/empty fields (Go omitempty).
    let empty_resp = otel::otlp::ExportMetricsServiceResponse {
        partial_success: None,
    };
    let (empty_bytes, _) = otel::marshal_export_response(Some(otel::JSON_CONTENT_TYPE), &empty_resp);
    assert_eq!(String::from_utf8(empty_bytes).unwrap(), "{}");
}

#[test]
fn influx_line_protocol_sets_write_request_source_to_api() {
    let captured: Arc<Mutex<Option<cortexpb::WriteRequest>>> = Arc::new(Mutex::new(None));
    let cap_clone = Arc::clone(&captured);
    let handler = influx_handler(
        InfluxHandlerConfig {
            tenant_id: "tenant-influx".to_string(),
            retry: RetryConfig::default(),
            ..InfluxHandlerConfig::default()
        },
        move |req: &mut OtlpPushRequest| {
            *cap_clone.lock().unwrap() = Some(req.write_request());
            Ok(())
        },
    );
    let resp = handler(
        http::Request::builder()
            .method("POST")
            .uri("/api/v1/push/influx/write?precision=s")
            .body(b"cpu,host=a value=1.5 1700000000
".to_vec())
            .unwrap(),
    );
    assert_eq!(resp.status(), 204);
    let wr = captured.lock().unwrap().take().expect("captured influx push");
    assert_eq!(
        wr.source,
        cortexpb::write_request::SourceEnum::Api as i32,
        "Influx push must set WriteRequest.source = API (0), got {}",
        wr.source
    );
}

#[tokio::test]
async fn distributor_metrics_no_empty_user_discarded_and_emits_operational_metrics() {
    let prepared = prepare(PrepConfig::default());
    let reg = &prepared[0].registry;

    // Before any pushes: zero bogus user="" cortex_discarded_* series.
    let before = render_metrics(reg);
    assert!(
        !before.contains("cortex_discarded_samples_total{"),
        "must not pre-initialize empty-user cortex_discarded_samples_total:
{before}"
    );
    assert!(
        !before.contains("cortex_discarded_requests_total{"),
        "must not pre-initialize empty-user cortex_discarded_requests_total:
{before}"
    );
    assert!(
        !before.contains("cortex_discarded_exemplars_total{"),
        "must not pre-initialize empty-user cortex_discarded_exemplars_total:
{before}"
    );
    assert!(
        !before.contains("cortex_discarded_metadata_total{"),
        "must not pre-initialize empty-user cortex_discarded_metadata_total:
{before}"
    );

    // Send a live RW1 HTTP push through HttpPushHandler using distributor's registered PushMetrics.
    let handler = HttpPushHandler {
        distributor: Arc::new(prepared[0].distributor.clone()),
        metrics: Arc::new(prepared[0].distributor.push_metrics.clone()),
        retry: mimir_distributor::push::RetryConfig::default(),
        max_request_size: 1024 * 1024,
        allow_skip_label_name_validation: false,
        allow_skip_label_count_validation: false,
    };
    let req = make_write_request(1_000, 1, 0, false, false, "metric_ops");
    let raw = req.encode_to_vec();
    let compressed = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
    let http_req = Request::builder()
        .method("POST")
        .uri("/api/v1/push")
        .header("x-scope-orgid", "tenant-ops")
        .header("content-type", "application/x-protobuf")
        .header("content-length", compressed.len().to_string())
        .body(Body::from(compressed))
        .unwrap();
    let resp = router(handler).oneshot(http_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let after = render_metrics(reg);
    for expected in [
        r#"cortex_distributor_received_bytes_total{user="tenant-ops"}"#,
        r#"cortex_distributor_uncompressed_request_body_size_bytes"#,
        r#"cortex_distributor_request_body_compression_ratio"#,
        r#"cortex_ingester_client_request_duration_seconds_count{operation="/cortex.Ingester/Push",status_code="OK"}"#,
        r#"cortex_ingester_client_transferred_bytes_total{ingester_zone=""}"#,
    ] {
        assert!(
            after.contains(expected),
            "expected metric {expected} after live RW1 push; got:
{after}"
        );
    }
    assert!(
        !after.contains(r#"user="""#),
        "must not contain empty-user discarded series after push:
{after}"
    );
}

#[test]
fn query_error_status_formats_with_go_rpc_error_prefix() {
    let err = QueryError::from(tonic::Status::unavailable(
        "dial tcp 127.0.0.1:25012: connect: connection refused",
    ));
    assert_eq!(
        err.to_string(),
        "rpc error: code = Unavailable desc = dial tcp 127.0.0.1:25012: connect: connection refused"
    );

    let busy = QueryError::from(tonic::Status::resource_exhausted("too busy"));
    assert_eq!(
        busy.to_string(),
        "rpc error: code = ResourceExhausted desc = too busy"
    );
}
