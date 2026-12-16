//! Regression tests for OTLP translation/errors, InfluxDB source & received bytes,
//! negative-zero admission & Kafka record encoding, distributor/ingester-client metrics,
//! chunked remote-write compression ratio, and QueryError formatting.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/distributor/otel.go
//! - github.com/grafana/mimir/pkg/distributor/otel_test.go
//! - github.com/grafana/mimir/pkg/distributor/influx.go
//! - github.com/grafana/mimir/pkg/distributor/influx_test.go
//! - github.com/grafana/mimir/pkg/distributor/distributor.go
//! - github.com/grafana/mimir/pkg/distributor/push.go
//! - github.com/grafana/mimir/pkg/ingester/client/client.go
//! - github.com/grafana/mimir/pkg/ingester/client/metrics.go
//! - github.com/grafana/mimir/pkg/mimirpb/mimir.pb.go
//! - vendor/github.com/prometheus/otlptranslator/metric_namer.go

use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use mimir_distributor::distributor::{PartitionWriteRequestOwned, PartitionWriter};
use mimir_distributor::partition_writer::KafkaPartitionWriter;
use mimir_distributor::distributor_test_support::{
    make_write_request, prepare, prepare_default_limits, prepare_with_partition, PrepConfig,
};
use mimir_distributor::http_server::{router, HttpPushHandler};
use mimir_distributor::otel::{
    self, influx_handler, otlp_handler, InfluxHandlerConfig, NameValidationScheme,
    OtlpHandlerConfig, OtlpLimits, OtlpPushRequest, RetryConfig, TranslationStrategy,
};
use mimir_distributor::query::{QueryContext, QueryError};
use mimir_proto::cortexpb;
use mimir_proto::zerocopy::from_write_request_to_rw2;
use mimir_ring::ring::replication_set_tracker::BoxDynError;
use mimir_storage::ingest::{
    deserialize_record_content, parse_record_version, KafkaProducer, KafkaProducerClient,
    ProducerError, RecordSerializer, RecordVersion, Writer, WriterOptions, WriterRecord,
};
use prometheus::{Encoder, Registry, TextEncoder};
use prost::Message as _;
use tower::ServiceExt;

const FIXED_NOW_MS: i64 = 1_700_000_000_000;
const FIXED_NOW_NS: u64 = 1_700_000_000_000_000_000;

fn render_metrics(reg: &Registry) -> String {
    let mut buf = Vec::new();
    TextEncoder::new().encode(&reg.gather(), &mut buf).unwrap();
    String::from_utf8(buf).unwrap()
}

fn counter_value(reg: &Registry, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    for fam in reg.gather() {
        if fam.get_name() != name {
            continue;
        }
        for m in fam.get_metric() {
            let matched = labels.iter().all(|(k, v)| {
                m.get_label()
                    .iter()
                    .any(|lp| lp.get_name() == *k && lp.get_value() == *v)
            });
            if matched && m.has_counter() {
                return Some(m.get_counter().get_value());
            }
        }
    }
    None
}

fn histogram_count_and_sum(
    reg: &Registry,
    name: &str,
    labels: &[(&str, &str)],
) -> Option<(u64, f64)> {
    for fam in reg.gather() {
        if fam.get_name() != name {
            continue;
        }
        for m in fam.get_metric() {
            let matched = labels.iter().all(|(k, v)| {
                m.get_label()
                    .iter()
                    .any(|lp| lp.get_name() == *k && lp.get_value() == *v)
            });
            if matched && m.has_histogram() {
                let h = m.get_histogram();
                return Some((h.get_sample_count(), h.get_sample_sum()));
            }
        }
    }
    None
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
            time_unix_nano: FIXED_NOW_NS,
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
        start_time_unix_nano: FIXED_NOW_NS - 60_000_000_000,
        time_unix_nano: FIXED_NOW_NS,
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

/// F6 + F43: Verifies LIFO suffix defer order, idempotence on already-canonical names,
/// valid UTF-8 with ASCII delimiter, and non-panicking HTTP 400 when Go 1-byte delimiter
/// trimming would slice inside a multi-byte UTF-8 character at every trim site.
#[test]
fn otlp_no_utf8_escaping_with_suffixes_preserves_go_defer_order_and_utf8_safety() {
    let md = wrap_metrics(vec![
        make_otlp_number_metric("wt2.otlp.sum.cum.mono.utf8pb", "By", true, false, None),
        make_otlp_number_metric("net.io.rate", "By/s", true, false, None),
        make_otlp_number_metric(
            "disk.io.rate_bytes_per_second_total",
            "By/s",
            true,
            false,
            None,
        ),
        make_otlp_number_metric("cpu.util", "1", false, false, None),
        make_otlp_number_metric("mem.used", "By", false, false, None),
        make_otlp_number_metric("xé_per_second_total", "By/s", true, false, None),
        make_otlp_number_metric("xé_total", "", true, false, None),
        make_otlp_number_metric("xé_ratio", "1", false, false, None),
    ]);
    let captured: Arc<Mutex<Option<cortexpb::WriteRequest>>> = Arc::new(Mutex::new(None));
    let cap_clone = Arc::clone(&captured);
    let make_handler = |cap: Arc<Mutex<Option<cortexpb::WriteRequest>>>| {
        otlp_handler(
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
                *cap.lock().unwrap() = Some(req.write_request());
                Ok(())
            },
        )
    };

    let resp = make_handler(cap_clone)(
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
    let expected = vec![
        "wt2.otlp.sum.cum.mono.utf8pb_bytes_total",
        "net.io.rate_bytes_per_second_total",
        "disk.io.rate_bytes_per_second_total",
        "cpu.util_ratio",
        "mem.used_bytes",
        "xé_bytes_per_second_total",
        "xé_total",
        "xé_ratio",
    ];
    assert_eq!(names, expected);
    let meta_names: Vec<&str> = wr
        .metadata
        .iter()
        .map(|m| m.metric_family_name.as_str())
        .collect();
    assert_eq!(meta_names, expected);

    for (bad_name, unit, is_counter) in [
        ("xéper_second_total", "By/s", true),
        ("xétotal", "", true),
        ("xératio", "1", false),
    ] {
        let cap = Arc::new(Mutex::new(None));
        let bad_md = wrap_metrics(vec![make_otlp_number_metric(
            bad_name, unit, is_counter, false, None,
        )]);
        let bad_resp = make_handler(cap)(
            http::Request::builder()
                .method("POST")
                .uri("/otlp/v1/metrics")
                .header("content-type", otel::PB_CONTENT_TYPE)
                .body(bad_md.encode_to_vec())
                .unwrap(),
        );
        assert_eq!(
            bad_resp.status(),
            400,
            "invalid UTF-8 trim boundary for {bad_name} ({unit}) must return 400 without panicking"
        );
    }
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
            ts.labels.iter().any(|l| {
                l.name_str() == Ok("__name__")
                    && l.value_str() == Ok("wt2_otlp_gauge_milliseconds")
            })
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
            ts.labels.iter().any(|l| {
                l.name_str() == Ok("__name__") && l.value_str() == Ok("wt2_otlp_sum_bytes_total")
            })
        })
        .expect("sum series");
    assert_eq!(sum.exemplars.len(), 1, "sum must preserve exemplars");
}

/// F33 + F34 + F35 + F44: Deterministic clock, BOTH mixed and all-invalid batches in BOTH
/// protobuf and JSON, exact ingested series verification, and exact 200-char Go %.200s status.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn otlp_label_value_too_long_rewrites_to_otel_400_on_partial_and_full_batches() {
    let long_val = "v".repeat(240);
    let expected_val_trunc = "v".repeat(200);
    let full_series = format!("wt2_bad{{tag=\"{long_val}\"}}");
    let expected_series_trunc: String = full_series.chars().take(200).collect();
    let expected_msg = format!(
        "received a metric whose attribute value length of 240 exceeds the limit of 16, attribute: 'tag', value: '{expected_val_trunc}' (truncated) metric: '{expected_series_trunc}'. See: https://grafana.com/docs/grafana-cloud/send-data/otlp/otlp-format-considerations/#metrics-ingestion-limits"
    );

    let rt = tokio::runtime::Handle::current();

    for is_mixed in [true, false] {
        for content_type in [otel::PB_CONTENT_TYPE, otel::JSON_CONTENT_TYPE] {
            let mut prep_cfg = PrepConfig::default();
            prep_cfg.limits.max_label_value_length = 16;
            let mut prepared = prepare(prep_cfg).remove(0);
            prepared.distributor.now =
                Arc::new(|| UNIX_EPOCH + Duration::from_millis(FIXED_NOW_MS as u64));
            let dist = Arc::new(prepared.distributor);
            let ingester = Arc::clone(&prepared.ingesters[0]);

            let d = Arc::clone(&dist);
            let h = rt.clone();
            let handler = otlp_handler(
                OtlpHandlerConfig {
                    tenant_id: "tenant-otlp-val".to_string(),
                    ..OtlpHandlerConfig::default()
                },
                move |req: &mut OtlpPushRequest| {
                    let wr = req.write_request();
                    tokio::task::block_in_place(|| h.block_on(d.push_request("tenant-otlp-val", wr)))
                        .map(|_| ())
                        .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
                },
            );

            let body = if content_type == otel::JSON_CONTENT_TYPE {
                let mut metrics_json = Vec::new();
                if is_mixed {
                    metrics_json.push(serde_json::json!({
                        "name": "wt2_ok",
                        "gauge": {
                            "dataPoints": [{
                                "timeUnixNano": FIXED_NOW_NS.to_string(),
                                "asDouble": 1.0,
                                "attributes": [{"key": "tag", "value": {"stringValue": "ok"}}]
                            }]
                        }
                    }));
                }
                metrics_json.push(serde_json::json!({
                    "name": "wt2_bad",
                    "gauge": {
                        "dataPoints": [{
                            "timeUnixNano": FIXED_NOW_NS.to_string(),
                            "asDouble": 2.0,
                            "attributes": [{"key": "tag", "value": {"stringValue": long_val}}]
                        }]
                    }
                }));
                serde_json::json!({
                    "resourceMetrics": [{
                        "scopeMetrics": [{ "metrics": metrics_json }]
                    }]
                })
                .to_string()
                .into_bytes()
            } else {
                let mut metrics = Vec::new();
                if is_mixed {
                    metrics.push(make_otlp_number_metric(
                        "wt2_ok",
                        "",
                        false,
                        false,
                        Some("ok"),
                    ));
                }
                metrics.push(make_otlp_number_metric(
                    "wt2_bad",
                    "",
                    false,
                    false,
                    Some(&long_val),
                ));
                wrap_metrics(metrics).encode_to_vec()
            };

            let resp = handler(
                http::Request::builder()
                    .method("POST")
                    .uri("/otlp/v1/metrics")
                    .header("content-type", content_type)
                    .body(body)
                    .unwrap(),
            );
            assert_eq!(
                resp.status(),
                400,
                "label-value-too-long must be HTTP 400 (mixed={is_mixed}, ct={content_type})"
            );
            if content_type == otel::JSON_CONTENT_TYPE {
                let v: serde_json::Value = serde_json::from_slice(resp.body()).unwrap();
                assert_eq!(v["code"], 3);
                assert_eq!(v["message"].as_str().unwrap(), expected_msg);
            } else {
                let st =
                    mimir_proto::grpcutilpb::google_rpc::Status::decode(resp.body().as_slice())
                        .unwrap();
                assert_eq!(st.code, 3);
                assert_eq!(st.message, expected_msg);
            }

            let stored = ingester.timeseries.read().unwrap();
            if is_mixed {
                assert_eq!(stored.len(), 1, "valid series must be ingested in mixed batch");
                let ts = stored.values().next().unwrap();
                assert!(ts
                    .labels
                    .iter()
                    .any(|l| l.name_str() == Ok("__name__") && l.value_str() == Ok("wt2_ok")));
            } else {
                assert_eq!(stored.len(), 0, "all-invalid batch must ingest 0 series");
            }
        }
    }
}

/// F36 + F45: Covers both-populated, count-only, message-only, Some(empty), and None.
#[test]
fn otlp_json_partial_success_matches_go_encoding_json_schema() {
    let both = otel::otlp::ExportMetricsServiceResponse {
        partial_success: Some(otel::otlp::ExportMetricsPartialSuccess {
            rejected_data_points: 2,
            error_message: "too old".to_string(),
        }),
    };
    let (bytes, is_json) = otel::marshal_export_response(Some(otel::JSON_CONTENT_TYPE), &both);
    assert!(is_json);
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        r#"{"partial_success":{"rejected_data_points":2,"error_message":"too old"}}"#
    );

    let count_only = otel::otlp::ExportMetricsServiceResponse {
        partial_success: Some(otel::otlp::ExportMetricsPartialSuccess {
            rejected_data_points: 3,
            error_message: String::new(),
        }),
    };
    let (bytes, _) = otel::marshal_export_response(Some(otel::JSON_CONTENT_TYPE), &count_only);
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        r#"{"partial_success":{"rejected_data_points":3}}"#
    );

    let message_only = otel::otlp::ExportMetricsServiceResponse {
        partial_success: Some(otel::otlp::ExportMetricsPartialSuccess {
            rejected_data_points: 0,
            error_message: "partial warning".to_string(),
        }),
    };
    let (bytes, _) = otel::marshal_export_response(Some(otel::JSON_CONTENT_TYPE), &message_only);
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        r#"{"partial_success":{"error_message":"partial warning"}}"#
    );

    let some_empty = otel::otlp::ExportMetricsServiceResponse {
        partial_success: Some(otel::otlp::ExportMetricsPartialSuccess {
            rejected_data_points: 0,
            error_message: String::new(),
        }),
    };
    let (bytes, _) = otel::marshal_export_response(Some(otel::JSON_CONTENT_TYPE), &some_empty);
    assert_eq!(String::from_utf8(bytes).unwrap(), r#"{"partial_success":{}}"#);

    let none_resp = otel::otlp::ExportMetricsServiceResponse {
        partial_success: None,
    };
    let (empty_bytes, _) = otel::marshal_export_response(Some(otel::JSON_CONTENT_TYPE), &none_resp);
    assert_eq!(String::from_utf8(empty_bytes).unwrap(), "{}");
}

/// F46: Verifies WriteRequest.source = API on BOTH valid AND malformed Influx line protocol.
#[test]
fn influx_line_protocol_sets_write_request_source_to_api_on_valid_and_malformed_input() {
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
            .body(b"cpu,host=a value=1.5 1700000000\n".to_vec())
            .unwrap(),
    );
    assert_eq!(resp.status(), 204);
    let wr = captured.lock().unwrap().take().expect("captured influx push");
    assert_eq!(wr.source, cortexpb::write_request::SourceEnum::Api as i32);

    let bad_resp = handler(
        http::Request::builder()
            .method("POST")
            .uri("/api/v1/push/influx/write?precision=s")
            .body(b"not_valid_influx_line_without_fields\n".to_vec())
            .unwrap(),
    );
    assert_eq!(bad_resp.status(), 400);
    assert!(
        captured.lock().unwrap().is_none(),
        "malformed Influx line must return 400 without invoking push()"
    );
}

/// F1 + F26 + F27 + F31/F32 (borrowed): Hand-encoded fixed64 -0.0 must use Go numeric-zero
/// admission sizing on BOTH borrowed and owned paths at the exact Go inflight byte limit,
/// emitted Kafka record bytes (v0/v1/v2) match the pinned serializer, and chunked borrowed
/// push skips compression_ratio.
#[tokio::test]
async fn negative_zero_admission_matches_go_limit_on_borrowed_and_owned_paths_and_kafka_records() {
    struct CapturingBroker(Arc<Mutex<Vec<WriterRecord>>>);
    impl KafkaProducerClient for CapturingBroker {
        fn produce(
            &self,
            mut record: WriterRecord,
            on_done: Box<dyn FnOnce(WriterRecord, Result<i64, ProducerError>) + Send>,
        ) {
            record.offset = 1;
            self.0.lock().unwrap().push(record.clone());
            on_done(record, Ok(1));
        }
        fn buffered_produce_bytes(&self) -> i64 {
            0
        }
        fn buffered_produce_records(&self) -> i64 {
            0
        }
        fn close(&self) {}
    }

    struct OwnedOnlyWriter(KafkaPartitionWriter);
    impl PartitionWriter for OwnedOnlyWriter {
        fn write_partitions<'a>(
            &'a self,
            topic: &'a str,
            tenant_id: &'a str,
            requests: Vec<PartitionWriteRequestOwned>,
            timeout: Option<Duration>,
        ) -> futures::future::BoxFuture<'a, Result<(), BoxDynError>> {
            self.0.write_partitions(topic, tenant_id, requests, timeout)
        }
    }

    let mut sample_bytes = Vec::new();
    sample_bytes.push(0x09);
    sample_bytes.extend_from_slice(&(-0.0f64).to_bits().to_le_bytes());
    prost::encoding::int64::encode(2, &FIXED_NOW_MS, &mut sample_bytes);

    let mut ts_bytes = Vec::new();
    let name_lp = cortexpb::LabelPair::from_static("__name__", "neg_zero_metric");
    prost::encoding::message::encode(1, &name_lp, &mut ts_bytes);
    prost::encoding::bytes::encode(2, &sample_bytes, &mut ts_bytes);

    let mut neg_zero_raw = Vec::new();
    prost::encoding::bytes::encode(1, &ts_bytes, &mut neg_zero_raw);

    let pos_zero_wr = cortexpb::WriteRequest {
        timeseries: vec![cortexpb::TimeSeries {
            labels: vec![name_lp.clone()],
            samples: vec![cortexpb::Sample {
                value: 0.0,
                timestamp_ms: FIXED_NOW_MS,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let neg_zero_wr = cortexpb::WriteRequest::decode(neg_zero_raw.as_slice()).unwrap();
    assert_eq!(
        neg_zero_wr.timeseries[0].samples[0].value.to_bits(),
        (-0.0f64).to_bits()
    );
    let exact_go_limit = pos_zero_wr.encoded_len() as i64;
    assert_eq!(neg_zero_raw.len() as i64, exact_go_limit + 9);

    let compressed = snap::raw::Encoder::new()
        .compress_vec(&neg_zero_raw)
        .unwrap();

    let explicit_neg_zero_field: Vec<u8> = {
        let mut v = vec![0x09u8];
        v.extend_from_slice(&(-0.0f64).to_bits().to_le_bytes());
        v
    };

    for version in [RecordVersion::V0, RecordVersion::V1, RecordVersion::V2] {
        let ser = RecordSerializer::new(version);
        let (expected_pos_recs, _) = ser
            .to_records("ingest", 0, "tenant-nz", &pos_zero_wr, 1024 * 1024)
            .unwrap();
        let (expected_neg_recs, _) = ser
            .to_records("ingest", 0, "tenant-nz", &neg_zero_wr, 1024 * 1024)
            .unwrap();
        assert_eq!(
            expected_neg_recs[0].value, expected_pos_recs[0].value,
            "pinned serializer omits value for both +0.0 and -0.0 on {version:?}"
        );
        let expected_payload = expected_pos_recs[0].value.clone();
        assert!(
            !expected_payload
                .windows(explicit_neg_zero_field.len())
                .any(|w| w == explicit_neg_zero_field.as_slice()),
            "Go gogo-proto Sample omits numeric zero on the wire for {version:?}"
        );

        for use_borrowed in [true, false] {
            for (caching, expected_limit) in [(false, exact_go_limit), (true, neg_zero_raw.len() as i64)] {
            for (limit, expect_ok) in [(expected_limit, true), (expected_limit - 1, false)] {
                let prep_cfg = PrepConfig {
                    limits: prepare_default_limits(),
                    configure: Some(Box::new(move |cfg| {
                        cfg.default_limits.max_inflight_push_requests_bytes = limit;
                        cfg.timeseries_unmarshal_caching_optimization_enabled = Some(caching);
                    })),
                    ..Default::default()
                };
                let mut prepared = prepare_with_partition(prep_cfg, 4, 1, true).remove(0);
                prepared.distributor.cfg.ingest_storage_send_to_ingesters = false;
                prepared.distributor.now =
                    Arc::new(|| UNIX_EPOCH + Duration::from_millis(FIXED_NOW_MS as u64));
                let records = Arc::new(Mutex::new(Vec::new()));
                let producer =
                    KafkaProducer::new(Arc::new(CapturingBroker(Arc::clone(&records))), 0, None);
                let kafka_cfg = mimir_config::KafkaConfig {
                    address: mimir_config::StringSliceCSV(vec!["127.0.0.1:9".into()]),
                    topic: "ingest".into(),
                    producer_record_version: version.as_u32() as i64,
                    ..Default::default()
                };
                let writer = Writer::new(kafka_cfg, None, WriterOptions::default())
                    .unwrap()
                    .with_producer(producer);
                let kafka = KafkaPartitionWriter::new(Arc::new(writer));
                prepared.distributor.partition_writer = Some(if use_borrowed {
                    Arc::new(kafka)
                } else {
                    Arc::new(OwnedOnlyWriter(kafka))
                });
                assert_eq!(
                    prepared.distributor.can_use_borrowed_kafka_fast_path(),
                    use_borrowed
                );

                let handler = HttpPushHandler {
                    distributor: Arc::new(prepared.distributor.clone()),
                    metrics: Arc::new(prepared.distributor.push_metrics.clone()),
                    retry: mimir_distributor::push::RetryConfig::default(),
                    max_request_size: 1024 * 1024,
                    allow_skip_label_name_validation: false,
                    allow_skip_label_count_validation: false,
                };
                // Send without Content-Length on the admitted borrowed case to also verify chunked
                // borrowed transfer omits compression_ratio (F31/F32).
                let mut req_builder = Request::builder()
                    .method("POST")
                    .uri("/api/v1/push")
                    .header("x-scope-orgid", "tenant-nz")
                    .header("content-type", "application/x-protobuf");
                if !(use_borrowed && expect_ok) {
                    req_builder =
                        req_builder.header("content-length", compressed.len().to_string());
                }
                let http_req = req_builder.body(Body::from(compressed.clone())).unwrap();
                let resp = router(handler).oneshot(http_req).await.unwrap();
                if expect_ok {
                    assert_eq!(
                        resp.status(),
                        StatusCode::OK,
                        "version={version:?} borrowed={use_borrowed} caching={caching} must admit -0.0 at exact Go byte limit {expected_limit}"
                    );
                    let captured_recs = records.lock().unwrap().clone();
                    assert_eq!(
                        captured_recs.len(),
                        1,
                        "version={version:?} borrowed={use_borrowed} must emit exactly 1 Kafka record"
                    );
                    let rec = &captured_recs[0];
                    // Verify actual emitted Kafka record version header and exact payload bytes
                    // from BOTH borrowed and owned push paths (F7/F34/F50).
                    let hdr_ver = parse_record_version(
                        rec.headers.iter().map(|(k, v)| (k.as_str(), v.as_ref())),
                    );
                    assert_eq!(
                        hdr_ver,
                        version.as_u32() as i32,
                        "captured record version header mismatch for borrowed={use_borrowed} {version:?}"
                    );
                    assert_eq!(
                        rec.value, expected_payload,
                        "captured Kafka record bytes on borrowed={use_borrowed} {version:?} must match Go/pinned wire bytes (numeric zero omitted)"
                    );
                    assert!(
                        !rec.value
                            .windows(explicit_neg_zero_field.len())
                            .any(|w| w == explicit_neg_zero_field.as_slice()),
                        "captured record must not leak explicit -0.0 field bytes on borrowed={use_borrowed} {version:?}"
                    );
                    let mut scratch = mimir_proto::zerocopy::WriteRequestScratch::new();
                    let decoded = deserialize_record_content(&rec.value, hdr_ver, &mut scratch)
                        .unwrap()
                        .to_owned_write_request();
                    assert_eq!(decoded.timeseries.len(), 1);
                    assert_eq!(decoded.timeseries[0].samples.len(), 1);
                    assert_eq!(decoded.timeseries[0].samples[0].timestamp_ms, FIXED_NOW_MS);
                    assert_eq!(decoded.timeseries[0].samples[0].value, 0.0);

                    if use_borrowed {
                        assert_eq!(
                            histogram_count_and_sum(
                                &prepared.registry,
                                "cortex_distributor_request_body_compression_ratio",
                                &[("handler", "push")],
                            ),
                            None,
                            "chunked borrowed push without Content-Length must not record compression_ratio"
                        );
                        assert_eq!(
                            histogram_count_and_sum(
                                &prepared.registry,
                                "cortex_distributor_uncompressed_request_body_size_bytes",
                                &[("user", "tenant-nz"), ("handler", "push")],
                            ),
                            Some((1, neg_zero_raw.len() as f64))
                        );
                        assert_eq!(
                            counter_value(
                                &prepared.registry,
                                "cortex_distributor_received_bytes_total",
                                &[("user", "tenant-nz")],
                            ),
                            Some(neg_zero_raw.len() as f64),
                            "borrowed push must record HTTP uncompressed body size in received_bytes_total (F33)"
                        );
                    }
                } else {
                    assert_eq!(
                        resp.status(),
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "version={version:?} borrowed={use_borrowed} must reject at exact Go byte limit - 1 with 500"
                    );
                    let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
                        .await
                        .unwrap();
                    let body_str = String::from_utf8_lossy(&body);
                    assert!(
                        body_str.contains("allowed total size in bytes of inflight push requests"),
                        "expected exact inflight-bytes limit diagnostic, got: {body_str}"
                    );
                    assert!(
                        records.lock().unwrap().is_empty(),
                        "rejected push must emit 0 Kafka records for borrowed={use_borrowed} caching={caching} {version:?}"
                    );
                }
            }
            }
        }
    }
}

/// F2 + F3 + F7 + F28 + F29 + F31 + F32 + F37: Verifies exact numeric deltas for
/// received_bytes_total (RW1, RW2, OTLP JSON with whitespace, Influx line protocol via
/// production blocking_push pattern), chunked transfer skipping compression_ratio,
/// and ingester-client duration across Push + read RPCs (LabelNames) + errors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distributor_metrics_exact_deltas_for_rw1_rw2_chunked_otlp_influx_and_read_rpcs() {
    let mut prepared = prepare(PrepConfig::default()).remove(0);
    prepared.distributor.now = Arc::new(|| UNIX_EPOCH + Duration::from_millis(FIXED_NOW_MS as u64));
    let reg = &prepared.registry;

    let before = render_metrics(reg);
    for forbidden in [
        "cortex_discarded_samples_total{",
        "cortex_discarded_requests_total{",
        "cortex_discarded_exemplars_total{",
        "cortex_discarded_metadata_total{",
    ] {
        assert!(!before.contains(forbidden), "unexpected {forbidden} before push:\n{before}");
    }

    let dist = Arc::new(prepared.distributor.clone());
    let make_http = || HttpPushHandler {
        distributor: Arc::clone(&dist),
        metrics: Arc::new(dist.push_metrics.clone()),
        retry: mimir_distributor::push::RetryConfig::default(),
        max_request_size: 1024 * 1024,
        allow_skip_label_name_validation: false,
        allow_skip_label_count_validation: false,
    };

    // 1. RW1 with Content-Length -> exact received_bytes, uncompressed size, and compression ratio.
    let rw1_req = make_write_request(FIXED_NOW_MS, 2, 0, false, false, "metric_rw1");
    let rw1_raw = rw1_req.encode_to_vec();
    let rw1_comp = snap::raw::Encoder::new().compress_vec(&rw1_raw).unwrap();
    let resp = router(make_http())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/push")
                .header("x-scope-orgid", "tenant-rw1")
                .header("content-type", "application/x-protobuf")
                .header("content-length", rw1_comp.len().to_string())
                .body(Body::from(rw1_comp.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        counter_value(
            reg,
            "cortex_distributor_received_bytes_total",
            &[("user", "tenant-rw1")]
        ),
        Some(rw1_raw.len() as f64)
    );
    assert_eq!(
        histogram_count_and_sum(
            reg,
            "cortex_distributor_uncompressed_request_body_size_bytes",
            &[("user", "tenant-rw1"), ("handler", "push")],
        ),
        Some((1, rw1_raw.len() as f64))
    );
    let (ratio_cnt, ratio_sum) = histogram_count_and_sum(
        reg,
        "cortex_distributor_request_body_compression_ratio",
        &[("handler", "push")],
    )
    .expect("ratio histogram");
    assert_eq!(ratio_cnt, 1);
    let expected_ratio = rw1_raw.len() as f64 / rw1_comp.len() as f64;
    assert!((ratio_sum - expected_ratio).abs() < 1e-9);

    // 2. RW2 input where RW2 wire length differs from converted RW1 encoded_len -> received_bytes
    //    must count the original uncompressed RW2 wire bytes, not the converted RW1 size (F37).
    let rw2_src = make_write_request(FIXED_NOW_MS, 4, 0, false, false, "metric_rw2");
    let rw2_msg = from_write_request_to_rw2(&rw2_src, 0, None).unwrap();
    let rw2_raw = rw2_msg.encode_to_vec();
    assert_ne!(rw2_raw.len(), rw2_src.encoded_len(), "RW2 wire size must differ from RW1 size");
    let rw2_comp = snap::raw::Encoder::new().compress_vec(&rw2_raw).unwrap();
    let resp_rw2 = router(make_http())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/push")
                .header("x-scope-orgid", "tenant-rw2")
                .header(
                    "content-type",
                    "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                )
                .header("content-length", rw2_comp.len().to_string())
                .body(Body::from(rw2_comp.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_rw2.status(), StatusCode::OK);
    assert_eq!(
        counter_value(
            reg,
            "cortex_distributor_received_bytes_total",
            &[("user", "tenant-rw2")]
        ),
        Some(rw2_raw.len() as f64),
        "RW2 received_bytes_total must equal original RW2 uncompressed wire length"
    );

    // 3. Chunked RW1 (NO Content-Length header, F31/F32) -> increments uncompressed histogram
    //    WITHOUT incrementing compression_ratio!
    let (ratio_cnt_before_chunked, _) = histogram_count_and_sum(
        reg,
        "cortex_distributor_request_body_compression_ratio",
        &[("handler", "push")],
    )
    .expect("ratio histogram");
    let resp_chunked = router(make_http())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/push")
                .header("x-scope-orgid", "tenant-chunked")
                .header("content-type", "application/x-protobuf")
                .body(Body::from(rw1_comp.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_chunked.status(), StatusCode::OK);
    assert_eq!(
        histogram_count_and_sum(
            reg,
            "cortex_distributor_uncompressed_request_body_size_bytes",
            &[("user", "tenant-chunked"), ("handler", "push")],
        ),
        Some((1, rw1_raw.len() as f64))
    );
    let (ratio_cnt_after_chunked, _) = histogram_count_and_sum(
        reg,
        "cortex_distributor_request_body_compression_ratio",
        &[("handler", "push")],
    )
    .expect("ratio histogram");
    assert_eq!(
        ratio_cnt_after_chunked, ratio_cnt_before_chunked,
        "chunked remote write without Content-Length must NOT observe compression_ratio"
    );

    // 4. OTLP JSON with extra whitespace via production blocking_push pattern -> received_bytes
    //    must equal original decompressed JSON body bytes (F2/F7/F28).
    let otlp_json = serde_json::json!({
        "resourceMetrics": [{
            "scopeMetrics": [{
                "metrics": [{
                    "name": "otlp_ws_metric",
                    "gauge": {
                        "dataPoints": [{
                            "timeUnixNano": FIXED_NOW_NS.to_string(),
                            "asDouble": 7.5
                        }]
                    }
                }]
            }]
        }]
    });
    let padded_otlp_body = format!("{}   \n\t   ", serde_json::to_string_pretty(&otlp_json).unwrap());
    let rt = tokio::runtime::Handle::current();
    let d_otlp = Arc::clone(&dist);
    let h_otlp = rt.clone();
    let otlp_h = otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "tenant-otlp-bytes".to_string(),
            ..OtlpHandlerConfig::default()
        },
        move |req: &mut OtlpPushRequest| {
            let wr = req.write_request();
            tokio::task::block_in_place(|| h_otlp.block_on(d_otlp.push_request("tenant-otlp-bytes", wr)))
                .map(|_| ())
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        },
    );
    let otlp_resp = otlp_h(
        http::Request::builder()
            .method("POST")
            .uri("/otlp/v1/metrics")
            .header("content-type", otel::JSON_CONTENT_TYPE)
            .body(padded_otlp_body.as_bytes().to_vec())
            .unwrap(),
    );
    assert_eq!(otlp_resp.status(), 200);
    assert_eq!(
        counter_value(
            reg,
            "cortex_distributor_received_bytes_total",
            &[("user", "tenant-otlp-bytes")]
        ),
        Some(padded_otlp_body.len() as f64),
        "OTLP received_bytes_total must equal original decompressed JSON body length"
    );

    // 5. Influx line protocol via production blocking_push pattern -> received_bytes == line len.
    let influx_body = format!("cpu,host=alpha value=3.25 {}\n", FIXED_NOW_MS / 1000);
    let d_inf = Arc::clone(&dist);
    let h_inf = rt.clone();
    let inf_h = influx_handler(
        InfluxHandlerConfig {
            tenant_id: "tenant-influx-bytes".to_string(),
            ..InfluxHandlerConfig::default()
        },
        move |req: &mut OtlpPushRequest| {
            let wr = req.write_request();
            tokio::task::block_in_place(|| h_inf.block_on(d_inf.push_request("tenant-influx-bytes", wr)))
                .map(|_| ())
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        },
    );
    let inf_resp = inf_h(
        http::Request::builder()
            .method("POST")
            .uri("/api/v1/push/influx/write?precision=s")
            .body(influx_body.as_bytes().to_vec())
            .unwrap(),
    );
    assert_eq!(inf_resp.status(), 204);
    assert_eq!(
        counter_value(
            reg,
            "cortex_distributor_received_bytes_total",
            &[("user", "tenant-influx-bytes")]
        ),
        Some(influx_body.len() as f64),
        "Influx received_bytes_total must equal original decompressed line-protocol length"
    );

    // 6. Read RPCs (LabelNames) AND Push duration histograms on Distributor (F3).
    let q_ctx = QueryContext::new("tenant-rw1");
    let _ = dist
        .query
        .label_names(&q_ctx, 0, FIXED_NOW_MS + 1000, None, &[])
        .await
        .unwrap();
    let (push_cnt, _) = histogram_count_and_sum(
        reg,
        "cortex_ingester_client_request_duration_seconds",
        &[("operation", "/cortex.Ingester/Push"), ("status_code", "OK")],
    )
    .expect("Push duration histogram");
    assert_eq!(push_cnt, 5);
    let (ln_cnt, _) = histogram_count_and_sum(
        reg,
        "cortex_ingester_client_request_duration_seconds",
        &[("operation", "/cortex.Ingester/LabelNames"), ("status_code", "OK")],
    )
    .expect("LabelNames duration histogram");
    assert_eq!(ln_cnt, 1);

    // Failed ingester RPC records non-OK status_code label (not hardcoded OK).
    prepared.ingesters[0].set_happy(false);
    let _ = dist
        .query
        .label_names(&q_ctx, 0, FIXED_NOW_MS + 1000, None, &[])
        .await;
    let after_err = render_metrics(reg);
    assert!(
        after_err.contains(r#"cortex_ingester_client_request_duration_seconds_count{operation="/cortex.Ingester/LabelNames",status_code="Unknown"} 1"#)
            || after_err.contains(r#"cortex_ingester_client_request_duration_seconds_count{operation="/cortex.Ingester/LabelNames",status_code="Unavailable"} 1"#),
        "expected non-OK status_code on failed LabelNames RPC:\n{after_err}"
    );
    assert!(
        !after_err.contains(r#"user="""#),
        "must not contain empty-user discarded series:\n{after_err}"
    );
}

/// F47: Exercises standard tonic codes AND the HTTP-over-gRPC Code(<HTTP status>) branch.
#[test]
fn query_error_status_formats_with_go_rpc_error_prefix_including_http_over_grpc_code() {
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

    let http_429_resp = mimir_proto::httpgrpcpb::HttpResponse {
        code: 429,
        headers: vec![],
        body: b"ingestion rate limit exceeded".to_vec().into(),
    };
    let status_429 = mimir_proto::grpcutilpb::status_with_http_response(
        &http_429_resp,
        "ingestion rate limit exceeded",
    );
    let err_429 = QueryError::from(status_429);
    assert_eq!(
        err_429.to_string(),
        "rpc error: code = Code(429) desc = ingestion rate limit exceeded"
    );
}

#[test]
fn otlp_target_info_omits_promoted_identifying_resource_attributes() {
    let payload = serde_json::json!({
        "resourceMetrics": [{
            "resource": {
                "attributes": [
                    {"key": "service.name", "value": {"stringValue": "my-svc"}},
                    {"key": "service.namespace", "value": {"stringValue": "my-ns"}},
                    {"key": "service.instance.id", "value": {"stringValue": "inst-1"}},
                    {"key": "env", "value": {"stringValue": "prod"}}
                ]
            },
            "scopeMetrics": [{
                "metrics": [{
                    "name": "id.promo.check",
                    "gauge": {
                        "dataPoints": [{
                            "timeUnixNano": FIXED_NOW_NS.to_string(),
                            "asDouble": 42.0
                        }]
                    }
                }]
            }]
        }]
    });
    let body = serde_json::to_vec(&payload).unwrap();
    let captured: Arc<Mutex<Vec<cortexpb::TimeSeries>>> = Arc::new(Mutex::new(Vec::new()));
    let cap = Arc::clone(&captured);
    let handler = otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "tenant-utf8-promo-id".to_string(),
            limits: OtlpLimits {
                promote_resource_attributes: vec![
                    "service.name".to_string(),
                    "service.namespace".to_string(),
                    "service.instance.id".to_string(),
                    "env".to_string(),
                ],
                translation_strategy: TranslationStrategy::NoUTF8EscapingWithSuffixes,
                name_validation_scheme: NameValidationScheme::Utf8,
                ..OtlpLimits::default()
            },
            ..OtlpHandlerConfig::default()
        },
        move |req: &mut OtlpPushRequest| {
            cap.lock()
                .unwrap()
                .extend(req.timeseries.iter().map(|ts| ts.ts().to_proto()));
            Ok(())
        },
    );
    let req = http::Request::builder()
        .method("POST")
        .uri("/otlp/v1/metrics")
        .header("content-type", "application/json")
        .header("x-scope-orgid", "tenant-utf8-promo-id")
        .body(body)
        .unwrap();
    let resp = handler(req);
    assert_eq!(resp.status(), StatusCode::OK);

    let series = captured.lock().unwrap();
    let labels_of = |name: &str| -> Vec<(String, String)> {
        series
            .iter()
            .find(|ts| {
                ts.labels
                    .iter()
                    .any(|l| l.name.as_ref() == b"__name__" && l.value.as_ref() == name.as_bytes())
            })
            .unwrap_or_else(|| panic!("missing series {name}"))
            .labels
            .iter()
            .map(|l| {
                (
                    String::from_utf8_lossy(&l.name).into_owned(),
                    String::from_utf8_lossy(&l.value).into_owned(),
                )
            })
            .collect()
    };

    let metric_labels = labels_of("id.promo.check");
    assert!(metric_labels.contains(&("service.name".to_string(), "my-svc".to_string())));
    assert!(metric_labels.contains(&("service.namespace".to_string(), "my-ns".to_string())));
    assert!(metric_labels.contains(&("service.instance.id".to_string(), "inst-1".to_string())));
    assert!(metric_labels.contains(&("env".to_string(), "prod".to_string())));

    let target_labels = labels_of("target_info");
    assert_eq!(
        target_labels,
        vec![
            ("__name__".to_string(), "target_info".to_string()),
            ("env".to_string(), "prod".to_string()),
            ("instance".to_string(), "inst-1".to_string()),
            ("job".to_string(), "my-ns/my-svc".to_string()),
        ],
        "target_info must omit promoted identifying resource attributes service.*"
    );
}

#[test]
fn influx_handler_wires_metrics_and_skips_push_on_parse_error() {
    let reg = Registry::new();
    let push_metrics = mimir_distributor::push::PushMetrics::new(Some(&reg));
    let push_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let push_calls_cb = Arc::clone(&push_calls);
    let handler = influx_handler(
        InfluxHandlerConfig {
            tenant_id: "tenant-influx".to_string(),
            push_metrics: Some(push_metrics),
            ..InfluxHandlerConfig::default()
        },
        move |_req: &mut OtlpPushRequest| {
            push_calls_cb.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        },
    );

    let good_line = b"cpu,host=a val=1 1700000000000000000
".to_vec();
    let good_len = good_line.len();
    for _ in 0..2 {
        let req = http::Request::builder()
            .method("POST")
            .uri("/api/v1/push/influx/write")
            .header("x-scope-orgid", "tenant-influx")
            .body(good_line.clone())
            .unwrap();
        assert_eq!(handler(req).status(), StatusCode::NO_CONTENT);
    }
    let bad_req = http::Request::builder()
        .method("POST")
        .uri("/api/v1/push/influx/write")
        .header("x-scope-orgid", "tenant-influx")
        .body(b"not valid influx line ====".to_vec())
        .unwrap();
    assert_eq!(handler(bad_req).status(), StatusCode::BAD_REQUEST);

    assert_eq!(
        push_calls.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "parse error must NOT invoke push()"
    );
    assert_eq!(
        counter_value(
            &reg,
            "cortex_distributor_influx_requests_total",
            &[("user", "tenant-influx")],
        ),
        Some(3.0)
    );
    let text = render_metrics(&reg);
    assert!(
        text.contains(
            r#"cortex_distributor_influx_uncompressed_request_body_size_bytes_count{user="tenant-influx"} 2"#
        ),
        "expected uncompressed body size count=2:
{text}"
    );
    assert!(
        text.contains(&format!(
            r#"cortex_distributor_influx_uncompressed_request_body_size_bytes_sum{{user="tenant-influx"}} {}"#,
            good_len * 2
        )),
        "expected uncompressed body size sum={}:
{text}",
        good_len * 2
    );
}

#[tokio::test]
async fn samples_per_request_histogram_excludes_native_histograms() {
    let mut limits = prepare_default_limits();
    limits.native_histograms_ingestion_enabled = true;
    let prep = prepare(PrepConfig {
        num_distributors: 1,
        num_ingesters: 1,
        happy_ingesters: 1,
        limits,
        ..PrepConfig::default()
    });
    let dist = &prep[0].distributor;
    let reg = &prep[0].registry;
    let now_ms = std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let req = cortexpb::WriteRequest {
        timeseries: vec![
            cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair::from_static("__name__", "float_metric")],
                samples: vec![
                    cortexpb::Sample { value: 1.0, timestamp_ms: now_ms },
                    cortexpb::Sample { value: 2.0, timestamp_ms: now_ms + 1000 },
                ],
                ..Default::default()
            },
            cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair::from_static("__name__", "nh_metric")],
                histograms: vec![cortexpb::Histogram {
                    count: Some(cortexpb::histogram::Count::CountInt(5)),
                    sum: 10.0,
                    schema: 0,
                    zero_threshold: 0.001,
                    zero_count: Some(cortexpb::histogram::ZeroCount::ZeroCountInt(1)),
                    positive_spans: vec![cortexpb::BucketSpan { offset: 0, length: 1 }],
                    positive_deltas: vec![4],
                    timestamp: now_ms,
                    ..Default::default()
                }],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    dist.push_request("tenant-nh-sum", req).await.unwrap();

    assert_eq!(
        counter_value(reg, "cortex_distributor_samples_in_total", &[("user", "tenant-nh-sum")]),
        Some(3.0),
        "samples_in_total includes float + native histogram samples"
    );
    let text = render_metrics(reg);
    assert!(
        text.contains(r#"cortex_distributor_samples_per_request_count{user="tenant-nh-sum"} 1"#),
        "expected samples_per_request_count=1:
{text}"
    );
    assert!(
        text.contains(r#"cortex_distributor_samples_per_request_sum{user="tenant-nh-sum"} 2"#),
        "samples_per_request_sum must exclude native histograms (expected 2, not 3):\n{text}"
    );

    // Also verify the borrowed Kafka fast path excludes native histograms from samples_per_request_sum.
    struct NoopBroker;
    impl KafkaProducerClient for NoopBroker {
        fn produce(
            &self,
            mut record: WriterRecord,
            on_done: Box<dyn FnOnce(WriterRecord, Result<i64, ProducerError>) + Send>,
        ) {
            record.offset = 1;
            on_done(record, Ok(1));
        }
        fn buffered_produce_bytes(&self) -> i64 {
            0
        }
        fn buffered_produce_records(&self) -> i64 {
            0
        }
        fn close(&self) {}
    }

    let mut b_limits = prepare_default_limits();
    b_limits.native_histograms_ingestion_enabled = true;
    let mut b_prep = prepare_with_partition(
        PrepConfig {
            limits: b_limits,
            ..PrepConfig::default()
        },
        4,
        1,
        true,
    )
    .remove(0);
    b_prep.distributor.cfg.ingest_storage_send_to_ingesters = false;
    let producer = KafkaProducer::new(Arc::new(NoopBroker), 0, None);
    let kafka_cfg = mimir_config::KafkaConfig {
        address: mimir_config::StringSliceCSV(vec!["127.0.0.1:9".into()]),
        topic: "ingest".into(),
        producer_record_version: 2,
        ..Default::default()
    };
    let writer = Writer::new(kafka_cfg, None, WriterOptions::default())
        .unwrap()
        .with_producer(producer);
    b_prep.distributor.partition_writer = Some(Arc::new(KafkaPartitionWriter::new(Arc::new(writer))));
    assert!(b_prep.distributor.can_use_borrowed_kafka_fast_path());

    let raw_req = cortexpb::WriteRequest {
        timeseries: vec![
            cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair::from_static("__name__", "float_metric")],
                samples: vec![
                    cortexpb::Sample { value: 1.0, timestamp_ms: now_ms },
                    cortexpb::Sample { value: 2.0, timestamp_ms: now_ms + 1000 },
                ],
                ..Default::default()
            },
            cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair::from_static("__name__", "nh_metric")],
                histograms: vec![cortexpb::Histogram {
                    count: Some(cortexpb::histogram::Count::CountInt(5)),
                    sum: 10.0,
                    schema: 0,
                    zero_threshold: 0.001,
                    zero_count: Some(cortexpb::histogram::ZeroCount::ZeroCountInt(1)),
                    positive_spans: vec![cortexpb::BucketSpan { offset: 0, length: 1 }],
                    positive_deltas: vec![4],
                    timestamp: now_ms,
                    ..Default::default()
                }],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let compressed = snap::raw::Encoder::new()
        .compress_vec(&raw_req.encode_to_vec())
        .unwrap();
    let b_handler = HttpPushHandler {
        distributor: Arc::new(b_prep.distributor.clone()),
        metrics: Arc::new(b_prep.distributor.push_metrics.clone()),
        retry: mimir_distributor::push::RetryConfig::default(),
        max_request_size: 1024 * 1024,
        allow_skip_label_name_validation: false,
        allow_skip_label_count_validation: false,
    };
    let b_resp = router(b_handler)
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/push")
                .header("x-scope-orgid", "tenant-nh-borrowed")
                .header("content-type", "application/x-protobuf")
                .body(Body::from(compressed))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(b_resp.status(), StatusCode::OK);
    assert_eq!(
        counter_value(
            &b_prep.registry,
            "cortex_distributor_samples_in_total",
            &[("user", "tenant-nh-borrowed")]
        ),
        Some(3.0),
        "borrowed path samples_in_total includes float + native histogram samples"
    );
    let b_text = render_metrics(&b_prep.registry);
    assert!(
        b_text.contains(r#"cortex_distributor_samples_per_request_count{user="tenant-nh-borrowed"} 1"#),
        "borrowed path expected samples_per_request_count=1:\n{b_text}"
    );
    assert!(
        b_text.contains(r#"cortex_distributor_samples_per_request_sum{user="tenant-nh-borrowed"} 2"#),
        "borrowed path samples_per_request_sum must exclude native histograms (expected 2, not 3):\n{b_text}"
    );
}

#[tokio::test]
async fn prealloc_raw_rw1_survives_ha_dedupe_partial_active_series_rejection_and_dual_write_kafka_v0() {
    use mimir_distributor::distributor::{
        IngesterPushClient, IngesterPushPool, SharedPushRequest,
    };
    use mimir_distributor::distributor_middleware::{
        stable_hash_for_labels, UsageTracker,
    };
    use mimir_distributor::errors::ReplicasDidNotMatchError;
    use mimir_distributor::ha_tracker::{HaTracker, HaTrackerError};
    use mimir_proto::compat::LabelAdapter;
    use mimir_ring::ring::replication_set_tracker::RingContext;

    let neg_zero_pattern: [u8; 9] = [0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80];
    let encode_neg_zero_series = |labels: &[(&str, &str)]| -> Vec<u8> {
        let mut sample_bytes = Vec::new();
        sample_bytes.push(0x09);
        sample_bytes.extend_from_slice(&(-0.0f64).to_bits().to_le_bytes());
        prost::encoding::int64::encode(2, &FIXED_NOW_MS, &mut sample_bytes);
        let mut ts = Vec::new();
        for &(k, v) in labels {
            let lp = cortexpb::LabelPair::from_strs(k, v);
            prost::encoding::message::encode(1, &lp, &mut ts);
        }
        prost::encoding::bytes::encode(2, &sample_bytes, &mut ts);
        ts
    };
    let encode_rw1_snappy = |series: &[Vec<u8>]| -> Vec<u8> {
        let mut wr = Vec::new();
        for ts in series {
            prost::encoding::bytes::encode(1, ts, &mut wr);
        }
        snap::raw::Encoder::new().compress_vec(&wr).unwrap()
    };

    struct WireCapturingIngester(Arc<Mutex<Vec<Vec<u8>>>>);
    impl IngesterPushClient for WireCapturingIngester {
        fn push<'a>(
            &'a self,
            _ctx: &'a RingContext,
            _user_id: &'a str,
            req: &'a cortexpb::WriteRequest,
            _metadata: &'a tonic::metadata::MetadataMap,
        ) -> futures::future::BoxFuture<'a, Result<cortexpb::WriteResponse, BoxDynError>> {
            self.0.lock().unwrap().push(req.encode_to_vec());
            Box::pin(async { Ok(cortexpb::WriteResponse::default()) })
        }
        fn push_shared<'a>(
            &'a self,
            _ctx: &'a RingContext,
            _user_id: &'a str,
            req: SharedPushRequest,
            _metadata: &'a tonic::metadata::MetadataMap,
        ) -> futures::future::BoxFuture<'a, Result<cortexpb::WriteResponse, BoxDynError>> {
            let wire = if req.has_raw_timeseries() {
                req.materialize_prealloc().encode_to_vec()
            } else {
                req.materialize().encode_to_vec()
            };
            self.0.lock().unwrap().push(wire);
            Box::pin(async { Ok(cortexpb::WriteResponse::default()) })
        }
    }
    struct SinglePool(Arc<dyn IngesterPushClient>);
    impl IngesterPushPool for SinglePool {
        fn get_client_for_instance<'a>(
            &'a self,
            _instance: &'a mimir_proto::ringpb::InstanceDesc,
        ) -> futures::future::BoxFuture<'a, Result<Arc<dyn IngesterPushClient>, BoxDynError>> {
            let c = Arc::clone(&self.0);
            Box::pin(async move { Ok(c) })
        }
    }

    // 1. HA dedupe survival: 1 untouched non-HA series + 1 HA primary (replica stripped) + 1 HA deduped.
    struct FixedHaTracker;
    #[async_trait::async_trait]
    impl HaTracker for FixedHaTracker {
        async fn check_replica(
            &self,
            _user: &str,
            cluster: &str,
            replica: &str,
            _now_ms: i64,
            _sample_time_ms: i64,
        ) -> Result<(), HaTrackerError> {
            if replica == "r1" {
                Ok(())
            } else {
                let _ = cluster;
                Err(HaTrackerError::ReplicasDidNotMatch(ReplicasDidNotMatchError {
                    elected: "r1".to_string(),
                    replica: replica.to_string(),
                }))
            }
        }
        fn max_label_value_length(&self, _user: &str) -> i64 {
            2048
        }
    }

    let mut ha_limits = prepare_default_limits();
    ha_limits.max_global_exemplars_per_user = 1000;
    ha_limits.accept_ha_samples = true;
    ha_limits.ha_tracker_per_sample_dedupe = true;
    ha_limits.ha_cluster_label = "cluster".to_string();
    ha_limits.ha_replica_label = "__replica__".to_string();
    let ha_wires = Arc::new(Mutex::new(Vec::new()));
    let mut ha_prep = prepare(PrepConfig {
        num_distributors: 1,
        num_ingesters: 1,
        happy_ingesters: 1,
        replication_factor: 1,
        limits: ha_limits,
        ha_tracker: Some(Arc::new(FixedHaTracker)),
        ..PrepConfig::default()
    })
    .remove(0);
    ha_prep.distributor.ingester_pool =
        Arc::new(SinglePool(Arc::new(WireCapturingIngester(Arc::clone(&ha_wires)))));
    ha_prep.distributor.now = Arc::new(|| UNIX_EPOCH + Duration::from_millis(FIXED_NOW_MS as u64));

    // 1a. Per-sample HA dedupe: place rejected replica FIRST to force sort_by_accepted_with_raw
    // to swap raw_timeseries slots in lockstep with req.timeseries!
    let ha_body = encode_rw1_snappy(&[
        encode_neg_zero_series(&[
            ("__name__", "ha_secondary_deduped"),
            ("__replica__", "r2"),
            ("cluster", "c1"),
        ]),
        encode_neg_zero_series(&[
            ("__name__", "ha_primary"),
            ("__replica__", "r1"),
            ("cluster", "c1"),
        ]),
        encode_neg_zero_series(&[("__name__", "non_ha_untouched")]),
    ]);
    let ha_handler = HttpPushHandler {
        distributor: Arc::new(ha_prep.distributor.clone()),
        metrics: Arc::new(ha_prep.distributor.push_metrics.clone()),
        retry: mimir_distributor::push::RetryConfig::default(),
        max_request_size: 1024 * 1024,
        allow_skip_label_name_validation: false,
        allow_skip_label_count_validation: false,
    };
    let ha_resp = router(ha_handler)
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/push")
                .header("x-scope-orgid", "tenant-ha")
                .header("content-type", "application/x-protobuf")
                .body(Body::from(ha_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ha_resp.status(), StatusCode::ACCEPTED);
    let wire = ha_wires.lock().unwrap().pop().expect("ingester wire");
    let decoded = cortexpb::WriteRequest::decode(wire.as_slice()).unwrap();
    assert_eq!(decoded.timeseries.len(), 2, "deduped series must be dropped");
    assert!(
        !decoded
            .timeseries
            .iter()
            .any(|ts| ts.labels.iter().any(|l| l.value.as_ref() == b"ha_secondary_deduped")),
        "rejected HA replica must be dropped"
    );
    let non_ha = decoded
        .timeseries
        .iter()
        .find(|ts| ts.labels.iter().any(|l| l.value.as_ref() == b"non_ha_untouched"))
        .expect("non_ha_untouched present");
    assert_eq!(
        non_ha.samples[0].value.to_bits(),
        (-0.0_f64).to_bits(),
        "untouched non-HA series swapped from tail must preserve raw -0.0 sample bits"
    );
    let ha_primary = decoded
        .timeseries
        .iter()
        .find(|ts| ts.labels.iter().any(|l| l.value.as_ref() == b"ha_primary"))
        .expect("ha_primary present");
    assert!(
        !ha_primary
            .labels
            .iter()
            .any(|l| l.name.as_ref() == b"__replica__"),
        "ha_primary must have __replica__ stripped"
    );
    assert_eq!(
        ha_primary.samples[0].value.to_bits(),
        0.0_f64.to_bits(),
        "modified HA primary must re-marshal and drop raw -0.0 sample bits"
    );

    // 1b. Per-request HA dedupe (ha_tracker_per_sample_dedupe = false):
    // primary strips __replica__ and clears raw slot; non-HA keeps raw -0.0; secondary is deduped.
    let mut ha_req_limits = prepare_default_limits();
    ha_req_limits.max_global_exemplars_per_user = 1000;
    ha_req_limits.accept_ha_samples = true;
    ha_req_limits.ha_tracker_per_sample_dedupe = false;
    ha_req_limits.ha_cluster_label = "cluster".to_string();
    ha_req_limits.ha_replica_label = "__replica__".to_string();
    let ha_req_wires = Arc::new(Mutex::new(Vec::new()));
    let mut ha_req_prep = prepare(PrepConfig {
        num_distributors: 1,
        num_ingesters: 1,
        happy_ingesters: 1,
        replication_factor: 1,
        limits: ha_req_limits,
        ha_tracker: Some(Arc::new(FixedHaTracker)),
        ..PrepConfig::default()
    })
    .remove(0);
    ha_req_prep.distributor.ingester_pool =
        Arc::new(SinglePool(Arc::new(WireCapturingIngester(Arc::clone(&ha_req_wires)))));
    ha_req_prep.distributor.now = Arc::new(|| UNIX_EPOCH + Duration::from_millis(FIXED_NOW_MS as u64));

    let make_ha_req_router = || {
        router(HttpPushHandler {
            distributor: Arc::new(ha_req_prep.distributor.clone()),
            metrics: Arc::new(ha_req_prep.distributor.push_metrics.clone()),
            retry: mimir_distributor::push::RetryConfig::default(),
            max_request_size: 1024 * 1024,
            allow_skip_label_name_validation: false,
            allow_skip_label_count_validation: false,
        })
    };

    // Primary HA request -> __replica__ stripped, raw slot invalidated (+0.0 bits).
    let primary_req_body = encode_rw1_snappy(&[encode_neg_zero_series(&[
        ("__name__", "ha_req_primary"),
        ("__replica__", "r1"),
        ("cluster", "c1"),
    ])]);
    let resp = make_ha_req_router()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/push")
                .header("x-scope-orgid", "tenant-ha-req")
                .header("content-type", "application/x-protobuf")
                .body(Body::from(primary_req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let wire = ha_req_wires.lock().unwrap().pop().expect("primary wire");
    let decoded = cortexpb::WriteRequest::decode(wire.as_slice()).unwrap();
    assert_eq!(decoded.timeseries.len(), 1);
    let ts = &decoded.timeseries[0];
    assert!(ts.labels.iter().any(|l| l.value.as_ref() == b"ha_req_primary"));
    assert!(!ts.labels.iter().any(|l| l.name.as_ref() == b"__replica__"));
    assert_eq!(
        ts.samples[0].value.to_bits(),
        0.0_f64.to_bits(),
        "per-request HA primary must invalidate raw slot and re-marshal without -0.0"
    );

    // Non-HA request -> untouched, raw -0.0 preserved.
    let non_ha_req_body = encode_rw1_snappy(&[encode_neg_zero_series(&[(
        "__name__",
        "non_ha_req_untouched",
    )])]);
    let resp = make_ha_req_router()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/push")
                .header("x-scope-orgid", "tenant-ha-req")
                .header("content-type", "application/x-protobuf")
                .body(Body::from(non_ha_req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let wire = ha_req_wires.lock().unwrap().pop().expect("non-ha wire");
    let decoded = cortexpb::WriteRequest::decode(wire.as_slice()).unwrap();
    assert_eq!(decoded.timeseries.len(), 1);
    let ts = &decoded.timeseries[0];
    assert!(ts.labels.iter().any(|l| l.value.as_ref() == b"non_ha_req_untouched"));
    assert_eq!(
        ts.samples[0].value.to_bits(),
        (-0.0_f64).to_bits(),
        "per-request non-HA series must preserve raw -0.0 sample bits"
    );

    // Secondary HA request -> deduped (202 Accepted), nothing sent to ingester.
    let secondary_req_body = encode_rw1_snappy(&[encode_neg_zero_series(&[
        ("__name__", "ha_req_secondary"),
        ("__replica__", "r2"),
        ("cluster", "c1"),
    ])]);
    let resp = make_ha_req_router()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/push")
                .header("x-scope-orgid", "tenant-ha-req")
                .header("content-type", "application/x-protobuf")
                .body(Body::from(secondary_req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    assert!(
        ha_req_wires.lock().unwrap().is_empty(),
        "deduped per-request HA batch must not be forwarded to ingester"
    );

    // 2. Partial active-series rejection survival: reject series B, keep series A untouched -> preserves -0.0!
    let rejected_hash = stable_hash_for_labels(&[LabelAdapter {
        name: "__name__".to_string(),
        value: "series_rejected".to_string(),
    }]);
    struct PartialRejectTracker(u64);
    impl UsageTracker for PartialRejectTracker {
        fn can_track_async(&self, _user_id: &str) -> bool {
            false
        }
        fn track_series(&self, _user_id: &str, series: &[u64]) -> Result<Vec<u64>, String> {
            Ok(series
                .iter()
                .copied()
                .filter(|h| *h == self.0)
                .collect())
        }
        fn track_series_multi(
            &self,
            users: &[mimir_distributor::compartments::UserSeries],
        ) -> Result<Vec<Vec<u64>>, String> {
            Ok(users
                .iter()
                .map(|u| {
                    u.series
                        .iter()
                        .copied()
                        .filter(|h| *h == self.0)
                        .collect()
                })
                .collect())
        }
        fn track_series_async(&self, _user_id: &str, _series: &[u64]) -> Result<(), String> {
            Ok(())
        }
    }

    let mut ms_limits = prepare_default_limits();
    ms_limits.max_global_exemplars_per_user = 1000;
    let ms_wires = Arc::new(Mutex::new(Vec::new()));
    let mut ms_prep = prepare(PrepConfig {
        num_distributors: 1,
        num_ingesters: 1,
        happy_ingesters: 1,
        replication_factor: 1,
        limits: ms_limits,
        ..PrepConfig::default()
    })
    .remove(0);
    ms_prep.distributor.ingester_pool =
        Arc::new(SinglePool(Arc::new(WireCapturingIngester(Arc::clone(&ms_wires)))));
    ms_prep.distributor.usage_tracker = Some(Arc::new(PartialRejectTracker(rejected_hash)));
    ms_prep.distributor.now = Arc::new(|| UNIX_EPOCH + Duration::from_millis(FIXED_NOW_MS as u64));

    let ms_body = encode_rw1_snappy(&[
        encode_neg_zero_series(&[("__name__", "series_rejected")]),
        encode_neg_zero_series(&[("__name__", "series_kept")]),
    ]);
    let ms_handler = HttpPushHandler {
        distributor: Arc::new(ms_prep.distributor.clone()),
        metrics: Arc::new(ms_prep.distributor.push_metrics.clone()),
        retry: mimir_distributor::push::RetryConfig::default(),
        max_request_size: 1024 * 1024,
        allow_skip_label_name_validation: false,
        allow_skip_label_count_validation: false,
    };
    let ms_resp = router(ms_handler)
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/push")
                .header("x-scope-orgid", "tenant-ms")
                .header("content-type", "application/x-protobuf")
                .body(Body::from(ms_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ms_resp.status(), StatusCode::TOO_MANY_REQUESTS);
    let ms_wire = ms_wires.lock().unwrap().pop().expect("surviving series pushed");
    let ms_decoded = cortexpb::WriteRequest::decode(ms_wire.as_slice()).unwrap();
    assert_eq!(ms_decoded.timeseries.len(), 1);
    assert_eq!(
        ms_decoded.timeseries[0].labels[0].value.as_ref(),
        b"series_kept"
    );
    assert!(
        ms_wire
            .windows(neg_zero_pattern.len())
            .any(|w| w == neg_zero_pattern),
        "surviving untouched series after partial active-series rejection must preserve raw -0.0 bytes"
    );

    // 3. Dual-write Kafka v0 + ingester parity: BOTH destinations preserve raw -0.0 when caching=true & unmodified!
    struct CapturingBroker(Arc<Mutex<Vec<WriterRecord>>>);
    impl KafkaProducerClient for CapturingBroker {
        fn produce(
            &self,
            mut record: WriterRecord,
            on_done: Box<dyn FnOnce(WriterRecord, Result<i64, ProducerError>) + Send>,
        ) {
            record.offset = 1;
            self.0.lock().unwrap().push(record.clone());
            on_done(record, Ok(1));
        }
        fn buffered_produce_bytes(&self) -> i64 {
            0
        }
        fn buffered_produce_records(&self) -> i64 {
            0
        }
        fn close(&self) {}
    }

    for (caching, expect_neg_zero) in [(true, true), (false, false)] {
        let mut dw_limits = prepare_default_limits();
        dw_limits.max_global_exemplars_per_user = 1000;
        let dw_ing_wires = Arc::new(Mutex::new(Vec::new()));
        let dw_kafka_recs = Arc::new(Mutex::new(Vec::new()));
        let mut dw_prep = prepare_with_partition(
            PrepConfig {
                num_distributors: 1,
                num_ingesters: 1,
                happy_ingesters: 1,
                replication_factor: 1,
                limits: dw_limits,
                configure: Some(Box::new(move |cfg| {
                    cfg.timeseries_unmarshal_caching_optimization_enabled = Some(caching);
                })),
                ..PrepConfig::default()
            },
            4,
            1,
            true,
        )
        .remove(0);
        dw_prep.distributor.cfg.ingest_storage_enabled = true;
        dw_prep.distributor.cfg.ingest_storage_send_to_ingesters = true;
        dw_prep.distributor.ingester_pool =
            Arc::new(SinglePool(Arc::new(WireCapturingIngester(Arc::clone(&dw_ing_wires)))));
        dw_prep.distributor.now =
            Arc::new(|| UNIX_EPOCH + Duration::from_millis(FIXED_NOW_MS as u64));
        let producer =
            KafkaProducer::new(Arc::new(CapturingBroker(Arc::clone(&dw_kafka_recs))), 0, None);
        let kafka_cfg = mimir_config::KafkaConfig {
            address: mimir_config::StringSliceCSV(vec!["127.0.0.1:9".into()]),
            topic: "ingest".into(),
            producer_record_version: RecordVersion::V0.as_u32() as i64,
            ..Default::default()
        };
        let writer = Writer::new(kafka_cfg, None, WriterOptions::default())
            .unwrap()
            .with_producer(producer);
        dw_prep.distributor.partition_writer =
            Some(Arc::new(KafkaPartitionWriter::new(Arc::new(writer))));

        let dw_body = encode_rw1_snappy(&[encode_neg_zero_series(&[("__name__", "dual_write_nz")])]);
        let dw_handler = HttpPushHandler {
            distributor: Arc::new(dw_prep.distributor.clone()),
            metrics: Arc::new(dw_prep.distributor.push_metrics.clone()),
            retry: mimir_distributor::push::RetryConfig::default(),
            max_request_size: 1024 * 1024,
            allow_skip_label_name_validation: false,
            allow_skip_label_count_validation: false,
        };
        let dw_resp = router(dw_handler)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/push")
                    .header("x-scope-orgid", "tenant-dw")
                    .header("content-type", "application/x-protobuf")
                    .body(Body::from(dw_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dw_resp.status(), StatusCode::OK);

        let ing_wire = dw_ing_wires.lock().unwrap().pop().expect("ingester push");
        let kafka_rec = dw_kafka_recs.lock().unwrap().pop().expect("kafka v0 record");
        assert_eq!(
            ing_wire
                .windows(neg_zero_pattern.len())
                .any(|w| w == neg_zero_pattern),
            expect_neg_zero,
            "ingester wire -0.0 mismatch for caching={caching}"
        );
        assert_eq!(
            kafka_rec
                .value
                .windows(neg_zero_pattern.len())
                .any(|w| w == neg_zero_pattern),
            expect_neg_zero,
            "Kafka v0 wire -0.0 mismatch for caching={caching}"
        );
        assert_eq!(
            cortexpb::WriteRequest::decode(ing_wire.as_slice())
                .unwrap()
                .timeseries
                .len(),
            1
        );
        assert_eq!(
            cortexpb::WriteRequest::decode(kafka_rec.value.as_ref())
                .unwrap()
                .timeseries
                .len(),
            1
        );
    }
}
