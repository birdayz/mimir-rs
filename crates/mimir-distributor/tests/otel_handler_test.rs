use mimir_distributor::otel::{
    self, apply_translation_headers, http_retryable_to_otlp_retryable,
    inspect_otlp_resource_metrics, marshal_export_response, marshal_status,
    timeseries_to_otlp_request, truncated_error_message, truncated_nested_error_message,
    DistributorError, NameValidationScheme, NestedError, OtlpHandlerConfig, OtlpLimits,
    OtlpPushRequest, PromTimeSeries, TranslationStrategy,
};
use mimir_proto::cortexpb::{self, metric_metadata};
use prost::Message as _;

fn attrs(pairs: &[(&str, &str)]) -> Vec<otel::otlp::KeyValue> {
    pairs
        .iter()
        .map(|(k, v)| otel::otlp::KeyValue {
            key: (*k).to_string(),
            value: Some(otel::otlp::AnyValue {
                value: Some(otel::otlp::AnyValueValue::StringValue((*v).to_string())),
            }),
        })
        .collect()
}

fn resource(pairs: &[(&str, &str)]) -> otel::otlp::ResourceMetrics {
    otel::otlp::ResourceMetrics {
        resource: Some(otel::otlp::Resource {
            attributes: attrs(pairs),
            dropped_attributes_count: 0,
        }),
        scope_metrics: vec![],
        schema_url: String::new(),
    }
}

fn point(value: i64, timestamp_ns: u64) -> otel::otlp::NumberDataPoint {
    otel::otlp::NumberDataPoint {
        attributes: vec![],
        start_time_unix_nano: 0,
        time_unix_nano: timestamp_ns,
        exemplars: vec![],
        flags: 0,
        value: Some(otel::otlp::NumberValue::AsInt(value)),
    }
}

fn gauge_metric(name: &str, point: otel::otlp::NumberDataPoint) -> otel::otlp::Metric {
    otel::otlp::Metric {
        name: name.to_string(),
        description: String::new(),
        unit: String::new(),
        metadata: vec![],
        data: Some(otel::otlp::MetricData::Gauge(otel::otlp::Gauge {
            data_points: vec![point],
        })),
    }
}

fn request_for(md: &otel::otlp::MetricsData) -> http::Request<Vec<u8>> {
    http::Request::builder()
        .method("POST")
        .uri("/")
        .header("content-type", otel::PB_CONTENT_TYPE)
        .body(md.encode_to_vec())
        .unwrap()
}

fn test_limits() -> OtlpLimits {
    OtlpLimits {
        suffixes_enabled: false,
        name_validation_scheme: NameValidationScheme::Legacy,
        translation_strategy: TranslationStrategy::UnderscoreEscapingWithoutSuffixes,
        ..OtlpLimits::default()
    }
}

// Upstream: pkg/distributor/otel_test.go::TestHandlerOTLPPush
#[test]
fn test_handler_otlp_push() {
    let mut md = otel::otlp::MetricsData::default();
    let mut rm = resource(&[]);
    rm.scope_metrics.push(otel::otlp::ScopeMetrics {
        scope: None,
        metrics: vec![otel::otlp::Metric {
            name: "foo".to_string(),
            description: "metric_help".to_string(),
            unit: "metric_unit".to_string(),
            metadata: vec![],
            data: Some(otel::otlp::MetricData::Gauge(otel::otlp::Gauge {
                data_points: vec![otel::otlp::NumberDataPoint {
                    attributes: vec![],
                    start_time_unix_nano: 0,
                    time_unix_nano: 1_585_699_200_000_000_000,
                    exemplars: vec![],
                    flags: 0,
                    value: Some(otel::otlp::NumberValue::AsDouble(1.0)),
                }],
            })),
        }],
        schema_url: String::new(),
    });
    md.resource_metrics.push(rm);
    let handler = otel::otlp_handler(
        OtlpHandlerConfig {
            max_recv_msg_size: 100_000,
            tenant_id: "test".to_string(),
            limits: test_limits(),
            ..OtlpHandlerConfig::default()
        },
        move |req: &mut OtlpPushRequest| {
            let write = req.write_request();
            assert_eq!(
                write.source,
                cortexpb::write_request::SourceEnum::Otlp as i32
            );
            assert_eq!(write.timeseries.len(), 1);
            assert_eq!(write.timeseries[0].labels[0].name.as_ref(), b"__name__");
            assert_eq!(write.timeseries[0].samples[0].value, 1.0);
            assert_eq!(
                write.metadata[0].r#type,
                metric_metadata::MetricType::Gauge as i32
            );
            assert_eq!(write.metadata[0].metric_family_name, "foo");
            assert_eq!(write.metadata[0].help, "metric_help");
            Ok(())
        },
    );
    let response = handler(request_for(&md));
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], otel::PB_CONTENT_TYPE);
    let parsed =
        otel::otlp::ExportMetricsServiceResponse::decode(response.body().as_slice()).unwrap();
    assert!(parsed.partial_success.is_none());
}

// Upstream: pkg/distributor/otel_test.go::TestOTLPHandler_TooFarInPast
#[test]
fn test_otlp_handler_too_far_in_past() {
    let now = 1_700_000_000_000u64;
    let old = now - 2 * 60 * 60 * 1000;
    let make = |name: &str, timestamp| PromTimeSeries {
        labels: vec![cortexpb::LabelPair::from_strs("__name__", name)],
        samples: vec![cortexpb::Sample {
            value: 1.0,
            timestamp_ms: timestamp as i64,
        }],
        exemplars: vec![],
        histograms: vec![],
    };
    let md = timeseries_to_otlp_request(
        &[make("too_old_metric", old), make("valid_metric", now)],
        &[],
    );
    let handler = otel::otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "test".to_string(),
            limits: test_limits(),
            ..OtlpHandlerConfig::default()
        },
        move |req: &mut OtlpPushRequest| {
            let mut rejected = 0i64;
            for ts in &req.timeseries {
                for sample in &ts.timeseries.as_ref().unwrap().samples {
                    if (sample.timestamp_ms as u64) < now - 60 * 60 * 1000 {
                        rejected += 1;
                    }
                }
            }
            if rejected > 0 {
                return Err(Box::new(
                    DistributorError::new(cortexpb::ErrorCause::BadData, "too far in the past")
                        .with_soft(true)
                        .with_rejected_samples(rejected),
                ));
            }
            Ok(())
        },
    );
    let response = handler(request_for(&md));
    assert_eq!(response.status(), 200);
    let parsed =
        otel::otlp::ExportMetricsServiceResponse::decode(response.body().as_slice()).unwrap();
    let partial = parsed.partial_success.unwrap();
    assert_eq!(partial.rejected_data_points, 1);
    assert!(partial.error_message.contains("too far in the past"));

    let md = timeseries_to_otlp_request(
        &[make("too_old_metric_a", old), make("too_old_metric_b", old)],
        &[],
    );
    let handler = otel::otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "test".to_string(),
            limits: test_limits(),
            ..OtlpHandlerConfig::default()
        },
        move |_req: &mut OtlpPushRequest| {
            Err(Box::new(DistributorError::new(
                cortexpb::ErrorCause::BadData,
                "too far in the past",
            )))
        },
    );
    let response = handler(request_for(&md));
    assert_eq!(response.status(), 400);
}

// Upstream: pkg/distributor/otel_test.go::TestOTLPHandler_TranslationHeaders
#[test]
fn test_otlp_handler_translation_headers() {
    let sample = PromTimeSeries {
        labels: vec![cortexpb::LabelPair::from_strs("__name__", "test.metric")],
        samples: vec![cortexpb::Sample {
            value: 1.0,
            timestamp_ms: 1,
        }],
        exemplars: vec![],
        histograms: vec![],
    };
    let metadata = vec![cortexpb::MetricMetadata {
        r#type: metric_metadata::MetricType::Gauge as i32,
        metric_family_name: "test.metric".to_string(),
        help: "help".to_string(),
        unit: "unit".to_string(),
    }];
    let md = timeseries_to_otlp_request(&[sample], &metadata);
    struct Case {
        allow: bool,
        strategy: &'static str,
        suffixes: &'static str,
        scheme: NameValidationScheme,
        tenant_strategy: TranslationStrategy,
        expected_name: Option<&'static str>,
        expected_override: Option<NameValidationScheme>,
        code: u16,
    }
    let cases = vec![
        Case {
            allow: true,
            strategy: "UnderscoreEscapingWithSuffixes",
            suffixes: "",
            scheme: NameValidationScheme::Legacy,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithSuffixes,
            expected_name: Some("test_metric_unit"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "true",
            scheme: NameValidationScheme::Legacy,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithoutSuffixes,
            expected_name: Some("test_metric_unit"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "false",
            scheme: NameValidationScheme::Legacy,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithSuffixes,
            expected_name: Some("test_metric"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "UnderscoreEscapingWithoutSuffixes",
            suffixes: "true",
            scheme: NameValidationScheme::Legacy,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithSuffixes,
            expected_name: Some("test_metric"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "notabool",
            scheme: NameValidationScheme::Legacy,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithoutSuffixes,
            expected_name: None,
            expected_override: None,
            code: 400,
        },
        Case {
            allow: true,
            strategy: "InvalidStrategy",
            suffixes: "",
            scheme: NameValidationScheme::Legacy,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithoutSuffixes,
            expected_name: None,
            expected_override: None,
            code: 400,
        },
        Case {
            allow: true,
            strategy: "NoUTF8EscapingWithSuffixes",
            suffixes: "",
            scheme: NameValidationScheme::Legacy,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithoutSuffixes,
            expected_name: Some("test.metric_unit"),
            expected_override: Some(NameValidationScheme::Utf8),
            code: 200,
        },
        Case {
            allow: false,
            strategy: "UnderscoreEscapingWithSuffixes",
            suffixes: "",
            scheme: NameValidationScheme::Legacy,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithoutSuffixes,
            expected_name: Some("test_metric"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "true",
            scheme: NameValidationScheme::Utf8,
            tenant_strategy: TranslationStrategy::NoTranslation,
            expected_name: Some("test.metric_unit"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "NoTranslation",
            suffixes: "",
            scheme: NameValidationScheme::Utf8,
            tenant_strategy: TranslationStrategy::NoUTF8EscapingWithSuffixes,
            expected_name: Some("test.metric"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "false",
            scheme: NameValidationScheme::Utf8,
            tenant_strategy: TranslationStrategy::NoUTF8EscapingWithSuffixes,
            expected_name: Some("test.metric"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "true",
            scheme: NameValidationScheme::Utf8,
            tenant_strategy: TranslationStrategy::NoUTF8EscapingWithSuffixes,
            expected_name: Some("test.metric_unit"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "false",
            scheme: NameValidationScheme::Utf8,
            tenant_strategy: TranslationStrategy::NoTranslation,
            expected_name: Some("test.metric"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "true",
            scheme: NameValidationScheme::Utf8,
            tenant_strategy: TranslationStrategy::NoTranslation,
            expected_name: Some("test.metric_unit"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "false",
            scheme: NameValidationScheme::Utf8,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithSuffixes,
            expected_name: Some("test_metric"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "true",
            scheme: NameValidationScheme::Utf8,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithSuffixes,
            expected_name: Some("test_metric_unit"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "false",
            scheme: NameValidationScheme::Utf8,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithoutSuffixes,
            expected_name: Some("test_metric"),
            expected_override: None,
            code: 200,
        },
        Case {
            allow: true,
            strategy: "",
            suffixes: "true",
            scheme: NameValidationScheme::Utf8,
            tenant_strategy: TranslationStrategy::UnderscoreEscapingWithoutSuffixes,
            expected_name: Some("test_metric_unit"),
            expected_override: None,
            code: 200,
        },
    ];
    for case in cases {
        let mut req = request_for(&md);
        if !case.strategy.is_empty() {
            req.headers_mut().insert(
                otel::OTLP_TRANSLATION_STRATEGY_HEADER,
                http::HeaderValue::from_str(case.strategy).unwrap(),
            );
        }
        if !case.suffixes.is_empty() {
            req.headers_mut().insert(
                otel::OTLP_ADD_SUFFIXES_HEADER,
                http::HeaderValue::from_str(case.suffixes).unwrap(),
            );
        }
        let seen = std::sync::Arc::new(std::sync::Mutex::new(None));
        let seen_override = std::sync::Arc::new(std::sync::Mutex::new(None));
        let seen_push = seen.clone();
        let seen_override_push = seen_override.clone();
        let handler = otel::otlp_handler(
            OtlpHandlerConfig {
                allow_translation_headers: case.allow,
                tenant_id: "test".to_string(),
                limits: OtlpLimits {
                    name_validation_scheme: case.scheme,
                    translation_strategy: case.tenant_strategy,
                    suffixes_enabled: false,
                    ..OtlpLimits::default()
                },
                ..OtlpHandlerConfig::default()
            },
            move |req: &mut OtlpPushRequest| {
                *seen_push.lock().unwrap() = Some(req.metric_name(0).map(ToOwned::to_owned));
                *seen_override_push.lock().unwrap() = req.name_validation_scheme_override;
                Ok(())
            },
        );
        let response = handler(req);
        assert_eq!(response.status(), case.code);
        if let Some(expected) = case.expected_name {
            let seen = seen.lock().unwrap().clone();
            assert_eq!(seen.flatten().as_deref(), Some(expected));
        }
        assert_eq!(*seen_override.lock().unwrap(), case.expected_override);
    }
    assert!(apply_translation_headers("bad", "", &test_limits(), "test").is_err());
}

// Upstream: pkg/distributor/otel_test.go::TestHandler_otlpDroppedMetricsPanic
#[test]
fn test_handler_otlp_dropped_metrics_panic() {
    let mut md = otel::otlp::MetricsData::default();
    let mut rm = resource(&[]);
    let mut metric1 = gauge_metric("foo", point(0, 1));
    if let Some(otel::otlp::MetricData::Gauge(gauge)) = &mut metric1.data {
        let mut a = gauge.data_points[0].clone();
        a.attributes = attrs(&[("__name__", "foo"), ("diff_label", "bar")]);
        let mut b = gauge.data_points[0].clone();
        b.attributes = attrs(&[("__name__", "foo"), ("diff_label", "baz")]);
        let mut c = gauge.data_points[0].clone();
        c.attributes = attrs(&[("__name__", "foo"), ("diff_label", "food")]);
        gauge.data_points = vec![a, b, c];
    }
    let metric2 = otel::otlp::Metric {
        name: "foo".to_string(),
        description: String::new(),
        unit: String::new(),
        metadata: vec![],
        data: Some(otel::otlp::MetricData::Gauge(otel::otlp::Gauge {
            data_points: vec![],
        })),
    };
    rm.scope_metrics.push(otel::otlp::ScopeMetrics {
        scope: None,
        metrics: vec![metric1, metric2],
        schema_url: String::new(),
    });
    md.resource_metrics.push(rm);
    let handler = otel::otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "test".to_string(),
            limits: test_limits(),
            ..OtlpHandlerConfig::default()
        },
        |req: &mut OtlpPushRequest| {
            assert_eq!(req.timeseries.len(), 3);
            Ok(())
        },
    );
    assert_eq!(handler(request_for(&md)).status(), 200);
}

// Upstream: pkg/distributor/otel_test.go::TestHandler_otlpDroppedMetricsPanic2
#[test]
fn test_handler_otlp_dropped_metrics_panic2() {
    let mut md = otel::otlp::MetricsData::default();
    let mut rm = resource(&[("region", "us-central1")]);
    let mut metric1 = gauge_metric("foo", point(0, 1));
    if let Some(otel::otlp::MetricData::Gauge(gauge)) = &mut metric1.data {
        gauge.data_points[0].attributes = attrs(&[("__name__", "foo"), ("diff_label", "bar")]);
    }
    let metric2 = otel::otlp::Metric {
        name: "foo".to_string(),
        description: String::new(),
        unit: String::new(),
        metadata: vec![],
        data: Some(otel::otlp::MetricData::Gauge(otel::otlp::Gauge {
            data_points: vec![],
        })),
    };
    rm.scope_metrics.push(otel::otlp::ScopeMetrics {
        scope: None,
        metrics: vec![metric1.clone(), metric2.clone()],
        schema_url: String::new(),
    });
    md.resource_metrics.push(rm);
    let handler = otel::otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "test".to_string(),
            limits: test_limits(),
            ..OtlpHandlerConfig::default()
        },
        |req: &mut OtlpPushRequest| {
            assert_eq!(req.timeseries.len(), 1);
            Ok(())
        },
    );
    assert_eq!(handler(request_for(&md)).status(), 200);

    let mut md = otel::otlp::MetricsData::default();
    let mut rm = resource(&[]);
    let metric3 = otel::otlp::Metric {
        name: "http_request_duration_seconds".to_string(),
        description: String::new(),
        unit: String::new(),
        metadata: vec![],
        data: Some(otel::otlp::MetricData::Histogram(otel::otlp::Histogram {
            data_points: vec![otel::otlp::HistogramDataPoint {
                attributes: attrs(&[("__name__", "foo")]),
                start_time_unix_nano: 0,
                time_unix_nano: 1,
                count: 50,
                sum: Some(100.0),
                bucket_counts: vec![10, 20, 30, 40, 50],
                explicit_bounds: vec![0.1, 0.2, 0.3, 0.4, 0.5],
                exemplars: vec![],
                flags: 0,
                min: None,
                max: None,
            }],
            aggregation_temporality: otel::otlp::AggregationTemporality::Cumulative as i32,
        })),
    };
    rm.scope_metrics.push(otel::otlp::ScopeMetrics {
        scope: None,
        metrics: vec![metric1, metric2, metric3],
        schema_url: String::new(),
    });
    md.resource_metrics.push(rm);
    let handler = otel::otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "test".to_string(),
            limits: test_limits(),
            ..OtlpHandlerConfig::default()
        },
        |req: &mut OtlpPushRequest| {
            assert_eq!(req.timeseries.len(), 9);
            Ok(())
        },
    );
    assert_eq!(handler(request_for(&md)).status(), 200);
}

// Upstream: pkg/distributor/otel_test.go::TestHandler_otlpWriteRequestTooBigWithCompression
#[test]
fn test_handler_otlp_write_request_too_big_with_compression() {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&vec![0u8; 100_000]).unwrap();
    let body = encoder.finish().unwrap();
    let req = http::Request::builder()
        .method("POST")
        .uri("/")
        .header("content-type", otel::PB_CONTENT_TYPE)
        .header("content-encoding", "gzip")
        .body(body)
        .unwrap();
    let handler = otel::otlp_handler(
        OtlpHandlerConfig {
            max_recv_msg_size: 200,
            tenant_id: "test".to_string(),
            limits: test_limits(),
            ..OtlpHandlerConfig::default()
        },
        |_: &mut OtlpPushRequest| Ok(()),
    );
    let response = handler(req);
    assert_eq!(response.status(), 413);
    let status =
        mimir_proto::grpcutilpb::google_rpc::Status::decode(response.body().as_slice()).unwrap();
    assert!(status.message.contains("message size"));
    assert!(status.message.contains("limit of 200 bytes"));
}

// Upstream: pkg/distributor/otel_test.go::TestHandler_toOtlpGRPCHTTPStatus
#[test]
fn test_handler_to_otlp_grpc_http_status() {
    use mimir_distributor::otel::to_otlp_grpc_http_status;
    let generic = std::io::Error::other("this is an error");
    assert_eq!(to_otlp_grpc_http_status(&generic), (13, 503, false));
    let cases = vec![
        (cortexpb::ErrorCause::ReplicasDidNotMatch, 6, 202, false),
        (cortexpb::ErrorCause::TooManyClusters, 9, 400, false),
        (cortexpb::ErrorCause::BadData, 3, 400, false),
        (cortexpb::ErrorCause::IngestionRateLimited, 8, 429, false),
        (cortexpb::ErrorCause::TenantLimit, 9, 400, false),
        (cortexpb::ErrorCause::MethodNotAllowed, 12, 503, false),
        (cortexpb::ErrorCause::TsdbUnavailable, 13, 503, false),
        (cortexpb::ErrorCause::ServiceUnavailable, 13, 503, false),
        (cortexpb::ErrorCause::InstanceLimit, 14, 503, false),
        (cortexpb::ErrorCause::Unknown, 13, 503, false),
        (cortexpb::ErrorCause::CircuitBreakerOpen, 14, 503, false),
    ];
    for (cause, grpc, http, soft) in cases {
        let err = DistributorError::new(cause, "this is an error");
        assert_eq!(
            to_otlp_grpc_http_status(&err),
            (grpc, http, soft),
            "{cause:?}"
        );
    }
    let err = DistributorError::new(cortexpb::ErrorCause::BadData, "soft")
        .with_soft(true)
        .with_http_status(400);
    assert_eq!(to_otlp_grpc_http_status(&err), (3, 400, true));
}

// Upstream: pkg/distributor/otel_test.go::TestHttpRetryableToOTLPRetryable
#[test]
fn test_http_retryable_to_otlp_retryable() {
    assert_eq!(http_retryable_to_otlp_retryable(202), 202);
    assert_eq!(http_retryable_to_otlp_retryable(400), 400);
    assert_eq!(http_retryable_to_otlp_retryable(429), 429);
    assert_eq!(http_retryable_to_otlp_retryable(500), 503);
    assert_eq!(http_retryable_to_otlp_retryable(501), 503);
    assert_eq!(http_retryable_to_otlp_retryable(502), 502);
    assert_eq!(http_retryable_to_otlp_retryable(503), 503);
    assert_eq!(http_retryable_to_otlp_retryable(504), 504);
    assert_eq!(http_retryable_to_otlp_retryable(507), 503);
}

// Upstream: pkg/distributor/otel_test.go::TestOTLPResponseContentType
#[test]
fn test_otlp_response_content_type() {
    let md = timeseries_to_otlp_request(
        &[PromTimeSeries {
            labels: vec![cortexpb::LabelPair::from_strs("__name__", "value")],
            samples: vec![cortexpb::Sample {
                value: 1.0,
                timestamp_ms: 1,
            }],
            exemplars: vec![],
            histograms: vec![],
        }],
        &[],
    );
    for (content_type, expected_code, expected_type) in [
        (otel::PB_CONTENT_TYPE, 200, otel::PB_CONTENT_TYPE),
        (otel::JSON_CONTENT_TYPE, 200, otel::JSON_CONTENT_TYPE),
        ("text/plain", 415, otel::PB_CONTENT_TYPE),
    ] {
        let body = if content_type == otel::JSON_CONTENT_TYPE {
            br#"{"resourceMetrics":[]}"#.to_vec()
        } else {
            md.encode_to_vec()
        };
        let req = http::Request::builder()
            .method("POST")
            .uri("/")
            .header("content-type", content_type)
            .body(body)
            .unwrap();
        let handler = otel::otlp_handler(
            OtlpHandlerConfig {
                tenant_id: "test".to_string(),
                limits: test_limits(),
                ..OtlpHandlerConfig::default()
            },
            |_: &mut OtlpPushRequest| Ok(()),
        );
        let response = handler(req);
        assert_eq!(response.status(), expected_code);
        assert_eq!(response.headers()["content-type"], expected_type);
    }
}

// Upstream: pkg/distributor/otel_test.go::TestOTLPJSONEnumEncoding
#[test]
fn test_otlp_json_enum_encoding() {
    let status = mimir_proto::grpcutilpb::google_rpc::Status {
        code: 13,
        message: "msg".to_string(),
        details: vec![],
    };
    let (data, _) = marshal_status(Some(otel::JSON_CONTENT_TYPE), &status);
    let text = String::from_utf8(data).unwrap();
    assert!(text.contains("\"code\":13"), "{text}");
    let (data, _) = marshal_export_response(
        Some(otel::JSON_CONTENT_TYPE),
        &otel::otlp::ExportMetricsServiceResponse {
            partial_success: None,
        },
    );
    assert_eq!(data, b"{}");
}

// Upstream: pkg/distributor/otel_test.go::TestInspectOTLPResourceMetrics
#[test]
fn test_inspect_otlp_resource_metrics() {
    let cases = vec![
        (vec![], false),
        (vec![vec![("service.name", "s1")]], false),
        (vec![vec![("job", "s1")]], true),
        (vec![vec![("instance", "i1")]], true),
        (vec![vec![("job", "s1"), ("instance", "i1")]], true),
        (
            vec![vec![("service.name", "s1")], vec![("instance", "i2")]],
            true,
        ),
    ];
    for (attrs_per_resource, expected) in cases {
        let mut md = otel::otlp::MetricsData::default();
        for pairs in attrs_per_resource {
            let mut rm = resource(&pairs);
            rm.scope_metrics.push(otel::otlp::ScopeMetrics {
                scope: None,
                metrics: vec![],
                schema_url: String::new(),
            });
            md.resource_metrics.push(rm);
        }
        let metrics = otel::PushMetrics::default();
        assert_eq!(inspect_otlp_resource_metrics(&metrics, &md), expected);
    }
}

// Upstream: pkg/distributor/otel_test.go::TestTruncatedErrorMessage
#[test]
fn test_truncated_error_message() {
    fn join(n: usize) -> NestedError {
        let mut err = None;
        for i in 0..n {
            let next = NestedError::message(format!(
                "invalid temporality and type combination for metric \"metric_{i}\""
            ));
            err = Some(match err {
                None => NestedError::Join(vec![next]),
                Some(prev) => NestedError::Join(vec![prev, next]),
            });
        }
        err.unwrap_or_else(|| NestedError::Join(vec![]))
    }
    fn expected(error: &NestedError, max: usize) -> String {
        fn flatten(error: &NestedError, out: &mut String) {
            match error {
                NestedError::Message(m) => {
                    if !out.is_empty() {
                        out.push('\n');
                    }
                    out.push_str(m);
                }
                NestedError::Join(v) => {
                    for e in v {
                        flatten(e, out);
                    }
                }
            }
        }
        let mut out = String::new();
        flatten(error, &mut out);
        out.truncate(max);
        out
    }
    let cases = vec![
        NestedError::message("some error"),
        NestedError::message("x".repeat(2 * otel::MAX_ERR_MSG_LEN)),
        join(1),
        join(3),
        join(1000),
        NestedError::join(vec![
            NestedError::message("a"),
            NestedError::message("b"),
            NestedError::message("c"),
        ]),
        NestedError::join(vec![join(3), NestedError::message("x"), join(2)]),
    ];
    for case in cases {
        assert_eq!(
            truncated_nested_error_message(&case, otel::MAX_ERR_MSG_LEN),
            expected(&case, otel::MAX_ERR_MSG_LEN)
        );
    }
    assert_eq!(
        truncated_error_message(&["a".into(), "b".into(), "c".into()], 1024),
        "a\nb\nc"
    );
}
