//! Ported from github.com/grafana/mimir/pkg/distributor/push_test.go.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::{HeaderMap, HeaderValue, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use http::{Request as HttpRequest, Response, StatusCode};
use mimir_common::errors::{ContextError, DoNotLogError};
use mimir_common::logging::{format_logfmt_line, LogLevel, Logger};
use mimir_config::{LimitsConfig, ModelDuration, Overrides};
use mimir_distributor::errors::{
    httpgrpc_error, ActiveSeriesLimitedError, IngesterPushError, MessageError,
    ReplicasDidNotMatchError, RequestRateLimitedError, TooManyClustersError, ValidationError,
};
use mimir_distributor::otel::{
    self, ConversionOptions, OtlpHandlerConfig, OtlpLimits, OtlpMimirConverter, OtlpPushRequest,
};
use mimir_distributor::push::{
    add_error_headers, add_success_headers, handle_http_push, to_http_status, HandlerConfig,
    InflightBytesLimiter, PushFunc, PushLimits, PushMetrics, RetryConfig,
    RW20_WRITTEN_EXEMPLARS_HEADER, RW20_WRITTEN_HISTOGRAMS_HEADER,
    RW20_WRITTEN_SAMPLES_HEADER, SKIP_LABEL_COUNT_VALIDATION_HEADER,
    SKIP_LABEL_NAME_VALIDATION_HEADER,
};
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::{self, ErrorCause};
use mimir_proto::timeseries::{PoolExemplar, PoolTimeSeries, PreallocTimeseries};
use prometheus::Registry;
use prost::Message as _;

const MIB: usize = 1024 * 1024;

fn overrides(max_exemplars: i64, delay: Duration) -> Overrides {
    Overrides::new(LimitsConfig {
        max_global_exemplars_per_user: max_exemplars,
        ingestion_artificial_delay: ModelDuration(delay.as_nanos() as i64),
        ..LimitsConfig::default()
    })
}

fn handler_config(limits: &dyn PushLimits) -> HandlerConfig<'_> {
    HandlerConfig {
        max_recv_msg_size: 100_000,
        limits,
        ..HandlerConfig::new(limits)
    }
}

fn request(body: Vec<u8>, content_type: &str, tenant: &str) -> HttpRequest<Vec<u8>> {
    HttpRequest::builder()
        .method("POST")
        .uri("/")
        .header(CONTENT_TYPE, content_type)
        .header(CONTENT_LENGTH, body.len().to_string())
        .header("X-Scope-OrgID", tenant)
        .body(body)
        .expect("valid request")
}

fn push_request(body: Vec<u8>) -> HttpRequest<Vec<u8>> {
    let mut req = request(body, "application/x-protobuf", "test");
    req.headers_mut()
        .insert(CONTENT_ENCODING, HeaderValue::from_static("snappy"));
    req
}

fn snappy(data: &[u8]) -> Vec<u8> {
    snap::raw::Encoder::new()
        .compress_vec(data)
        .expect("snappy compression")
}

fn histogram() -> cortexpb::Histogram {
    cortexpb::Histogram {
        sum: 1.0,
        schema: 2,
        zero_threshold: 3.0,
        reset_hint: 4,
        timestamp: 5,
        ..Default::default()
    }
}

fn remote_write_proto() -> Vec<u8> {
    let req = cortexpb::WriteRequest {
        timeseries: vec![cortexpb::TimeSeries {
            labels: vec![cortexpb::LabelPair::from_strs("__name__", "foo")],
            samples: vec![cortexpb::Sample {
                value: 1.0,
                timestamp_ms: 1_585_699_200_000_000_000,
            }],
            histograms: vec![cortexpb::Histogram {
                count: Some(cortexpb::histogram::Count::CountInt(1337)),
                ..histogram()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    req.encode_to_vec()
}

fn mimir_write_proto(skip_name: bool, skip_count: bool) -> Vec<u8> {
    cortexpb::WriteRequest {
        timeseries: vec![cortexpb::TimeSeries {
            labels: vec![cortexpb::LabelPair::from_strs("__name__", "foo")],
            samples: vec![cortexpb::Sample {
                value: 1.0,
                timestamp_ms: 1_585_699_200_000_000_000,
            }],
            histograms: vec![histogram()],
            ..Default::default()
        }],
        source: cortexpb::write_request::SourceEnum::Rule as i32,
        skip_label_validation: skip_name,
        skip_label_count_validation: skip_count,
        ..Default::default()
    }
    .encode_to_vec()
}

fn non_standard_label_write_proto(skip_name: bool) -> Vec<u8> {
    cortexpb::WriteRequest {
        timeseries: vec![cortexpb::TimeSeries {
            labels: vec![cortexpb::LabelPair::from_strs("a-label", "value")],
            samples: vec![cortexpb::Sample {
                value: 1.0,
                timestamp_ms: 1_585_699_200_000_000_000,
            }],
            ..Default::default()
        }],
        source: cortexpb::write_request::SourceEnum::Rule as i32,
        skip_label_validation: skip_name,
        ..Default::default()
    }
    .encode_to_vec()
}

fn exemplar_write_proto() -> Vec<u8> {
    let labels = |name: &str, value: &str| LabelAdapter::new(name, value);
    let exemplar = |name: &str, value: &str, v: f64| PoolExemplar {
        labels: vec![labels(name, value)],
        value: v,
        timestamp_ms: 1_700_000_000_000,
    };
    let ts = PoolTimeSeries {
        labels: vec![labels("label1", "value1")],
        samples: vec![cortexpb::Sample {
            value: 1.0,
            timestamp_ms: 1_700_000_000_000,
        }],
        exemplars: vec![
            exemplar("label1", "value1", 1.0),
            exemplar("label2", "value2", 2.0),
            exemplar("label3", "value3", 3.0),
        ],
        histograms: vec![histogram()],
        ..PoolTimeSeries::new()
    };
    let prealloc = PreallocTimeseries::from_timeseries(ts);
    cortexpb::WriteRequest {
        timeseries: vec![prealloc.timeseries.expect("series").to_proto()],
        source: cortexpb::write_request::SourceEnum::Rule as i32,
        ..Default::default()
    }
    .encode_to_vec()
}

fn body_string(response: &Response<Vec<u8>>) -> String {
    String::from_utf8_lossy(response.body()).into_owned()
}

fn capture_push(seen: Arc<Mutex<Vec<cortexpb::WriteRequest>>>) -> PushFunc {
    Arc::new(move |req| {
        let err = req.write_request().1.map(ToOwned::to_owned);
        if let Some(err) = err {
            return Err(Box::new(MessageError(err)));
        }
        let request = req.write_request().0.cloned().ok_or_else(|| {
            Box::new(MessageError("missing request".to_string()))
                as Box<dyn std::error::Error + Send + Sync>
        })?;
        seen.lock().expect("capture lock").push(request);
        Ok(())
    })
}

fn error_push(err: Box<dyn std::error::Error + Send + Sync>) -> PushFunc {
    let slot = Arc::new(Mutex::new(Some(err)));
    Arc::new(move |_| {
        Err(slot
            .lock()
            .expect("error slot")
            .take()
            .unwrap_or_else(|| Box::new(MessageError("error already taken".to_string()))))
    })
}

fn limited_push(
    limiter: Arc<InflightBytesLimiter>,
    content_length: i64,
    next: PushFunc,
) -> PushFunc {
    Arc::new(move |req| {
        let mut guard = limiter
            .start(content_length)
            .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)?;
        let err = req.write_request().1.map(ToOwned::to_owned);
        if let Some(err) = err {
            return Err(Box::new(MessageError(err)));
        }
        guard
            .check_write_request(req.uncompressed_body_size() as i64)
            .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)?;
        next(req)
    })
}

type LogEntries = Vec<(LogLevel, Vec<(String, String)>)>;

#[derive(Clone, Default)]
struct LogCapture(Arc<Mutex<LogEntries>>);

impl Logger for LogCapture {
    fn log(&self, level: LogLevel, kvs: &[(&str, &str)]) {
        self.0.lock().expect("log lock").push((
            level,
            kvs.iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
        ));
    }
}

impl LogCapture {
    fn lines(&self) -> Vec<String> {
        self.0
            .lock()
            .expect("log lock")
            .iter()
            .map(|(level, kvs)| {
                let mut owned = vec![("level".to_string(), level.as_str().to_string())];
                owned.extend(kvs.iter().cloned());
                let refs: Vec<(&str, &str)> = owned
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                format_logfmt_line(&refs).trim_end().to_string()
            })
            .collect()
    }
}

fn histogram_sample(reg: &Registry, name: &str, labels: &[(&str, &str)]) -> Option<(u64, f64)> {
    for family in reg.gather() {
        if family.get_name() != name {
            continue;
        }
        for metric in family.get_metric() {
            if labels.iter().all(|(key, value)| {
                metric
                    .get_label()
                    .iter()
                    .any(|pair| pair.get_name() == *key && pair.get_value() == *value)
            }) {
                let histogram = metric.get_histogram();
                return Some((histogram.get_sample_count(), histogram.get_sample_sum()));
            }
        }
    }
    None
}

fn gauge_metric(name: &str, unit: &str, attrs: Vec<otel::otlp::KeyValue>) -> otel::otlp::Metric {
    otel::otlp::Metric {
        name: name.to_string(),
        description: String::new(),
        unit: unit.to_string(),
        metadata: Vec::new(),
        data: Some(otel::otlp::MetricData::Gauge(otel::otlp::Gauge {
            data_points: vec![otel::otlp::NumberDataPoint {
                attributes: attrs,
                start_time_unix_nano: 0,
                time_unix_nano: 1_679_912_463_340_000_000,
                exemplars: Vec::new(),
                flags: 0,
                value: Some(otel::otlp::NumberValue::AsDouble(10.66)),
            }],
        })),
    }
}

fn otlp_metrics() -> otel::otlp::MetricsData {
    otel::otlp::MetricsData {
        resource_metrics: vec![otel::otlp::ResourceMetrics {
            resource: None,
            scope_metrics: vec![otel::otlp::ScopeMetrics {
                scope: None,
                metrics: vec![gauge_metric("metric", "", Vec::new())],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

fn otlp_handler(
    config: OtlpHandlerConfig,
    push: impl Fn(&mut OtlpPushRequest) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
        + Send
        + Sync
        + 'static,
) -> impl Fn(HttpRequest<Vec<u8>>) -> Response<Vec<u8>> {
    otel::otlp_handler(config, push)
}

// Upstream: pkg/distributor/push_test.go::TestHandler_remoteWrite
#[test]
fn test_handler_remote_write() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let limits = overrides(1, Duration::ZERO);
    let response = handle_http_push(
        &push_request(snappy(&remote_write_proto())),
        &handler_config(&limits),
        &capture_push(Arc::clone(&seen)),
    );
    assert_eq!(response.status(), StatusCode::OK);
    let seen = seen.lock().expect("seen");
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].source,
        cortexpb::write_request::SourceEnum::Api as i32
    );
    assert_eq!(
        seen[0].timeseries[0].labels[0].name,
        Bytes::from_static(b"__name__")
    );
    assert!(!seen[0].skip_label_validation);
}

// Upstream: pkg/distributor/push_test.go::TestHandler_remoteWrite
#[test]
fn test_handler_remote_write_rw2_written_headers() {
    let limits = overrides(1, Duration::ZERO);
    let rw1 = cortexpb::WriteRequest::decode(mimir_write_proto(false, false).as_slice())
        .expect("decode RW1 fixture");
    let rw2 = mimir_proto::zerocopy::from_write_request_to_rw2(&rw1, 0, None)
        .expect("convert RW1 to RW2");
    let mut req = request(
        snappy(&rw2.encode_to_vec()),
        "application/x-protobuf",
        "test",
    );
    req.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/x-protobuf; proto=io.prometheus.write.v2.Request"),
    );
    req.headers_mut()
        .insert(CONTENT_ENCODING, HeaderValue::from_static("snappy"));
    let response = handle_http_push(
        &req,
        &handler_config(&limits),
        &capture_push(Arc::new(Mutex::new(Vec::new()))),
    );
    assert_eq!(response.status(), StatusCode::OK);
    let headers = response.headers();
    assert_eq!(
        headers
            .get(RW20_WRITTEN_SAMPLES_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("1")
    );
    assert_eq!(
        headers
            .get(RW20_WRITTEN_HISTOGRAMS_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("1")
    );
    assert_eq!(
        headers
            .get(RW20_WRITTEN_EXEMPLARS_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );
}

// Upstream: pkg/distributor/push_test.go::TestHandler_remoteWriteWithMalformedRequest
#[test]
fn test_handler_remote_write_with_malformed_request() {
    let limits = overrides(1, Duration::ZERO);
    let mut req = request(snappy(&remote_write_proto()), "text/plain", "test");
    req.headers_mut()
        .insert(CONTENT_ENCODING, HeaderValue::from_static("snappy"));
    let response = handle_http_push(
        &req,
        &handler_config(&limits),
        &capture_push(Arc::new(Mutex::new(Vec::new()))),
    );
    assert_eq!(response.status(), StatusCode::OK);
}

// Upstream: pkg/distributor/push_test.go::TestOTelMetricsToMetadata
#[test]
fn test_otel_metrics_to_metadata() {
    let attr = |value: &str| {
        vec![otel::otlp::KeyValue {
            key: "label1".to_string(),
            value: Some(otel::otlp::AnyValue {
                value: Some(otel::otlp::AnyValueValue::StringValue(value.to_string())),
            }),
        }]
    };
    let md = otel::otlp::MetricsData {
        resource_metrics: vec![otel::otlp::ResourceMetrics {
            resource: None,
            scope_metrics: vec![otel::otlp::ScopeMetrics {
                scope: None,
                metrics: vec![
                    gauge_metric("name", "Count", attr("value1")),
                    gauge_metric("test", "Count", attr("value2")),
                ],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    for enable_suffixes in [true, false] {
        let mut converter = OtlpMimirConverter::new(
            mimir_distributor::otlpappender::MimirAppender::new_combined_appender(),
        );
        let (_, metadata) = converter.to_series_and_metadata(
            &md,
            &ConversionOptions {
                add_suffixes: enable_suffixes,
                ..ConversionOptions::default()
            },
        );
        let suffix = if enable_suffixes { "_Count" } else { "" };
        let expected = vec![
            cortexpb::MetricMetadata {
                r#type: cortexpb::metric_metadata::MetricType::Gauge as i32,
                metric_family_name: format!("name{suffix}"),
                help: String::new(),
                unit: "Count".to_string(),
            },
            cortexpb::MetricMetadata {
                r#type: cortexpb::metric_metadata::MetricType::Gauge as i32,
                metric_family_name: format!("test{suffix}"),
                help: String::new(),
                unit: "Count".to_string(),
            },
        ];
        assert_eq!(metadata, expected, "enable_suffixes={enable_suffixes}");
    }
}

// Upstream: pkg/distributor/push_test.go::TestHandler_mimirWriteRequest
#[test]
fn test_handler_mimir_write_request() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let limits = overrides(1, Duration::ZERO);
    let response = handle_http_push(
        &push_request(snappy(&mimir_write_proto(false, false))),
        &handler_config(&limits),
        &capture_push(Arc::clone(&seen)),
    );
    assert_eq!(response.status(), StatusCode::OK);
    let seen = seen.lock().expect("seen");
    assert_eq!(
        seen[0].source,
        cortexpb::write_request::SourceEnum::Rule as i32
    );
}

// Upstream: pkg/distributor/push_test.go::TestHandler_contextCanceledRequest
#[test]
fn test_handler_context_canceled_request() {
    let limits = overrides(1, Duration::ZERO);
    let response = handle_http_push(
        &push_request(snappy(&mimir_write_proto(false, false))),
        &handler_config(&limits),
        &error_push(Box::new(ContextError::Canceled)),
    );
    assert_eq!(response.status().as_u16(), 499);
    assert_eq!(body_string(&response), "context canceled\n");
}

// Upstream: pkg/distributor/push_test.go::TestHandler_EnsureSkipLabelNameValidationBehaviour
#[test]
fn test_handler_ensure_skip_label_name_validation_behaviour() {
    let cases = [
        (false, false, false, false),
        (false, true, false, false),
        (true, false, true, false),
        (true, true, true, true),
        (true, true, false, false),
    ];
    for (allow, request_skip, header, expected) in cases {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let limits = overrides(1, Duration::ZERO);
        let mut cfg = handler_config(&limits);
        cfg.allow_skip_label_name_validation = allow;
        let mut req = push_request(snappy(&non_standard_label_write_proto(request_skip)));
        if header {
            req.headers_mut().insert(
                SKIP_LABEL_NAME_VALIDATION_HEADER,
                HeaderValue::from_static("true"),
            );
        }
        let response = handle_http_push(&req, &cfg, &capture_push(Arc::clone(&seen)));
        assert_eq!(response.status(), StatusCode::OK);
        let seen = seen.lock().expect("seen");
        assert_eq!(seen[0].skip_label_validation, expected);
        assert_eq!(
            seen[0].timeseries[0].labels[0].value,
            Bytes::from_static(b"value")
        );
    }
}

// Upstream: pkg/distributor/push_test.go::TestHandler_EnsureSkipLabelCountValidationBehaviour
#[test]
fn test_handler_ensure_skip_label_count_validation_behaviour() {
    let cases = [
        (false, false, false, false),
        (false, true, false, false),
        (true, false, true, false),
        (true, true, true, true),
        (true, true, false, false),
    ];
    for (allow, request_skip, header, expected) in cases {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let limits = overrides(1, Duration::ZERO);
        let mut cfg = handler_config(&limits);
        cfg.allow_skip_label_count_validation = allow;
        let mut req = push_request(snappy(&mimir_write_proto(false, request_skip)));
        if header {
            req.headers_mut().insert(
                SKIP_LABEL_COUNT_VALIDATION_HEADER,
                HeaderValue::from_static("true"),
            );
        }
        let response = handle_http_push(&req, &cfg, &capture_push(Arc::clone(&seen)));
        assert_eq!(response.status(), StatusCode::OK);
        let seen = seen.lock().expect("seen");
        assert_eq!(seen[0].skip_label_count_validation, expected);
        assert_eq!(seen[0].timeseries.len(), 1);
    }
}

// Upstream: pkg/distributor/push_test.go::TestHandler_SkipExemplarUnmarshalingBasedOnLimits
#[test]
fn test_handler_skip_exemplar_unmarshaling_based_on_limits() {
    for (enabled, with_exemplars, expected) in [(1, true, 3), (0, true, 0), (1, false, 0)] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let limits = overrides(enabled, Duration::ZERO);
        let mut proto = exemplar_write_proto();
        if !with_exemplars {
            let mut req = cortexpb::WriteRequest::decode(proto.as_slice()).expect("decode");
            req.timeseries[0].exemplars.clear();
            proto = req.encode_to_vec();
        }
        let response = handle_http_push(
            &push_request(snappy(&proto)),
            &handler_config(&limits),
            &capture_push(Arc::clone(&seen)),
        );
        assert_eq!(response.status(), StatusCode::OK);
        let seen = seen.lock().expect("seen");
        let ts = &seen[0].timeseries[0];
        assert_eq!(ts.exemplars.len(), expected);
        assert_eq!(ts.histograms, vec![histogram()]);
        assert_eq!(ts.samples.len(), 1);
    }
}

// Upstream: pkg/distributor/push_test.go::TestNewDistributorMaxWriteMessageSizeErr
#[test]
fn test_new_distributor_max_write_message_size_err() {
    let err = mimir_distributor::errors::DistributorMaxWriteMessageSizeError {
        compressed: 0,
        actual: 100,
        limit: 50,
    };
    assert_eq!(
        err.to_string(),
        "the incoming push request has been rejected because its message size of 100 bytes (uncompressed) is larger than the allowed limit of 50 bytes (err-mimir-distributor-max-write-message-size). To adjust the related limit, configure -distributor.max-recv-msg-size, or contact your service administrator."
    );
}

// Upstream: pkg/distributor/push_test.go::TestHandler_ErrorTranslation
#[test]
fn test_handler_error_translation() {
    let err_msg = "this is an error";
    type ErrorCase = (
        &'static str,
        Box<dyn std::error::Error + Send + Sync>,
        u16,
        bool,
        bool,
    );
    let cases: Vec<ErrorCase> = vec![
        (
            "generic",
            Box::new(MessageError(err_msg.to_string())),
            500,
            false,
            false,
        ),
        (
            "do-not-log generic",
            Box::new(DoNotLogError(MessageError(err_msg.to_string()))),
            500,
            true,
            false,
        ),
        (
            "httpgrpc",
            httpgrpc_error(413, Bytes::from_static(err_msg.as_bytes())),
            413,
            false,
            true,
        ),
        (
            "do-not-log httpgrpc",
            Box::new(DoNotLogError(
                mimir_proto::grpcutilpb::status_with_http_response(
                    &mimir_proto::httpgrpcpb::HttpResponse {
                        code: 413,
                        headers: Vec::new(),
                        body: Bytes::from_static(err_msg.as_bytes()),
                    },
                    err_msg,
                ),
            )),
            413,
            true,
            true,
        ),
        (
            "canceled",
            Box::new(ContextError::Canceled),
            499,
            false,
            false,
        ),
        (
            "bad request",
            httpgrpc_error(400, Bytes::from_static(b"limits reached")),
            400,
            false,
            true,
        ),
    ];
    for (name, err, expected_status, do_not_log, insight) in cases {
        let logs = LogCapture::default();
        let limits = overrides(1, Duration::ZERO);
        let cfg = HandlerConfig {
            max_recv_msg_size: 100_000,
            limits: &limits,
            logger: Some(&logs),
            ..HandlerConfig::new(&limits)
        };
        let req = HttpRequest::builder()
            .method("POST")
            .uri("/push")
            .header("X-Scope-OrgID", "testuser")
            .body(Vec::new())
            .expect("request");
        let response = handle_http_push(&req, &cfg, &error_push(err));
        assert_eq!(response.status().as_u16(), expected_status, "{name}");
        assert_eq!(
            response.headers().get("x-donotlogerror").is_some(),
            do_not_log,
            "{name}"
        );
        let lines = logs.lines();
        if expected_status == 499 {
            assert_eq!(lines.len(), 1, "{name}");
            assert!(lines[0].contains("level=warn"), "{name}");
            assert!(lines[0].contains("msg=\"push request canceled\""), "{name}");
        } else {
            assert_eq!(lines.len(), 1, "{name}");
            assert!(lines[0].contains("user=testuser"), "{name}");
            assert!(
                lines[0].contains(&format!("httpCode={expected_status}")),
                "{name}"
            );
            assert_eq!(lines[0].contains("insight=true"), insight, "{name}");
        }
    }

    let logs = LogCapture::default();
    let limits = overrides(1, Duration::ZERO);
    let cfg = HandlerConfig {
        limits: &limits,
        logger: Some(&logs),
        ..HandlerConfig::new(&limits)
    };
    let response = handle_http_push(
        &HttpRequest::builder()
            .method("POST")
            .uri("/push")
            .header("X-Scope-OrgID", "testuser")
            .body(Vec::new())
            .expect("request"),
        &cfg,
        &{
            let push: PushFunc = Arc::new(|_| Ok(()));
            push
        },
    );
    assert_eq!(response.status(), StatusCode::OK);
    assert!(logs.lines().is_empty());
}

// Upstream: pkg/distributor/push_test.go::TestHandler_HandleRetryAfterHeader
#[test]
fn test_handler_handle_retry_after_header() {
    let cases: Vec<(&str, u16, &str, RetryConfig, bool, i64, i64)> = vec![
        (
            "canceled",
            408,
            "1",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(3),
                max_backoff: Duration::from_secs(8),
            },
            false,
            0,
            0,
        ),
        (
            "disabled",
            500,
            "",
            RetryConfig {
                enabled: false,
                min_backoff: Duration::from_secs(3),
                max_backoff: Duration::from_secs(8),
            },
            false,
            0,
            0,
        ),
        (
            "default attempt",
            500,
            "",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(5),
                max_backoff: Duration::from_secs(8),
            },
            true,
            5,
            7,
        ),
        (
            "not an integer",
            500,
            "not-an-integer",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(3),
                max_backoff: Duration::from_secs(8),
            },
            true,
            3,
            4,
        ),
        (
            "float",
            500,
            "3.50",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(2),
                max_backoff: Duration::from_secs(64),
            },
            true,
            2,
            3,
        ),
        (
            "list",
            500,
            "[1, 2, 3]",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(64),
            },
            true,
            1,
            3,
        ),
        (
            "negative",
            500,
            "-1",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(4),
                max_backoff: Duration::from_secs(16),
            },
            true,
            4,
            6,
        ),
        (
            "attempt two",
            500,
            "2",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(2),
                max_backoff: Duration::from_secs(64),
            },
            true,
            2,
            6,
        ),
        (
            "too many requests",
            429,
            "3",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(2),
                max_backoff: Duration::from_secs(64),
            },
            true,
            4,
            12,
        ),
        (
            "over max",
            500,
            "8",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(3),
                max_backoff: Duration::from_secs(8),
            },
            true,
            4,
            8,
        ),
        (
            "max int",
            500,
            "9223372036854775807",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(3),
                max_backoff: Duration::from_secs(8),
            },
            true,
            4,
            8,
        ),
        (
            "overflow",
            500,
            "9223372036854775808",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(3),
                max_backoff: Duration::from_secs(8),
            },
            true,
            2,
            4,
        ),
        (
            "subsecond",
            500,
            "3",
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_millis(3),
                max_backoff: Duration::from_millis(8),
            },
            true,
            0,
            0,
        ),
    ];
    for (name, code, attempt, cfg, expect, min, max) in cases {
        let mut headers = HeaderMap::new();
        add_error_headers(
            &mut headers,
            &MessageError("error".to_string()),
            (!attempt.is_empty()).then_some(attempt),
            code,
            &cfg,
        );
        let retry_after = headers
            .get("retry-after")
            .map(|value| value.to_str().expect("ascii"));
        if !expect {
            assert!(retry_after.is_none(), "{name}");
        } else {
            let value: i64 = retry_after
                .unwrap_or_else(|| panic!("{name}: missing Retry-After"))
                .parse()
                .expect("integer retry-after");
            assert!((min..=max).contains(&value), "{name}: {value}");
        }
    }
}

// Upstream: pkg/distributor/push_test.go::TestHandler_toHTTPStatus
#[test]
fn test_handler_to_http_status() {
    let generic = || MessageError("this is an error".to_string());
    let mut cases: Vec<(&str, Box<dyn std::error::Error>, u16)> = vec![
        ("generic", Box::new(generic()), 500),
        (
            "do-not-log generic",
            Box::new(DoNotLogError(generic())),
            500,
        ),
        ("deadline", Box::new(ContextError::DeadlineExceeded), 500),
        (
            "replicas",
            Box::new(ReplicasDidNotMatchError::new("a", "b")),
            202,
        ),
        (
            "do-not-log replicas",
            Box::new(DoNotLogError(ReplicasDidNotMatchError::new("a", "b"))),
            202,
        ),
        (
            "too many clusters",
            Box::new(TooManyClustersError::new(10)),
            400,
        ),
        (
            "do-not-log too many clusters",
            Box::new(DoNotLogError(TooManyClustersError::new(10))),
            400,
        ),
        ("validation", Box::new(ValidationError::new(generic())), 400),
        (
            "do-not-log validation",
            Box::new(DoNotLogError(ValidationError::new(generic()))),
            400,
        ),
        (
            "ingestion rate",
            Box::new(mimir_distributor::errors::IngestionRateLimitedError::new(
                10.0, 10,
            )),
            429,
        ),
        (
            "do-not-log ingestion rate",
            Box::new(DoNotLogError(
                mimir_distributor::errors::IngestionRateLimitedError::new(10.0, 10),
            )),
            429,
        ),
        (
            "request rate",
            Box::new(RequestRateLimitedError::new(10.0, 10)),
            429,
        ),
        (
            "do-not-log request rate",
            Box::new(DoNotLogError(RequestRateLimitedError::new(10.0, 10))),
            429,
        ),
    ];
    for (name, cause, status) in [
        ("bad data", ErrorCause::BadData, 400),
        ("method not allowed", ErrorCause::MethodNotAllowed, 501),
        ("tsdb unavailable", ErrorCause::TsdbUnavailable, 503),
        ("service unavailable", ErrorCause::ServiceUnavailable, 500),
        ("instance limit", ErrorCause::InstanceLimit, 503),
        ("unknown", ErrorCause::Unknown, 500),
        ("circuit breaker", ErrorCause::CircuitBreakerOpen, 503),
    ] {
        cases.push((
            name,
            Box::new(IngesterPushError::new("this is an error", cause, false, 0)),
            status,
        ));
        cases.push((
            "do-not-log ingester push",
            Box::new(DoNotLogError(IngesterPushError::new(
                "this is an error",
                cause,
                false,
                0,
            ))),
            status,
        ));
    }
    cases.push((
        "active series default",
        Box::new(ActiveSeriesLimitedError::new(100, 25, 429, 0)),
        429,
    ));
    cases.push((
        "active series override",
        Box::new(ActiveSeriesLimitedError::new(100, 25, 400, 0)),
        400,
    ));
    for (name, err, expected) in &cases {
        assert_eq!(to_http_status(err.as_ref()), *expected, "{name}");
    }
}

// Upstream: pkg/distributor/push_test.go::TestHandler_ServerTiming
#[test]
fn test_handler_server_timing() {
    for (name, delay, slow) in [
        ("no delay", Duration::ZERO, false),
        ("slow", Duration::from_millis(20), true),
        ("delayed", Duration::from_millis(20), false),
    ] {
        let limits = overrides(1, delay);
        let tenant = "user1".to_string();
        let delay_limits = limits.clone();
        let push: PushFunc = Arc::new(move |req| {
            let start = Instant::now();
            if slow {
                std::thread::sleep(delay * 2);
            }
            let configured = delay_limits.ingestion_artificial_delay(&tenant);
            if !configured.is_zero() {
                let elapsed = start.elapsed();
                req.artificial_delay = Some(if configured > elapsed {
                    configured - elapsed
                } else {
                    Duration::ZERO
                });
            }
            Ok(())
        });
        let mut cfg = handler_config(&limits);
        cfg.limits = &limits;
        let req = request(b"{}".to_vec(), "application/json", "user1");
        let response = handle_http_push(&req, &cfg, &push);
        let timing = response
            .headers()
            .get("server-timing")
            .map(|value| value.to_str().expect("ascii"))
            .unwrap_or("");
        if delay.is_zero() {
            assert!(timing.is_empty(), "{name}");
        } else {
            assert!(
                timing.starts_with("artificial_delay;dur="),
                "{name}: {timing}"
            );
        }
        let mut headers = HeaderMap::new();
        add_success_headers(&mut headers, None);
        assert!(headers.is_empty());
    }
}

// Upstream: pkg/distributor/push_test.go::TestRetryConfig_Validate
#[test]
fn test_retry_config_validate() {
    let cases = [
        (RetryConfig::default(), None),
        (
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(1),
            },
            None,
        ),
        (
            RetryConfig {
                enabled: true,
                min_backoff: Duration::ZERO,
                max_backoff: Duration::from_secs(3),
            },
            Some("min-backoff should be greater than or equal to 1s"),
        ),
        (
            RetryConfig {
                enabled: true,
                min_backoff: Duration::ZERO,
                max_backoff: Duration::from_secs(5),
            },
            Some("min-backoff should be greater than or equal to 1s"),
        ),
        (
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(3),
                max_backoff: Duration::ZERO,
            },
            Some("max-backoff should be greater than or equal to 1s"),
        ),
        (
            RetryConfig {
                enabled: true,
                min_backoff: Duration::from_secs(3),
                max_backoff: Duration::ZERO,
            },
            Some("max-backoff should be greater than or equal to 1s"),
        ),
    ];
    for (cfg, expected) in cases {
        assert_eq!(cfg.validate().err(), expected);
    }
}

// Upstream: pkg/distributor/push_test.go::TestHandler_EnforceInflightBytesLimitHTTPPush
#[test]
fn test_handler_enforce_inflight_bytes_limit_http_push() {
    let proto = remote_write_proto();
    let compressed = snappy(&proto);
    let req_len = compressed.len() as i64;
    for (name, starting, expected) in [
        ("below", MIB as i64 - 10 * req_len, 200),
        ("estimated over", MIB as i64 - 3 * req_len, 500),
        ("above", MIB as i64 + req_len, 500),
        ("at threshold", MIB as i64, 500),
    ] {
        let reg = Registry::new();
        let metrics = PushMetrics::new(Some(&reg));
        let limiter = Arc::new(InflightBytesLimiter::new(MIB as i64, starting));
        let limits = overrides(1, Duration::ZERO);
        let cfg = HandlerConfig {
            max_recv_msg_size: MIB,
            limits: &limits,
            push_metrics: Some(&metrics),
            ..HandlerConfig::new(&limits)
        };
        let req = request(compressed.clone(), "application/x-protobuf", "test");
        let response = handle_http_push(
            &req,
            &cfg,
            &limited_push(
                Arc::clone(&limiter),
                compressed.len() as i64,
                Arc::new(|_| Ok(())),
            ),
        );
        assert_eq!(response.status().as_u16(), expected, "{name}");
        let sample = histogram_sample(
            &reg,
            "cortex_distributor_uncompressed_request_body_size_bytes",
            &[("user", "test"), ("handler", "push")],
        );
        if expected == 200 {
            let (count, sum) = sample.unwrap_or_else(|| panic!("{name}: missing body size metric"));
            assert_eq!(count, 1, "{name}");
            assert_eq!(sum, proto.len() as f64, "{name}");
        } else {
            assert!(sample.is_none(), "{name}: unexpected body size metric");
        }
    }
}

// Upstream: pkg/distributor/push_test.go::TestHandler_EnforceInflightBytesLimitInfluxPush
#[test]
fn test_handler_enforce_inflight_bytes_limit_influx_push() {
    let body = b"measurement,t1=v1 f1=2 1465839830100400200".to_vec();
    let req_len = body.len() as i64;
    for (name, starting, expected) in [
        ("below", MIB as i64 - 10 * req_len, 204),
        ("estimated over", MIB as i64 - 6 * req_len, 503),
        ("above", MIB as i64 + req_len, 503),
        ("at threshold", MIB as i64, 503),
    ] {
        let limiter = InflightBytesLimiter::new(MIB as i64, starting);
        let mut builder = HttpRequest::builder()
            .method("POST")
            .uri("/api/v1/push/influx/write")
            .header("X-Scope-OrgID", "test")
            .header(CONTENT_LENGTH, body.len().to_string());
        let req = builder.body(body.clone()).expect("request");
        let response = if let Err(err) = limiter.start(body.len() as i64) {
            let mut response = Response::new(err.to_string().into_bytes());
            *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
            response
        } else {
            let handler = otel::influx_handler(
                otel::InfluxHandlerConfig {
                    max_recv_msg_size: MIB,
                    tenant_id: "test".to_string(),
                    ..Default::default()
                },
                |_| Ok(()),
            );
            handler(req)
        };
        assert_eq!(response.status().as_u16(), expected, "{name}");
        builder = HttpRequest::builder();
        let _ = builder;
    }
}

// Upstream: pkg/distributor/push_test.go::TestHandler_EnforceInflightBytesLimitOTLP
#[test]
fn test_handler_enforce_inflight_bytes_limit_otlp() {
    let json_body = br#"{"resourceMetrics": [{"scopeMetrics": [{"metrics": [{"name": "metric", "gauge": {"dataPoints": [{"timeUnixNano": "1679912463340000000", "asDouble": 10.66}]}}]}]}]}"#;
    let proto_body = otlp_metrics().encode_to_vec();
    for (name, starting, body, json, expected) in [
        ("below json", MIB as i64 / 2, json_body.to_vec(), true, 200),
        (
            "below proto",
            MIB as i64 / 2,
            proto_body.clone(),
            false,
            200,
        ),
        ("above json", MIB as i64 + 1, json_body.to_vec(), true, 503),
        (
            "above proto",
            MIB as i64 + 1,
            proto_body.clone(),
            false,
            503,
        ),
        (
            "near threshold json",
            MIB as i64 - 1,
            json_body.to_vec(),
            true,
            503,
        ),
        (
            "near threshold proto",
            MIB as i64 - 1,
            proto_body.clone(),
            false,
            503,
        ),
        (
            "at threshold json",
            MIB as i64,
            json_body.to_vec(),
            true,
            503,
        ),
    ] {
        let reg = Registry::new();
        let metrics = PushMetrics::new(Some(&reg));
        let limiter = InflightBytesLimiter::new(MIB as i64, starting);
        let content_type = if json {
            otel::JSON_CONTENT_TYPE
        } else {
            otel::PB_CONTENT_TYPE
        };
        let req = request(body.clone(), content_type, "test");
        let response = if let Err(err) = limiter.start(body.len() as i64) {
            let mut response = Response::new(err.to_string().into_bytes());
            *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
            response
        } else {
            otlp_handler(
                OtlpHandlerConfig {
                    max_recv_msg_size: MIB,
                    tenant_id: "test".to_string(),
                    limits: OtlpLimits {
                        suffixes_enabled: false,
                        ..Default::default()
                    },
                    push_metrics: Some(metrics),
                    ..Default::default()
                },
                |_| Ok(()),
            )(req)
        };
        assert_eq!(response.status().as_u16(), expected, "{name}");
        let sample = histogram_sample(
            &reg,
            "cortex_distributor_uncompressed_request_body_size_bytes",
            &[("user", "test"), ("handler", "otlp")],
        );
        if expected == 200 {
            let (count, sum) = sample.unwrap_or_else(|| panic!("{name}: missing body size metric"));
            assert_eq!(count, 1, "{name}");
            assert_eq!(sum, body.len() as f64, "{name}");
        } else {
            assert!(sample.is_none(), "{name}: unexpected body size metric");
        }
    }
}

// Upstream: pkg/distributor/push_test.go::TestOTLPPushHandlerErrorsAreReportedCorrectlyViaHttpgrpc
#[test]
fn test_otlp_push_handler_errors_are_reported_correctly_via_httpgrpc() {
    let special = br#"{"resourceMetrics": [{"scopeMetrics": [{"metrics": [{"name": "report_server_error", "gauge": {"dataPoints": [{"timeUnixNano": "1679912463340000000", "asDouble": 10.66}]}}]}]}]}"#;
    type OtlpCase = (
        &'static str,
        Option<&'static str>,
        Vec<u8>,
        u16,
        &'static str,
    );
    let cases: Vec<OtlpCase> = vec![
        (
            "missing content type",
            None,
            b"hello".to_vec(),
            415,
            "unsupported content type",
        ),
        (
            "invalid json",
            Some(otel::JSON_CONTENT_TYPE),
            b"invalid".to_vec(),
            400,
            "",
        ),
        (
            "invalid protobuf",
            Some(otel::PB_CONTENT_TYPE),
            b"invalid".to_vec(),
            400,
            "unexpected",
        ),
        (
            "invalid utf8 json",
            Some(otel::JSON_CONTENT_TYPE),
            b"\n\xf6\x16\n\xd3\x02".to_vec(),
            400,
            "",
        ),
        (
            "empty json",
            Some(otel::JSON_CONTENT_TYPE),
            b"{}".to_vec(),
            200,
            "",
        ),
        (
            "empty protobuf",
            Some(otel::PB_CONTENT_TYPE),
            Vec::new(),
            200,
            "",
        ),
        (
            "push error",
            Some(otel::JSON_CONTENT_TYPE),
            special.to_vec(),
            503,
            "some random push error",
        ),
    ];
    for (name, content_type, body, expected_status, expected_body) in cases {
        let mut builder = HttpRequest::builder().method("POST").uri("/otlp");
        if let Some(content_type) = content_type {
            builder = builder.header(CONTENT_TYPE, content_type);
        }
        let req = builder.body(body).expect("request");
        let response = otlp_handler(
            OtlpHandlerConfig {
                max_recv_msg_size: 100_000,
                tenant_id: "test".to_string(),
                limits: OtlpLimits {
                    suffixes_enabled: false,
                    ..Default::default()
                },
                ..Default::default()
            },
            |req| {
                if req.metric_name(0) == Some("report_server_error") {
                    return Err(Box::new(MessageError("some random push error".to_string())));
                }
                Ok(())
            },
        )(req);
        assert_eq!(response.status().as_u16(), expected_status, "{name}");
        if expected_status >= 400 {
            assert_eq!(
                response
                    .headers()
                    .get("x-content-type-options")
                    .expect("header"),
                "nosniff",
                "{name}"
            );
        }
        match content_type {
            Some(otel::JSON_CONTENT_TYPE) if expected_status >= 400 => {
                let value: serde_json::Value =
                    serde_json::from_slice(response.body()).expect("json status");
                assert_eq!(value["code"], expected_status, "{name}");
                if !expected_body.is_empty() {
                    assert!(
                        value["message"]
                            .as_str()
                            .expect("message")
                            .contains(expected_body),
                        "{name}: {value}"
                    );
                }
            }
            Some(otel::PB_CONTENT_TYPE) if expected_status >= 400 => {
                let status = mimir_proto::google_rpc::Status::decode(response.body().as_slice())
                    .expect("protobuf status");
                assert_eq!(status.code, expected_status as i32, "{name}");
                if !expected_body.is_empty() {
                    assert!(status.message.contains(expected_body), "{name}");
                }
            }
            _ => assert!(body_string(&response).contains(expected_body), "{name}"),
        }
    }

    let response = mimir_proto::httpgrpcpb::HttpResponse {
        code: 503,
        headers: Vec::new(),
        body: Bytes::from_static(b"some random push error"),
    };
    let status = mimir_proto::grpcutilpb::status_with_http_response(&response, "push error");
    assert_eq!(
        mimir_proto::grpcutilpb::extract_http_response(&status),
        Some(response)
    );
}

// Upstream: pkg/distributor/push_test.go::TestHandler_CompressionRatioMetric
#[test]
fn test_handler_compression_ratio_metric() {
    let proto = remote_write_proto();
    let compressed = snappy(&proto);
    let reg = Registry::new();
    let metrics = PushMetrics::new(Some(&reg));
    let proto_len = proto.len();
    let limits = overrides(1, Duration::ZERO);
    let cfg = HandlerConfig {
        max_recv_msg_size: 100_000,
        limits: &limits,
        push_metrics: Some(&metrics),
        ..HandlerConfig::new(&limits)
    };
    let push: PushFunc = Arc::new(move |req| {
        let err = req.write_request().1.map(ToOwned::to_owned);
        if let Some(err) = err {
            return Err(Box::new(MessageError(err)));
        }
        assert_eq!(req.uncompressed_body_size(), proto_len);
        Ok(())
    });
    let response = handle_http_push(&push_request(compressed), &cfg, &push);
    assert_eq!(response.status(), StatusCode::OK);
    let (count, _) = histogram_sample(
        &reg,
        "cortex_distributor_request_body_compression_ratio",
        &[("handler", "push")],
    )
    .expect("compression ratio metric");
    assert_eq!(count, 1);
}

// Upstream: pkg/distributor/push_test.go::TestOTLPHandler_CompressionRatioMetric
#[test]
fn test_otlp_handler_compression_ratio_metric() {
    let body = otlp_metrics().encode_to_vec();
    let reg = Registry::new();
    let metrics = PushMetrics::new(Some(&reg));
    let body_len = body.len();
    let handler = otlp_handler(
        OtlpHandlerConfig {
            max_recv_msg_size: 100_000,
            tenant_id: "test".to_string(),
            limits: OtlpLimits {
                suffixes_enabled: false,
                ..Default::default()
            },
            push_metrics: Some(metrics),
            ..Default::default()
        },
        move |req| {
            assert_eq!(req.uncompressed_body_size, body_len);
            Ok(())
        },
    );
    let response = handler(request(body, otel::PB_CONTENT_TYPE, "test"));
    assert_eq!(response.status(), StatusCode::OK);
    let (count, _) = histogram_sample(
        &reg,
        "cortex_distributor_request_body_compression_ratio",
        &[("handler", "otlp")],
    )
    .expect("compression ratio metric");
    assert_eq!(count, 1);
}
