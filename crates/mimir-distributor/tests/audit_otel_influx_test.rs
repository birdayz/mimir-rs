use mimir_common::errors::{Code, ContextError, ErrorCause, ErrorDetails, ErrorWithStatus};
use mimir_distributor::otel::{
    self, influx_handler, InfluxHandlerConfig, InfluxReadLimitExceeded, NameValidationScheme,
    OtlpHandlerConfig, OtlpLimits, OtlpPushRequest, TranslationStrategy,
};
use mimir_distributor::otel::RetryConfig;
use prost::Message as _;

type PushErr = Box<dyn std::error::Error + Send + Sync>;

fn ews(code: Code, cause: ErrorCause, soft: bool, rejected: i64) -> ErrorWithStatus {
    ErrorWithStatus::new(
        "boom",
        code,
        Some(ErrorDetails {
            cause,
            soft,
            rejected_samples: rejected,
        }),
    )
}

fn ctx_ews(ctx: ContextError) -> ErrorWithStatus {
    let code = match ctx {
        ContextError::Canceled => Code::Cancelled,
        ContextError::DeadlineExceeded => Code::DeadlineExceeded,
    };
    ErrorWithStatus::new("ctx", code, None).with_ctx_err(ctx)
}

fn otlp_request() -> http::Request<Vec<u8>> {
    let md = otel::otlp::MetricsData {
        resource_metrics: vec![otel::otlp::ResourceMetrics {
            resource: None,
            scope_metrics: vec![otel::otlp::ScopeMetrics {
                scope: None,
                metrics: vec![otel::otlp::Metric {
                    name: "foo".to_string(),
                    description: String::new(),
                    unit: String::new(),
                    metadata: vec![],
                    data: Some(otel::otlp::MetricData::Gauge(otel::otlp::Gauge {
                        data_points: vec![otel::otlp::NumberDataPoint {
                            attributes: vec![],
                            start_time_unix_nano: 0,
                            time_unix_nano: 1_700_000_000_000_000_000,
                            exemplars: vec![],
                            flags: 0,
                            value: Some(otel::otlp::NumberValue::AsInt(1)),
                        }],
                    })),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    http::Request::builder()
        .method("POST")
        .uri("/")
        .header("content-type", otel::PB_CONTENT_TYPE)
        .body(md.encode_to_vec())
        .unwrap()
}

fn run_otlp(err: PushErr) -> http::Response<Vec<u8>> {
    let err = std::sync::Mutex::new(Some(err));
    let handler = otel::otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "test".to_string(),
            retry: RetryConfig {
                enabled: true,
                ..RetryConfig::default()
            },
            limits: OtlpLimits {
                suffixes_enabled: false,
                name_validation_scheme: NameValidationScheme::Legacy,
                translation_strategy: TranslationStrategy::UnderscoreEscapingWithoutSuffixes,
                ..OtlpLimits::default()
            },
            ..OtlpHandlerConfig::default()
        },
        move |_req: &mut OtlpPushRequest| match err.lock().unwrap().take() {
            Some(e) => Err(e),
            None => Ok(()),
        },
    );
    handler(otlp_request())
}

fn run_influx(err: PushErr) -> http::Response<Vec<u8>> {
    let err = std::sync::Mutex::new(Some(err));
    let handler = influx_handler(
        InfluxHandlerConfig {
            tenant_id: "test".to_string(),
            retry: RetryConfig {
                enabled: true,
                ..RetryConfig::default()
            },
            ..InfluxHandlerConfig::default()
        },
        move |_req: &mut OtlpPushRequest| match err.lock().unwrap().take() {
            Some(e) => Err(e),
            None => Ok(()),
        },
    );
    let req = http::Request::builder()
        .method("POST")
        .uri("/write")
        .header("X-Scope-OrgID", "test")
        .body(b"measurement,t1=v1 f1=2 1465839830100400200".to_vec())
        .unwrap();
    handler(req)
}

#[test]
fn otlp_error_with_status_maps_to_http_status() {
    let r = run_otlp(Box::new(ews(Code::InvalidArgument, ErrorCause::BadData, false, 0).with_http_status(400)));
    assert_eq!(r.status(), 400);
    assert!(r.headers().get("Retry-After").is_none());

    let r = run_otlp(Box::new(ews(Code::InvalidArgument, ErrorCause::BadData, false, 0)));
    assert_eq!(r.status(), 400);

    let r = run_otlp(Box::new(ews(Code::ResourceExhausted, ErrorCause::IngestionRateLimited, false, 0)));
    assert_eq!(r.status(), 429);
    assert!(r.headers().get("Retry-After").is_some());

    let r = run_otlp(Box::new(ews(Code::ResourceExhausted, ErrorCause::RequestRateLimited, false, 0)));
    assert_eq!(r.status(), 429);

    let r = run_otlp(Box::new(ews(Code::AlreadyExists, ErrorCause::ReplicasDidNotMatch, false, 0)));
    assert_eq!(r.status(), 202);

    let r = run_otlp(Box::new(ews(Code::FailedPrecondition, ErrorCause::TooManyClusters, false, 0)));
    assert_eq!(r.status(), 400);
}

#[test]
fn otlp_soft_error_with_status_is_partial_success() {
    let r = run_otlp(Box::new(ews(Code::InvalidArgument, ErrorCause::BadData, true, 3)));
    assert_eq!(r.status(), 200);
    let parsed = otel::otlp::ExportMetricsServiceResponse::decode(r.body().as_slice()).unwrap();
    assert_eq!(parsed.partial_success.unwrap().rejected_data_points, 3);
}

#[test]
fn otlp_context_errors() {
    let r = run_otlp(Box::new(ctx_ews(ContextError::Canceled)));
    assert_eq!(r.status(), 499);
    assert!(r.headers().get("Retry-After").is_none());

    let r = run_otlp(Box::new(ContextError::Canceled));
    assert_eq!(r.status(), 499);

    let r = run_otlp(Box::new(ctx_ews(ContextError::DeadlineExceeded)));
    assert_eq!(r.status(), 503);
}

#[test]
fn influx_error_with_status_maps_to_http_status() {
    let r = run_influx(Box::new(ews(Code::InvalidArgument, ErrorCause::BadData, false, 0)));
    assert_eq!(r.status(), 400);

    let r = run_influx(Box::new(ews(Code::ResourceExhausted, ErrorCause::IngestionRateLimited, false, 0)));
    assert_eq!(r.status(), 429);
    assert!(r.headers().get("Retry-After").is_some());

    let r = run_influx(Box::new(ews(Code::AlreadyExists, ErrorCause::ReplicasDidNotMatch, false, 0)));
    assert_eq!(r.status(), 202);

    let r = run_influx(Box::new(ctx_ews(ContextError::Canceled)));
    assert_eq!(r.status(), 499);
    assert!(r.headers().get("Retry-After").is_none());

    let r = run_influx(Box::new(InfluxReadLimitExceeded));
    assert_eq!(r.status(), 413);
    assert!(r.headers().get("Retry-After").is_none());

    let r = run_influx(Box::new(ctx_ews(ContextError::DeadlineExceeded)));
    assert_eq!(r.status(), 503);
}

fn httpgrpc(code: u16) -> PushErr {
    mimir_distributor::errors::httpgrpc_error(code, bytes::Bytes::from_static(b"nope"))
}

#[derive(Debug)]
struct Outer(std::sync::Arc<dyn std::error::Error + Send + Sync>);

impl std::fmt::Display for Outer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "outer: {}", self.0)
    }
}

impl std::error::Error for Outer {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.0)
    }
}

fn wrapped_httpgrpc(code: u16) -> PushErr {
    let inner: std::sync::Arc<dyn std::error::Error + Send + Sync> =
        std::sync::Arc::from(httpgrpc(code));
    Box::new(Outer(mimir_distributor::errors::wrap_push_error(
        "push failed",
        inner,
    )))
}

#[test]
fn influx_httpgrpc_status_keeps_its_http_code() {
    for build in [httpgrpc as fn(u16) -> PushErr, wrapped_httpgrpc] {
        let r = run_influx(build(400));
        assert_eq!(r.status(), 400);
        assert!(r.headers().get("Retry-After").is_none());

        let r = run_influx(build(413));
        assert_eq!(r.status(), 413);

        let r = run_influx(build(429));
        assert_eq!(r.status(), 429);
        assert!(r.headers().get("Retry-After").is_some());

        let r = run_influx(build(500));
        assert_eq!(r.status(), 500);
        assert!(r.headers().get("Retry-After").is_some());
    }
}

#[test]
fn influx_plain_grpc_status_is_unavailable() {
    let r = run_influx(Box::new(tonic::Status::invalid_argument("plain")));
    assert_eq!(r.status(), 503);
    assert!(r.headers().get("Retry-After").is_some());
}

#[test]
fn otlp_httpgrpc_status_keeps_its_http_code() {
    for build in [httpgrpc as fn(u16) -> PushErr, wrapped_httpgrpc] {
        let r = run_otlp(build(400));
        assert_eq!(r.status(), 400);
        assert!(r.headers().get("Retry-After").is_none());

        let r = run_otlp(build(429));
        assert_eq!(r.status(), 429);
        assert!(r.headers().get("Retry-After").is_some());
    }
}

#[test]
fn otlp_plain_grpc_status_is_unavailable() {
    let r = run_otlp(Box::new(tonic::Status::invalid_argument("plain")));
    assert_eq!(r.status(), 503);
    assert!(r.headers().get("Retry-After").is_some());
}
