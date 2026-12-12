//! Ported from github.com/grafana/mimir/pkg/distributor/errors_test.go.

use bytes::Bytes;
use mimir_common::errors::DoNotLogError;
use mimir_distributor::errors::{
    error_cause_to_grpc_status_code, error_cause_to_http_status_code, find_distributor_error,
    find_error_with_http_status_code, httpgrpc_error, is_ingestion_client_error,
    to_error_with_grpc_status, too_many_clusters_msg_format, wrap_ingester_push_error,
    wrap_ingester_push_error_opt, wrap_partitions_push_error, ActiveSeriesLimitedError, Error,
    ErrorWithHTTPStatusCode, IngesterPushError, MessageError, PartitionPushError,
    ReplicasDidNotMatchError, TooManyClustersError, ValidationError,
};
use mimir_proto::cortexpb::{ErrorCause, ErrorDetails};
use mimir_proto::grpcutilpb;
use tonic::{Code, Status};

fn status_with_details(code: Code, message: &str, cause: ErrorCause) -> Status {
    grpcutilpb::status_with_cortex_error_details(
        code,
        message,
        &ErrorDetails {
            cause: cause as i32,
            soft: false,
            rejected_samples: 0,
        },
    )
}

fn distributor_cause(err: &(dyn std::error::Error + 'static)) -> ErrorCause {
    let found = find_distributor_error(err).expect("expected distributor error");
    Error::cause(found)
}

// Upstream: pkg/distributor/errors_test.go::TestNewReplicasNotMatchError
#[test]
fn test_new_replicas_not_match_error() {
    let err = ReplicasDidNotMatchError::new("a", "b");
    assert_eq!(
        err.to_string(),
        "replicas did not match, rejecting sample: replica=a, elected=b"
    );
    assert_eq!(distributor_cause(&err), ErrorCause::ReplicasDidNotMatch);
    let other = ReplicasDidNotMatchError::new("c", "d");
    assert_ne!(err, other);
    #[derive(Debug)]
    struct Wrapper {
        inner: ReplicasDidNotMatchError,
    }
    impl std::fmt::Display for Wrapper {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "wrapped {}", self.inner)
        }
    }
    impl std::error::Error for Wrapper {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.inner)
        }
    }
    let wrapped = Wrapper { inner: err.clone() };
    assert!(wrapped.to_string().contains("replicas did not match"));
    assert_eq!(distributor_cause(&wrapped), ErrorCause::ReplicasDidNotMatch);
}

// Upstream: pkg/distributor/errors_test.go::TestNewTooManyClustersError
#[test]
fn test_new_too_many_clusters_error() {
    let err = TooManyClustersError::new(10);
    assert_eq!(err.to_string(), too_many_clusters_msg_format(10));
    assert_eq!(distributor_cause(&err), ErrorCause::TooManyClusters);
    assert_ne!(err, TooManyClustersError::new(20));
}

// Upstream: pkg/distributor/errors_test.go::TestNewValidationError
#[test]
fn test_new_validation_error() {
    let err = ValidationError::from_message("this is a validation error");
    assert_eq!(err.to_string(), "this is a validation error");
    assert_eq!(distributor_cause(&err), ErrorCause::BadData);
    let other = ValidationError::from_message("this is another validation error");
    assert_ne!(err.to_string(), other.to_string());
    let wrapped = ValidationError::new(err);
    assert_eq!(distributor_cause(&wrapped), ErrorCause::BadData);
}

// Upstream: pkg/distributor/errors_test.go::TestNewIngestionRateError
#[test]
fn test_new_ingestion_rate_error() {
    let err = mimir_distributor::errors::IngestionRateLimitedError::new(10.0, 10);
    assert!(err
        .to_string()
        .contains("tenant exceeded the ingestion rate limit"));
    assert!(err.to_string().contains("10 items/s"));
    assert_eq!(distributor_cause(&err), ErrorCause::IngestionRateLimited);
}

// Upstream: pkg/distributor/errors_test.go::TestNewRequestRateError
#[test]
fn test_new_request_rate_error() {
    let err = mimir_distributor::errors::RequestRateLimitedError::new(10.0, 10);
    assert!(err.to_string().contains("request rate limit"));
    assert!(err
        .to_string()
        .contains("err-mimir-tenant-max-request-rate"));
    assert_eq!(distributor_cause(&err), ErrorCause::RequestRateLimited);
}

// Upstream: pkg/distributor/errors_test.go::TestNewIngesterPushError
#[test]
fn test_new_ingester_push_error() {
    let with_details = status_with_details(
        Code::Internal,
        "this is an error",
        ErrorCause::ServiceUnavailable,
    );
    let err = IngesterPushError::from_status(&with_details, "ingester-25");
    assert_eq!(
        err.to_string(),
        "failed pushing to ingester ingester-25: this is an error"
    );
    assert_eq!(err.cause, ErrorCause::ServiceUnavailable);
    assert_eq!(distributor_cause(&err), ErrorCause::ServiceUnavailable);

    let no_details = Status::new(Code::Internal, "this is an error");
    let err = IngesterPushError::from_status(&no_details, "ingester-25");
    assert_eq!(err.cause, ErrorCause::Unknown);
}

// Upstream: pkg/distributor/errors_test.go::TestPartitionPushError
#[test]
fn test_partition_push_error() {
    let original = MessageError("the original error".to_string());
    let err = PartitionPushError::new(original.clone(), ErrorCause::BadData);
    assert_eq!(err.to_string(), "the original error");
    assert_eq!(err.cause, ErrorCause::BadData);
    assert!(std::error::Error::source(&err).is_some());
    assert_eq!(
        std::error::Error::source(&err).map(ToString::to_string),
        Some(original.to_string())
    );
}

// Upstream: pkg/distributor/errors_test.go::TestToErrorWithGRPCStatus
#[test]
fn test_to_error_with_grpc_status() {
    let original = MessageError("this is an error".to_string());
    let wrapped = to_error_with_grpc_status(&original);
    assert_eq!(wrapped.grpc_code, Code::Internal);
    assert_eq!(wrapped.message, "this is an error");
    assert!(wrapped.details.is_none());

    let do_not_log = DoNotLogError(MessageError("this is an error".to_string()));
    let wrapped = to_error_with_grpc_status(&do_not_log);
    assert_eq!(wrapped.grpc_code, Code::Internal);
    assert!(wrapped.details.is_none());

    let cases: Vec<(Box<dyn std::error::Error>, Code, ErrorCause)> = vec![
        (
            Box::new(ReplicasDidNotMatchError::new("a", "b")),
            Code::AlreadyExists,
            ErrorCause::ReplicasDidNotMatch,
        ),
        (
            Box::new(TooManyClustersError::new(10)),
            Code::FailedPrecondition,
            ErrorCause::TooManyClusters,
        ),
        (
            Box::new(ValidationError::from_message("validation")),
            Code::InvalidArgument,
            ErrorCause::BadData,
        ),
        (
            Box::new(mimir_distributor::errors::IngestionRateLimitedError::new(
                10.0, 10,
            )),
            Code::ResourceExhausted,
            ErrorCause::IngestionRateLimited,
        ),
        (
            Box::new(mimir_distributor::errors::RequestRateLimitedError::new(
                10.0, 10,
            )),
            Code::ResourceExhausted,
            ErrorCause::RequestRateLimited,
        ),
        (
            Box::new(IngesterPushError::new(
                "failed pushing to ingester ingester-25: this is an error",
                ErrorCause::BadData,
                false,
                0,
            )),
            Code::InvalidArgument,
            ErrorCause::BadData,
        ),
        (
            Box::new(IngesterPushError::new(
                "failed pushing to ingester ingester-25: this is an error",
                ErrorCause::InstanceLimit,
                false,
                0,
            )),
            Code::Unavailable,
            ErrorCause::InstanceLimit,
        ),
        (
            Box::new(IngesterPushError::new(
                "failed pushing to ingester ingester-25: this is an error",
                ErrorCause::ServiceUnavailable,
                false,
                0,
            )),
            Code::Internal,
            ErrorCause::ServiceUnavailable,
        ),
        (
            Box::new(IngesterPushError::new(
                "failed pushing to ingester ingester-25: this is an error",
                ErrorCause::TsdbUnavailable,
                false,
                0,
            )),
            Code::Internal,
            ErrorCause::TsdbUnavailable,
        ),
        (
            Box::new(IngesterPushError::new(
                "failed pushing to ingester ingester-25: this is an error",
                ErrorCause::Unknown,
                false,
                0,
            )),
            Code::Internal,
            ErrorCause::Unknown,
        ),
        (
            Box::new(IngesterPushError::new(
                "failed pushing to ingester ingester-25: this is an error",
                ErrorCause::CircuitBreakerOpen,
                false,
                0,
            )),
            Code::Unavailable,
            ErrorCause::CircuitBreakerOpen,
        ),
    ];

    for (err, expected_code, expected_cause) in cases {
        let wrapped = to_error_with_grpc_status(err.as_ref());
        assert_eq!(wrapped.grpc_code, expected_code, "{}", err);
        assert_eq!(wrapped.message, err.to_string());
        let details = wrapped.details.expect("expected details");
        assert_eq!(details.cause as i32, expected_cause as i32);
        let status = wrapped.to_tonic_status();
        let decoded = grpcutilpb::extract_cortex_error_details(&status).expect("details in status");
        assert_eq!(decoded.cause, expected_cause as i32);
    }
}

// Upstream: pkg/distributor/errors_test.go::TestWrapIngesterPushError
#[test]
fn test_wrap_ingester_push_error() {
    assert!(wrap_ingester_push_error_opt(None, "ingester-25").is_none());

    let status = status_with_details(
        Code::Unavailable,
        "this is a test error message",
        ErrorCause::Unknown,
    );
    let err = wrap_ingester_push_error(&status, "ingester-25");
    let ingester = err
        .downcast_ref::<IngesterPushError>()
        .expect("ingester push error");
    assert_eq!(ingester.cause, ErrorCause::Unknown);
    assert!(ingester
        .to_string()
        .contains("this is a test error message"));

    let deadline = Status::new(Code::DeadlineExceeded, "context deadline exceeded");
    let err = wrap_ingester_push_error(&deadline, "ingester-25");
    let ingester = err
        .downcast_ref::<IngesterPushError>()
        .expect("ingester push error");
    assert_eq!(ingester.cause, ErrorCause::Unknown);
    assert!(ingester.to_string().contains("context deadline exceeded"));
}

// Upstream: pkg/distributor/errors_test.go::TestWrapPartitionPushError
#[test]
fn test_wrap_partition_push_error() {
    let too_large = wrap_partitions_push_error(
        MessageError("ingest.ErrWriteRequestDataItemTooLarge".to_string()),
        true,
    );
    assert_eq!(
        too_large.to_string(),
        "failed pushing to partitions: ingest.ErrWriteRequestDataItemTooLarge"
    );
    assert_eq!(too_large.cause, ErrorCause::BadData);

    let canceled = wrap_partitions_push_error(MessageError("context canceled".to_string()), false);
    assert_eq!(
        canceled.to_string(),
        "failed pushing to partitions: context canceled"
    );
    assert_eq!(canceled.cause, ErrorCause::Unknown);
}

// Upstream: pkg/distributor/errors_test.go::TestIsIngestionClientError
#[test]
fn test_is_ingestion_client_error() {
    let ingester = |cause| {
        IngesterPushError::new(
            "failed pushing to ingester ingester-25: boom",
            cause,
            false,
            0,
        )
    };
    let partition = |cause| PartitionPushError::new(MessageError("boom".to_string()), cause);

    assert!(is_ingestion_client_error(&ingester(ErrorCause::BadData)));
    assert!(!is_ingestion_client_error(&ingester(
        ErrorCause::MethodNotAllowed
    )));
    assert!(!is_ingestion_client_error(&ingester(
        ErrorCause::ServiceUnavailable
    )));
    assert!(is_ingestion_client_error(&partition(ErrorCause::BadData)));
    assert!(!is_ingestion_client_error(&partition(
        ErrorCause::ServiceUnavailable
    )));

    let httpgrpc = httpgrpc_error(400, Bytes::from_static(b"this is an error"));
    assert!(is_ingestion_client_error(httpgrpc.as_ref()));
    let httpgrpc = httpgrpc_error(500, Bytes::from_static(b"this is an error"));
    assert!(!is_ingestion_client_error(httpgrpc.as_ref()));

    let status = Status::new(Code::Unknown, "this is an error");
    assert!(!is_ingestion_client_error(&status));
    let random = MessageError("this is a random error".to_string());
    assert!(!is_ingestion_client_error(&random));
}

// Upstream: pkg/distributor/errors_test.go::TestErrorCauseToGRPCStatusCode
#[test]
fn test_error_cause_to_grpc_status_code() {
    let cases = [
        (ErrorCause::ReplicasDidNotMatch, Code::AlreadyExists),
        (ErrorCause::TooManyClusters, Code::FailedPrecondition),
        (ErrorCause::BadData, Code::InvalidArgument),
        (ErrorCause::TenantLimit, Code::FailedPrecondition),
        (ErrorCause::IngestionRateLimited, Code::ResourceExhausted),
        (ErrorCause::RequestRateLimited, Code::ResourceExhausted),
        (ErrorCause::Unknown, Code::Internal),
        (ErrorCause::InstanceLimit, Code::Unavailable),
        (ErrorCause::ServiceUnavailable, Code::Internal),
        (ErrorCause::TooBusy, Code::Internal),
        (ErrorCause::CircuitBreakerOpen, Code::Unavailable),
        (ErrorCause::MethodNotAllowed, Code::Unimplemented),
        (ErrorCause::TsdbUnavailable, Code::Internal),
    ];
    for (cause, expected) in cases {
        assert_eq!(
            error_cause_to_grpc_status_code(cause),
            expected,
            "{cause:?}"
        );
    }
}

// Upstream: pkg/distributor/errors_test.go::TestErrorCauseToHTTPStatusCode
#[test]
fn test_error_cause_to_http_status_code() {
    let cases = [
        (ErrorCause::ReplicasDidNotMatch, 202),
        (ErrorCause::TooManyClusters, 400),
        (ErrorCause::BadData, 400),
        (ErrorCause::TenantLimit, 400),
        (ErrorCause::IngestionRateLimited, 429),
        (ErrorCause::RequestRateLimited, 429),
        (ErrorCause::Unknown, 500),
        (ErrorCause::InstanceLimit, 503),
        (ErrorCause::ServiceUnavailable, 500),
        (ErrorCause::TooBusy, 500),
        (ErrorCause::MethodNotAllowed, 501),
        (ErrorCause::CircuitBreakerOpen, 503),
        (ErrorCause::TsdbUnavailable, 503),
        (ErrorCause::ActiveSeriesLimited, 429),
    ];
    for (cause, expected) in cases {
        assert_eq!(
            error_cause_to_http_status_code(cause),
            expected,
            "{cause:?}"
        );
    }
}

// Upstream: pkg/distributor/errors_test.go::TestActiveSeriesLimitedErrorHTTPStatusCode
#[test]
fn test_active_series_limited_error_http_status_code() {
    for (configured, expected) in [(429u16, 429u16), (400, 400), (503, 503)] {
        let err = ActiveSeriesLimitedError::new(100, 100, configured, 0);
        assert_eq!(err.http_status_code(), expected);
        assert_eq!(err.cause(), ErrorCause::ActiveSeriesLimited);
        assert!(!err.is_soft());
        assert_eq!(find_error_with_http_status_code(&err), Some(expected));
    }
}

// Upstream: pkg/distributor/errors_test.go::TestActiveSeriesLimitedError_IsSoft
#[test]
fn test_active_series_limited_error_is_soft() {
    for (total, rejected, expected) in [
        (10, 10, false),
        (10, 3, true),
        (10, 1, true),
        (10, 0, false),
    ] {
        let err = ActiveSeriesLimitedError::new(total, rejected, 429, 5);
        assert_eq!(err.is_soft(), expected, "{total} {rejected}");
    }
}
