//! Distributor error types and gRPC/HTTP status mapping.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/errors.go

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use mimir_common::errors::{
    ContextError, DoNotLogError, ErrorDetails, ErrorWithStatus, DISTRIBUTOR_MAX_OTLP_REQUEST_SIZE,
    DISTRIBUTOR_MAX_WRITE_MESSAGE_SIZE, MAX_ACTIVE_SERIES,
};
use mimir_common::services::State;
use mimir_proto::cortexpb::{self, ErrorCause};
use mimir_proto::grpcutilpb;
use mimir_proto::httpgrpcpb;
use tonic::{Code, Status};

pub const DEADLINE_EXCEEDED_WRAP_MESSAGE: &str = "exceeded configured distributor remote timeout";
pub const FAILED_PUSHING_TO_INGESTER_MESSAGE: &str = "failed pushing to ingester";
pub const FAILED_PUSHING_TO_PARTITION_MESSAGE: &str = "failed pushing to partitions";
pub const STATUS_CLIENT_CLOSED_REQUEST: u16 = 499;

pub const MAX_ACTIVE_SERIES_PER_USER_FLAG: &str = "distributor.max-active-series-per-user";
pub const REQUEST_RATE_FLAG: &str = "distributor.request-rate-limit";
pub const REQUEST_BURST_SIZE_FLAG: &str = "distributor.request-burst-size";
pub const INGESTION_RATE_FLAG: &str = "distributor.ingestion-rate-limit";
pub const INGESTION_BURST_SIZE_FLAG: &str = "distributor.ingestion-burst-size";
pub const HA_TRACKER_MAX_CLUSTERS_FLAG: &str = "distributor.ha-tracker.max-clusters";
pub const MAX_OTLP_REQUEST_SIZE_FLAG: &str = "distributor.max-otlp-request-size";

pub const ERR_MISSING_REQUEST_STATE_MSG: &str = "context does not contain a request state";
pub const ERR_REACTIVE_LIMITER_PERMIT_ALREADY_ACQUIRED_MSG: &str =
    "reactive limiter permit already acquired";

pub fn too_many_clusters_msg_format(limit: i64) -> String {
    mimir_common::errors::TOO_MANY_HA_CLUSTERS.message_with_per_tenant_limit_config(
        &format!(
            "the write request has been rejected because the maximum number of high-availability (HA) clusters has been reached for this tenant (limit: {limit})"
        ),
        HA_TRACKER_MAX_CLUSTERS_FLAG,
        &[],
    )
}

pub fn ingestion_rate_limited_msg_format(limit: f64, burst: i64) -> String {
    mimir_common::errors::INGESTION_RATE_LIMITED.message_with_per_tenant_limit_config(
        &format!(
            "the request has been rejected because the tenant exceeded the ingestion rate limit, set to {} items/s with a maximum allowed burst of {burst}. This limit is applied on the total number of samples, exemplars and metadata received across all distributors",
            go_f64(limit)
        ),
        INGESTION_RATE_FLAG,
        &[INGESTION_BURST_SIZE_FLAG],
    )
}

pub fn ingestion_burst_size_limited_msg_format(burst: i64, items: i64) -> String {
    mimir_common::errors::INGESTION_RATE_LIMITED.message_with_per_tenant_limit_config(
        &format!(
            "the request has been rejected because the tenant exceeded the ingestion burst size limit, set to {burst}, with {items} items. This limit is applied on the total number of samples, exemplars and metadata received across all distributors"
        ),
        INGESTION_BURST_SIZE_FLAG,
        &[],
    )
}

pub fn request_rate_limited_msg_format(limit: f64, burst: i64) -> String {
    mimir_common::errors::REQUEST_RATE_LIMITED.message_with_per_tenant_limit_config(
        &format!(
            "the request has been rejected because the tenant exceeded the request rate limit, set to {} requests/s across all distributors with a maximum allowed burst of {burst}",
            go_f64(limit)
        ),
        REQUEST_RATE_FLAG,
        &[REQUEST_BURST_SIZE_FLAG],
    )
}

pub fn active_series_limited_msg_format(rejected: i64, total: i64) -> String {
    MAX_ACTIVE_SERIES.message_with_per_tenant_limit_config(
        &format!(
            "the request has been rejected because the tenant exceeded the active series limit. {rejected} series were rejected from this request of a total of {total}"
        ),
        MAX_ACTIVE_SERIES_PER_USER_FLAG,
        &[],
    )
}

pub fn active_series_limited_in_read_compartments_msg_format(rejected: i64, total: i64) -> String {
    MAX_ACTIVE_SERIES.message_with_per_tenant_limit_config(
        &format!(
            "the request has been rejected because the tenant exceeded the active series limit in one or more read compartments. {rejected} series were rejected from this request of a total of {total}"
        ),
        MAX_ACTIVE_SERIES_PER_USER_FLAG,
        &[],
    )
}

fn go_f64(v: f64) -> String {
    mimir_common::logging::go_format_float_v(v)
}

/// Marker trait implemented by all distributor errors (distributor.Error).
pub trait Error: std::error::Error {
    fn cause(&self) -> ErrorCause;
    fn is_soft(&self) -> bool;
    fn rejected_samples(&self) -> i64 {
        0
    }
}

/// Optional interface used to override the HTTP status code derived from the cause.
pub trait ErrorWithHTTPStatusCode: Error {
    fn http_status_code(&self) -> u16;
}

/// Type-erased distributor error.
pub type DistributorError = Box<dyn Error + Send + Sync + 'static>;
pub type PushError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Context wrapper preserving the wrapped error as `source()`, so typed
/// distributor errors remain discoverable (Go `errors.Wrap`).
#[derive(Debug)]
pub struct WrappedPushError {
    pub context: String,
    pub source: PushError,
}

impl fmt::Display for WrappedPushError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.context, self.source)
    }
}

impl std::error::Error for WrappedPushError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

pub fn wrap_push_error(
    context: impl Into<String>,
    err: Arc<dyn std::error::Error + Send + Sync>,
) -> Arc<dyn std::error::Error + Send + Sync> {
    Arc::new(WrappedPushError {
        context: context.into(),
        source: Box::new(ArcError(err)),
    })
}

#[derive(Debug)]
struct ArcError(Arc<dyn std::error::Error + Send + Sync>);

impl fmt::Display for ArcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for ArcError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// Adds `extra` rejected samples to a soft ingester error already converted to
/// `ErrorWithStatus`. Returns `None` for any other error kind.
pub fn merge_status_rejected_samples(
    err: &ErrorWithStatus,
    extra: i64,
) -> Option<ErrorWithStatus> {
    merge_status_rejected_samples_inner(err, extra, false)
}

/// Like `merge_status_rejected_samples`, but also merges into a soft
/// active-series error (validation middleware behavior).
pub fn merge_status_rejected_samples_including_active(
    err: &ErrorWithStatus,
    extra: i64,
) -> Option<ErrorWithStatus> {
    merge_status_rejected_samples_inner(err, extra, true)
}

fn merge_status_rejected_samples_inner(
    err: &ErrorWithStatus,
    extra: i64,
    include_active_series: bool,
) -> Option<ErrorWithStatus> {
    if extra <= 0 {
        return None;
    }
    let combined = merge_rejected_samples_inner(err, extra, include_active_series)?;
    let mut details = err.details?;
    details.rejected_samples += extra;
    details.soft = true;
    let mut out = ErrorWithStatus::new(err.message.clone(), err.grpc_code, Some(details));
    if let Some(status) = err.http_status {
        out = out.with_http_status(status);
    }
    if let Some(ctx_err) = err.ctx_err {
        out = out.with_ctx_err(ctx_err);
    }
    out = out.with_do_not_log(err.do_not_log);
    Some(out.with_underlying_arc(Arc::from(combined)))
}

/// Error wrapper preserving a concrete distributor error's marker behavior.
#[derive(Debug)]
pub struct DistributorErrorBox(pub Box<dyn Error + Send + Sync + 'static>);

impl fmt::Display for DistributorErrorBox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for DistributorErrorBox {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

pub fn find_distributor_error<'a>(
    err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a (dyn Error + 'static)> {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if let Some(v) = e.downcast_ref::<ReplicasDidNotMatchError>() {
            return Some(v);
        }
        if let Some(v) = e.downcast_ref::<TooManyClustersError>() {
            return Some(v);
        }
        if let Some(v) = e.downcast_ref::<ValidationError>() {
            return Some(v);
        }
        if let Some(v) = e.downcast_ref::<ReactiveLimiterExceededError>() {
            return Some(v);
        }
        if let Some(v) = e.downcast_ref::<ActiveSeriesLimitedError>() {
            return Some(v);
        }
        if let Some(v) = e.downcast_ref::<IngestionRateLimitedError>() {
            return Some(v);
        }
        if let Some(v) = e.downcast_ref::<IngestionBurstSizeLimitedError>() {
            return Some(v);
        }
        if let Some(v) = e.downcast_ref::<RequestRateLimitedError>() {
            return Some(v);
        }
        if let Some(v) = e.downcast_ref::<IngesterPushError>() {
            return Some(v);
        }
        if let Some(v) = e.downcast_ref::<PartitionPushError>() {
            return Some(v);
        }
        if let Some(v) = e.downcast_ref::<UnavailableError>() {
            return Some(v);
        }
        cur = e.source();
    }
    None
}

pub fn find_error_with_http_status_code(err: &(dyn std::error::Error + 'static)) -> Option<u16> {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if let Some(v) = e.downcast_ref::<ErrorWithStatus>() {
            if let Some(code) = v.http_status {
                return Some(code);
            }
        }
        if let Some(v) = e.downcast_ref::<ActiveSeriesLimitedError>() {
            return Some(v.http_status_code());
        }
        cur = e.source();
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicasDidNotMatchError {
    pub replica: String,
    pub elected: String,
}

impl ReplicasDidNotMatchError {
    pub fn new(replica: impl Into<String>, elected: impl Into<String>) -> Self {
        Self {
            replica: replica.into(),
            elected: elected.into(),
        }
    }
}

impl fmt::Display for ReplicasDidNotMatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "replicas did not match, rejecting sample: replica={}, elected={}",
            self.replica, self.elected
        )
    }
}

impl std::error::Error for ReplicasDidNotMatchError {}

impl Error for ReplicasDidNotMatchError {
    fn cause(&self) -> ErrorCause {
        ErrorCause::ReplicasDidNotMatch
    }

    fn is_soft(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TooManyClustersError {
    pub limit: i64,
}

impl TooManyClustersError {
    pub fn new(limit: i64) -> Self {
        Self { limit }
    }
}

impl fmt::Display for TooManyClustersError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&too_many_clusters_msg_format(self.limit))
    }
}

impl std::error::Error for TooManyClustersError {}

impl Error for TooManyClustersError {
    fn cause(&self) -> ErrorCause {
        ErrorCause::TooManyClusters
    }

    fn is_soft(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone)]
pub struct ValidationError {
    pub err: Arc<dyn std::error::Error + Send + Sync + 'static>,
    pub rejected_samples: i64,
    pub soft: bool,
}

impl ValidationError {
    pub fn new(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self {
            err: Arc::new(err),
            rejected_samples: 0,
            soft: false,
        }
    }

    pub fn new_soft(
        err: impl std::error::Error + Send + Sync + 'static,
        rejected_samples: i64,
    ) -> Self {
        Self {
            err: Arc::new(err),
            rejected_samples,
            soft: true,
        }
    }

    pub fn from_arc(err: Arc<dyn std::error::Error + Send + Sync + 'static>) -> Self {
        Self {
            err,
            rejected_samples: 0,
            soft: false,
        }
    }

    pub fn from_arc_soft(
        err: Arc<dyn std::error::Error + Send + Sync + 'static>,
        rejected_samples: i64,
    ) -> Self {
        Self {
            err,
            rejected_samples,
            soft: true,
        }
    }

    pub fn from_message(message: impl Into<String>) -> Self {
        Self::new(MessageError(message.into()))
    }
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.err.fmt(f)
    }
}

impl std::error::Error for ValidationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.err.as_ref())
    }
}

impl Error for ValidationError {
    fn cause(&self) -> ErrorCause {
        ErrorCause::BadData
    }

    fn is_soft(&self) -> bool {
        self.soft
    }

    fn rejected_samples(&self) -> i64 {
        self.rejected_samples
    }
}

#[derive(Debug, Clone)]
pub struct ReactiveLimiterExceededError {
    pub err: Arc<dyn std::error::Error + Send + Sync + 'static>,
}

impl ReactiveLimiterExceededError {
    pub fn new(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self { err: Arc::new(err) }
    }

    pub fn from_arc(err: Arc<dyn std::error::Error + Send + Sync + 'static>) -> Self {
        Self { err }
    }
}

impl fmt::Display for ReactiveLimiterExceededError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.err.fmt(f)
    }
}

impl std::error::Error for ReactiveLimiterExceededError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.err.as_ref())
    }
}

impl Error for ReactiveLimiterExceededError {
    fn cause(&self) -> ErrorCause {
        ErrorCause::InstanceLimit
    }

    fn is_soft(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActiveSeriesLimitedError {
    pub total_series_in_this_request: i64,
    pub rejected_series_from_this_request: i64,
    pub in_read_compartments: bool,
    pub http_status_code: u16,
    pub rejected_samples: i64,
}

impl ActiveSeriesLimitedError {
    pub fn new(
        total_series_in_this_request: i64,
        rejected_series_from_this_request: i64,
        http_status_code: u16,
        rejected_samples: i64,
    ) -> Self {
        Self {
            total_series_in_this_request,
            rejected_series_from_this_request,
            in_read_compartments: false,
            http_status_code,
            rejected_samples,
        }
    }

    pub fn new_in_read_compartments(
        total_series_in_this_request: i64,
        rejected_series_from_this_request: i64,
        http_status_code: u16,
        rejected_samples: i64,
    ) -> Self {
        Self {
            total_series_in_this_request,
            rejected_series_from_this_request,
            in_read_compartments: true,
            http_status_code,
            rejected_samples,
        }
    }
}

impl fmt::Display for ActiveSeriesLimitedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.in_read_compartments {
            f.write_str(&active_series_limited_in_read_compartments_msg_format(
                self.rejected_series_from_this_request,
                self.total_series_in_this_request,
            ))
        } else {
            f.write_str(&active_series_limited_msg_format(
                self.rejected_series_from_this_request,
                self.total_series_in_this_request,
            ))
        }
    }
}

impl std::error::Error for ActiveSeriesLimitedError {}

impl Error for ActiveSeriesLimitedError {
    fn cause(&self) -> ErrorCause {
        ErrorCause::ActiveSeriesLimited
    }

    fn is_soft(&self) -> bool {
        self.rejected_series_from_this_request > 0
            && self.rejected_series_from_this_request < self.total_series_in_this_request
    }

    fn rejected_samples(&self) -> i64 {
        self.rejected_samples
    }
}

impl ErrorWithHTTPStatusCode for ActiveSeriesLimitedError {
    fn http_status_code(&self) -> u16 {
        self.http_status_code
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct IngestionRateLimitedError {
    pub limit: f64,
    pub burst: i64,
}

impl IngestionRateLimitedError {
    pub fn new(limit: f64, burst: i64) -> Self {
        Self { limit, burst }
    }
}

impl fmt::Display for IngestionRateLimitedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&ingestion_rate_limited_msg_format(self.limit, self.burst))
    }
}

impl std::error::Error for IngestionRateLimitedError {}

impl Error for IngestionRateLimitedError {
    fn cause(&self) -> ErrorCause {
        ErrorCause::IngestionRateLimited
    }

    fn is_soft(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestionBurstSizeLimitedError {
    pub burst: i64,
    pub items: i64,
}

impl IngestionBurstSizeLimitedError {
    pub fn new(burst: i64, items: i64) -> Self {
        Self { burst, items }
    }
}

impl fmt::Display for IngestionBurstSizeLimitedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&ingestion_burst_size_limited_msg_format(
            self.burst, self.items,
        ))
    }
}

impl std::error::Error for IngestionBurstSizeLimitedError {}

impl Error for IngestionBurstSizeLimitedError {
    fn cause(&self) -> ErrorCause {
        ErrorCause::IngestionRateLimited
    }

    fn is_soft(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RequestRateLimitedError {
    pub limit: f64,
    pub burst: i64,
}

impl RequestRateLimitedError {
    pub fn new(limit: f64, burst: i64) -> Self {
        Self { limit, burst }
    }
}

impl fmt::Display for RequestRateLimitedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&request_rate_limited_msg_format(self.limit, self.burst))
    }
}

impl std::error::Error for RequestRateLimitedError {}

impl Error for RequestRateLimitedError {
    fn cause(&self) -> ErrorCause {
        ErrorCause::RequestRateLimited
    }

    fn is_soft(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngesterPushError {
    pub message: String,
    pub cause: ErrorCause,
    pub soft: bool,
    pub rejected_samples: i64,
}

impl IngesterPushError {
    pub fn new(
        message: impl Into<String>,
        cause: ErrorCause,
        soft: bool,
        rejected_samples: i64,
    ) -> Self {
        Self {
            message: message.into(),
            cause,
            soft,
            rejected_samples,
        }
    }

    pub fn from_status(status: &Status, ingester_id: &str) -> Self {
        let details = grpcutilpb::extract_cortex_error_details(status);
        let cause = details
            .as_ref()
            .map(|d| error_cause_from_i32(d.cause))
            .unwrap_or(ErrorCause::Unknown);
        let soft = details.as_ref().is_some_and(|d| d.soft);
        let rejected_samples = details.as_ref().map_or(0, |d| d.rejected_samples);
        Self {
            message: format!(
                "{FAILED_PUSHING_TO_INGESTER_MESSAGE} {ingester_id}: {}",
                status.message()
            ),
            cause,
            soft,
            rejected_samples,
        }
    }

    pub fn rejected_samples(&self) -> i64 {
        self.rejected_samples
    }
}

impl fmt::Display for IngesterPushError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for IngesterPushError {}

impl Error for IngesterPushError {
    fn cause(&self) -> ErrorCause {
        self.cause
    }

    fn is_soft(&self) -> bool {
        self.soft
    }

    fn rejected_samples(&self) -> i64 {
        self.rejected_samples
    }
}

#[derive(Debug, Clone)]
pub struct PartitionPushError {
    pub err: Arc<dyn std::error::Error + Send + Sync + 'static>,
    pub cause: ErrorCause,
}

impl PartitionPushError {
    pub fn new(err: impl std::error::Error + Send + Sync + 'static, cause: ErrorCause) -> Self {
        Self {
            err: Arc::new(err),
            cause,
        }
    }

    pub fn from_arc(
        err: Arc<dyn std::error::Error + Send + Sync + 'static>,
        cause: ErrorCause,
    ) -> Self {
        Self { err, cause }
    }
}

impl fmt::Display for PartitionPushError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.err.fmt(f)
    }
}

impl std::error::Error for PartitionPushError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.err.as_ref())
    }
}

impl Error for PartitionPushError {
    fn cause(&self) -> ErrorCause {
        self.cause
    }

    fn is_soft(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone)]
pub struct UnavailableError {
    pub state: State,
}

impl UnavailableError {
    pub fn new(state: State) -> Self {
        Self { state }
    }
}

impl fmt::Display for UnavailableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "distributor is unavailable (current state: {})",
            self.state
        )
    }
}

impl std::error::Error for UnavailableError {}

impl Error for UnavailableError {
    fn cause(&self) -> ErrorCause {
        ErrorCause::ServiceUnavailable
    }

    fn is_soft(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageError(pub String);

impl fmt::Display for MessageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MessageError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingRequestStateError;

impl fmt::Display for MissingRequestStateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(ERR_MISSING_REQUEST_STATE_MSG)
    }
}

impl std::error::Error for MissingRequestStateError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReactiveLimiterPermitAlreadyAcquiredError;

impl fmt::Display for ReactiveLimiterPermitAlreadyAcquiredError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(ERR_REACTIVE_LIMITER_PERMIT_ALREADY_ACQUIRED_MSG)
    }
}

impl std::error::Error for ReactiveLimiterPermitAlreadyAcquiredError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DistributorMaxWriteMessageSizeError {
    pub compressed: usize,
    pub actual: usize,
    pub limit: usize,
}

impl fmt::Display for DistributorMaxWriteMessageSizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let desc = message_size_desc(self.compressed, self.actual);
        f.write_str(&DISTRIBUTOR_MAX_WRITE_MESSAGE_SIZE.message_with_per_instance_limit_config(
            &format!(
                "the incoming push request has been rejected because its message size{desc} is larger than the allowed limit of {} bytes",
                self.limit
            ),
            "distributor.max-recv-msg-size",
            &[],
        ))
    }
}

impl std::error::Error for DistributorMaxWriteMessageSizeError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DistributorMaxOTLPRequestSizeError {
    pub compressed: usize,
    pub actual: usize,
    pub limit: usize,
}

impl fmt::Display for DistributorMaxOTLPRequestSizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let desc = message_size_desc(self.compressed, self.actual);
        f.write_str(&DISTRIBUTOR_MAX_OTLP_REQUEST_SIZE.message_with_per_instance_limit_config(
            &format!(
                "the incoming OTLP request has been rejected because its message size{desc} is larger than the allowed limit of {} bytes",
                self.limit
            ),
            MAX_OTLP_REQUEST_SIZE_FLAG,
            &[],
        ))
    }
}

impl std::error::Error for DistributorMaxOTLPRequestSizeError {}

fn message_size_desc(compressed: usize, actual: usize) -> String {
    if actual > 0 {
        format!(" of {actual} bytes (uncompressed)")
    } else if compressed > 0 {
        format!(" of {compressed} bytes (compressed)")
    } else {
        String::new()
    }
}

fn error_cause_from_i32(v: i32) -> ErrorCause {
    match v {
        1 => ErrorCause::ReplicasDidNotMatch,
        2 => ErrorCause::TooManyClusters,
        3 => ErrorCause::BadData,
        4 => ErrorCause::IngestionRateLimited,
        5 => ErrorCause::RequestRateLimited,
        6 => ErrorCause::InstanceLimit,
        7 => ErrorCause::ServiceUnavailable,
        8 => ErrorCause::TsdbUnavailable,
        9 => ErrorCause::TooBusy,
        10 => ErrorCause::CircuitBreakerOpen,
        11 => ErrorCause::MethodNotAllowed,
        12 => ErrorCause::TenantLimit,
        13 => ErrorCause::ActiveSeriesLimited,
        _ => ErrorCause::Unknown,
    }
}

/// errorCauseToGRPCStatusCode.
pub fn error_cause_to_grpc_status_code(cause: ErrorCause) -> Code {
    match cause {
        ErrorCause::BadData => Code::InvalidArgument,
        ErrorCause::TenantLimit => Code::FailedPrecondition,
        ErrorCause::IngestionRateLimited
        | ErrorCause::RequestRateLimited
        | ErrorCause::ActiveSeriesLimited => Code::ResourceExhausted,
        ErrorCause::ReplicasDidNotMatch => Code::AlreadyExists,
        ErrorCause::TooManyClusters => Code::FailedPrecondition,
        ErrorCause::CircuitBreakerOpen | ErrorCause::InstanceLimit => Code::Unavailable,
        ErrorCause::MethodNotAllowed => Code::Unimplemented,
        _ => Code::Internal,
    }
}

/// errorCauseToHTTPStatusCode.
pub fn error_cause_to_http_status_code(cause: ErrorCause) -> u16 {
    match cause {
        ErrorCause::BadData => 400,
        ErrorCause::TenantLimit => 400,
        ErrorCause::IngestionRateLimited
        | ErrorCause::RequestRateLimited
        | ErrorCause::ActiveSeriesLimited => 429,
        ErrorCause::ReplicasDidNotMatch => 202,
        ErrorCause::TooManyClusters => 400,
        ErrorCause::TsdbUnavailable => 503,
        ErrorCause::CircuitBreakerOpen | ErrorCause::InstanceLimit => 503,
        ErrorCause::MethodNotAllowed => 501,
        _ => 500,
    }
}

pub fn error_cause_to_common(cause: ErrorCause) -> mimir_common::errors::ErrorCause {
    match cause {
        ErrorCause::Unknown => mimir_common::errors::ErrorCause::Unknown,
        ErrorCause::ReplicasDidNotMatch => mimir_common::errors::ErrorCause::ReplicasDidNotMatch,
        ErrorCause::TooManyClusters => mimir_common::errors::ErrorCause::TooManyClusters,
        ErrorCause::BadData => mimir_common::errors::ErrorCause::BadData,
        ErrorCause::IngestionRateLimited => mimir_common::errors::ErrorCause::IngestionRateLimited,
        ErrorCause::RequestRateLimited => mimir_common::errors::ErrorCause::RequestRateLimited,
        ErrorCause::InstanceLimit => mimir_common::errors::ErrorCause::InstanceLimit,
        ErrorCause::ServiceUnavailable => mimir_common::errors::ErrorCause::ServiceUnavailable,
        ErrorCause::TsdbUnavailable => mimir_common::errors::ErrorCause::TsdbUnavailable,
        ErrorCause::TooBusy => mimir_common::errors::ErrorCause::TooBusy,
        ErrorCause::CircuitBreakerOpen => mimir_common::errors::ErrorCause::CircuitBreakerOpen,
        ErrorCause::MethodNotAllowed => mimir_common::errors::ErrorCause::MethodNotAllowed,
        ErrorCause::TenantLimit => mimir_common::errors::ErrorCause::TenantLimit,
        ErrorCause::ActiveSeriesLimited => mimir_common::errors::ErrorCause::ActiveSeriesLimited,
    }
}

pub fn common_to_error_cause(cause: mimir_common::errors::ErrorCause) -> ErrorCause {
    match cause {
        mimir_common::errors::ErrorCause::Unknown => ErrorCause::Unknown,
        mimir_common::errors::ErrorCause::ReplicasDidNotMatch => ErrorCause::ReplicasDidNotMatch,
        mimir_common::errors::ErrorCause::TooManyClusters => ErrorCause::TooManyClusters,
        mimir_common::errors::ErrorCause::BadData => ErrorCause::BadData,
        mimir_common::errors::ErrorCause::IngestionRateLimited => ErrorCause::IngestionRateLimited,
        mimir_common::errors::ErrorCause::RequestRateLimited => ErrorCause::RequestRateLimited,
        mimir_common::errors::ErrorCause::InstanceLimit => ErrorCause::InstanceLimit,
        mimir_common::errors::ErrorCause::ServiceUnavailable => ErrorCause::ServiceUnavailable,
        mimir_common::errors::ErrorCause::TsdbUnavailable => ErrorCause::TsdbUnavailable,
        mimir_common::errors::ErrorCause::TooBusy => ErrorCause::TooBusy,
        mimir_common::errors::ErrorCause::CircuitBreakerOpen => ErrorCause::CircuitBreakerOpen,
        mimir_common::errors::ErrorCause::MethodNotAllowed => ErrorCause::MethodNotAllowed,
        mimir_common::errors::ErrorCause::TenantLimit => ErrorCause::TenantLimit,
        mimir_common::errors::ErrorCause::ActiveSeriesLimited => ErrorCause::ActiveSeriesLimited,
    }
}

pub fn common_to_cortexpb_error_details(details: ErrorDetails) -> cortexpb::ErrorDetails {
    cortexpb::ErrorDetails {
        cause: common_to_error_cause(details.cause) as i32,
        soft: details.soft,
        rejected_samples: details.rejected_samples,
    }
}

fn clone_distributor_error_chain(
    err: &(dyn std::error::Error + 'static),
) -> Option<PushError> {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if let Some(v) = e.downcast_ref::<ValidationError>() {
            return Some(Box::new(v.clone()));
        }
        if let Some(v) = e.downcast_ref::<ActiveSeriesLimitedError>() {
            return Some(Box::new(*v));
        }
        if let Some(v) = e.downcast_ref::<IngesterPushError>() {
            return Some(Box::new(v.clone()));
        }
        if let Some(v) = e.downcast_ref::<PartitionPushError>() {
            return Some(Box::new(v.clone()));
        }
        if let Some(v) = e.downcast_ref::<ReplicasDidNotMatchError>() {
            return Some(Box::new(v.clone()));
        }
        if let Some(v) = e.downcast_ref::<TooManyClustersError>() {
            return Some(Box::new(v.clone()));
        }
        if let Some(v) = e.downcast_ref::<ReactiveLimiterExceededError>() {
            return Some(Box::new(v.clone()));
        }
        if let Some(v) = e.downcast_ref::<IngestionRateLimitedError>() {
            return Some(Box::new(*v));
        }
        if let Some(v) = e.downcast_ref::<IngestionBurstSizeLimitedError>() {
            return Some(Box::new(*v));
        }
        if let Some(v) = e.downcast_ref::<RequestRateLimitedError>() {
            return Some(Box::new(*v));
        }
        if let Some(v) = e.downcast_ref::<UnavailableError>() {
            return Some(Box::new(v.clone()));
        }
        cur = e.source();
    }
    None
}

/// toErrorWithGRPCStatus.
pub fn to_error_with_grpc_status(push_err: &(dyn std::error::Error + 'static)) -> ErrorWithStatus {
    let mut details = None;
    let mut code = Code::Internal;
    if let Some(distributor_err) = find_distributor_error(push_err) {
        let cause = Error::cause(distributor_err);
        details = Some(ErrorDetails {
            cause: error_cause_to_common(cause),
            soft: distributor_err.is_soft(),
            rejected_samples: distributor_err.rejected_samples(),
        });
        code = error_cause_to_grpc_status_code(cause);
    }
    let http_status = find_error_with_http_status_code(push_err).or_else(|| {
        details.map(|d| match d.cause {
            mimir_common::errors::ErrorCause::BadData => 400,
            mimir_common::errors::ErrorCause::TenantLimit => 400,
            mimir_common::errors::ErrorCause::IngestionRateLimited
            | mimir_common::errors::ErrorCause::RequestRateLimited
            | mimir_common::errors::ErrorCause::ActiveSeriesLimited => 429,
            mimir_common::errors::ErrorCause::ReplicasDidNotMatch => 202,
            mimir_common::errors::ErrorCause::TooManyClusters => 400,
            mimir_common::errors::ErrorCause::TsdbUnavailable
            | mimir_common::errors::ErrorCause::CircuitBreakerOpen
            | mimir_common::errors::ErrorCause::InstanceLimit => 503,
            mimir_common::errors::ErrorCause::MethodNotAllowed => 501,
            _ => 500,
        })
    });
    let mut wrapped = ErrorWithStatus::new(push_err.to_string(), code, details);
    if let Some(status) = http_status {
        wrapped = wrapped.with_http_status(status);
    }
    match clone_distributor_error_chain(push_err) {
        Some(source) => wrapped.with_underlying_arc(Arc::from(source)),
        None => wrapped.with_underlying_arc(Arc::new(MessageError(push_err.to_string()))),
    }
}

fn merge_rejected_samples_inner(
    err: &(dyn std::error::Error + 'static),
    extra: i64,
    include_active_series: bool,
) -> Option<PushError> {
    if extra <= 0 {
        return None;
    }
    let mut cur = Some(err);
    while let Some(e) = cur {
        if let Some(v) = e.downcast_ref::<IngesterPushError>() {
            if !v.is_soft() {
                return None;
            }
            let mut combined = v.clone();
            combined.rejected_samples += extra;
            return Some(Box::new(combined));
        }
        if include_active_series {
            if let Some(v) = e.downcast_ref::<ActiveSeriesLimitedError>() {
                if !v.is_soft() {
                    return None;
                }
                let mut combined = *v;
                combined.rejected_samples += extra;
                return Some(Box::new(combined));
            }
        }
        cur = e.source();
    }
    None
}

fn status_from_error(err: &(dyn std::error::Error + 'static)) -> Option<Status> {
    mimir_common::errors::extract_status_from_error_chain(err)
        .or_else(|| err.downcast_ref::<Status>().cloned())
}

/// Extracts an HTTP status code encoded in a gRPC status. Upstream dskit accepts
/// gRPC status codes in the HTTP range (100-599), which is how httpgrpc errors
/// carry their original HTTP status.
pub(crate) fn status_http_code(status: &Status) -> Option<i32> {
    if let Some(resp) = grpcutilpb::extract_http_response(status) {
        if is_http_status_code(resp.code) {
            return Some(resp.code);
        }
    }
    if let Some(raw) = status
        .metadata()
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<i32>().ok())
    {
        if is_http_status_code(raw) {
            return Some(raw);
        }
    }
    if !status.details().is_empty() {
        if let Ok(rpc_status) = grpcutilpb::decode_status_details(status) {
            if is_http_status_code(rpc_status.code) {
                return Some(rpc_status.code);
            }
        }
    }
    None
}

/// Finds the first `tonic::Status` anywhere in the error chain.
pub(crate) fn tonic_status_in_chain<'a>(
    err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a Status> {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if let Some(status) = e.downcast_ref::<Status>() {
            return Some(status);
        }
        cur = e.source();
    }
    None
}

/// Go: `util.IsHTTPStatusCode(st.Code())` after `grpcutil.ErrorToStatus`; plain gRPC codes map to 503.
pub(crate) fn http_status_or_unavailable(status: &Status) -> u16 {
    status_http_code(status).map_or(503, |code| code as u16)
}

fn http_status_code_from_error(err: &(dyn std::error::Error + 'static)) -> Option<i32> {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if let Some(ews) = e.downcast_ref::<ErrorWithStatus>() {
            if let Some(code) = ews.http_status {
                if is_http_status_code(code as i32) {
                    return Some(code as i32);
                }
            }
            if let Some(code) = status_http_code(&ews.to_tonic_status()) {
                return Some(code);
            }
        }
        if let Some(status) = e.downcast_ref::<Status>() {
            if let Some(code) = status_http_code(status) {
                return Some(code);
            }
        }
        cur = e.source();
    }
    None
}

/// wrapIngesterPushError.
pub fn wrap_ingester_push_error(
    err: &(dyn std::error::Error + 'static),
    ingester_id: &str,
) -> PushError {
    if let Some(ingester_err) = err.downcast_ref::<IngesterPushError>() {
        let mut wrapped = ingester_err.clone();
        wrapped.message = format!(
            "{FAILED_PUSHING_TO_INGESTER_MESSAGE} {ingester_id}: {}",
            ingester_err.message
        );
        return Box::new(wrapped);
    }
    if let Some(status) = status_from_error(err) {
        if let Some(http_code) = http_status_code_from_error(err) {
            let message = format!(
                "{FAILED_PUSHING_TO_INGESTER_MESSAGE} {ingester_id}: {}",
                status.message()
            );
            return httpgrpc_error(http_code as u16, Bytes::from(message.into_bytes()));
        }
        return Box::new(IngesterPushError::from_status(&status, ingester_id));
    }
    let message = format!("{FAILED_PUSHING_TO_INGESTER_MESSAGE} {ingester_id}: {err}");
    for ctx in [ContextError::DeadlineExceeded, ContextError::Canceled] {
        if mimir_common::errors::error_has_context_error(err, ctx) {
            return Box::new(ContextCauseError { message, ctx });
        }
    }
    Box::new(MessageError(message))
}

/// Keeps a `ContextError` discoverable through `source()` while carrying a pre-built message.
#[derive(Debug)]
pub struct ContextCauseError {
    pub message: String,
    pub ctx: ContextError,
}

impl fmt::Display for ContextCauseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ContextCauseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.ctx)
    }
}

fn producer_error_is_deadline_exceeded(err: &mimir_storage::ingest::ProducerError) -> bool {
    use mimir_storage::ingest::ProducerError;
    matches!(err, ProducerError::DeadlineExceeded)
        || matches!(err, ProducerError::CancelledBeforeProducing(m) | ProducerError::CancelledWhileWaiting(m) if m.contains("deadline exceeded"))
}

pub fn error_chain_has_producer_deadline_exceeded(err: &(dyn std::error::Error + 'static)) -> bool {
    use mimir_storage::ingest::{ProducerError, WriterError};
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if let Some(p) = e.downcast_ref::<ProducerError>() {
            if producer_error_is_deadline_exceeded(p) {
                return true;
            }
        }
        if let Some(WriterError::FailedPartitions { source, .. }) = e.downcast_ref::<WriterError>()
        {
            if producer_error_is_deadline_exceeded(source) {
                return true;
            }
        }
        cur = e.source();
    }
    false
}

pub fn wrap_ingester_push_error_opt(
    err: Option<&(dyn std::error::Error + 'static)>,
    ingester_id: &str,
) -> Option<PushError> {
    err.map(|err| wrap_ingester_push_error(err, ingester_id))
}

pub fn wrap_partitions_push_error(
    err: impl std::error::Error + Send + Sync + 'static,
    is_data_item_too_large: bool,
) -> PartitionPushError {
    let cause = if is_data_item_too_large {
        ErrorCause::BadData
    } else {
        ErrorCause::Unknown
    };
    PartitionPushError::new(
        WrappedPushError {
            context: FAILED_PUSHING_TO_PARTITION_MESSAGE.to_string(),
            source: Box::new(err),
        },
        cause,
    )
}

/// Go `wrapPartitionsPushError` for the writer's type-erased error; the
/// cause is BAD_DATA when the chain holds `ingest.ErrWriteRequestDataItemTooLarge`.
pub fn wrap_partitions_push_error_arc(
    err: Arc<dyn std::error::Error + Send + Sync + 'static>,
) -> PartitionPushError {
    let mut too_large = false;
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err.as_ref());
    while let Some(e) = cur {
        if matches!(
            e.downcast_ref::<mimir_storage::ingest::WriterError>(),
            Some(mimir_storage::ingest::WriterError::WriteRequestDataItemTooLarge)
        ) {
            too_large = true;
            break;
        }
        cur = e.source();
    }
    if error_chain_has_producer_deadline_exceeded(err.as_ref())
        && !mimir_common::errors::error_has_context_error(
            err.as_ref(),
            ContextError::DeadlineExceeded,
        )
    {
        let message = err.to_string();
        return wrap_partitions_push_error(
            ContextCauseError {
                message,
                ctx: ContextError::DeadlineExceeded,
            },
            too_large,
        );
    }
    wrap_partitions_push_error(ArcError(err), too_large)
}

pub fn wrap_deadline_exceeded_push_error(err: PushError) -> PushError {
    if mimir_common::errors::error_has_context_error(err.as_ref(), ContextError::DeadlineExceeded) {
        return Box::new(WrappedPushError {
            context: DEADLINE_EXCEEDED_WRAP_MESSAGE.to_string(),
            source: err,
        });
    }
    err
}

/// isIngestionClientError.
pub fn is_ingestion_client_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if let Some(ingester_push) = e.downcast_ref::<IngesterPushError>() {
            return ingester_push.cause == ErrorCause::BadData;
        }
        if let Some(partition_push) = e.downcast_ref::<PartitionPushError>() {
            return partition_push.cause == ErrorCause::BadData;
        }
        cur = e.source();
    }
    if let Some(raw) = http_status_code_from_error(err) {
        if (400..500).contains(&raw) {
            return true;
        }
    }
    false
}

pub fn is_http_status_code(code: i32) -> bool {
    (100..600).contains(&code)
}

/// dskit httpgrpc.ErrorFromHTTPResponse.
pub fn httpgrpc_error(code: u16, body: Bytes) -> PushError {
    let response = httpgrpcpb::HttpResponse {
        code: code as i32,
        headers: Vec::new(),
        body: body.clone(),
    };
    let message = String::from_utf8_lossy(&body).into_owned();
    Box::new(grpcutilpb::status_with_http_response(&response, message))
}

/// dskit httpgrpc.HTTPResponseFromError.
pub fn http_response_from_error(
    err: &(dyn std::error::Error + 'static),
) -> Option<httpgrpcpb::HttpResponse> {
    let status = status_from_error(err)?;
    grpcutilpb::extract_http_response(&status)
}

pub fn is_do_not_log_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if e.downcast_ref::<DoNotLogError<MessageError>>().is_some()
            || e.downcast_ref::<DoNotLogError<tonic::Status>>().is_some()
        {
            return true;
        }
        if let Some(ews) = e.downcast_ref::<ErrorWithStatus>() {
            return !ews.should_log();
        }
        cur = e.source();
    }
    false
}

/// Error returned by the HA dedupe middleware.
#[derive(Debug)]
pub enum HaDedupeError {
    Tracker(crate::ha_tracker::HaTrackerError),
    Message(String),
}

impl fmt::Display for HaDedupeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tracker(e) => e.fmt(f),
            Self::Message(e) => f.write_str(e),
        }
    }
}

impl std::error::Error for HaDedupeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Tracker(e) => Some(e),
            Self::Message(_) => None,
        }
    }
}

impl From<crate::ha_tracker::HaTrackerError> for HaDedupeError {
    fn from(value: crate::ha_tracker::HaTrackerError) -> Self {
        Self::Tracker(value)
    }
}

impl From<String> for HaDedupeError {
    fn from(value: String) -> Self {
        Self::Message(value)
    }
}

impl From<&str> for HaDedupeError {
    fn from(value: &str) -> Self {
        Self::Message(value.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_messages_match_upstream() {
        assert_eq!(
            too_many_clusters_msg_format(10),
            "the write request has been rejected because the maximum number of high-availability (HA) clusters has been reached for this tenant (limit: 10) (err-mimir-tenant-too-many-ha-clusters). To adjust the related per-tenant limit, configure -distributor.ha-tracker.max-clusters, or contact your service administrator."
        );
        assert_eq!(
            DistributorMaxWriteMessageSizeError {
                compressed: 0,
                actual: 100,
                limit: 50,
            }
            .to_string(),
            "the incoming push request has been rejected because its message size of 100 bytes (uncompressed) is larger than the allowed limit of 50 bytes (err-mimir-distributor-max-write-message-size). To adjust the related limit, configure -distributor.max-recv-msg-size, or contact your service administrator."
        );
    }

    #[test]
    fn soft_active_series_logic_matches_upstream() {
        assert!(!ActiveSeriesLimitedError::new(10, 10, 429, 5).is_soft());
        assert!(ActiveSeriesLimitedError::new(10, 3, 429, 5).is_soft());
        assert!(!ActiveSeriesLimitedError::new(10, 0, 429, 5).is_soft());
    }
}
