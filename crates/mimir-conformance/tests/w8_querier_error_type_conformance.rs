//! W8-E0-D: differential conformance for typed querier error classification.
//!
//! Go references:
//! - pkg/querier/error_translate_queryable.go (TranslateToPromqlAPIError)
//! - pkg/querier/dispatcher.go (errorTypeForError)
//! - pkg/api/error/error.go (TypeForError)
//! - pkg/util/globalerror/grpc.go (WrapGRPCErrorWithContextError)
//!
//! The Go oracle builds each error value, translates it at the storage boundary
//! (when the case has a translate node), and classifies it with
//! errorTypeForError(err, fallback). The Rust side builds the same shapes with
//! production error types and compares all four output fields.

use std::error::Error as StdError;
use std::sync::Arc;

use mimir_common::errors::{
    go_error_to_status, go_find, go_is_context, promql, CancellationError, ContextError,
    DeadlineCauseError, PlainError, WrappedError,
};
use mimir_config::limits::LimitError;
use mimir_conformance::oracle::invoke_oracle;
use mimir_frontend::querymiddleware::{APIError, APIErrorType};
use mimir_proto::cortexpb::{ErrorCause, ErrorDetails as CortexErrorDetails, QueryErrorType};
use mimir_proto::grpcutilpb::{self, CORTEXPB_ERROR_DETAILS_TYPE_URL};
use mimir_proto::httpgrpcpb::HttpResponse;
use mimir_querier::apierror_type::{error_type_for_error, type_for_error};
use mimir_querier::error_translate_queryable::translate_to_promql_api_error_typed;
use mimir_storage::series::StorageError;
use serde::{Deserialize, Serialize};

type DynError = dyn StdError + Send + Sync + 'static;
type ErrorArc = Arc<DynError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Node {
    kind: String,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    code: i32,
    #[serde(default)]
    causes: Vec<String>,
    #[serde(default)]
    ctx_err: String,
    #[serde(default)]
    api_type: String,
    #[serde(default)]
    inner: Option<Box<Node>>,
}

#[derive(Debug, Clone, Serialize)]
struct OracleCase {
    name: String,
    fallback: String,
    err: Node,
}

#[derive(Debug, Serialize)]
struct OracleRequest {
    cases: Vec<OracleCase>,
}

#[derive(Debug, Clone, Deserialize)]
struct OracleResult {
    name: String,
    query_error_type: String,
    status: String,
    message: String,
    translated: String,
}

#[derive(Debug, Deserialize)]
struct OracleResponse {
    results: Vec<OracleResult>,
}

fn node(kind: &str) -> Node {
    Node {
        kind: kind.to_string(),
        msg: String::new(),
        code: 0,
        causes: Vec::new(),
        ctx_err: String::new(),
        api_type: String::new(),
        inner: None,
    }
}

fn msg(kind: &str, text: &str) -> Node {
    Node {
        msg: text.to_string(),
        ..node(kind)
    }
}

fn inner(kind: &str, child: Node) -> Node {
    Node {
        inner: Some(Box::new(child)),
        ..node(kind)
    }
}

fn wrap(prefix: &str, child: Node) -> Node {
    Node {
        msg: prefix.to_string(),
        ..inner("wrap", child)
    }
}

fn pkg_wrap(prefix: &str, child: Node) -> Node {
    Node {
        msg: prefix.to_string(),
        ..inner("pkg_wrap", child)
    }
}

fn translate(child: Node) -> Node {
    inner("translate", child)
}

fn grpc_status(code: i32, message: &str) -> Node {
    Node {
        code,
        ..msg("grpc_status", message)
    }
}

fn grpc_status_causes(code: i32, message: &str, causes: &[&str]) -> Node {
    Node {
        code,
        causes: causes.iter().map(|c| (*c).to_string()).collect(),
        ..msg("grpc_status", message)
    }
}

fn httpgrpc(code: i32, message: &str) -> Node {
    Node {
        code,
        ..msg("httpgrpc", message)
    }
}

fn with_ctx(ctx_err: &str, child: Node) -> Node {
    Node {
        ctx_err: ctx_err.to_string(),
        ..inner("with_ctx", child)
    }
}

fn api_error(api_type: &str, message: &str) -> Node {
    Node {
        api_type: api_type.to_string(),
        ..msg("api_error", message)
    }
}

fn plain(message: &str) -> Node {
    msg("plain", message)
}

fn cancellation(child: Node) -> Node {
    inner("cancellation", child)
}

/// Returns Go's GRPCStatus() Error() text for a tonic::Status, matching
/// gogo/status' statusError.Error(): `rpc error: code = %s desc = %s`.
fn go_status_text(status: &tonic::Status) -> String {
    // A bare tonic::Status with empty details has no encoded google.rpc.Status;
    // Go's gogo status still knows its code, so use the tonic code in that case.
    let code = if status.details().is_empty() {
        status.code() as i32
    } else {
        go_error_to_status(status)
            .map(|s| s.code)
            .unwrap_or(status.code() as i32)
    };
    let name = match code {
        0 => "OK",
        1 => "Canceled",
        2 => "Unknown",
        3 => "InvalidArgument",
        4 => "DeadlineExceeded",
        5 => "NotFound",
        6 => "AlreadyExists",
        7 => "PermissionDenied",
        8 => "ResourceExhausted",
        9 => "FailedPrecondition",
        10 => "Aborted",
        11 => "OutOfRange",
        12 => "Unimplemented",
        13 => "Internal",
        14 => "Unavailable",
        15 => "DataLoss",
        16 => "Unauthenticated",
        other => {
            return format!(
                "rpc error: code = Code({other}) desc = {}",
                status.message()
            )
        }
    };
    format!("rpc error: code = {name} desc = {}", status.message())
}

/// Build a tonic::Status exactly like the Go oracle's grpc_status node.
fn build_grpc_status(n: &Node) -> tonic::Status {
    let details = n
        .causes
        .iter()
        .map(|cause| {
            let cause = match cause.as_str() {
                "ERROR_CAUSE_UNKNOWN" => ErrorCause::Unknown,
                "ERROR_CAUSE_REPLICAS_DID_NOT_MATCH" => ErrorCause::ReplicasDidNotMatch,
                "ERROR_CAUSE_TOO_MANY_CLUSTERS" => ErrorCause::TooManyClusters,
                "ERROR_CAUSE_BAD_DATA" => ErrorCause::BadData,
                "ERROR_CAUSE_INGESTION_RATE_LIMITED" => ErrorCause::IngestionRateLimited,
                "ERROR_CAUSE_REQUEST_RATE_LIMITED" => ErrorCause::RequestRateLimited,
                "ERROR_CAUSE_INSTANCE_LIMIT" => ErrorCause::InstanceLimit,
                "ERROR_CAUSE_SERVICE_UNAVAILABLE" => ErrorCause::ServiceUnavailable,
                "ERROR_CAUSE_TSDB_UNAVAILABLE" => ErrorCause::TsdbUnavailable,
                "ERROR_CAUSE_TOO_BUSY" => ErrorCause::TooBusy,
                "ERROR_CAUSE_CIRCUIT_BREAKER_OPEN" => ErrorCause::CircuitBreakerOpen,
                "ERROR_CAUSE_METHOD_NOT_ALLOWED" => ErrorCause::MethodNotAllowed,
                "ERROR_CAUSE_TENANT_LIMIT" => ErrorCause::TenantLimit,
                "ERROR_CAUSE_ACTIVE_SERIES_LIMITED" => ErrorCause::ActiveSeriesLimited,
                other => panic!("unknown ErrorCause {other}"),
            };
            grpcutilpb::pack_any(
                CORTEXPB_ERROR_DETAILS_TYPE_URL,
                &CortexErrorDetails {
                    cause: cause as i32,
                    soft: false,
                    rejected_samples: 0,
                },
            )
        })
        .collect::<Vec<_>>();
    grpcutilpb::status_with_details(tonic::Code::from(n.code), n.msg.clone(), details)
}

/// Build a Go-shaped status error: gogo/status statusError carries the full
/// Error() text, unlike tonic::Status' Display.
#[derive(Debug, Clone)]
struct GoStatusError {
    status: tonic::Status,
    text: String,
}

impl std::fmt::Display for GoStatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

impl StdError for GoStatusError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.status)
    }
}

fn go_status(status: tonic::Status) -> GoStatusError {
    let text = go_status_text(&status);
    GoStatusError { status, text }
}

/// Transparent wrapper that lets an Arc<dyn Error> be passed to generic
/// std::error::Error APIs while preserving its source chain.
#[derive(Debug, Clone)]
struct ArcError(ErrorArc);

impl std::fmt::Display for ArcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl StdError for ArcError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(self.0.as_ref())
    }
}

/// Build the context/error shape of storegatewaypb's
/// WrapGRPCErrorWithContextError(streamCtx, err). The wrapping is done by the
/// production helper; the result is ErrorWithStatus (or the original error).
fn build_with_ctx(n: &Node, tr: &mut String) -> ErrorArc {
    let child = build_node(n.inner.as_deref(), tr);
    let Some(child) = child else {
        return Arc::new(PlainError::new(""));
    };
    let ctx_err = match n.ctx_err.as_str() {
        "canceled" => Some(ContextError::Canceled),
        "deadline" => Some(ContextError::DeadlineExceeded),
        _ => None,
    };
    match mimir_common::errors::wrap_grpc_error_with_context_error(ctx_err, ArcError(child)) {
        Ok(original) => original.0,
        Err(error_with_status) => Arc::new(error_with_status),
    }
}

/// Runs the production storage-boundary translation and records which Go
/// errors.As-visible transition it made (same predicates as the Go oracle).
fn translate_boundary(input: Option<ErrorArc>) -> (ErrorArc, String) {
    let had_input = input.is_some();
    let before_storage = input
        .as_deref()
        .is_some_and(|e| go_find::<promql::ErrStorage>(e).is_some());
    let before_timeout = input
        .as_deref()
        .is_some_and(|e| go_find::<promql::ErrQueryTimeout>(e).is_some());
    let out = match input {
        Some(input) => translate_to_promql_api_error_typed(StorageError::from_arc(input)),
        None => StorageError::msg(""),
    };
    let inner_err = out.inner();
    let kind = if !had_input {
        "nil".to_string()
    } else if go_find::<promql::ErrStorage>(inner_err).is_some() && !before_storage {
        "storage".to_string()
    } else if go_find::<promql::ErrQueryTimeout>(inner_err).is_some() && !before_timeout {
        "query_timeout".to_string()
    } else {
        "passthrough".to_string()
    };
    (Arc::new(out), kind)
}

/// Build the error for a node. `translated` records the last translate
/// boundary: "", "nil", "storage", "query_timeout" or "passthrough".
fn build_node(n: Option<&Node>, tr: &mut String) -> Option<ErrorArc> {
    let n = n?;
    let child = |tr: &mut String| build_node(n.inner.as_deref(), tr);
    let arc: ErrorArc = match n.kind.as_str() {
        "plain" => Arc::new(PlainError::new(n.msg.clone())),
        "wrap" => Arc::new(WrappedError::from_arc(
            n.msg.clone(),
            child(tr).unwrap_or_else(|| Arc::new(PlainError::new(""))),
        )),
        "pkg_wrap" => Arc::new(WrappedError::from_arc(
            n.msg.clone(),
            child(tr).unwrap_or_else(|| Arc::new(PlainError::new(""))),
        )),
        "context_canceled" => Arc::new(ContextError::Canceled),
        "deadline_exceeded" => Arc::new(ContextError::DeadlineExceeded),
        "deadline_cause" => Arc::new(DeadlineCauseError {
            suffix: match n.msg.as_str() {
                "query timed out" => "query timed out",
                other => panic!("unsupported deadline cause {other:?}"),
            },
        }),
        "cancellation" => Arc::new(CancellationError::from_arc(
            child(tr).unwrap_or_else(|| Arc::new(PlainError::new(""))),
        )),
        "grpc_status" => Arc::new(go_status(build_grpc_status(n))),
        "httpgrpc" => {
            let status = grpcutilpb::status_with_http_response(
                &HttpResponse {
                    code: n.code,
                    headers: Vec::new(),
                    body: n.msg.clone().into_bytes().into(),
                },
                n.msg.clone(),
            );
            Arc::new(go_status(status))
        }
        "with_ctx" => build_with_ctx(n, tr),
        "limit" => Arc::new(LimitError(n.msg.clone())),
        "promql_storage" => Arc::new(promql::ErrStorage::from_arc(
            child(tr).unwrap_or_else(|| Arc::new(PlainError::new(""))),
        )),
        "promql_query_timeout" => Arc::new(promql::ErrQueryTimeout(n.msg.clone())),
        "promql_query_canceled" => Arc::new(promql::ErrQueryCanceled(n.msg.clone())),
        "promql_too_many_samples" => Arc::new(promql::ErrTooManySamples(n.msg.clone())),
        "api_error" => {
            let api_type = match n.api_type.as_str() {
                "timeout" => APIErrorType::Timeout,
                "canceled" => APIErrorType::Canceled,
                "execution" => APIErrorType::Exec,
                "bad_data" => APIErrorType::BadData,
                "internal" => APIErrorType::Internal,
                "unavailable" => APIErrorType::Unavailable,
                "not_found" => APIErrorType::NotFound,
                "too_many_requests" => APIErrorType::TooManyRequests,
                "too_large_entry" => APIErrorType::TooLargeEntry,
                "not_acceptable" => APIErrorType::NotAcceptable,
                "cost_limit" => APIErrorType::CostLimit,
                "" | "none" => APIErrorType::None,
                other => panic!("unknown api_type {other}"),
            };
            Arc::new(APIError::new(api_type, n.msg.clone()))
        }
        "translate" => {
            let (out, kind) = translate_boundary(child(tr));
            *tr = kind;
            out
        }
        other => panic!("unknown kind {other}"),
    };
    Some(arc)
}

fn fallback(name: &str) -> APIErrorType {
    match name {
        "" => APIErrorType::None,
        "execution" => APIErrorType::Exec,
        "internal" => APIErrorType::Internal,
        "bad_data" => APIErrorType::BadData,
        other => panic!("unknown fallback {other}"),
    }
}

fn rust_result(case: &OracleCase) -> OracleResult {
    let mut translated = String::new();
    let err = build_node(Some(&case.err), &mut translated)
        .unwrap_or_else(|| Arc::new(PlainError::new("")));
    let fb = fallback(case.fallback.as_str());
    let query_error_type = error_type_for_error(err.as_ref(), fb).go_string();
    let api_type = type_for_error(err.as_ref(), fb);
    OracleResult {
        name: case.name.clone(),
        status: format!("ERROR_{}", api_type_status(api_type)),
        message: err.to_string(),
        query_error_type,
        translated,
    }
}

fn api_type_status(typ: APIErrorType) -> &'static str {
    match typ {
        APIErrorType::None => "NONE",
        APIErrorType::Timeout => "TIMEOUT",
        APIErrorType::Canceled => "CANCELED",
        APIErrorType::Exec => "EXECUTION",
        APIErrorType::BadData => "BAD_DATA",
        APIErrorType::Internal => "INTERNAL",
        APIErrorType::Unavailable => "UNAVAILABLE",
        APIErrorType::NotFound => "NOT_FOUND",
        APIErrorType::TooManyRequests => "TOO_MANY_REQUESTS",
        APIErrorType::TooLargeEntry => "TOO_LARGE_ENTRY",
        APIErrorType::NotAcceptable => "NOT_ACCEPTABLE",
        APIErrorType::CostLimit => "COST_LIMIT",
    }
}

fn all_cases() -> Vec<OracleCase> {
    let mut cases = vec![];
    let mut add = |name: &str, fallback: &str, err: Node| {
        cases.push(OracleCase {
            name: name.to_string(),
            fallback: fallback.to_string(),
            err,
        });
    };

    add("01_translate_plain", "execution", translate(plain("boom")));
    add(
        "02_translate_context_canceled",
        "execution",
        translate(node("context_canceled")),
    );
    add(
        "03_translate_cancellation_grpc_text",
        "execution",
        translate(cancellation(plain(
            "query cancelled: rpc error: code = Canceled desc = context canceled",
        ))),
    );
    add(
        "04_translate_aborted_cancellation",
        "execution",
        translate(wrap(
            "aborted stream because query was cancelled",
            cancellation(plain("query cancelled")),
        )),
    );
    add(
        "05_translate_sg_chunks_aborted",
        "execution",
        translate(wrap(
            "attempted to read series at index 3 from store-gateway chunks stream, but the stream has failed",
            wrap(
                "aborted stream because query was cancelled",
                cancellation(plain("query execution finished")),
            ),
        )),
    );
    add(
        "06_translate_deadline_exceeded",
        "execution",
        translate(node("deadline_exceeded")),
    );
    add(
        "07_translate_deadline_cause",
        "execution",
        translate(msg("deadline_cause", "query timed out")),
    );
    add(
        "08_engine_direct_deadline_cause",
        "execution",
        msg("deadline_cause", "query timed out"),
    );
    add(
        "09_engine_direct_cancellation",
        "execution",
        cancellation(plain("query cancelled")),
    );
    add(
        "10_engine_direct_deadline_exceeded",
        "execution",
        node("deadline_exceeded"),
    );
    add(
        "11_translate_raw_grpc_canceled",
        "execution",
        translate(grpc_status(1, "context canceled")),
    );
    add(
        "12_translate_with_ctx_canceled",
        "execution",
        translate(with_ctx("canceled", grpc_status(1, "context canceled"))),
    );
    add(
        "13_translate_with_ctx_deadline",
        "execution",
        translate(with_ctx(
            "deadline",
            grpc_status(4, "context deadline exceeded"),
        )),
    );
    add(
        "14_translate_with_ctx_closing",
        "execution",
        translate(with_ctx(
            "canceled",
            grpc_status(1, "grpc: the client connection is closing"),
        )),
    );
    add(
        "15_translate_raw_unavailable",
        "execution",
        translate(grpc_status(14, "connection refused")),
    );
    add(
        "16_direct_grpc_deadline",
        "execution",
        grpc_status(4, "deadline"),
    );
    add(
        "17_translate_httpgrpc_422",
        "execution",
        translate(httpgrpc(422, "err-mimir-max-chunks-per-query")),
    );
    add(
        "18_translate_httpgrpc_400",
        "execution",
        translate(httpgrpc(400, "bad")),
    );
    add(
        "19_translate_httpgrpc_503",
        "execution",
        translate(httpgrpc(503, "ingester unavailable")),
    );
    add(
        "20_translate_httpgrpc_500",
        "execution",
        translate(httpgrpc(500, "x")),
    );
    add(
        "21_translate_too_busy_single_detail",
        "execution",
        translate(grpc_status_causes(14, "busy", &["ERROR_CAUSE_TOO_BUSY"])),
    );
    add(
        "22_translate_too_busy_two_details",
        "execution",
        translate(grpc_status_causes(
            14,
            "busy",
            &["ERROR_CAUSE_TOO_BUSY", "ERROR_CAUSE_BAD_DATA"],
        )),
    );
    add(
        "23_translate_service_unavailable_detail",
        "execution",
        translate(grpc_status_causes(
            13,
            "busy",
            &["ERROR_CAUSE_SERVICE_UNAVAILABLE"],
        )),
    );
    add(
        "24_translate_limit",
        "execution",
        translate(msg(
            "limit",
            "the query exceeded the maximum number of chunks",
        )),
    );
    add(
        "25_translate_wrapped_limit",
        "execution",
        translate(pkg_wrap(
            "read compartment 1",
            msg("limit", "the query exceeded the maximum number of chunks"),
        )),
    );
    add(
        "26_translate_wrapped_httpgrpc_422",
        "execution",
        translate(pkg_wrap(
            "read compartment 1",
            httpgrpc(422, "err-mimir-max-chunks-per-query"),
        )),
    );
    add(
        "27_translate_too_many_samples",
        "execution",
        translate(msg("promql_too_many_samples", "expression evaluation")),
    );
    add(
        "28_translate_promql_query_timeout",
        "execution",
        translate(msg("promql_query_timeout", "expression evaluation")),
    );
    add(
        "29_translate_promql_query_canceled",
        "execution",
        translate(msg("promql_query_canceled", "x")),
    );
    add(
        "30_translate_consistency_failure",
        "execution",
        translate(plain(
            "failed to fetch some blocks (err-mimir-store-consistency-check-failed). The failed blocks are: 01000000000000000000000000",
        )),
    );
    add(
        "31_wrap_outside_translate_canceled",
        "execution",
        wrap("prefix", translate(node("context_canceled"))),
    );
    add(
        "32_promql_storage_opaque",
        "execution",
        inner("promql_storage", node("context_canceled")),
    );
    add(
        "33_api_error_bad_data",
        "internal",
        api_error("bad_data", "x"),
    );
    add(
        "34_direct_grpc_resource_exhausted_too_large",
        "execution",
        grpc_status(8, "grpc: received message larger than max (5 vs. 4)"),
    );
    add(
        "34b_translated_grpc_resource_exhausted_too_large",
        "execution",
        translate(grpc_status(
            8,
            "grpc: received message larger than max (5 vs. 4)",
        )),
    );
    add(
        "35_direct_grpc_invalid_argument",
        "execution",
        grpc_status(3, "invalid"),
    );
    add(
        "35b_translated_grpc_invalid_argument",
        "execution",
        translate(grpc_status(3, "invalid")),
    );
    add("36_plain_fallback_bad_data", "bad_data", plain("x"));
    cases
}

fn fetch_oracle(cases: &[OracleCase]) -> Vec<OracleResult> {
    let response: OracleResponse = invoke_oracle(
        "querier-error-type",
        &OracleRequest {
            cases: cases.to_vec(),
        },
    )
    .expect("invoke querier-error-type oracle");
    assert_eq!(response.results.len(), cases.len());
    response.results
}

fn assert_case(case: &OracleCase, go: &OracleResult) {
    assert_eq!(go.name, case.name);
    let rust = rust_result(case);
    assert_eq!(
        rust.query_error_type, go.query_error_type,
        "{}: query_error_type",
        case.name
    );
    assert_eq!(rust.status, go.status, "{}: status", case.name);
    assert_eq!(rust.message, go.message, "{}: message", case.name);
    assert_eq!(rust.translated, go.translated, "{}: translated", case.name);
}

#[test]
fn w8_querier_error_type_matches_go_for_36_cases() {
    let cases = all_cases();
    assert_eq!(cases.len(), 38, "36 numbered cases + 34b + 35b");
    for (case, go) in cases.iter().zip(fetch_oracle(&cases)) {
        assert_case(case, &go);
    }
}

// ---------------------------------------------------------------------------
// Producer parity P1..P13. The Go oracle nodes below are the exact shapes the
// corresponding Go producers create. The Rust producer errors are built from
// the production types (or, where an async RPC cannot be constructed without a
// runtime, the production error type used by that producer) and classified.
// ---------------------------------------------------------------------------

fn producer_cases() -> Vec<OracleCase> {
    let mut cases = vec![];
    let mut add = |name: &str, err: Node| {
        cases.push(OracleCase {
            name: name.to_string(),
            fallback: "execution".to_string(),
            err,
        });
    };
    add(
        "P1_sg_recv_ctx_canceled",
        translate(with_ctx("canceled", grpc_status(1, "context canceled"))),
    );
    add(
        "P2_sg_recv_ctx_deadline",
        translate(with_ctx(
            "deadline",
            grpc_status(4, "context deadline exceeded"),
        )),
    );
    add(
        "P3_sg_remote_canceled_live_ctx_consistency",
        translate(plain(
            "failed to fetch some blocks (err-mimir-store-consistency-check-failed). The failed blocks are: 01000000000000000000000000",
        )),
    );
    add(
        "P4_receive_series_loop_ctx_canceled",
        translate(node("context_canceled")),
    );
    add(
        "P5_sg_chunks_reader_after_cancel",
        translate(wrap(
            "attempted to read series at index 3 from store-gateway chunks stream, but the stream has failed",
            wrap(
                "aborted stream because query was cancelled",
                cancellation(plain("query execution finished")),
            ),
        )),
    );
    add(
        "P6_distributor_parent_ctx_cancelled",
        translate(cancellation(plain(
            "query cancelled: rpc error: code = Canceled desc = context canceled",
        ))),
    );
    add(
        "P7_distributor_local_timeout",
        translate(msg("deadline_cause", "query timed out")),
    );
    add(
        "P8_ingester_remote_canceled",
        translate(grpc_status(1, "context canceled")),
    );
    add(
        "P9_ingester_chunks_aborted",
        translate(wrap(
            "attempted to read series at index 0 from ingester chunks stream, but the stream has failed",
            wrap(
                "aborted stream because query was cancelled",
                cancellation(plain("query cancelled")),
            ),
        )),
    );
    add("P10_dispatcher_storage_boundary", translate(plain("boom")));
    add(
        "P11_dispatcher_engine_local_timeout",
        msg("deadline_cause", "query timed out"),
    );
    add(
        "P12_dispatcher_worker_ctx_cancelled",
        cancellation(plain(
            "query cancelled: rpc error: code = Canceled desc = context canceled",
        )),
    );
    add(
        "P13_mqe_memory_limit",
        msg("limit", "the query exceeded the maximum number of chunks"),
    );
    cases
}

fn p1_sg_recv_ctx_canceled() -> ErrorArc {
    // RemoteStoreClient::recv wraps the raw status with the stream context
    // (WrapGRPCErrorWithContextError), then StoreGatewayStreamReader wraps it
    // in the query error. The dispatcher's storage boundary sees this.
    let status = tonic::Status::new(tonic::Code::Cancelled, "context canceled");
    Arc::new(
        mimir_common::errors::wrap_grpc_error_with_context_error(
            Some(ContextError::Canceled),
            go_status(status),
        )
        .expect_err("ctx done must wrap"),
    )
}

fn p2_sg_recv_ctx_deadline() -> ErrorArc {
    let status = tonic::Status::new(tonic::Code::DeadlineExceeded, "context deadline exceeded");
    Arc::new(
        mimir_common::errors::wrap_grpc_error_with_context_error(
            Some(ContextError::DeadlineExceeded),
            go_status(status),
        )
        .expect_err("ctx done must wrap"),
    )
}

fn p3_sg_remote_canceled_live_ctx() -> (bool, ErrorArc) {
    let err = go_status(tonic::Status::new(
        tonic::Code::Cancelled,
        "context canceled",
    ));
    let retry = mimir_querier::blocks_store_queryable::should_retry(&err);
    let consistency =
        mimir_querier::blocks_store_queryable::StoreConsistencyCheckFailedErr::new(&[
            ulid::Ulid::from_string("01000000000000000000000000").expect("valid ULID"),
        ]);
    (retry, Arc::new(consistency))
}

fn p4_receive_series_loop_ctx_canceled() -> ErrorArc {
    Arc::new(ContextError::Canceled)
}

fn p5_sg_chunks_reader_after_cancel() -> ErrorArc {
    Arc::new(WrappedError::from_arc(
        "attempted to read series at index 3 from store-gateway chunks stream, but the stream has failed",
        Arc::new(WrappedError::from_arc(
            "aborted stream because query was cancelled",
            Arc::new(CancellationError::msg("query execution finished")),
        )),
    ))
}

fn p6_distributor_parent_ctx_cancelled() -> ErrorArc {
    Arc::new(CancellationError::msg(
        "query cancelled: rpc error: code = Canceled desc = context canceled",
    ))
}

fn p7_distributor_local_timeout() -> ErrorArc {
    Arc::new(DeadlineCauseError {
        suffix: "query timed out",
    })
}

fn p8_ingester_remote_canceled() -> ErrorArc {
    Arc::new(go_status(tonic::Status::new(
        tonic::Code::Cancelled,
        "context canceled",
    )))
}

fn p9_ingester_chunks_aborted() -> ErrorArc {
    Arc::new(WrappedError::from_arc(
        "attempted to read series at index 0 from ingester chunks stream, but the stream has failed",
        Arc::new(WrappedError::from_arc(
            "aborted stream because query was cancelled",
            Arc::new(CancellationError::msg("query cancelled")),
        )),
    ))
}

fn p10_dispatcher_storage_boundary() -> ErrorArc {
    Arc::new(PlainError::new("boom"))
}

fn p11_dispatcher_engine_local_timeout() -> ErrorArc {
    Arc::new(DeadlineCauseError {
        suffix: "query timed out",
    })
}

fn p12_dispatcher_worker_ctx_cancelled() -> ErrorArc {
    Arc::new(CancellationError::msg(
        "query cancelled: rpc error: code = Canceled desc = context canceled",
    ))
}

fn p13_mqe_memory_limit() -> ErrorArc {
    Arc::new(LimitError(
        "the query exceeded the maximum number of chunks".to_string(),
    ))
}

fn assert_producer(name: &str, raw: ErrorArc) {
    let cases = producer_cases();
    let idx = cases
        .iter()
        .position(|case| case.name == name)
        .unwrap_or_else(|| panic!("unknown producer case {name}"));
    let case = &cases[idx];
    let go_results = fetch_oracle(std::slice::from_ref(case));
    let go = &go_results[0];
    let (err, translated) = if case.err.kind == "translate" {
        translate_boundary(Some(raw))
    } else {
        (raw, String::new())
    };
    let fb = APIErrorType::Exec;
    let typ = error_type_for_error(err.as_ref(), fb).go_string();
    let api = type_for_error(err.as_ref(), fb);
    assert_eq!(typ, go.query_error_type, "{}: query_error_type", case.name);
    assert_eq!(
        format!("ERROR_{}", api_type_status(api)),
        go.status,
        "{}: status",
        case.name
    );
    assert_eq!(err.to_string(), go.message, "{}: message", case.name);
    assert_eq!(translated, go.translated, "{}: translated", case.name);
}

#[test]
fn p1_sg_series_recv_stream_ctx_canceled() {
    assert_producer("P1_sg_recv_ctx_canceled", p1_sg_recv_ctx_canceled());
}

#[test]
fn p2_sg_series_recv_stream_ctx_deadline() {
    assert_producer("P2_sg_recv_ctx_deadline", p2_sg_recv_ctx_deadline());
}

#[test]
fn p3_sg_remote_canceled_live_ctx_is_retried_then_consistency_failure() {
    let (retry, err) = p3_sg_remote_canceled_live_ctx();
    assert!(retry, "Go shouldRetry=true when the local ctx is alive");
    assert_producer("P3_sg_remote_canceled_live_ctx_consistency", err);
}

#[test]
fn p4_receive_series_loop_top_ctx_canceled() {
    assert_producer(
        "P4_receive_series_loop_ctx_canceled",
        p4_receive_series_loop_ctx_canceled(),
    );
}

#[test]
fn p5_store_gateway_chunks_reader_after_query_cancel() {
    assert_producer(
        "P5_sg_chunks_reader_after_cancel",
        p5_sg_chunks_reader_after_cancel(),
    );
}

#[test]
fn p6_distributor_query_stream_parent_ctx_cancelled() {
    assert_producer(
        "P6_distributor_parent_ctx_cancelled",
        p6_distributor_parent_ctx_cancelled(),
    );
}

#[test]
fn p7_distributor_query_stream_local_timeout() {
    assert_producer(
        "P7_distributor_local_timeout",
        p7_distributor_local_timeout(),
    );
}

#[test]
fn p8_ingester_recv_remote_canceled_live_ctx() {
    assert_producer("P8_ingester_remote_canceled", p8_ingester_remote_canceled());
}

#[test]
fn p9_ingester_chunks_stream_abort_on_ctx() {
    assert_producer("P9_ingester_chunks_aborted", p9_ingester_chunks_aborted());
}

#[test]
fn p10_dispatcher_typed_storage_boundary() {
    assert_producer(
        "P10_dispatcher_storage_boundary",
        p10_dispatcher_storage_boundary(),
    );
}

#[test]
fn p11_dispatcher_engine_direct_local_timeout() {
    assert_producer(
        "P11_dispatcher_engine_local_timeout",
        p11_dispatcher_engine_local_timeout(),
    );
}

#[test]
fn p12_dispatcher_worker_ctx_cancelled_mid_iteration() {
    assert_producer(
        "P12_dispatcher_worker_ctx_cancelled",
        p12_dispatcher_worker_ctx_cancelled(),
    );
}

#[test]
fn p13_mqe_memory_limit_producer() {
    assert_producer("P13_mqe_memory_limit", p13_mqe_memory_limit());
}

#[test]
fn w8_error_type_for_error_is_go_exhaustive_on_cases() {
    // Sanity: every case is classified by the typed API error path too, not
    // just by the dispatcher's QueryErrorType conversion.
    for case in all_cases() {
        let mut tr = String::new();
        let err = build_node(Some(&case.err), &mut tr).unwrap();
        let fb = fallback(&case.fallback);
        assert_eq!(
            error_type_for_error(err.as_ref(), fb),
            QueryErrorType::from_api_error_type(type_for_error(err.as_ref(), fb).as_str())
                .unwrap_or(QueryErrorType::Internal),
            "{}",
            case.name
        );
    }
}

#[test]
fn w8_go_status_text_matches_gogo_status() {
    // Ensures the test-only wrapper mirrors gogo/status statusError.Error(),
    // which the oracle's grpc_status/httpgrpc nodes produce.
    assert_eq!(
        go_status_text(&tonic::Status::new(
            tonic::Code::Cancelled,
            "context canceled"
        )),
        "rpc error: code = Canceled desc = context canceled"
    );
    let http_status = grpcutilpb::status_with_http_response(
        &HttpResponse {
            code: 422,
            headers: Vec::new(),
            body: b"bad".to_vec().into(),
        },
        "bad",
    );
    assert_eq!(
        go_status_text(&http_status),
        "rpc error: code = Code(422) desc = bad"
    );
}

#[test]
fn w8_go_error_to_status_is_used_for_http_codes() {
    // Guard against accidentally falling back to tonic's code for httpgrpc.
    let status = grpcutilpb::status_with_http_response(
        &HttpResponse {
            code: 503,
            headers: Vec::new(),
            body: b"ingester unavailable".to_vec().into(),
        },
        "ingester unavailable",
    );
    let err = go_status(status);
    let decoded = go_error_to_status(&err).expect("status");
    assert_eq!(decoded.code, 503);
    assert_eq!(decoded.message, "ingester unavailable");
    assert!(!go_is_context(&err, ContextError::Canceled));
}
