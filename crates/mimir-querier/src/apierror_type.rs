//! Ported from github.com/grafana/mimir/pkg/api/error/error.go (TypeForError).

use std::error::Error as StdError;

use mimir_common::errors::{
    go_children, go_error_to_status, go_find, go_is_context, promql, ContextError,
};
use mimir_frontend::querymiddleware::{APIError, APIErrorType};
use mimir_proto::cortexpb::QueryErrorType;
use tonic::Code;

fn type_for_code(err: &(dyn StdError + 'static), code: i32, fb: APIErrorType) -> APIErrorType {
    match Code::from(code) {
        Code::Cancelled => APIErrorType::Canceled,
        Code::Internal => APIErrorType::Internal,
        Code::DeadlineExceeded => APIErrorType::Timeout,
        Code::Unavailable => APIErrorType::Unavailable,
        Code::NotFound => APIErrorType::NotFound,
        Code::InvalidArgument => APIErrorType::BadData,
        Code::ResourceExhausted => {
            if err.to_string().contains("message larger than max") {
                APIErrorType::TooLargeEntry
            } else {
                fb
            }
        }
        _ => fb,
    }
}

/// Go `apierror.TypeForError`. First match wins; walks Go's `errors.Is/As` graph.
pub fn type_for_error(
    err: &(dyn StdError + 'static),
    fb: APIErrorType,
) -> APIErrorType {
    if let Some(api_err) = go_find::<APIError>(err) {
        return api_err.error_type;
    }
    if go_is_context(err, ContextError::Canceled) {
        return APIErrorType::Canceled;
    }
    if go_is_context(err, ContextError::DeadlineExceeded) {
        return APIErrorType::Timeout;
    }
    if go_find::<promql::ErrQueryCanceled>(err).is_some()
        || go_find::<mimir_promql::engine::EngineError>(err)
            .is_some_and(|e| matches!(e, mimir_promql::engine::EngineError::QueryCanceled))
    {
        return APIErrorType::Canceled;
    }
    if go_find::<promql::ErrQueryTimeout>(err).is_some()
        || go_find::<mimir_promql::engine::EngineError>(err)
            .is_some_and(|e| matches!(e, mimir_promql::engine::EngineError::QueryTimeout))
    {
        return APIErrorType::Timeout;
    }
    if go_find::<promql::ErrStorage>(err).is_some()
        || go_find::<mimir_promql::engine::EngineError>(err)
            .is_some_and(|e| matches!(e, mimir_promql::engine::EngineError::Storage(_)))
    {
        return APIErrorType::Internal;
    }
    if let Some(status) = go_error_to_status(err) {
        return type_for_code(err, status.code, fb);
    }
    let _ = go_children;
    fb
}

/// Go `errorTypeForError` (dispatcher.go:201-212). Unknown API types become internal.
pub fn error_type_for_error(
    err: &(dyn StdError + 'static),
    fb: APIErrorType,
) -> QueryErrorType {
    QueryErrorType::from_api_error_type(type_for_error(err, fb).as_str())
        .unwrap_or(QueryErrorType::Internal)
}
