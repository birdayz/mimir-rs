//! HTTP API error types, retryability classification, and Prometheus/gRPC error translation.
//!
//! Ported from github.com/grafana/mimir/pkg/api/error/error.go

use std::error::Error as StdError;
use std::fmt;

use mimir_common::errors::go_find;
pub use mimir_common::errors::promql::{
    ErrQueryCanceled as PromqlErrQueryCanceled, ErrQueryTimeout as PromqlErrQueryTimeout,
    ErrStorage as PromqlErrStorage,
};
use mimir_frontend::querymiddleware::APIErrorType;
use mimir_proto::httpgrpcpb::{Header as HttpGrpcHeader, HttpResponse};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorType {
    None,
    Timeout,
    Canceled,
    Exec,
    BadData,
    Internal,
    Unavailable,
    NotFound,
    TooManyRequests,
    TooLargeEntry,
    NotAcceptable,
    CostLimit,
}

impl ErrorType {
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorType::None => "",
            ErrorType::Timeout => "timeout",
            ErrorType::Canceled => "canceled",
            ErrorType::Exec => "execution",
            ErrorType::BadData => "bad_data",
            ErrorType::Internal => "internal",
            ErrorType::Unavailable => "unavailable",
            ErrorType::NotFound => "not_found",
            ErrorType::TooManyRequests => "too_many_requests",
            ErrorType::TooLargeEntry => "too_large_entry",
            ErrorType::NotAcceptable => "not_acceptable",
            ErrorType::CostLimit => "cost_limit",
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            "" => ErrorType::None,
            "timeout" => ErrorType::Timeout,
            "canceled" => ErrorType::Canceled,
            "execution" => ErrorType::Exec,
            "bad_data" => ErrorType::BadData,
            "internal" => ErrorType::Internal,
            "unavailable" => ErrorType::Unavailable,
            "not_found" => ErrorType::NotFound,
            "too_many_requests" => ErrorType::TooManyRequests,
            "too_large_entry" => ErrorType::TooLargeEntry,
            "not_acceptable" => ErrorType::NotAcceptable,
            "cost_limit" => ErrorType::CostLimit,
            _ => ErrorType::None,
        }
    }
}

impl fmt::Display for ErrorType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    pub typ: ErrorType,
    pub message: String,
}

impl ApiError {
    pub fn new(typ: ErrorType, msg: impl Into<String>) -> Self {
        Self {
            typ,
            message: msg.into(),
        }
    }

    pub fn status_code(&self) -> u16 {
        match self.typ {
            ErrorType::BadData => 400,
            ErrorType::Exec | ErrorType::CostLimit => 422,
            ErrorType::Canceled => 499,
            ErrorType::Timeout => 503,
            ErrorType::Internal => 500,
            ErrorType::NotFound => 404,
            ErrorType::TooManyRequests => 429,
            ErrorType::TooLargeEntry => 413,
            ErrorType::NotAcceptable => 406,
            ErrorType::Unavailable => 503,
            ErrorType::None => 500,
        }
    }

    pub fn encode_json(&self) -> Result<Vec<u8>, serde_json::Error> {
        #[derive(Serialize)]
        struct JsonErr<'a> {
            status: &'static str,
            #[serde(rename = "errorType", skip_serializing_if = "str::is_empty")]
            error_type: &'a str,
            #[serde(skip_serializing_if = "str::is_empty")]
            error: &'a str,
        }
        serde_json::to_vec(&JsonErr {
            status: "error",
            error_type: self.typ.as_str(),
            error: &self.message,
        })
    }

    pub fn add_details(mut self, details: &str) -> Self {
        self.message = format!("{details}: {}", self.message);
        self
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl StdError for ApiError {}

pub fn is_api_error(err: &(dyn StdError + 'static)) -> bool {
    go_find::<ApiError>(err).is_some()
}

pub fn http_response_from_error(err: &(dyn StdError + 'static)) -> Option<HttpResponse> {
    let api_err = go_find::<ApiError>(err)?;
    let body = api_err.encode_json().ok()?;
    Some(HttpResponse {
        code: i32::from(api_err.status_code()),
        body: body.into(),
        headers: vec![HttpGrpcHeader {
            key: "Content-Type".to_string(),
            values: vec!["application/json".to_string()],
        }],
    })
}

pub fn is_retryable_api_error(err: &(dyn StdError + 'static)) -> bool {
    let Some(api_err) = go_find::<ApiError>(err) else {
        return true;
    };
    is_retryable_api_error_type(api_err.typ)
}

pub fn is_retryable_api_error_type(typ: ErrorType) -> bool {
    typ == ErrorType::Internal
}

fn to_api_error_type(typ: ErrorType) -> APIErrorType {
    match typ {
        ErrorType::None => APIErrorType::None,
        ErrorType::Timeout => APIErrorType::Timeout,
        ErrorType::Canceled => APIErrorType::Canceled,
        ErrorType::Exec => APIErrorType::Exec,
        ErrorType::BadData => APIErrorType::BadData,
        ErrorType::Internal => APIErrorType::Internal,
        ErrorType::Unavailable => APIErrorType::Unavailable,
        ErrorType::NotFound => APIErrorType::NotFound,
        ErrorType::TooManyRequests => APIErrorType::TooManyRequests,
        ErrorType::TooLargeEntry => APIErrorType::TooLargeEntry,
        ErrorType::NotAcceptable => APIErrorType::NotAcceptable,
        ErrorType::CostLimit => APIErrorType::CostLimit,
    }
}

fn from_api_error_type(typ: APIErrorType) -> ErrorType {
    match typ {
        APIErrorType::None => ErrorType::None,
        APIErrorType::Timeout => ErrorType::Timeout,
        APIErrorType::Canceled => ErrorType::Canceled,
        APIErrorType::Exec => ErrorType::Exec,
        APIErrorType::BadData => ErrorType::BadData,
        APIErrorType::Internal => ErrorType::Internal,
        APIErrorType::Unavailable => ErrorType::Unavailable,
        APIErrorType::NotFound => ErrorType::NotFound,
        APIErrorType::TooManyRequests => ErrorType::TooManyRequests,
        APIErrorType::TooLargeEntry => ErrorType::TooLargeEntry,
        APIErrorType::NotAcceptable => ErrorType::NotAcceptable,
        APIErrorType::CostLimit => ErrorType::CostLimit,
    }
}

pub fn type_for_error(err: &(dyn StdError + 'static), fallback: ErrorType) -> ErrorType {
    if let Some(api_err) = go_find::<ApiError>(err) {
        return api_err.typ;
    }
    from_api_error_type(mimir_querier::apierror_type::type_for_error(
        err,
        to_api_error_type(fallback),
    ))
}
