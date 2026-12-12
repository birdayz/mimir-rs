//! Distributor HTTP handler wiring.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/http_server.go.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, Request, StatusCode};
use http_body_util::{BodyExt as _, LengthLimitError, Limited};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use mimir_proto::cortexpb::WriteRequest;

use crate::distributor::Distributor;
use crate::errors::DistributorMaxWriteMessageSizeError;
use crate::push::{PushLimits, PushMetrics, RetryConfig};

pub const DEFAULT_MAX_REQUEST_SIZE: usize = 100 * 1024 * 1024;

#[derive(Clone)]
pub struct HttpPushHandler {
    pub distributor: Arc<Distributor>,
    pub metrics: Arc<PushMetrics>,
    pub retry: RetryConfig,
    pub max_request_size: usize,
    pub allow_skip_label_name_validation: bool,
    pub allow_skip_label_count_validation: bool,
}

impl HttpPushHandler {
    pub async fn push(&self, req: Request<Body>) -> Response {
        let (parts, body) = req.into_parts();
        // Go decides RW2 from the Content-Type before reading the body, and
        // always reports the written counts for RW2, so every pre-admission
        // rejection (size, Snappy, protobuf, in-flight) carries explicit zeros.
        let is_rw2 = is_remote_write_2(&parts.headers).unwrap_or(false);
        let rejected = |mut response: Response| {
            if is_rw2 {
                add_write_response_stats(&mut response, &Default::default());
            }
            response
        };
        let body = match Limited::new(body, self.max_request_size.saturating_add(1))
            .collect()
            .await
        {
            Ok(body) => body.to_bytes(),
            Err(err) if err.downcast_ref::<LengthLimitError>().is_some() => {
                return rejected(request_too_large(
                    self.max_request_size.saturating_add(1),
                    self.max_request_size,
                ));
            }
            Err(err) => {
                return rejected((StatusCode::BAD_REQUEST, err.to_string()).into_response())
            }
        };
        let user_id = mimir_common::tenant::extract_org_id_from_http_headers(&parts.headers)
            .unwrap_or_default();
        let mut write_request =
            match decode_write_request_with_limit(&parts.headers, &body, self.max_request_size) {
                Ok(request) => request,
                Err(response) => return rejected(*response),
            };
        let skip_label_name = self.allow_skip_label_name_validation
            && write_request.skip_label_validation
            && header_str(&parts.headers, crate::push::SKIP_LABEL_NAME_VALIDATION_HEADER)
                == Some("true");
        let skip_label_count = self.allow_skip_label_count_validation
            && write_request.skip_label_count_validation
            && header_str(&parts.headers, crate::push::SKIP_LABEL_COUNT_VALIDATION_HEADER)
                == Some("true");
        write_request.skip_label_validation = skip_label_name;
        write_request.skip_label_count_validation = skip_label_count;
        let (result, state) = self
            .distributor
            .push_request_with_state(&user_id, write_request)
            .await;
        let response_stats = if is_rw2 {
            Some(state.write_response_stats.unwrap_or_default())
        } else {
            None
        };
        let mut response = match &result {
            Ok(_) => (StatusCode::OK, String::new()).into_response(),
            Err(err) => (
                StatusCode::from_u16(crate::push::to_http_status(err))
                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                err.to_string(),
            )
                .into_response(),
        };
        // RW2 reports the samples/histograms/exemplars received in the
        // request once it passes admission, regardless of whether the push
        // succeeds. Decode failures and pre-admission rejections stay at zero.
        if let Some(stats) = response_stats {
            add_write_response_stats(&mut response, &stats);
        }
        match result {
            Ok(_) => {
                crate::push::add_success_headers(response.headers_mut(), None);
            }
            Err(err) => {
                crate::push::add_error_headers(
                    response.headers_mut(),
                    &err,
                    None,
                    crate::push::to_http_status(&err),
                    &self.retry,
                );
            }
        }
        response
    }
}

/// Go `addWriteResponseStats`.
fn add_write_response_stats(
    response: &mut Response,
    stats: &crate::push::WriteResponseStats,
) {
    for (name, value) in [
        (crate::push::RW20_WRITTEN_SAMPLES_HEADER, stats.samples),
        (crate::push::RW20_WRITTEN_HISTOGRAMS_HEADER, stats.histograms),
        (crate::push::RW20_WRITTEN_EXEMPLARS_HEADER, stats.exemplars),
    ] {
        if let Ok(value) = value.to_string().parse() {
            response
                .headers_mut()
                .insert(axum::http::HeaderName::from_static(name), value);
        }
    }
}

fn bad_request(message: impl Into<String>) -> Box<Response> {
    Box::new((StatusCode::BAD_REQUEST, message.into()).into_response())
}

fn request_too_large(compressed: usize, limit: usize) -> Response {
    (
        StatusCode::BAD_REQUEST,
        DistributorMaxWriteMessageSizeError {
            compressed,
            actual: 0,
            limit,
        }
        .to_string(),
    )
        .into_response()
}

pub type DecodeWriteRequestResult = Result<WriteRequest, Box<Response>>;

pub fn is_remote_write_2(headers: &HeaderMap) -> Result<bool, String> {
    let content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if content_type.is_empty() {
        return Ok(false);
    }
    let mut parts = content_type.split(';');
    if parts.next() != Some("application/x-protobuf") {
        return Ok(false);
    }
    for parameter in parts {
        let pair: Vec<&str> = parameter.trim().split('=').collect();
        if pair.len() != 2 {
            return Err(format!(
                "as per https://www.rfc-editor.org/rfc/rfc9110#parameter expected parameters to be key-values, got {} in {content_type} content-type",
                parameter.trim()
            ));
        }
        if pair[0] == "proto" {
            return match pair[1] {
                "prometheus.WriteRequest" => Ok(false),
                "io.prometheus.write.v2.Request" => Ok(true),
                _ => Err(format!(
                    "got {content_type} content type; expected prometheus.WriteRequest or io.prometheus.write.v2.Request"
                )),
            };
        }
    }
    Ok(false)
}

fn decode_snappy(body: &[u8], max_request_size: usize) -> Result<Vec<u8>, Box<Response>> {
    if body.len() > max_request_size {
        let err = DistributorMaxWriteMessageSizeError {
            compressed: body.len(),
            actual: 0,
            limit: max_request_size,
        };
        return Err(Box::new(
            (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
        ));
    }
    let decoded_len = snap::raw::decompress_len(body)
        .map_err(|err| bad_request(format!("getting snappy decoded length: {err}")))?;
    if decoded_len > max_request_size {
        return Err(Box::new(
            (
                StatusCode::BAD_REQUEST,
                DistributorMaxWriteMessageSizeError {
                    compressed: 0,
                    actual: decoded_len,
                    limit: max_request_size,
                }
                .to_string(),
            )
                .into_response(),
        ));
    }
    let decoded = snap::raw::Decoder::new()
        .decompress_vec(body)
        .map_err(|err| bad_request(format!("decompress snappy: {err}")))?;
    if decoded.len() > max_request_size {
        return Err(Box::new(
            (
                StatusCode::BAD_REQUEST,
                DistributorMaxWriteMessageSizeError {
                    compressed: 0,
                    actual: decoded.len(),
                    limit: max_request_size,
                }
                .to_string(),
            )
                .into_response(),
        ));
    }
    Ok(decoded)
}

pub fn decode_write_request(headers: &HeaderMap, body: &[u8]) -> DecodeWriteRequestResult {
    decode_write_request_with_limit(headers, body, DEFAULT_MAX_REQUEST_SIZE)
}

pub fn decode_write_request_with_limit(
    headers: &HeaderMap,
    body: &[u8],
    max_request_size: usize,
) -> DecodeWriteRequestResult {
    let is_rw2 = is_remote_write_2(headers).map_err(bad_request)?;
    if let Some(encoding) = headers.get(axum::http::header::CONTENT_ENCODING) {
        let encoding = encoding
            .to_str()
            .map_err(|_| bad_request("invalid Content-Encoding header"))?;
        if !encoding.is_empty() && !encoding.eq_ignore_ascii_case("snappy") {
            return Err(bad_request(format!(
                "unsupported content encoding: {encoding}"
            )));
        }
    }
    let body = decode_snappy(body, max_request_size)?;
    let mut req = mimir_proto::timeseries::PreallocWriteRequest {
        unmarshal_from_rw2: is_rw2,
        ..Default::default()
    };
    req.unmarshal(&body)
        .map(|()| req.write_request)
        .map_err(|err| bad_request(err.to_string()))
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

pub fn router(handler: HttpPushHandler) -> Router {
    Router::new()
        .route(
            "/api/v1/push",
            post(
                move |State(handler): State<HttpPushHandler>, request: Request<Body>| {
                    let handler = handler.clone();
                    async move { handler.push(request).await }
                },
            ),
        )
        .route("/distributor/health", get(|| async { "healthy" }))
        .layer(DefaultBodyLimit::disable())
        .with_state(handler)
}

pub async fn handle_push(distributor: &Distributor, request: WriteRequest) -> Result<(), String> {
    distributor
        .push_request("", request)
        .await
        .map(|_| ())
        .map_err(|err| err.to_string())
}

pub fn push_limits(limits: &dyn PushLimits, tenant: &str) -> i64 {
    limits.max_global_exemplars_per_user(tenant)
}
