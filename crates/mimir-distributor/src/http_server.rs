//! Distributor HTTP handler wiring.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/http_server.go.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use mimir_proto::cortexpb::WriteRequest;

use crate::distributor::Distributor;
use crate::push::{PushLimits, PushMetrics, RetryConfig};

#[derive(Clone)]
pub struct HttpPushHandler {
    pub distributor: Arc<Distributor>,
    pub metrics: Arc<PushMetrics>,
    pub retry: RetryConfig,
}

impl HttpPushHandler {
    pub async fn push(&self, req: Request<Body>) -> Response {
        let (parts, body) = req.into_parts();
        let body = match axum::body::to_bytes(body, usize::MAX).await {
            Ok(body) => body,
            Err(err) => {
                return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
            }
        };
        let user_id = mimir_common::tenant::extract_org_id_from_http_headers(&parts.headers)
            .unwrap_or_default();
        let write_request = match decode_write_request(&parts.headers, &body) {
            Ok(request) => request,
            Err(response) => return *response,
        };
        match self.distributor.push_request(&user_id, write_request).await {
            Ok(_stats) => {
                let mut response = (StatusCode::OK, "").into_response();
                crate::push::add_success_headers(response.headers_mut(), None);
                response
            }
            Err(err) => {
                let mut response = (
                    StatusCode::from_u16(crate::push::to_http_status(&err))
                        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                    err.to_string(),
                )
                    .into_response();
                crate::push::add_error_headers(
                    response.headers_mut(),
                    &err,
                    None,
                    crate::push::to_http_status(&err),
                    &self.retry,
                );
                response
            }
        }
    }
}

pub type DecodeWriteRequestResult = Result<WriteRequest, Box<Response>>;

pub fn decode_write_request(headers: &HeaderMap, body: &[u8]) -> DecodeWriteRequestResult {
    let content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let is_rw2 = content_type.contains("2.0.0") || content_type.contains("protobuf");
    let mut req = mimir_proto::timeseries::PreallocWriteRequest {
        unmarshal_from_rw2: is_rw2,
        ..Default::default()
    };
    req.unmarshal(body)
        .map(|()| req.write_request)
        .map_err(|err| Box::new((StatusCode::BAD_REQUEST, err.to_string()).into_response()))
}

pub fn router(handler: HttpPushHandler) -> Router {
    Router::new()
        .route(
            "/api/v1/push",
            post(
                move |State(handler): State<HttpPushHandler>,
                      headers: HeaderMap,
                      body: axum::body::Bytes| {
                    let handler = handler.clone();
                    async move {
                        let mut request = match Request::builder().body(Body::from(body)) {
                            Ok(request) => request,
                            Err(err) => {
                                return (StatusCode::BAD_REQUEST, err.to_string()).into_response()
                            }
                        };
                        *request.headers_mut() = headers;
                        handler.push(request).await
                    }
                },
            ),
        )
        .route("/distributor/health", get(|| async { "healthy" }))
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
