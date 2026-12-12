//! Ported from github.com/grafana/mimir/tools/querytee/proxy_endpoint.go

use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use http::header::CONTENT_TYPE;
use http::{HeaderMap, Request, StatusCode};
use mimir_common::logging::{LogLevel, Logger};
use rand::Rng;

use crate::backend::{BackendResponse, SharedBackend};
use crate::comparator::ModelTime;
use crate::config::{
    ComparisonResult, ProxyMetrics, RequestTransformer, ResponsesComparator, Route,
};

pub trait QueryRequestDecoder: Send + Sync {
    fn decode_min_time(&self, req: &Request<Bytes>) -> Option<ModelTime>;
}

#[derive(Clone)]
pub struct CodecQueryDecoder {
    pub lookback_delta: Duration,
    pub now: std::sync::Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}

impl Default for CodecQueryDecoder {
    fn default() -> Self {
        Self {
            lookback_delta: Duration::from_secs(300),
            now: std::sync::Arc::new(Utc::now),
        }
    }
}

impl QueryRequestDecoder for CodecQueryDecoder {
    fn decode_min_time(&self, req: &Request<Bytes>) -> Option<ModelTime> {
        let form = request_form(req);
        let get = |key: &str| form.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str());
        let path = req.uri().path();
        let is_range = path.ends_with("/api/v1/query_range");
        let is_instant =
            path.ends_with("/api/v1/query") || path.ends_with("/api/v1/query_exemplars");
        if !is_range && !is_instant {
            return None;
        }
        if is_range {
            let start = parse_time_param(get("start")?)?;
            let end = parse_time_param(get("end")?)?;
            let step = parse_duration_ms(get("step")?)?;
            if end.0 < start.0 || step <= 0 {
                return None;
            }
            let range_ms = extract_range_ms(get("query").unwrap_or(""));
            let lookback_ms = self.lookback_delta.as_millis() as i64;
            let min = if range_ms > 0 {
                start.0 - range_ms + 1
            } else {
                start.0 - lookback_ms + 1
            };
            Some(ModelTime(min))
        } else {
            let time = match get("time") {
                Some(value) => parse_time_param(value)?,
                None => ModelTime((self.now)().timestamp_millis()),
            };
            Some(ModelTime(
                time.0 - self.lookback_delta.as_millis() as i64 + 1,
            ))
        }
    }
}

fn extract_range_ms(query: &str) -> i64 {
    let bytes = query.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'[' {
            let mut j = i + 1;
            while j < bytes.len() && (bytes[j].is_ascii_digit() || bytes[j] == b'.') {
                j += 1;
            }
            if j > i + 1 {
                let number: f64 = query[i + 1..j].parse().unwrap_or(0.0);
                let unit_start = j;
                while j < bytes.len() && bytes[j].is_ascii_alphabetic() {
                    j += 1;
                }
                let factor = match &query[unit_start..j] {
                    "ms" => 1.0,
                    "s" => 1000.0,
                    "m" => 60_000.0,
                    "h" => 3_600_000.0,
                    "d" => 86_400_000.0,
                    "w" => 604_800_000.0,
                    "y" => 31_536_000_000.0,
                    _ => 0.0,
                };
                if factor > 0.0 {
                    return (number * factor) as i64;
                }
            }
        }
        i += 1;
    }
    0
}

fn request_form(req: &Request<Bytes>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    if let Some(query) = req.uri().query() {
        for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
            out.push((k.into_owned(), v.into_owned()));
        }
    }
    let is_form = req
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .map(str::trim)
                .is_some_and(|v| v.eq_ignore_ascii_case("application/x-www-form-urlencoded"))
        });
    if is_form && !req.body().is_empty() {
        for (k, v) in url::form_urlencoded::parse(req.body()) {
            out.push((k.into_owned(), v.into_owned()));
        }
    }
    out
}

fn parse_time_param(value: &str) -> Option<ModelTime> {
    if let Ok(f) = value.parse::<f64>() {
        if !f.is_finite() {
            return None;
        }
        let secs = f.trunc();
        let nanos = ((f - secs) * 1_000_000_000.0).round() as i64;
        return Some(ModelTime(
            (secs as i64).saturating_mul(1000) + nanos / 1_000_000,
        ));
    }
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|t| ModelTime(t.timestamp_millis()))
}

fn parse_duration_ms(value: &str) -> Option<i64> {
    if let Ok(f) = value.parse::<f64>() {
        let ms = f * 1000.0;
        if !ms.is_finite() {
            return None;
        }
        return Some(ms as i64);
    }
    mimir_config::parse_duration(value)
        .ok()
        .map(|nanos| nanos / 1_000_000)
}

#[derive(Clone)]
struct TaggedResponse {
    backend_index: usize,
    response: BackendResponse,
}

#[derive(Clone)]
pub struct ProxyEndpoint {
    pub backends: Vec<SharedBackend>,
    pub metrics: std::sync::Arc<ProxyMetrics>,
    pub logger: std::sync::Arc<dyn Logger>,
    pub comparator: Option<std::sync::Arc<dyn ResponsesComparator>>,
    pub slow_response_threshold: Duration,
    pub secondary_backend_request_proportion: f64,
    pub skip_preferred_backend_failures: bool,
    pub decoder: std::sync::Arc<dyn QueryRequestDecoder>,
    pub route: Route,
    pub preferred_backend: Option<SharedBackend>,
}

impl ProxyEndpoint {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        backends: Vec<SharedBackend>,
        route: Route,
        metrics: std::sync::Arc<ProxyMetrics>,
        logger: std::sync::Arc<dyn Logger>,
        comparator: Option<std::sync::Arc<dyn ResponsesComparator>>,
        slow_response_threshold: Duration,
        secondary_backend_request_proportion: f64,
        skip_preferred_backend_failures: bool,
        decoder: std::sync::Arc<dyn QueryRequestDecoder>,
    ) -> Self {
        let preferred_backend = backends.iter().find(|b| b.preferred()).cloned();
        Self {
            backends,
            metrics,
            logger,
            comparator,
            slow_response_threshold,
            secondary_backend_request_proportion,
            skip_preferred_backend_failures,
            decoder,
            route,
            preferred_backend,
        }
    }

    pub async fn serve(&self, req: Request<Bytes>) -> ResponseParts {
        let backends = match self.select_backends(&req) {
            Ok(backends) => backends,
            Err(err) => {
                self.logger.log(
                    LogLevel::Error,
                    &[("msg", "Unable to select backends"), ("err", &err)],
                );
                return http_error(StatusCode::INTERNAL_SERVER_ERROR, &err);
            }
        };
        if backends.is_empty() {
            self.logger.log(
                LogLevel::Warn,
                &[
                    ("msg", "No backends selected for request"),
                    ("route", &self.route.route_name),
                ],
            );
            return http_error(StatusCode::BAD_REQUEST, "no backends selected for request");
        }

        let evaluation_time = Utc::now();
        let tagged = self
            .execute_backend_requests(&req, &backends, evaluation_time)
            .await;
        let downstream = self
            .wait_backend_response_for_downstream(&tagged)
            .unwrap_or_else(|| TaggedResponse {
                backend_index: 0,
                response: BackendResponse {
                    elapsed: Duration::ZERO,
                    status: 500,
                    body: Bytes::new(),
                    content_type: String::new(),
                    headers: HeaderMap::new(),
                    error: Some("no backend response".to_string()),
                },
            });
        let backend_name = self
            .backends
            .get(downstream.backend_index)
            .map(|b| b.name().to_string())
            .unwrap_or_default();
        let downstream = downstream.response;

        let mut result = if let Some(err) = &downstream.error {
            http_error(StatusCode::INTERNAL_SERVER_ERROR, err)
        } else {
            let mut headers = HeaderMap::new();
            if !downstream.content_type.is_empty() {
                if let Ok(value) = http::HeaderValue::from_str(&downstream.content_type) {
                    headers.insert(CONTENT_TYPE, value);
                }
            }
            ResponseParts {
                status: StatusCode::from_u16(downstream.status)
                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                headers,
                body: downstream.body.clone(),
            }
        };

        self.metrics
            .responses_total
            .with_label_values(&[&backend_name, req.method().as_str(), &self.route.route_name])
            .inc();

        if let Some(comparator) = &self.comparator {
            self.compare_responses(comparator, &tagged, evaluation_time)
                .await;
        }
        result.headers.remove(CONTENT_TYPE);
        if !downstream.content_type.is_empty() {
            if let Ok(value) = http::HeaderValue::from_str(&downstream.content_type) {
                result.headers.insert(CONTENT_TYPE, value);
            }
        }
        result
    }

    /// Upstream waitBackendResponseForDownstream over already-received responses.
    pub fn wait_backend_response_for_downstream_for_test(
        &self,
        responses: &[(usize, BackendResponse)],
    ) -> Option<(usize, BackendResponse)> {
        let tagged: Vec<TaggedResponse> = responses
            .iter()
            .map(|(index, response)| TaggedResponse {
                backend_index: *index,
                response: response.clone(),
            })
            .collect();
        self.wait_backend_response_for_downstream(&tagged)
            .map(|t| (t.backend_index, t.response))
    }

    pub fn select_backends(&self, req: &Request<Bytes>) -> Result<Vec<SharedBackend>, String> {
        if self.backends.len() == 1 {
            return Ok(self.backends.clone());
        }
        let min_query_time = self.decoder.decode_min_time(req);
        let org_id = req
            .headers()
            .get("x-scope-orgid")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let tenant_ids = mimir_common::tenant::parse_tenant_ids(org_id).unwrap_or_default();

        let mut selected = Vec::new();
        if let Some(preferred) = &self.preferred_backend {
            selected.push(preferred.clone());
        }
        let mut rng = rand::thread_rng();
        for backend in &self.backends {
            if backend.preferred() {
                continue;
            }
            let min_time = min_query_time.map(|t| t.time());
            if !backend.should_handle_query(min_time) {
                continue;
            }
            if !backend.should_handle_tenants(&tenant_ids) {
                continue;
            }
            let proportion = if backend.has_configured_proportion() {
                backend.request_proportion()
            } else {
                self.secondary_backend_request_proportion
            };
            if rng.gen::<f64>() <= proportion {
                selected.push(backend.clone());
            }
        }
        Ok(selected)
    }

    fn wait_backend_response_for_downstream(
        &self,
        responses: &[TaggedResponse],
    ) -> Option<TaggedResponse> {
        let mut first: Option<TaggedResponse> = None;
        for tagged in responses {
            let preferred = self
                .backends
                .get(tagged.backend_index)
                .is_some_and(|b| b.preferred());
            if preferred || (self.preferred_backend.is_none() && tagged.response.succeeded()) {
                return Some(tagged.clone());
            }
            if first.is_none() {
                first = Some(tagged.clone());
            }
        }
        first
    }

    async fn execute_backend_requests(
        &self,
        req: &Request<Bytes>,
        backends: &[SharedBackend],
        _evaluation_time: DateTime<Utc>,
    ) -> Vec<TaggedResponse> {
        let mut transformed_req = req.clone();
        let mut body = req.body().clone();
        for transform in &self.route.request_transformers {
            match transform(transformed_req, body.to_vec(), self.logger.as_ref()) {
                Ok((new_req, new_body)) => {
                    transformed_req = new_req;
                    body = Bytes::from(new_body);
                }
                Err(err) => {
                    self.logger.log(
                        LogLevel::Error,
                        &[("msg", "Transforming request failed"), ("err", &err)],
                    );
                    return vec![TaggedResponse {
                        backend_index: 0,
                        response: BackendResponse {
                            elapsed: Duration::ZERO,
                            status: 500,
                            body: Bytes::new(),
                            content_type: String::new(),
                            headers: HeaderMap::new(),
                            error: Some(err),
                        },
                    }];
                }
            }
        }

        let mut set = tokio::task::JoinSet::new();
        for (index_in_backends, backend) in backends.iter().cloned().enumerate() {
            let mut backend_req = match Request::builder()
                .method(transformed_req.method().clone())
                .uri(transformed_req.uri().clone())
                .body(body.clone())
            {
                Ok(request) => request,
                Err(_) => Request::new(Bytes::new()),
            };
            *backend_req.headers_mut() = transformed_req.headers().clone();
            let backend_index = self
                .backends
                .iter()
                .position(|candidate| std::sync::Arc::ptr_eq(candidate, &backend))
                .unwrap_or(index_in_backends);
            set.spawn(async move {
                let response = backend.forward_request(backend_req).await;
                TaggedResponse {
                    backend_index,
                    response,
                }
            });
        }
        let mut responses = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(response) = joined {
                self.metrics
                    .request_duration
                    .with_label_values(&[
                        self.backends
                            .get(response.backend_index)
                            .map(|b| b.name())
                            .unwrap_or(""),
                        transformed_req.method().as_str(),
                        &self.route.route_name,
                        &response.response.status_code().to_string(),
                    ])
                    .observe(response.response.elapsed.as_secs_f64());
                responses.push(response);
            }
        }
        responses
    }

    async fn compare_responses(
        &self,
        comparator: &std::sync::Arc<dyn ResponsesComparator>,
        responses: &[TaggedResponse],
        evaluation_time: DateTime<Utc>,
    ) {
        let Some(preferred_index) = self.backends.iter().position(|b| b.preferred()) else {
            self.logger.log(
                LogLevel::Warn,
                &[(
                    "msg",
                    "skipping response comparison because no preferred backend response was found",
                )],
            );
            return;
        };
        let Some(preferred) = responses
            .iter()
            .find(|tagged| tagged.backend_index == preferred_index)
            .map(|tagged| &tagged.response)
        else {
            self.logger.log(
                LogLevel::Warn,
                &[(
                    "msg",
                    "skipping response comparison because no preferred backend response was found",
                )],
            );
            return;
        };
        for secondary_tagged in responses {
            let secondary_index = secondary_tagged.backend_index;
            if secondary_index == preferred_index {
                continue;
            }
            let Some(backend) = self.backends.get(secondary_index) else {
                continue;
            };
            let secondary = &secondary_tagged.response;
            let (result, err) = compare_responses(
                preferred,
                secondary,
                comparator.as_ref(),
                evaluation_time,
                self.skip_preferred_backend_failures,
            );
            let err_text = err.err().unwrap_or_default();
            match result {
                ComparisonResult::Failed => self.logger.log(
                    LogLevel::Error,
                    &[
                        ("msg", "response comparison failed"),
                        ("err", &err_text),
                        ("preferred_backend", self.backends[preferred_index].name()),
                        ("secondary_backend", backend.name()),
                    ],
                ),
                ComparisonResult::Skipped => self.logger.log(
                    LogLevel::Warn,
                    &[
                        ("msg", "response comparison skipped"),
                        ("err", &err_text),
                        ("preferred_backend", self.backends[preferred_index].name()),
                        ("secondary_backend", backend.name()),
                    ],
                ),
                ComparisonResult::Success => {}
            }
            let relative = secondary.elapsed.as_secs_f64() - preferred.elapsed.as_secs_f64();
            let proportional = if preferred.elapsed.as_secs_f64() == 0.0 {
                0.0
            } else {
                relative / preferred.elapsed.as_secs_f64()
            };
            self.metrics
                .relative_duration
                .with_label_values(&[&self.route.route_name, backend.name()])
                .observe(relative);
            self.metrics
                .proportional_duration
                .with_label_values(&[&self.route.route_name, backend.name()])
                .observe(proportional);
            self.metrics
                .responses_compared_total
                .with_label_values(&[&self.route.route_name, backend.name(), result.as_str()])
                .inc();
        }
        if self.slow_response_threshold > Duration::ZERO {
            let mut fastest: Option<&TaggedResponse> = None;
            let mut slowest: Option<&TaggedResponse> = None;
            for tagged in responses {
                if fastest.is_none_or(|current| tagged.response.elapsed < current.response.elapsed)
                {
                    fastest = Some(tagged);
                }
                if slowest.is_none_or(|current| tagged.response.elapsed > current.response.elapsed)
                {
                    slowest = Some(tagged);
                }
            }
            if let (Some(fastest), Some(slowest)) = (fastest, slowest) {
                if slowest
                    .response
                    .elapsed
                    .saturating_sub(fastest.response.elapsed)
                    >= self.slow_response_threshold
                {
                    self.logger.log(
                        LogLevel::Warn,
                        &[
                            (
                                "msg",
                                "response time difference between backends exceeded threshold",
                            ),
                            (
                                "slowest_backend",
                                self.backends
                                    .get(slowest.backend_index)
                                    .map(|b| b.name())
                                    .unwrap_or(""),
                            ),
                            (
                                "fastest_backend",
                                self.backends
                                    .get(fastest.backend_index)
                                    .map(|b| b.name())
                                    .unwrap_or(""),
                            ),
                        ],
                    );
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResponseParts {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

fn http_error(status: StatusCode, message: &str) -> ResponseParts {
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        http::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert(
        http::header::HeaderName::from_static("x-content-type-options"),
        http::HeaderValue::from_static("nosniff"),
    );
    ResponseParts {
        status,
        headers,
        body: Bytes::from(format!("{message}\n")),
    }
}

pub fn compare_responses(
    expected: &BackendResponse,
    actual: &BackendResponse,
    comparator: &dyn ResponsesComparator,
    evaluation_time: DateTime<Utc>,
    skip_preferred_backend_failures: bool,
) -> (ComparisonResult, Result<(), String>) {
    if !expected.succeeded() && skip_preferred_backend_failures {
        return (
            ComparisonResult::Skipped,
            Err(
                "skipped comparison of response because the request to the preferred backend failed"
                    .to_string(),
            ),
        );
    }
    if let Some(err) = &expected.error {
        return (
            ComparisonResult::Failed,
            Err(format!(
                "skipped comparison of response because the request to the preferred backend failed: {err}"
            )),
        );
    }
    if let Some(err) = &actual.error {
        return (
            ComparisonResult::Failed,
            Err(format!(
                "skipped comparison of response because the request to the secondary backend failed: {err}"
            )),
        );
    }
    if expected.status != actual.status {
        return (
            ComparisonResult::Failed,
            Err(format!(
                "expected status code {} (returned by preferred backend) but got {} from secondary backend",
                expected.status, actual.status
            )),
        );
    }
    if expected.content_type != "application/json" {
        return (
            ComparisonResult::Skipped,
            Err(format!(
                "skipped comparison of response because the response from the preferred backend contained an unexpected content type '{}', expected 'application/json'",
                expected.content_type
            )),
        );
    }
    if actual.content_type != "application/json" {
        return (
            ComparisonResult::Skipped,
            Err(format!(
                "skipped comparison of response because the response from the secondary backend contained an unexpected content type '{}', expected 'application/json'",
                actual.content_type
            )),
        );
    }
    comparator.compare(&expected.body, &actual.body, evaluation_time)
}

pub fn request_transformers_for_route(
    transforms: Vec<RequestTransformer>,
) -> Vec<RequestTransformer> {
    transforms
}
