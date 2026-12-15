//! Alertmanager API v2 HTTP routes.
//!
//! The URL surface and JSON models mirror api/v2/openapi.yaml. Concrete
//! integration is provided by implementing Engine.

pub mod engine;
pub mod models;

use axum::{
    body::Bytes,
    extract::{Path, RawQuery, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use models::*;
use serde::Deserialize;
use std::sync::Arc;

pub use models::{
    AlertGroup, AlertStatus, GettableAlert, GettableSilence, PostableAlert, PostableSilence,
    Receiver, ReceiverReference, Silence, SilenceStatus,
};

#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("internal error: {0}")]
    Internal(String),
}
/// go-swagger responders: 400/500 carry the message as a JSON string
/// (`json.Encoder`, so newline-terminated); 404 has no body.
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (code, payload) = match self {
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
            Self::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, m),
            Self::NotFound(_) => return StatusCode::NOT_FOUND.into_response(),
        };
        let mut body = serde_json::to_string(&payload).unwrap_or_else(|_| "\"\"".into());
        body.push('\n');
        (
            code,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response()
    }
}

/// Go `url.ParseQuery` as used by `r.URL.Query()`: pairs containing `;`
/// or an invalid escape are dropped.
pub fn query_pairs(raw: Option<&str>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for part in raw.unwrap_or("").split('&') {
        if part.is_empty() || part.contains(';') {
            continue;
        }
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        let (Some(k), Some(v)) = (go_query_unescape(k), go_query_unescape(v)) else {
            continue;
        };
        out.push((k, v));
    }
    out
}

fn go_query_unescape(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hex = b.get(i + 1..i + 3)?;
                let hex = std::str::from_utf8(hex).ok()?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    Some(String::from_utf8_lossy(&out).into_owned())
}

fn values(pairs: &[(String, String)], key: &str) -> Vec<String> {
    pairs
        .iter()
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
        .collect()
}

/// go-swagger bool binding: last value wins, empty keeps the default and
/// `swag.ConvertBool` maps every other string to true or false.
fn bool_param(pairs: &[(String, String)], key: &str, default: bool) -> bool {
    match values(pairs, key).last().map(String::as_str) {
        None | Some("") => default,
        Some(v) => matches!(
            v.to_lowercase().as_str(),
            "true" | "1" | "yes" | "ok" | "y" | "on" | "selected" | "checked" | "t" | "enabled"
        ),
    }
}

fn string_param(pairs: &[(String, String)], key: &str) -> Option<String> {
    values(pairs, key).pop().filter(|v| !v.is_empty())
}
pub type Result<T> = std::result::Result<T, ApiError>;

#[derive(Debug, Clone, Deserialize)]
pub struct AlertQuery {
    #[serde(default = "yes")]
    pub active: bool,
    #[serde(default = "yes")]
    pub silenced: bool,
    #[serde(default = "yes")]
    pub inhibited: bool,
    #[serde(default = "yes")]
    pub unprocessed: bool,
    #[serde(default)]
    pub muted: bool,
    #[serde(default, rename = "filter")]
    pub filters: Vec<String>,
    #[serde(default)]
    pub receiver: Option<String>,
    #[serde(default, rename = "receiver_matchers")]
    pub receiver_matchers: Vec<String>,
}
fn yes() -> bool {
    true
}
impl Default for AlertQuery {
    fn default() -> Self {
        Self {
            active: true,
            silenced: true,
            inhibited: true,
            unprocessed: true,
            muted: false,
            filters: vec![],
            receiver: None,
            receiver_matchers: vec![],
        }
    }
}
#[derive(Debug, Clone, Deserialize)]
pub struct SilenceQuery {
    #[serde(default = "yes")]
    pub active: bool,
    #[serde(default = "yes")]
    pub expired: bool,
    #[serde(default = "yes")]
    pub pending: bool,
    #[serde(default, rename = "filter")]
    pub filters: Vec<String>,
}
impl Default for SilenceQuery {
    fn default() -> Self {
        Self {
            active: true,
            expired: true,
            pending: true,
            filters: vec![],
        }
    }
}
impl AlertQuery {
    /// Bind `GET /api/v2/alerts` parameters.
    pub fn from_query(raw: Option<&str>) -> Self {
        Self::bind(raw, false)
    }
    /// Bind `GET /api/v2/alerts/groups` parameters (`muted` defaults to true).
    pub fn from_groups_query(raw: Option<&str>) -> Self {
        Self::bind(raw, true)
    }
    fn bind(raw: Option<&str>, muted_default: bool) -> Self {
        let pairs = query_pairs(raw);
        Self {
            active: bool_param(&pairs, "active", true),
            silenced: bool_param(&pairs, "silenced", true),
            inhibited: bool_param(&pairs, "inhibited", true),
            unprocessed: bool_param(&pairs, "unprocessed", true),
            muted: bool_param(&pairs, "muted", muted_default),
            filters: values(&pairs, "filter"),
            receiver: string_param(&pairs, "receiver"),
            receiver_matchers: values(&pairs, "receiver_matchers"),
        }
    }
}
impl SilenceQuery {
    pub fn from_query(raw: Option<&str>) -> Self {
        let pairs = query_pairs(raw);
        Self {
            active: bool_param(&pairs, "active", true),
            expired: bool_param(&pairs, "expired", true),
            pending: bool_param(&pairs, "pending", true),
            filters: values(&pairs, "filter"),
        }
    }
}
pub type AlertFilter = AlertQuery;
pub type SilenceFilter = SilenceQuery;

/// Complete backend required by the v2 API.
#[async_trait::async_trait]
pub trait Engine: Send + Sync {
    async fn alerts(&self, filter: AlertQuery) -> Result<Vec<GettableAlert>>;
    async fn post_alerts(&self, alerts: Vec<PostableAlert>) -> Result<()>;
    async fn alert_groups(&self, filter: AlertQuery) -> Result<Vec<AlertGroup>>;
    async fn silences(&self, filter: SilenceQuery) -> Result<Vec<GettableSilence>>;
    async fn silence(&self, id: String) -> Result<GettableSilence>;
    async fn set_silence(&self, silence: PostableSilence) -> Result<String>;
    async fn delete_silence(&self, id: String) -> Result<()>;
    async fn receivers(&self, receiver_matchers: Vec<String>) -> Result<Vec<Receiver>>;
    async fn status(&self) -> Result<AlertmanagerStatus>;
}

const V1_DEPRECATION_BODY: &str = "{\"status\":\"deprecated\",\"error\":\"The Alertmanager v1 API was deprecated in version 0.16.0 and is removed as of version 0.27.0 - please use the equivalent route in the v2 API\"}\n";

async fn v1_deprecated(method: axum::http::Method, uri: axum::http::Uri) -> Response {
    tracing::warn!(
        path = %uri.path(),
        method = %method,
        "v1 API received a request on a removed endpoint"
    );
    (
        StatusCode::GONE,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        V1_DEPRECATION_BODY,
    )
        .into_response()
}

#[derive(serde::Serialize)]
struct OpenApiError {
    code: u16,
    message: String,
}

/// Go `go-openapi/errors.ServeError`: writes `json.Marshal` bytes directly with
/// NO trailing newline and fixed `{"code":...,"message":...}` field order.
fn openapi_error(status: StatusCode, code: u16, message: impl Into<String>) -> Response {
    let body = serde_json::to_string(&OpenApiError {
        code,
        message: message.into(),
    })
    .unwrap_or_else(|_| "{}".into());
    (
        status,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

fn validate_uuid_path(id: &str) -> Option<Response> {
    if uuid::Uuid::parse_str(id).is_err() {
        return Some(openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            601,
            format!("silenceID in path must be of type uuid: {id:?}"),
        ));
    }
    None
}

/// Go `go-openapi/runtime/middleware/validation.go`: enforce `application/json`
/// on requests with a body before consuming/decoding the payload.
fn check_json_content_type(headers: &axum::http::HeaderMap, body: &[u8]) -> Option<Response> {
    let has_body = !body.is_empty()
        || headers
            .get(axum::http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .is_some_and(|n| n > 0);
    if !has_body {
        return None;
    }
    let raw = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or("application/octet-stream");
    let media_type = raw.split(';').next().unwrap_or("").trim();
    if !media_type.contains('/')
        || media_type
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
    {
        return Some(openapi_error(
            StatusCode::BAD_REQUEST,
            400,
            format!(
                "parsing Content-Type header from {raw:?} failed, because mime: expected slash after first token"
            ),
        ));
    }
    if !media_type.eq_ignore_ascii_case("application/json") {
        return Some(openapi_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            415,
            format!(
                "unsupported media type {:?}, only [application/json] are allowed",
                media_type.to_ascii_lowercase()
            ),
        ));
    }
    None
}

/// Translate `serde_json` syntax errors into Go `encoding/json` diagnostics.
fn format_go_json_error(body: &[u8], err: &serde_json::Error) -> String {
    if err.is_eof() {
        return "unexpected end of JSON input".into();
    }
    if err.is_syntax() {
        let mut line = 1usize;
        let mut col = 1usize;
        let target_line = err.line();
        let target_col = err.column();
        let mut offending: Option<char> = None;
        if let Ok(text) = std::str::from_utf8(body) {
            for ch in text.chars() {
                if line == target_line && col == target_col {
                    offending = Some(ch);
                    break;
                }
                if ch == '\n' {
                    line += 1;
                    col = 1;
                } else {
                    col += 1;
                }
            }
        }
        let msg = err.to_string();
        if let Some(ch) = offending {
            if msg.starts_with("key must be a string") {
                return format!(
                    "invalid character {ch:?} looking for beginning of object key string"
                );
            }
            if msg.starts_with("expected value") {
                return format!("invalid character {ch:?} looking for beginning of value");
            }
            if msg.starts_with("trailing characters") {
                return format!("invalid character {ch:?} after top-level value");
            }
            if msg.starts_with("expected `:`") {
                return format!("invalid character {ch:?} after object key");
            }
            if msg.starts_with("expected `,` or `}`") {
                return format!("invalid character {ch:?} after object key:value pair");
            }
            if msg.starts_with("expected `,` or `]`") {
                return format!("invalid character {ch:?} after array element");
            }
        }
    }
    err.to_string()
}

/// Go `go-openapi/strfmt/default.go:isRequestURI`: strip optional `#fragment`
/// and validate via `net/url.ParseRequestURI` rules (absolute URI with scheme
/// or rooted path, no control characters, valid percent-encoding).
fn is_request_uri(raw: &str) -> bool {
    let raw = match raw.find('#') {
        Some(idx) => &raw[..idx],
        None => raw,
    };
    if raw.is_empty() || raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return false;
    }
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len()
                || !bytes[i + 1].is_ascii_hexdigit()
                || !bytes[i + 2].is_ascii_hexdigit()
            {
                return false;
            }
            i += 3;
        } else {
            i += 1;
        }
    }
    if raw.starts_with('/') {
        return true;
    }
    url::Url::parse(raw).is_ok()
}

struct WireDateTime(chrono::DateTime<chrono::Utc>);

impl<'de> serde::Deserialize<'de> for WireDateTime {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        models::parse_strfmt_datetime(&s)
            .map(WireDateTime)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Deserialize)]
struct WirePostableAlert {
    #[serde(default)]
    labels: Option<std::collections::BTreeMap<String, String>>,
    #[serde(default)]
    annotations: Option<std::collections::BTreeMap<String, String>>,
    #[serde(rename = "startsAt", default)]
    starts_at: Option<WireDateTime>,
    #[serde(rename = "endsAt", default)]
    ends_at: Option<WireDateTime>,
    #[serde(rename = "generatorURL", default)]
    generator_url: Option<String>,
}

#[derive(Deserialize)]
struct WireMatcher {
    #[serde(rename = "isEqual", default)]
    is_equal: Option<bool>,
    #[serde(rename = "isRegex", default)]
    is_regex: Option<bool>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    value: Option<String>,
}

#[derive(Deserialize)]
struct WirePostableSilence {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    annotations: Option<std::collections::BTreeMap<String, String>>,
    #[serde(default)]
    comment: Option<String>,
    #[serde(rename = "createdBy", default)]
    created_by: Option<String>,
    #[serde(rename = "endsAt", default)]
    ends_at: Option<WireDateTime>,
    #[serde(default)]
    matchers: Option<Vec<Option<WireMatcher>>>,
    #[serde(rename = "startsAt", default)]
    starts_at: Option<WireDateTime>,
}

fn validate_wire_alerts(items: &[Option<WirePostableAlert>]) -> Option<Response> {
    // Go PostableAlerts.Validate -> PostableAlert.Validate -> Alert.Validate:
    // check generatorURL format then required labels, emitting first violation.
    for (i, item) in items.iter().enumerate() {
        let Some(a) = item else {
            continue;
        };
        if let Some(url) = &a.generator_url {
            if !url.is_empty() && !is_request_uri(url) {
                return Some(openapi_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    601,
                    format!("{i}.generatorURL in body must be of type uri: {url:?}"),
                ));
            }
        }
        if a.labels.is_none() {
            return Some(openapi_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                602,
                format!("{i}.labels in body is required"),
            ));
        }
    }
    None
}

fn validate_wire_silence(s: &WirePostableSilence) -> Option<Response> {
    // Go Silence.Validate field order (models/silence.go:64-94) flattened by
    // errors.ServeError to the first leaf violation.
    if s.comment.is_none() {
        return Some(openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            602,
            "comment in body is required",
        ));
    }
    if s.created_by.is_none() {
        return Some(openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            602,
            "createdBy in body is required",
        ));
    }
    if s.ends_at.is_none() {
        return Some(openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            602,
            "endsAt in body is required",
        ));
    }
    match &s.matchers {
        None => {
            return Some(openapi_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                602,
                "matchers in body is required",
            ));
        }
        Some(items) if items.is_empty() => {
            return Some(openapi_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                612,
                "matchers in body should have at least 1 items",
            ));
        }
        Some(items) => {
            for (i, item) in items.iter().enumerate() {
                let Some(m) = item else {
                    continue;
                };
                if m.is_regex.is_none() {
                    return Some(openapi_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        602,
                        format!("matchers.{i}.isRegex in body is required"),
                    ));
                }
                if m.name.is_none() {
                    return Some(openapi_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        602,
                        format!("matchers.{i}.name in body is required"),
                    ));
                }
                if m.value.is_none() {
                    return Some(openapi_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        602,
                        format!("matchers.{i}.value in body is required"),
                    ));
                }
            }
        }
    }
    if s.starts_at.is_none() {
        return Some(openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            602,
            "startsAt in body is required",
        ));
    }
    None
}

pub fn router<E: Engine + 'static>(engine: Arc<E>) -> Router {
    Router::new()
        .route("/", get(|| async { StatusCode::OK }))
        // Go api/v1_deprecation_router.go: 410 Gone JSON on all removed v1 routes.
        .route("/api/v1/status", get(v1_deprecated))
        .route("/api/v1/receivers", get(v1_deprecated))
        .route("/api/v1/alerts", get(v1_deprecated).post(v1_deprecated))
        .route("/api/v1/silences", get(v1_deprecated).post(v1_deprecated))
        .route(
            "/api/v1/silence/:sid",
            get(v1_deprecated).delete(v1_deprecated),
        )
        .route(
            "/api/v2/alerts",
            get(get_alerts::<E>).post(post_alerts::<E>),
        )
        .route("/api/v2/alerts/groups", get(get_alert_groups::<E>))
        .route(
            "/api/v2/silences",
            get(get_silences::<E>).post(post_silences::<E>),
        )
        .route(
            "/api/v2/silence/:id",
            get(get_silence::<E>).delete(delete_silence::<E>),
        )
        .route("/api/v2/receivers", get(get_receivers::<E>))
        .route("/api/v2/status", get(get_status::<E>))
        .with_state(engine)
}
async fn get_alerts<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
) -> Result<Json<Vec<GettableAlert>>> {
    Ok(Json(e.alerts(AlertQuery::from_query(q.as_deref())).await?))
}
async fn post_alerts<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> Response {
    if let Some(resp) = check_json_content_type(&headers, &body) {
        return resp;
    }
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            602,
            "alerts in body is required",
        );
    }
    if let Err(err) = serde_json::from_slice::<serde::de::IgnoredAny>(&body) {
        let reason = format_go_json_error(&body, &err);
        return openapi_error(
            StatusCode::BAD_REQUEST,
            400,
            format!("parsing alerts body from \"\" failed, because {reason}"),
        );
    }
    let wire: Vec<Option<WirePostableAlert>> = match serde_json::from_slice(&body) {
        Ok(a) => a,
        Err(err) => {
            let reason = format_go_json_error(&body, &err);
            return openapi_error(
                StatusCode::BAD_REQUEST,
                400,
                format!("parsing alerts body from \"\" failed, because {reason}"),
            );
        }
    };
    if let Some(resp) = validate_wire_alerts(&wire) {
        return resp;
    }
    let alerts: Vec<PostableAlert> = wire
        .into_iter()
        .flatten()
        .map(|a| PostableAlert {
            labels: a.labels.unwrap_or_default(),
            annotations: a.annotations.unwrap_or_default(),
            starts_at: a.starts_at.map(|t| t.0),
            ends_at: a.ends_at.map(|t| t.0),
            generator_url: a.generator_url.unwrap_or_default(),
        })
        .collect();
    match e.post_alerts(alerts).await {
        Ok(()) => StatusCode::OK.into_response(),
        Err(err) => err.into_response(),
    }
}
async fn get_alert_groups<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
) -> Result<Json<Vec<AlertGroup>>> {
    Ok(Json(
        e.alert_groups(AlertQuery::from_groups_query(q.as_deref()))
            .await?,
    ))
}
async fn get_silences<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
) -> Result<Json<Vec<GettableSilence>>> {
    Ok(Json(e.silences(SilenceQuery::from_query(q.as_deref())).await?))
}
async fn get_silence<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Path(id): Path<String>,
) -> Response {
    if let Some(resp) = validate_uuid_path(&id) {
        return resp;
    }
    match e.silence(id).await {
        Ok(s) => Json(s).into_response(),
        Err(err) => err.into_response(),
    }
}
async fn post_silences<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> Response {
    if let Some(resp) = check_json_content_type(&headers, &body) {
        return resp;
    }
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            602,
            "silence in body is required",
        );
    }
    if let Err(err) = serde_json::from_slice::<serde::de::IgnoredAny>(&body) {
        let reason = format_go_json_error(&body, &err);
        return openapi_error(
            StatusCode::BAD_REQUEST,
            400,
            format!("parsing silence body from \"\" failed, because {reason}"),
        );
    }
    let wire: WirePostableSilence = match serde_json::from_slice(&body) {
        Ok(s) => s,
        Err(err) => {
            let reason = format_go_json_error(&body, &err);
            return openapi_error(
                StatusCode::BAD_REQUEST,
                400,
                format!("parsing silence body from \"\" failed, because {reason}"),
            );
        }
    };
    if let Some(resp) = validate_wire_silence(&wire) {
        return resp;
    }
    let silence = PostableSilence {
        id: wire.id.unwrap_or_default(),
        silence: Silence {
            matchers: wire
                .matchers
                .unwrap_or_default()
                .into_iter()
                .flatten()
                .map(|m| Matcher {
                    name: m.name.unwrap_or_default(),
                    value: m.value.unwrap_or_default(),
                    is_regex: m.is_regex.unwrap_or(false),
                    is_equal: m.is_equal.unwrap_or(true),
                })
                .collect(),
            starts_at: wire.starts_at.unwrap().0,
            ends_at: wire.ends_at.unwrap().0,
            created_by: wire.created_by.unwrap_or_default(),
            comment: wire.comment.unwrap_or_default(),
            annotations: wire.annotations.unwrap_or_default(),
        },
    };
    match e.set_silence(silence).await {
        Ok(silence_id) => Json(SilenceID { silence_id }).into_response(),
        Err(err) => err.into_response(),
    }
}
async fn delete_silence<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Path(id): Path<String>,
) -> Response {
    if let Some(resp) = validate_uuid_path(&id) {
        return resp;
    }
    match e.delete_silence(id).await {
        Ok(()) => StatusCode::OK.into_response(),
        Err(err) => err.into_response(),
    }
}
async fn get_receivers<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
) -> Result<Json<Vec<Receiver>>> {
    let pairs = query_pairs(q.as_deref());
    Ok(Json(e.receivers(values(&pairs, "receiver_matchers")).await?))
}
async fn get_status<E: Engine + 'static>(
    State(e): State<Arc<E>>,
) -> Result<Json<AlertmanagerStatus>> {
    Ok(Json(e.status().await?))
}

#[derive(Debug, Default, Deserialize)]
pub struct ReceiverQuery {
    #[serde(default, rename = "receiver_matchers")]
    pub receiver_matchers: Vec<String>,
}

pub fn to_gettable(
    alert: &crate::provider::Alert,
    silenced_by: Vec<String>,
    inhibited_by: Vec<String>,
    receivers: Vec<String>,
    muted_by: Vec<String>,
) -> GettableAlert {
    let state = if !silenced_by.is_empty() || !inhibited_by.is_empty() || !muted_by.is_empty() {
        "suppressed"
    } else {
        "active"
    };
    GettableAlert {
        labels: alert.labels.clone(),
        annotations: alert.annotations.clone(),
        starts_at: alert.starts_at,
        ends_at: alert.ends_at,
        generator_url: alert.generator_url.clone(),
        fingerprint: alert.fingerprint().to_string(),
        status: AlertStatus {
            state: state.into(),
            silenced_by,
            inhibited_by,
            muted_by,
        },
        receivers: receivers
            .into_iter()
            .map(|name| ReceiverReference { name })
            .collect(),
        updated_at: alert.updated_at,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    #[derive(Default)]
    struct E;
    #[async_trait::async_trait]
    impl Engine for E {
        async fn alerts(&self, _: AlertQuery) -> Result<Vec<GettableAlert>> {
            Ok(vec![])
        }
        async fn post_alerts(&self, _: Vec<PostableAlert>) -> Result<()> {
            Ok(())
        }
        async fn alert_groups(&self, _: AlertQuery) -> Result<Vec<AlertGroup>> {
            Ok(vec![])
        }
        async fn silences(&self, _: SilenceQuery) -> Result<Vec<GettableSilence>> {
            Ok(vec![])
        }
        async fn silence(&self, _: String) -> Result<GettableSilence> {
            Err(ApiError::NotFound("silence".into()))
        }
        async fn set_silence(&self, _: PostableSilence) -> Result<String> {
            Ok("id".into())
        }
        async fn delete_silence(&self, _: String) -> Result<()> {
            Ok(())
        }
        async fn receivers(&self, _: Vec<String>) -> Result<Vec<Receiver>> {
            Ok(vec![Receiver {
                name: "r".into(),
                labels: Default::default(),
            }])
        }
        async fn status(&self) -> Result<AlertmanagerStatus> {
            Ok(AlertmanagerStatus {
                cluster: ClusterStatus {
                    name: String::new(),
                    status: "disabled".into(),
                    peers: vec![],
                },
                version_info: VersionInfo {
                    version: "0.34.1".into(),
                    revision: String::new(),
                    branch: String::new(),
                    build_user: String::new(),
                    build_date: String::new(),
                    go_version: String::new(),
                },
                config: Config {
                    original: String::new(),
                },
                uptime: Utc::now(),
            })
        }
    }
    #[tokio::test]
    async fn router_serves_receivers_and_status() {
        use tower::ServiceExt;
        let app = router(Arc::new(E));
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v2/receivers")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v2/status")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let _ = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0);
    }

    #[tokio::test]
    async fn v1_routes_return_410_gone_deprecation_json() {
        use tower::ServiceExt;
        let app = router(Arc::new(E));
        for (method, path) in [
            ("POST", "/api/v1/alerts"),
            ("GET", "/api/v1/alerts"),
            ("GET", "/api/v1/status"),
            ("GET", "/api/v1/receivers"),
            ("GET", "/api/v1/silences"),
            ("POST", "/api/v1/silences"),
            ("GET", "/api/v1/silence/abc"),
            ("DELETE", "/api/v1/silence/abc"),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(path)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::GONE, "{method} {path}");
            assert_eq!(
                resp.headers()
                    .get(axum::http::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
                Some("application/json")
            );
            // F49: exact raw bytes including json.Encoder trailing newline.
            let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(bytes.as_ref(), V1_DEPRECATION_BODY.as_bytes(), "{method} {path}");
        }
    }

    #[tokio::test]
    async fn v2_openapi_validation_status_codes_and_json_bodies() {
        use tower::ServiceExt;
        let app = router(Arc::new(E));

        let post_raw = |uri: &str, ct: Option<&str>, body: &str| {
            let app = app.clone();
            let uri = uri.to_string();
            let ct = ct.map(str::to_string);
            let body = body.to_string();
            async move {
                let mut builder = axum::http::Request::builder().method("POST").uri(uri);
                if let Some(ct) = ct {
                    builder = builder.header("content-type", ct);
                }
                let resp = app
                    .oneshot(builder.body(axum::body::Body::from(body)).unwrap())
                    .await
                    .unwrap();
                let status = resp.status();
                let content_type = resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                (status, content_type, String::from_utf8(bytes.to_vec()).unwrap())
            }
        };

        // 1. Exact raw bytes (no trailing newline, exact Go encoding/json diagnostic)
        // on malformed JSON for both POST /api/v2/alerts and POST /api/v2/silences (F10, F28, F29).
        let (st, ct, raw) = post_raw("/api/v2/alerts", Some("application/json"), "{not json").await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(ct.as_deref(), Some("application/json"));
        assert_eq!(
            raw,
            r#"{"code":400,"message":"parsing alerts body from \"\" failed, because invalid character 'n' looking for beginning of object key string"}"#
        );
        let (st, ct, raw) =
            post_raw("/api/v2/silences", Some("application/json"), "{not json").await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(ct.as_deref(), Some("application/json"));
        assert_eq!(
            raw,
            r#"{"code":400,"message":"parsing silence body from \"\" failed, because invalid character 'n' looking for beginning of object key string"}"#
        );

        // 2. Unsupported Content-Type: text/plain -> 415 on both POST routes before decoding (F6, F7).
        for (uri, body) in [
            ("/api/v2/alerts", r#"[{"labels":{"alertname":"A"}}]"#),
            (
                "/api/v2/silences",
                r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"2099-01-01T00:00:00Z","endsAt":"2099-01-02T00:00:00Z","createdBy":"u","comment":"c"}"#,
            ),
        ] {
            let (st, ct, raw) = post_raw(uri, Some("text/plain"), body).await;
            assert_eq!(st, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{uri}");
            assert_eq!(ct.as_deref(), Some("application/json"));
            assert_eq!(
                raw,
                r#"{"code":415,"message":"unsupported media type \"text/plain\", only [application/json] are allowed"}"#
            );
        }

        // 3. Empty / whitespace-only body -> 422 Required (code 602), NOT 400 (F9, F33, F34).
        for (uri, field) in [("/api/v2/alerts", "alerts"), ("/api/v2/silences", "silence")] {
            for body in ["", "   "] {
                let (st, _, raw) = post_raw(uri, Some("application/json"), body).await;
                assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "{uri} {body:?}");
                assert_eq!(
                    raw,
                    format!(r#"{{"code":602,"message":"{field} in body is required"}}"#)
                );
            }
        }

        // 4. Alert OpenAPI schema validation: [{}] -> 422 code 602, bad generatorURL -> 422 code 601 (F8, F9, F34).
        let (st, _, raw) = post_raw("/api/v2/alerts", Some("application/json"), "[{}]").await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            raw,
            r#"{"code":602,"message":"0.labels in body is required"}"#
        );
        let (st, _, raw) = post_raw(
            "/api/v2/alerts",
            Some("application/json"),
            r#"[{"labels":{"alertname":"A"},"generatorURL":"http://%"}]"#,
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            raw,
            r#"{"code":601,"message":"0.generatorURL in body must be of type uri: \"http://%\""}"#
        );

        // 5. Silence typed-bind errors -> 400 parse error (NOT 422) (F5, F9).
        for bad_silence in [
            r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"2099-01-01T00:00:00Z","endsAt":"2099-01-02T00:00:00Z","createdBy":123,"comment":"c"}"#,
            r#"{"matchers":"not-array","startsAt":"2099-01-01T00:00:00Z","endsAt":"2099-01-02T00:00:00Z","createdBy":"u","comment":"c"}"#,
            r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"not-a-date","endsAt":"2099-01-02T00:00:00Z","createdBy":"u","comment":"c"}"#,
        ] {
            let (st, _, raw) = post_raw("/api/v2/silences", Some("application/json"), bad_silence).await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_silence}");
            let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(v["code"], 400);
            assert!(v["message"]
                .as_str()
                .unwrap()
                .starts_with(r#"parsing silence body from "" failed, because "#));
        }

        // 6. Multiple missing silence fields ({}) -> first leaf violation only: comment (code 602) (F30, F31, F34).
        let (st, _, raw) = post_raw("/api/v2/silences", Some("application/json"), "{}").await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            raw,
            r#"{"code":602,"message":"comment in body is required"}"#
        );

        // 7. Empty matchers: [] -> 422 JSON code 612 (exact raw body, no trailing LF).
        let (st, ct, raw) = post_raw(
            "/api/v2/silences",
            Some("application/json"),
            r#"{"matchers":[],"startsAt":"2026-01-01T00:00:00Z","endsAt":"2026-01-02T00:00:00Z","createdBy":"u","comment":"c"}"#,
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(ct.as_deref(), Some("application/json"));
        assert_eq!(
            raw,
            r#"{"code":612,"message":"matchers in body should have at least 1 items"}"#
        );

        // 8. Missing createdBy -> 422 JSON code 602.
        let (st, _, raw) = post_raw(
            "/api/v2/silences",
            Some("application/json"),
            r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"2026-01-01T00:00:00Z","endsAt":"2026-01-02T00:00:00Z","comment":"c"}"#,
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            raw,
            r#"{"code":602,"message":"createdBy in body is required"}"#
        );

        // 9. Date-only strfmt.DateTime values accepted (F32).
        let (st, _, _) = post_raw(
            "/api/v2/silences",
            Some("application/json"),
            r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"2099-01-01","endsAt":"2099-01-02","createdBy":"u","comment":"c"}"#,
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        // 10. Non-UUID on GET & DELETE /api/v2/silence/not-a-uuid -> 422 JSON code 601 (exact raw body).
        for method in ["GET", "DELETE"] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri("/api/v2/silence/not-a-uuid")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY, "{method}");
            assert_eq!(resp.headers()["content-type"], "application/json");
            let raw = String::from_utf8(
                axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .to_vec(),
            )
            .unwrap();
            assert_eq!(
                raw,
                r#"{"code":601,"message":"silenceID in path must be of type uuid: \"not-a-uuid\""}"#
            );
        }
    }

    #[tokio::test]
    async fn post_silence_omitted_and_null_is_equal_default_to_positive_match() {
        // F35, F36, F37: POST valid silences with omitted isEqual, explicit null isEqual,
        // and explicit false isEqual through the real engine and verify matcher polarity.
        use tower::ServiceExt;
        let silences = Arc::new(crate::silence::Silences::new(std::time::Duration::from_secs(
            3600,
        )));
        let silencer = Arc::new(crate::silence::Silencer::new(Arc::clone(&silences)));
        let cfg = crate::config::Config::load("route:\n  receiver: r\nreceivers:\n- name: r\n")
            .unwrap();
        let disp = Arc::new(crate::dispatch::Dispatcher::new(
            crate::dispatch::Route::new(cfg.route.as_ref().unwrap()),
            cfg.intervener(),
        ));
        let mut engine = engine::AlertmanagerEngine::new(
            Arc::new(crate::provider::mem::MemAlerts::new()),
            Arc::clone(&silences),
            disp,
            Arc::new(parking_lot::RwLock::new(cfg)),
        );
        engine.silencer = Some(Arc::clone(&silencer));
        let app = router(Arc::new(engine));

        let starts = (chrono::Utc::now() - chrono::Duration::minutes(5)).to_rfc3339();
        let ends = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();

        // Omitted isEqual -> defaults to true (positive equality).
        let body_omitted = format!(
            r#"{{"matchers":[{{"name":"env","value":"prod","isRegex":false}}],"startsAt":"{starts}","endsAt":"{ends}","createdBy":"u","comment":"omitted"}}"#
        );
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body_omitted))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let id_omitted: SilenceID = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();

        // Explicit null isEqual -> defaults to true (positive equality).
        let body_null = format!(
            r#"{{"matchers":[{{"name":"tier","value":"gold","isRegex":false,"isEqual":null}}],"startsAt":"{starts}","endsAt":"{ends}","createdBy":"u","comment":"null"}}"#
        );
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body_null))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let id_null: SilenceID = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();

        // Explicit false isEqual -> negative equality (!=).
        let body_false = format!(
            r#"{{"matchers":[{{"name":"region","value":"eu","isRegex":false,"isEqual":false}}],"startsAt":"{starts}","endsAt":"{ends}","createdBy":"u","comment":"neg"}}"#
        );
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body_false))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let id_false: SilenceID = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();

        // Verify actual muting behavior.
        let prod_labels = std::collections::BTreeMap::from([
            ("env".into(), "prod".into()),
            ("region".into(), "eu".into()),
        ]);
        let dev_labels = std::collections::BTreeMap::from([
            ("env".into(), "dev".into()),
            ("region".into(), "eu".into()),
        ]);
        let gold_labels = std::collections::BTreeMap::from([
            ("tier".into(), "gold".into()),
            ("region".into(), "eu".into()),
        ]);
        let us_labels = std::collections::BTreeMap::from([
            ("env".into(), "dev".into()),
            ("region".into(), "us".into()),
        ]);
        assert!(silencer.mutes(&prod_labels).contains(&id_omitted.silence_id));
        assert!(!silencer.mutes(&dev_labels).contains(&id_omitted.silence_id));
        assert!(silencer.mutes(&gold_labels).contains(&id_null.silence_id));
        assert!(!silencer.mutes(&dev_labels).contains(&id_null.silence_id));
        assert!(silencer.mutes(&us_labels).contains(&id_false.silence_id));
        assert!(!silencer.mutes(&dev_labels).contains(&id_false.silence_id));
    }
}
