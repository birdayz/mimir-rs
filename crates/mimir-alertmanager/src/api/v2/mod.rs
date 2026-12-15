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

async fn v1_deprecated() -> Response {
    (
        StatusCode::GONE,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        V1_DEPRECATION_BODY,
    )
        .into_response()
}

fn openapi_error(status: StatusCode, code: u16, message: impl Into<String>) -> Response {
    let payload = serde_json::json!({
        "code": code,
        "message": message.into(),
    });
    let mut body = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".into());
    body.push('\n');
    (
        status,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

fn openapi_validation_response(errs: Vec<(u16, String)>) -> Response {
    if errs.len() == 1 {
        let (code, msg) = errs.into_iter().next().unwrap();
        openapi_error(StatusCode::UNPROCESSABLE_ENTITY, code, msg)
    } else {
        let list = errs
            .into_iter()
            .map(|(_, m)| m)
            .collect::<Vec<_>>()
            .join("\n");
        openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            422,
            format!("validation failure list:\n{list}"),
        )
    }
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

fn validate_postable_silence_value(val: &serde_json::Value) -> Option<Response> {
    let Some(obj) = val.as_object() else {
        return Some(openapi_error(
            StatusCode::BAD_REQUEST,
            400,
            "parsing silence body from \"\" failed, because json: cannot unmarshal into Go value of type models.PostableSilence",
        ));
    };
    let mut errs: Vec<(u16, String)> = Vec::new();
    for field in ["comment", "createdBy"] {
        match obj.get(field) {
            None | Some(serde_json::Value::Null) => {
                errs.push((602, format!("{field} in body is required")));
            }
            Some(serde_json::Value::String(_)) => {}
            Some(_) => {
                errs.push((601, format!("{field} in body must be of type string")));
            }
        }
    }
    for field in ["endsAt", "startsAt"] {
        match obj.get(field) {
            None | Some(serde_json::Value::Null) => {
                errs.push((602, format!("{field} in body is required")));
            }
            Some(serde_json::Value::String(s)) => {
                if chrono::DateTime::parse_from_rfc3339(s).is_err() {
                    errs.push((
                        601,
                        format!("{field} in body must be of type date-time: {s:?}"),
                    ));
                }
            }
            Some(_) => {
                errs.push((601, format!("{field} in body must be of type date-time")));
            }
        }
    }
    match obj.get("matchers") {
        None | Some(serde_json::Value::Null) => {
            errs.push((602, "matchers in body is required".into()));
        }
        Some(serde_json::Value::Array(items)) => {
            if items.is_empty() {
                errs.push((612, "matchers in body should have at least 1 items".into()));
            } else {
                for (i, item) in items.iter().enumerate() {
                    if let Some(m) = item.as_object() {
                        for req in ["isRegex", "name", "value"] {
                            if matches!(m.get(req), None | Some(serde_json::Value::Null)) {
                                errs.push((602, format!("matchers.{i}.{req} in body is required")));
                            }
                        }
                    } else {
                        errs.push((601, format!("matchers.{i} in body must be of type object")));
                    }
                }
            }
        }
        Some(_) => {
            errs.push((601, "matchers in body must be of type array".into()));
        }
    }
    if !errs.is_empty() {
        return Some(openapi_validation_response(errs));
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
    body: Bytes,
) -> Response {
    let val: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
            return openapi_error(
                StatusCode::BAD_REQUEST,
                400,
                format!("parsing alerts body from \"\" failed, because {err}"),
            );
        }
    };
    let alerts: Vec<PostableAlert> = match serde_json::from_value(val) {
        Ok(a) => a,
        Err(err) => {
            return openapi_error(
                StatusCode::BAD_REQUEST,
                400,
                format!("parsing alerts body from \"\" failed, because {err}"),
            );
        }
    };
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
    body: Bytes,
) -> Response {
    let val: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
            return openapi_error(
                StatusCode::BAD_REQUEST,
                400,
                format!("parsing silence body from \"\" failed, because {err}"),
            );
        }
    };
    if let Some(resp) = validate_postable_silence_value(&val) {
        return resp;
    }
    let silence: PostableSilence = match serde_json::from_value(val) {
        Ok(s) => s,
        Err(err) => {
            return openapi_error(
                StatusCode::BAD_REQUEST,
                400,
                format!("parsing silence body from \"\" failed, because {err}"),
            );
        }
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
            let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(v["status"], "deprecated");
            assert!(v["error"]
                .as_str()
                .unwrap()
                .contains("Alertmanager v1 API was deprecated"));
        }
    }

    #[tokio::test]
    async fn v2_openapi_validation_status_codes_and_json_bodies() {
        use tower::ServiceExt;
        let app = router(Arc::new(E));

        // 1. Malformed JSON on POST /api/v2/alerts -> 400 JSON
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/alerts")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from("{not json"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(resp.headers()["content-type"], "application/json");
        let v: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(v["code"], 400);
        assert!(v["message"]
            .as_str()
            .unwrap()
            .starts_with(r#"parsing alerts body from "" failed, because "#));

        // 2. Empty matchers: [] -> 422 JSON code 612
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        r#"{"matchers":[],"startsAt":"2026-01-01T00:00:00Z","endsAt":"2026-01-02T00:00:00Z","createdBy":"u","comment":"c"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(resp.headers()["content-type"], "application/json");
        let v: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(v["code"], 612);
        assert_eq!(
            v["message"],
            "matchers in body should have at least 1 items"
        );

        // 3. Missing createdBy -> 422 JSON code 602
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"2026-01-01T00:00:00Z","endsAt":"2026-01-02T00:00:00Z","comment":"c"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(resp.headers()["content-type"], "application/json");
        let v: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(v["code"], 602);
        assert_eq!(v["message"], "createdBy in body is required");

        // 4. Non-UUID on GET & DELETE /api/v2/silence/not-a-uuid -> 422 JSON code 601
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
            let v: serde_json::Value = serde_json::from_slice(
                &axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(v["code"], 601);
            assert_eq!(
                v["message"],
                r#"silenceID in path must be of type uuid: "not-a-uuid""#
            );
        }
    }
}
