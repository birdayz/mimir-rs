//! Alertmanager API v2 HTTP routes.
//!
//! The URL surface and JSON models mirror api/v2/openapi.yaml. Concrete
//! integration is provided by implementing Engine.

pub mod engine;
pub mod models;

use axum::{
    extract::{Path, Query, State},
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
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let code = match self {
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (code, self.to_string()).into_response()
    }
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

pub fn router<E: Engine + 'static>(engine: Arc<E>) -> Router {
    Router::new()
        .route("/", get(|| async { StatusCode::OK }))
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
    Query(f): Query<AlertQuery>,
) -> Result<Json<Vec<GettableAlert>>> {
    Ok(Json(e.alerts(f).await?))
}
async fn post_alerts<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Json(a): Json<Vec<PostableAlert>>,
) -> Result<StatusCode> {
    e.post_alerts(a).await?;
    Ok(StatusCode::OK)
}
async fn get_alert_groups<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Query(f): Query<AlertQuery>,
) -> Result<Json<Vec<AlertGroup>>> {
    Ok(Json(e.alert_groups(f).await?))
}
async fn get_silences<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Query(f): Query<SilenceQuery>,
) -> Result<Json<Vec<GettableSilence>>> {
    Ok(Json(e.silences(f).await?))
}
async fn get_silence<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Path(id): Path<String>,
) -> Result<Json<GettableSilence>> {
    Ok(Json(e.silence(id).await?))
}
async fn post_silences<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Json(s): Json<PostableSilence>,
) -> Result<Json<SilenceID>> {
    Ok(Json(SilenceID {
        silence_id: e.set_silence(s).await?,
    }))
}
async fn delete_silence<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Path(id): Path<String>,
) -> Result<StatusCode> {
    e.delete_silence(id).await?;
    Ok(StatusCode::OK)
}
async fn get_receivers<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Query(q): Query<ReceiverQuery>,
) -> Result<Json<Vec<Receiver>>> {
    Ok(Json(e.receivers(q.receiver_matchers).await?))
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
) -> GettableAlert {
    let state = if !silenced_by.is_empty() || !inhibited_by.is_empty() {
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
            silenced_by: silenced_by.clone(),
            inhibited_by: inhibited_by.clone(),
            muted_by: silenced_by.into_iter().chain(inhibited_by).collect(),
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
}
