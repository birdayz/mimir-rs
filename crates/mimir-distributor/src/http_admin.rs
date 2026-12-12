//! Distributor admin HTTP endpoints.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/http_admin.go.

use axum::response::Html;
use axum::routing::get;
use axum::Router;

pub const HA_TRACKER_PATH: &str = "/distributor/ha-tracker";
pub const INGESTERS_PATH: &str = "/distributor/ingesters";

pub async fn ha_tracker_page() -> Html<&'static str> {
    Html("<html><head><title>HA Tracker</title></head><body><h1>HA Tracker</h1></body></html>")
}

pub async fn ingesters_page() -> Html<&'static str> {
    Html("<html><head><title>Ingesters</title></head><body><h1>Ingesters</h1></body></html>")
}

pub fn router() -> Router {
    Router::new()
        .route(HA_TRACKER_PATH, get(ha_tracker_page))
        .route(INGESTERS_PATH, get(ingesters_page))
}
