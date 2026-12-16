//! Go's net/http transport sends `Accept-Encoding: gzip` and inflates the response; so must we.

use std::io::Write;
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use base64::Engine;
use flate2::write::GzEncoder;
use flate2::Compression;
use mimir_config::ingester::ConsulConfig;
use mimir_ring::kv::consul::ConsulKv;
use mimir_ring::kv::{KvClient, StringCodec};

async fn handler(State(seen): State<Arc<Mutex<Vec<String>>>>, headers: HeaderMap) -> impl IntoResponse {
    let ae = headers
        .get("accept-encoding")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    seen.lock().unwrap().push(ae.clone());
    let body = serde_json::json!([{
        "Key": "some/key",
        "Value": base64::engine::general_purpose::STANDARD.encode(b"\"hello\""),
        "CreateIndex": 1,
        "ModifyIndex": 1,
    }])
    .to_string();
    if !ae.contains("gzip") {
        return (StatusCode::OK, [("X-Consul-Index", "1")], body.into_bytes()).into_response();
    }
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    enc.write_all(body.as_bytes()).unwrap();
    (
        StatusCode::OK,
        [("X-Consul-Index", "1"), ("Content-Encoding", "gzip")],
        enc.finish().unwrap(),
    )
        .into_response()
}

#[tokio::test]
async fn consul_client_requests_and_inflates_gzip() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route("/v1/kv/*key", get(handler))
        .with_state(Arc::clone(&seen));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let kv = ConsulKv::new(
        ConsulConfig {
            host: addr.to_string(),
            watch_rate_limit: 0.0,
            ..Default::default()
        },
        Arc::new(StringCodec),
        None,
    )
    .unwrap();
    let keys = kv.list("some/").await.unwrap();
    assert_eq!(vec!["some/key".to_string()], keys);
    assert!(
        seen.lock().unwrap().iter().all(|ae| ae.contains("gzip")),
        "{:?}",
        seen.lock().unwrap()
    );
}
