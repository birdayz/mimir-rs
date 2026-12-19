//! Go-vs-Rust twin-process differential conformance test for query-tee.
//!
//! Builds the upstream Go query-tee (if needed), starts it and the Rust port
//! against identical mock primary/secondary backends, and diffs HTTP status,
//! body, and scraped /metrics output.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::any;
use axum::Router;
use tokio::net::TcpListener;

const METRICS_PORT_GO: u16 = 19900;
const METRICS_PORT_RUST: u16 = 19901;
const HTTP_PORT_GO: u16 = 18080;
const HTTP_PORT_RUST: u16 = 18081;
const GRPC_PORT_GO: u16 = 19095;
const GRPC_PORT_RUST: u16 = 19096;

type MockResponses = Arc<Mutex<BTreeMap<String, (u16, String, String)>>>;

#[derive(Clone)]
struct MockState {
    responses: MockResponses,
}

async fn backend(responses: MockResponses) -> String {
    let state = MockState { responses };
    let app = Router::new().fallback(any(move |request: Request| {
        let state = state.clone();
        async move {
            let key = format!("{} {}", request.method(), request.uri().path());
            let response = state
                .responses
                .lock()
                .ok()
                .and_then(|responses| responses.get(&key).cloned())
                .unwrap_or((404, "text/plain".to_string(), "not found".to_string()));
            Response::builder()
                .status(StatusCode::from_u16(response.0).unwrap_or(StatusCode::OK))
                .header("content-type", response.1)
                .body(Body::from(response.2))
                .unwrap_or_else(|_| Response::new(Body::empty()))
        }
    }));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|_| panic!("bind mock backend"));
    let addr = listener.local_addr().unwrap_or_else(|_| panic!("addr"));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf()
}

fn ensure_go_query_tee() -> PathBuf {
    static BUILT: OnceLock<std::result::Result<PathBuf, String>> = OnceLock::new();
    match BUILT.get_or_init(|| {
        let root = repo_root();
        let binary = mimir_conformance::oracle::go_helper_bin("query-tee");
        if binary.exists() {
            return Ok(binary);
        }
        let status = Command::new("go")
            .args([
                "-C",
                ".ref/mimir",
                "build",
                "-mod=vendor",
                "-o",
                binary.to_str().unwrap_or("target/go-query-tee"),
                "./cmd/query-tee",
            ])
            .current_dir(&root)
            .status()
            .map_err(|e| format!("failed to run go build: {e}"))?;
        if !status.success() {
            return Err("go build query-tee failed".to_string());
        }
        Ok(binary)
    }) {
        Ok(binary) => binary.clone(),
        Err(err) => panic!("{err}"),
    }
}

fn rust_query_tee() -> PathBuf {
    mimir_conformance::oracle::rust_debug_bin("query-tee")
}

struct Process {
    child: Child,
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start_process(command: &mut Command) -> Process {
    let child = command
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("failed to spawn {command:?}: {e}"));
    Process { child }
}

async fn wait_http(url: &str) -> bool {
    let client = reqwest::Client::new();
    for _ in 0..100 {
        if let Ok(response) = client.get(url).send().await {
            if response.status().is_success() {
                return true;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

async fn scrape(url: &str) -> BTreeMap<String, String> {
    let body = reqwest::get(url)
        .await
        .unwrap_or_else(|e| panic!("scrape {url}: {e}"))
        .text()
        .await
        .unwrap_or_else(|e| panic!("scrape body {url}: {e}"));
    body.lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .filter_map(|line| {
            let (name, value) = line.rsplit_once(' ')?;
            Some((name.to_string(), value.to_string()))
        })
        .collect()
}

async fn send(
    client: &reqwest::Client,
    url: &str,
    method: reqwest::Method,
    body: Option<&str>,
) -> (u16, String) {
    let mut request = client.request(method, url);
    if let Some(body) = body {
        request = request
            .header("content-type", "application/x-www-form-urlencoded")
            .body(body.to_string());
    }
    let response = request
        .send()
        .await
        .unwrap_or_else(|e| panic!("request {url}: {e}"));
    let status = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();
    (status, body)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn go_vs_rust_query_tee_conformance() {
    let _ = rust_query_tee();
    let go_binary = ensure_go_query_tee();
    let query_match = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up"},"value":[1700000000,"1"]}]}}"#;
    let query_tolerance = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up"},"value":[1700000000,"1.0000001"]}]}}"#;
    let query_mismatch = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up"},"value":[1700000000,"2"]}]}}"#;
    let query_primary_error = r#"{"status":"error","errorType":"internal","error":"boom"}"#;
    let query_secondary_error = r#"{"status":"error","errorType":"internal","error":"bang"}"#;

    let primary_responses = Arc::new(Mutex::new(BTreeMap::new()));
    let secondary_responses = Arc::new(Mutex::new(BTreeMap::new()));
    let primary_url = backend(primary_responses.clone()).await;
    let secondary_url = backend(secondary_responses.clone()).await;

    let go_metrics = format!("http://127.0.0.1:{METRICS_PORT_GO}/metrics");
    let rust_metrics = format!("http://127.0.0.1:{METRICS_PORT_RUST}/metrics");
    let go_http = format!("http://127.0.0.1:{HTTP_PORT_GO}");
    let rust_http = format!("http://127.0.0.1:{HTTP_PORT_RUST}");

    let _go = start_process(Command::new(&go_binary).args([
        "-server.http-service-address=127.0.0.1",
        &format!("-server.http-service-port={HTTP_PORT_GO}"),
        "-server.grpc-service-address=127.0.0.1",
        &format!("-server.grpc-service-port={GRPC_PORT_GO}"),
        &format!("-server.metrics-port={METRICS_PORT_GO}"),
        &format!("-backend.endpoints={primary_url},{secondary_url}"),
        "-backend.preferred=0",
        "-proxy.compare-responses=true",
    ]));
    let rust_bin = rust_query_tee();
    let _rust = start_process(Command::new(&rust_bin).args([
        "-server.http-service-address=127.0.0.1",
        &format!("-server.http-service-port={HTTP_PORT_RUST}"),
        "-server.grpc-service-address=127.0.0.1",
        &format!("-server.grpc-service-port={GRPC_PORT_RUST}"),
        &format!("-server.metrics-port={METRICS_PORT_RUST}"),
        &format!("-backend.endpoints={primary_url},{secondary_url}"),
        "-backend.preferred=0",
        "-proxy.compare-responses=true",
    ]));

    assert!(
        wait_http(&format!("{go_http}/ready")).await,
        "Go query-tee did not become ready"
    );
    assert!(
        wait_http(&format!("{rust_http}/ready")).await,
        "Rust query-tee did not become ready"
    );

    let client = reqwest::Client::new();
    for (name, primary_response, secondary_response, method, path, body) in [
        (
            "matching",
            (200, "application/json", query_match),
            (200, "application/json", query_match),
            reqwest::Method::GET,
            "/api/v1/query?query=up&time=1700000000",
            None,
        ),
        (
            "tolerance matched",
            (200, "application/json", query_match),
            (200, "application/json", query_tolerance),
            reqwest::Method::GET,
            "/api/v1/query?query=up&time=1700000000",
            None,
        ),
        (
            "mismatched",
            (200, "application/json", query_match),
            (200, "application/json", query_mismatch),
            reqwest::Method::GET,
            "/api/v1/query?query=up&time=1700000000",
            None,
        ),
        (
            "passthrough",
            (200, "application/json", query_match),
            (200, "application/json", query_match),
            reqwest::Method::GET,
            "/api/v1/labels",
            None,
        ),
        (
            "5xx",
            (500, "application/json", query_primary_error),
            (200, "application/json", query_secondary_error),
            reqwest::Method::POST,
            "/api/v1/query",
            Some("query=up&time=1700000000"),
        ),
    ] {
        let route_path = path.split('?').next().unwrap_or(path);
        if let Ok(mut responses) = primary_responses.lock() {
            responses.insert(
                format!("{method} {route_path}"),
                (
                    primary_response.0,
                    primary_response.1.to_string(),
                    primary_response.2.to_string(),
                ),
            );
        }
        if let Ok(mut responses) = secondary_responses.lock() {
            responses.insert(
                format!("{method} {route_path}"),
                (
                    secondary_response.0,
                    secondary_response.1.to_string(),
                    secondary_response.2.to_string(),
                ),
            );
        }
        let go = send(&client, &format!("{go_http}{path}"), method.clone(), body).await;
        let rust = send(&client, &format!("{rust_http}{path}"), method.clone(), body).await;
        assert_eq!(rust, go, "{name}: response mismatch");
    }

    let go_metrics = scrape(&go_metrics).await;
    let rust_metrics = scrape(&rust_metrics).await;
    let interesting = [
        "cortex_querytee_responses_total",
        "cortex_querytee_responses_compared_total",
        "cortex_querytee_backend_request_duration_seconds_count",
    ];
    for prefix in interesting {
        let go: BTreeMap<_, _> = go_metrics
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, value)| {
                let normalized =
                    name.replace(&format!("127.0.0.1:{HTTP_PORT_GO}"), "127.0.0.1:PORT");
                (normalized, value.clone())
            })
            .collect();
        let rust: BTreeMap<_, _> = rust_metrics
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, value)| {
                let normalized =
                    name.replace(&format!("127.0.0.1:{HTTP_PORT_RUST}"), "127.0.0.1:PORT");
                (normalized, value.clone())
            })
            .collect();
        assert_eq!(
            rust, go,
            "metric {prefix} mismatch
GO={go_metrics:#?}
RUST={rust_metrics:#?}"
        );
    }
}
