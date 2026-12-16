//! Regression tests for the distributor / multi-target wiring of `mimir-cmd`
//! (pkg/mimir/modules.go, pkg/mimir/mimir.go, pkg/api/api.go route ownership).

use std::path::Path;
use std::time::{Duration, Instant};

use mimir_cmd::{parse_cli_for_run, run_mimir};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn free_port() -> u16 {
    mimir_common::test_util::free_test_port()
}

struct Resp {
    status: u16,
    head: String,
    body: Vec<u8>,
}

impl Resp {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

async fn http(port: u16, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8]) -> std::io::Result<Resp> {
    let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n", body.len());
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    s.write_all(req.as_bytes()).await?;
    // The server may answer (and close) before reading an oversized body.
    let _ = s.write_all(body).await;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        match s.read(&mut chunk).await {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(e) if buf.is_empty() => return Err(e),
            Err(_) => break,
        }
    }
    let split = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| std::io::Error::other("no header terminator"))?;
    let head = String::from_utf8_lossy(&buf[..split]).into_owned();
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| std::io::Error::other("no status"))?;
    let mut body = buf[split + 4..].to_vec();
    if head.to_ascii_lowercase().contains("transfer-encoding: chunked") {
        body = dechunk(&body);
    }
    Ok(Resp { status, head, body })
}

fn dechunk(mut b: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(pos) = b.windows(2).position(|w| w == b"\r\n") {
        let len = usize::from_str_radix(String::from_utf8_lossy(&b[..pos]).trim(), 16).unwrap_or(0);
        if len == 0 {
            break;
        }
        out.extend_from_slice(&b[pos + 2..pos + 2 + len]);
        b = &b[pos + 2 + len + 2..];
    }
    out
}

fn base_yaml(dir: &Path, extra: &str) -> String {
    let d = dir.display();
    format!(
        "blocks_storage:
  backend: filesystem
  filesystem:
    dir: {d}/blocks
  tsdb:
    dir: {d}/tsdb
  bucket_store:
    sync_dir: {d}/sync
compactor:
  data_dir: {d}/compactor
  sharding_ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
ruler_storage:
  backend: filesystem
  filesystem:
    dir: {d}/rules
ruler:
  rule_path: {d}/ruler
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
store_gateway:
  sharding_ring:
    instance_addr: 127.0.0.1
    replication_factor: 1
    kvstore:
      store: inmemory
ingester:
  ring:
    instance_addr: 127.0.0.1
    instance_id: ingester-0
    replication_factor: 1
    kvstore:
      store: inmemory
distributor:
  ring:
    instance_addr: 127.0.0.1
    instance_id: distributor-wiring-test
    kvstore:
      store: inmemory
querier:
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
query_scheduler:
  ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
memberlist:
  bind_addr: [127.0.0.1]
  bind_port: 0
{extra}"
    )
}

struct Running {
    port: u16,
    handle: tokio::task::JoinHandle<anyhow::Result<()>>,
    _dir: tempfile::TempDir,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Boots `run_mimir` in-process and waits until the HTTP server answers, i.e. the full router
/// for the target was built without panicking.
async fn boot(targets: &str, extra_yaml: &str, extra_args: &[&str]) -> Running {
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("mimir.yaml");
    std::fs::write(&cfg_path, base_yaml(dir.path(), extra_yaml)).unwrap();
    let port = free_port();
    let mut args: Vec<String> = vec![
        format!("-target={targets}"),
        format!("-config.file={}", cfg_path.display()),
        "-activity-tracker.filepath=".to_string(),
        "-server.http-listen-address=127.0.0.1".to_string(),
        format!("-server.http-listen-port={port}"),
        "-server.grpc-listen-address=127.0.0.1".to_string(),
        format!("-server.grpc-listen-port={}", free_port()),
    ];
    args.extend(extra_args.iter().map(|a| a.to_string()));
    let outcome = parse_cli_for_run("mimir", &args);
    assert_eq!(outcome.exit_code, 0, "{targets}: CLI parse failed: {}", outcome.stderr);
    let handle = tokio::spawn(run_mimir(outcome));
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if handle.is_finished() {
            let res = handle.await;
            panic!("{targets}: mimir exited before serving HTTP: {res:?}");
        }
        if http(port, "GET", "/ready", &[], b"").await.is_ok() {
            break;
        }
        assert!(Instant::now() < deadline, "{targets}: HTTP server never came up");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Running { port, handle, _dir: dir }
}

async fn get(r: &Running, path: &str) -> Resp {
    http(r.port, "GET", path, &[("X-Scope-OrgID", "tenant-1")], b"").await.unwrap()
}

/// Waits until the module services are started (GET /ready is 200).
async fn wait_ready(r: &Running) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let resp = http(r.port, "GET", "/ready", &[], b"").await.unwrap();
        if resp.status == 200 {
            return;
        }
        assert!(Instant::now() < deadline, "never ready: {}", resp.text());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

// Live S1 / S2 / cmdapp P0-1: duplicate GET routes (<prefix>/api/v1/status/buildinfo between the
// query-frontend and the ruler, /ingester/ring between ingester, distributor and query-frontend)
// panicked axum's router merge for these target combinations.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_s2_multi_target_routers_build_without_overlapping_routes() {
    for targets in [
        "all",
        "ingester,distributor",
        "distributor,query-frontend",
        "querier,query-frontend",
        "ruler,distributor,ingester,querier,store-gateway",
    ] {
        let r = boot(targets, "", &[]).await;
        let ring = get(&r, "/ingester/ring").await;
        assert_eq!(ring.status, 200, "{targets}: /ingester/ring: {}", ring.text());
        if targets == "all" {
            let bi = get(&r, "/prometheus/api/v1/status/buildinfo").await;
            assert_eq!(bi.status, 200, "{targets}: buildinfo {}", bi.text());
        }
    }
}

// A8: the admin index lists the links of every registered module, including the ingester ring,
// querier ring, ruler ring + tenants and store-gateway ring + tenants (pkg/api/api.go AddLinks).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a8_index_page_links_follow_registered_modules() {
    let r = boot("ruler,distributor,ingester,querier,store-gateway", "", &[]).await;
    let index = get(&r, "/").await;
    assert_eq!(index.status, 200);
    let html = index.text();
    for href in [
        "href=\"services\"",
        "href=\"/distributor/ring\"",
        "href=\"/distributor/all_user_stats\"",
        "href=\"/distributor/ha_tracker\"",
        "href=\"ingester/ring\"",
        "href=\"/querier/ring\"",
        "href=\"/ruler/ring\"",
        "href=\"/ruler/tenants\"",
        "href=\"store-gateway/ring\"",
        "href=\"store-gateway/tenants\"",
        "href=\"memberlist\"",
    ] {
        assert!(html.contains(href), "missing {href} in index:\n{html}");
    }
}

// cmdapp P0-2 / P1-2 / dist-am P1-3 / P1-4 / A1 / A7 / P1-2: a distributor joins the
// distributors ring under collectors/distributor, its /distributor/ring page shows itself, the
// disabled HA tracker page is Go's NotFoundHandler, instance limits are exported at startup and a
// push without X-Scope-OrgID is rejected with 401 when multi-tenancy is enabled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributor_joins_ring_and_serves_go_admin_pages() {
    let r = boot("distributor", "", &[]).await;
    wait_ready(&r).await;

    let ring = get(&r, "/distributor/ring").await;
    assert_eq!(ring.status, 200);
    let page = ring.text();
    assert!(page.contains("distributor-wiring-test"), "{page}");
    assert!(page.contains("ACTIVE"), "{page}");

    let ha = get(&r, "/distributor/ha_tracker").await;
    assert_eq!(ha.status, 404);
    assert_eq!(ha.text(), "404 page not found\n");
    let head = ha.head.to_ascii_lowercase();
    assert!(head.contains("content-type: text/plain; charset=utf-8"), "{head}");
    assert!(head.contains("x-content-type-options: nosniff"), "{head}");

    let limits = get(&r, "/metrics?name%5B%5D=cortex_distributor_instance_limits").await.text();
    for line in [
        "cortex_distributor_instance_limits{limit=\"max_inflight_push_requests\"} 2000",
        "cortex_distributor_instance_limits{limit=\"max_inflight_push_requests_bytes\"} 0",
        "cortex_distributor_instance_limits{limit=\"max_ingestion_rate\"} 0",
    ] {
        assert!(limits.contains(line), "missing {line}:\n{limits}");
    }
    let rejected = get(&r, "/metrics?name%5B%5D=cortex_distributor_instance_rejected_requests_total")
        .await
        .text();
    for reason in [
        "distributor_max_inflight_push_requests",
        "distributor_max_inflight_push_requests_bytes",
        "distributor_max_ingestion_rate",
    ] {
        let line = format!("cortex_distributor_instance_rejected_requests_total{{reason=\"{reason}\"}} 0");
        assert!(rejected.contains(&line), "missing {line}:\n{rejected}");
    }

    let metrics = get(&r, "/metrics").await.text();
    assert!(
        !metrics.contains("\ncortex_ingester_"),
        "a distributor must not export ingester metrics"
    );

    let push = http(r.port, "POST", "/api/v1/push", &[("Content-Type", "application/x-protobuf")], b"x")
        .await
        .unwrap();
    assert_eq!(push.status, 401);
    assert_eq!(push.text(), "no org id\n");
    for path in ["/otlp/v1/metrics"] {
        let resp = http(r.port, "POST", path, &[], b"").await.unwrap();
        assert_eq!(resp.status, 401, "{path}");
        assert_eq!(resp.text(), "no org id\n", "{path}");
    }
}

// dist-am P0-4 / P0-5: remote-write bodies above axum's 2 MiB default are accepted up to
// -distributor.max-recv-msg-size, and a snappy block declaring a decoded size above the limit
// is rejected with the Go 400 before decompression.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn push_body_limits_follow_max_recv_msg_size() {
    let r = boot("distributor", "", &["-distributor.max-recv-msg-size=4194304"]).await;
    wait_ready(&r).await;
    let org = ("X-Scope-OrgID", "tenant-1");

    let mut bomb = vec![0x80, 0x80, 0x80, 0x40];
    bomb.extend_from_slice(&[0u8; 64]);
    let resp = http(r.port, "POST", "/api/v1/push", &[org], &bomb).await.unwrap();
    assert_eq!(resp.status, 400, "{}", resp.text());
    assert_eq!(
        resp.text(),
        "the incoming push request has been rejected because its message size of 134217728 bytes (uncompressed) is larger than the allowed limit of 4194304 bytes (err-mimir-distributor-max-write-message-size). To adjust the related limit, configure -distributor.max-recv-msg-size, or contact your service administrator.\n"
    );

    let big = vec![0u8; 3 << 20];
    let resp = http(r.port, "POST", "/api/v1/push", &[org], &big).await.unwrap();
    assert_ne!(resp.status, 413, "{}", resp.text());

    let too_big = vec![0u8; 5 << 20];
    let resp = http(r.port, "POST", "/api/v1/push", &[org], &too_big).await.unwrap();
    assert_eq!(resp.status, 400, "{}", resp.text());
    assert!(
        resp.text().contains("message size of 5242880 bytes (compressed) is larger than the allowed limit of 4194304 bytes"),
        "{}",
        resp.text()
    );
}

// cmdapp P1-3 / cmdq P1-13: a querier embeds the distributor only for reads; the write path,
// the distributor admin pages and the distributor gRPC service are not exposed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn querier_does_not_expose_the_write_path() {
    let r = boot("querier", "", &[]).await;
    for (method, path) in [
        ("POST", "/api/v1/push"),
        ("POST", "/otlp/v1/metrics"),
        ("GET", "/distributor/ring"),
        ("GET", "/distributor/all_user_stats"),
        ("GET", "/distributor/ha_tracker"),
    ] {
        let resp = http(r.port, method, path, &[("X-Scope-OrgID", "t")], b"").await.unwrap();
        assert_eq!(resp.status, 404, "{method} {path}: {}", resp.text());
    }
    let index = get(&r, "/").await.text();
    assert!(!index.contains("/distributor/ring"), "{index}");
}

// cmdapp P0-3 / P1-8: with ingest storage, a non-ingester target on a Deployment hostname (no
// -<n> suffix) starts: only the ingester ring and the partition ring watcher are built (no
// partition ID is derived), and it serves /ingester/partition-ring.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p0_3_non_ingester_with_ingest_storage_builds_only_ring_watchers() {
    let r = boot(
        "querier",
        "",
        &[
            "-ingest-storage.enabled=true",
            "-ingest-storage.kafka.address=127.0.0.1:1",
            "-ingest-storage.kafka.topic=t",
            "-ingester.ring.instance-id=querier-6f7c9d8b4-x2kqz",
            "-ingester.partition-ring.store=inmemory",
        ],
    )
    .await;
    let page = get(&r, "/ingester/partition-ring").await;
    assert_eq!(page.status, 200, "{}", page.text());
    let ring = get(&r, "/ingester/ring").await;
    assert_eq!(ring.status, 200, "{}", ring.text());
    let index = get(&r, "/").await.text();
    assert!(index.contains("href=\"ingester/partition-ring\""), "{index}");
    let metrics = get(&r, "/metrics").await.text();
    assert!(!metrics.contains("\ncortex_ingester_"), "a querier must not export ingester metrics");
}

// cmdapp P0-4 / P1-1 / dist-am P0-3 / P1-5 / A7 / P1-10: -distributor.ha-tracker.enable turns the
// HA tracker on with Go's default memberlist store (the process memberlist KV), and
// /distributor/ha_tracker renders the ha_tracker_status page / JSON.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ha_tracker_enable_flag_uses_memberlist_and_serves_status_page() {
    let r = boot("distributor", "", &["-distributor.ha-tracker.enable=true"]).await;
    wait_ready(&r).await;
    let page = get(&r, "/distributor/ha_tracker").await;
    assert_eq!(page.status, 200, "{}", page.text());
    let html = page.text();
    assert!(html.starts_with("<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>HA Tracker Status</title>"), "{html}");
    assert!(html.contains("<th>Time Until Failover</th>"), "{html}");
    assert!(page.head.to_ascii_lowercase().contains("content-type: text/html; charset=utf-8"));
    let json = http(r.port, "GET", "/distributor/ha_tracker", &[("Accept", "application/json")], b"")
        .await
        .unwrap();
    assert_eq!(json.status, 200);
    assert!(json.text().starts_with("{\"elected\":null,\"now\":\""), "{}", json.text());
    assert!(json.head.to_ascii_lowercase().contains("content-type: application/json"));
}

// A6 / dist-am P1-9: /distributor/all_user_stats serves Go's sorted JSON array (written by
// json.Encoder, so text/plain with a trailing newline) to JSON clients and ingester_stats.gohtml
// otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_user_stats_serves_go_json_array_and_html_page() {
    let r = boot("ingester,distributor", "", &[]).await;
    wait_ready(&r).await;
    let json = http(r.port, "GET", "/distributor/all_user_stats", &[("Accept", "application/json")], b"")
        .await
        .unwrap();
    assert_eq!(json.status, 200, "{}", json.text());
    assert_eq!(json.text(), "[]\n");
    assert!(json.head.to_ascii_lowercase().contains("content-type: text/plain; charset=utf-8"));
    let html = get(&r, "/distributor/all_user_stats").await;
    assert_eq!(html.status, 200);
    let body = html.text();
    assert!(body.starts_with("<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Ingester Stats</title>"), "{body}");
    assert!(body.contains("which is currently set to 1</b></p>"), "{body}");
    assert!(html.head.to_ascii_lowercase().contains("content-type: text/html; charset=utf-8"));
}
