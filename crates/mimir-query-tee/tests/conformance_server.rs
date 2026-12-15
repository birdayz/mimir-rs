//! Ported from github.com/grafana/mimir/tools/querytee/proxy.go (router, passthrough, httpgrpc) and
//! dskit/server/server.go (path prefix, gRPC limits, server metrics)

mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::Request as AxumRequest;
use axum::response::Response;
use axum::routing::any;
use axum::Router;
use bytes::Bytes;
use mimir_proto::httpgrpcpb::http_client::HttpClient;
use mimir_proto::httpgrpcpb::HttpRequest;
use mimir_query_tee::router::{clean_path, make_label_value, Dispatch, Handler, ServerRouter};
use mimir_query_tee::{mimir_read_routes, Proxy, ProxyConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, Debug)]
struct Seen {
    method: String,
    uri: String,
    headers: http::HeaderMap,
    body: Vec<u8>,
}

type Captured = Arc<Mutex<Vec<Seen>>>;

async fn spawn_backend() -> (String, Captured) {
    let captured: Captured = Arc::new(Mutex::new(Vec::new()));
    let sink = captured.clone();
    let app = Router::new().fallback(any(move |request: AxumRequest| {
        let sink = sink.clone();
        async move {
            let (parts, body) = request.into_parts();
            let bytes = axum::body::to_bytes(body, usize::MAX)
                .await
                .unwrap_or_default();
            let path = parts.uri.path().to_string();
            if let Ok(mut guard) = sink.lock() {
                guard.push(Seen {
                    method: parts.method.to_string(),
                    uri: parts.uri.to_string(),
                    headers: parts.headers.clone(),
                    body: bytes.to_vec(),
                });
            }
            if path.ends_with("/stream") {
                let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
                tokio::spawn(async move {
                    let _ = tx.send(Ok(Bytes::from_static(b"first"))).await;
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                    let _ = tx.send(Ok(Bytes::from_static(b"second"))).await;
                });
                return Response::new(Body::from_stream(
                    tokio_stream::wrappers::ReceiverStream::new(rx),
                ));
            }
            Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap_or_else(|_| Response::new(Body::empty()))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let addr = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("addr: {e}"));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), captured)
}

fn config(urls: &[String], passthrough: bool) -> ProxyConfig {
    ProxyConfig {
        backend_endpoints: urls.join(","),
        preferred_backend: "0".to_string(),
        backend_read_timeout: mimir_config::GoDuration::from_secs(5),
        pass_through_non_registered_routes: passthrough,
        deprecated_server_http_service_address: "127.0.0.1".to_string(),
        deprecated_server_http_service_port: 0,
        deprecated_server_grpc_service_address: "127.0.0.1".to_string(),
        deprecated_server_grpc_service_port: 0,
        ..Default::default()
    }
}

async fn start(cfg: ProxyConfig, registry: Option<Arc<prometheus::Registry>>) -> Proxy {
    let routes = mimir_read_routes(&cfg);
    let mut proxy = Proxy::new(cfg, common::MockLogger::new(), routes, registry)
        .unwrap_or_else(|e| panic!("new: {e}"));
    proxy.start().await.unwrap_or_else(|e| panic!("start: {e}"));
    proxy
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_else(|e| panic!("client: {e}"))
}

fn hits(captured: &Captured) -> usize {
    captured.lock().map(|g| g.len()).unwrap_or(0)
}

#[test]
fn router_matches_like_gorilla_mux() {
    assert_eq!(clean_path("/api//v1/./x/../query"), "/api/v1/query");
    assert_eq!(clean_path("/api/v1/query/"), "/api/v1/query/");
    assert_eq!(clean_path(""), "/");
    assert_eq!(
        make_label_value("/api/v1/label/{name}/values"),
        "api_v1_label_name_values"
    );
    assert_eq!(make_label_value("/"), "root");
    let routes = mimir_read_routes(&ProxyConfig::default());
    let router = ServerRouter::new("", &routes, false).unwrap_or_else(|e| panic!("{e}"));
    assert!(matches!(
        router.dispatch("GET", "/api/v1/label/job/values"),
        Dispatch::Matched(e) if matches!(e.handler, Handler::Registered(_))
    ));
    assert!(matches!(
        router.dispatch("GET", "/api/v1/label//values"),
        Dispatch::NotFound
    ));
    assert!(matches!(
        router.dispatch("GET", "/api/v1/query/"),
        Dispatch::NotFound
    ));
    assert!(matches!(
        router.dispatch("GET", "/api/v1/read"),
        Dispatch::MethodNotAllowed
    ));
    assert!(matches!(
        router.dispatch("DELETE", "/api/v1/query"),
        Dispatch::MethodNotAllowed
    ));
    let with_passthrough = ServerRouter::new("", &routes, true).unwrap_or_else(|e| panic!("{e}"));
    assert!(matches!(
        with_passthrough.dispatch("GET", "/api/v1/read"),
        Dispatch::Matched(e) if e.handler == Handler::Passthrough
    ));
    let prefixed = ServerRouter::new("/qt/", &routes, false).unwrap_or_else(|e| panic!("{e}"));
    assert!(matches!(
        prefixed.dispatch("GET", "/qt/ready"),
        Dispatch::Matched(_)
    ));
    assert!(matches!(
        prefixed.dispatch("GET", "/ready"),
        Dispatch::NotFound
    ));
    assert!(ServerRouter::new("qt", &routes, false).is_err());
}

// Go: router.Path(route.Path).Methods(route.Methods...) => 405; http.NotFound; mux cleanPath => 301.
#[tokio::test]
async fn method_mismatch_is_405_unknown_is_go_404_and_unclean_path_redirects() {
    let (url, seen) = spawn_backend().await;
    let mut proxy = start(config(&[url], false), None).await;
    let addr = proxy.http_addr().unwrap_or_else(|| panic!("addr"));
    let c = client();

    let r = c
        .get(format!("http://{addr}/api/v1/read"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(r.status().as_u16(), 405);
    assert_eq!(r.text().await.unwrap_or_default(), "");
    let r = c
        .delete(format!("http://{addr}/api/v1/query"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(r.status().as_u16(), 405);
    assert_eq!(hits(&seen), 0);

    for path in ["/nope", "/api/v1/query/"] {
        let r = c
            .get(format!("http://{addr}{path}"))
            .send()
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(r.status().as_u16(), 404, "{path}");
        assert_eq!(r.headers()["content-type"], "text/plain; charset=utf-8");
        assert_eq!(r.headers()["x-content-type-options"], "nosniff");
        assert_eq!(r.text().await.unwrap_or_default(), "404 page not found\n");
    }

    let r = c
        .get(format!("http://{addr}//api/v1/labels?x=1"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(r.status().as_u16(), 301);
    assert_eq!(r.headers()["location"], "/api/v1/labels?x=1");
    assert_eq!(hits(&seen), 0);
    proxy.stop().await;
}

// Go: httputil.NewSingleHostReverseProxy joins the target path, merges queries and streams the response.
#[tokio::test]
async fn passthrough_joins_endpoint_path_merges_query_streams_and_hits_only_preferred() {
    let (preferred, preferred_seen) = spawn_backend().await;
    let (secondary, secondary_seen) = spawn_backend().await;
    let cfg = config(
        &[format!("{preferred}/prometheus?tenant=a"), secondary],
        true,
    );
    let mut proxy = start(cfg, None).await;
    let addr = proxy.http_addr().unwrap_or_else(|| panic!("addr"));
    let c = client();

    let r = c
        .post(format!(
            "http://{addr}/api/v1/cardinality/label_names?limit=2"
        ))
        .header("host", "qt.local")
        .body("payload")
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(r.status().as_u16(), 200);
    {
        let seen = preferred_seen.lock().unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            seen[0].uri,
            "/prometheus/api/v1/cardinality/label_names?tenant=a&limit=2"
        );
        assert_eq!(seen[0].method, "POST");
        assert_eq!(seen[0].body, b"payload");
        assert_eq!(seen[0].headers["host"], "qt.local");
        let xff = seen[0]
            .headers
            .get("x-forwarded-for")
            .and_then(|v| v.to_str().ok())
            .expect("x-forwarded-for header");
        assert!(
            !xff.starts_with("::ffff:"),
            "x-forwarded-for must canonicalize IPv4-mapped IPv6 addresses, got {xff:?}"
        );
    }
    assert_eq!(hits(&secondary_seen), 0);

    let start_at = Instant::now();
    let mut r = c
        .get(format!("http://{addr}/stream"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let first = r
        .chunk()
        .await
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_default();
    assert_eq!(&first[..], b"first");
    assert!(
        start_at.elapsed() < Duration::from_millis(1000),
        "{:?}",
        start_at.elapsed()
    );
    let second = r
        .chunk()
        .await
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_default();
    assert_eq!(&second[..], b"second");
    assert_eq!(hits(&secondary_seen), 0);
    proxy.stop().await;
}

// Go: httpgrpc server serves the same mux and converts 4xx/5xx into gRPC errors.
#[tokio::test]
async fn httpgrpc_shares_the_http_router_and_returns_errors() {
    let (preferred, preferred_seen) = spawn_backend().await;
    let (secondary, secondary_seen) = spawn_backend().await;
    let mut proxy = start(config(&[preferred, secondary], true), None).await;
    let grpc_addr = proxy.grpc_addr().unwrap_or_else(|| panic!("grpc"));
    let mut grpc = HttpClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let call = |method: &str, url: &str| HttpRequest {
        method: method.to_string(),
        url: url.to_string(),
        headers: Vec::new(),
        body: Bytes::new(),
    };

    let ready = grpc
        .handle(call("GET", "/ready"))
        .await
        .unwrap_or_else(|e| panic!("{e}"))
        .into_inner();
    assert_eq!(ready.code, 200);
    assert_eq!(&ready.body[..], b"ready");

    let routed = grpc
        .handle(call("GET", "/api/v1/cardinality/label_names"))
        .await
        .unwrap_or_else(|e| panic!("{e}"))
        .into_inner();
    assert_eq!(routed.code, 200);
    assert_eq!(hits(&preferred_seen), 1);
    assert_eq!(hits(&secondary_seen), 0);

    let mut no_passthrough = start(config(&["http://127.0.0.1:1".to_string()], false), None).await;
    let grpc2 = no_passthrough.grpc_addr().unwrap_or_else(|| panic!("grpc"));
    let mut grpc2 = HttpClient::connect(format!("http://{grpc2}"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let err = grpc2
        .handle(call("GET", "/nope"))
        .await
        .err()
        .unwrap_or_else(|| panic!("expected error"));
    let resp = mimir_proto::grpcutilpb::extract_http_response(&err)
        .unwrap_or_else(|| panic!("no httpgrpc details: {err:?}"));
    assert_eq!(resp.code, 404);
    assert_eq!(&resp.body[..], b"404 page not found\n");
    let err = grpc2
        .handle(call("GET", "/api/v1/read"))
        .await
        .err()
        .unwrap_or_else(|| panic!("expected error"));
    let resp =
        mimir_proto::grpcutilpb::extract_http_response(&err).unwrap_or_else(|| panic!("details"));
    assert_eq!(resp.code, 405);
    proxy.stop().await;
    no_passthrough.stop().await;
}

// Go: dskit router.PathPrefix(cfg.PathPrefix).Subrouter()
#[tokio::test]
async fn server_path_prefix_is_applied() {
    let (url, _) = spawn_backend().await;
    let mut cfg = config(&[url], false);
    cfg.server.server.http_path_prefix = "/qt/".to_string();
    let mut proxy = start(cfg, None).await;
    let addr = proxy.http_addr().unwrap_or_else(|| panic!("addr"));
    let c = client();
    let r = c
        .get(format!("http://{addr}/qt/ready"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(r.status().as_u16(), 200);
    let r = c
        .get(format!("http://{addr}/ready"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(r.status().as_u16(), 404);
    proxy.stop().await;
}

// Go: grpc.MaxRecvMsgSize(cfg.GRPCServerMaxRecvMsgSize), default 100MiB for query-tee.
#[tokio::test]
async fn grpc_max_recv_message_size_is_applied() {
    let big = HttpRequest {
        method: "POST".to_string(),
        url: "/api/v1/query".to_string(),
        headers: Vec::new(),
        body: Bytes::from(vec![b'a'; 5 * 1024 * 1024]),
    };
    let (url, _) = spawn_backend().await;
    let mut proxy = start(config(std::slice::from_ref(&url), false), None).await;
    let addr = proxy.grpc_addr().unwrap_or_else(|| panic!("grpc"));
    let mut grpc = HttpClient::connect(format!("http://{addr}"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let ok = grpc
        .handle(big.clone())
        .await
        .unwrap_or_else(|e| panic!("5MiB under default limit: {e}"));
    assert_eq!(ok.into_inner().code, 200);
    proxy.stop().await;

    let mut cfg = config(&[url], false);
    cfg.server.server.grpc_server_max_recv_msg_size = 1024;
    let mut proxy = start(cfg, None).await;
    let addr = proxy.grpc_addr().unwrap_or_else(|| panic!("grpc"));
    let mut grpc = HttpClient::connect(format!("http://{addr}"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let err = grpc
        .handle(big)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected error"));
    assert!(
        matches!(
            err.code(),
            tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
        ),
        "{err:?}"
    );
    proxy.stop().await;
}

#[tokio::test]
async fn unsupported_server_options_fail_loudly() {
    let (url, _) = spawn_backend().await;
    let mut cfg = config(&[url], false);
    cfg.server.server.http_tls_config.cert_file = "/tmp/cert.pem".to_string();
    let routes = mimir_read_routes(&cfg);
    let mut proxy =
        Proxy::new(cfg, common::MockLogger::new(), routes, None).unwrap_or_else(|e| panic!("{e}"));
    let err = proxy
        .start()
        .await
        .err()
        .unwrap_or_else(|| panic!("start must fail"));
    assert!(err.contains("unsupported server option"), "{err}");
}

// Go: dskit server metrics registered with MetricsNamespace cortex_querytee.
#[tokio::test]
async fn server_metrics_are_registered_and_populated() {
    let (url, _) = spawn_backend().await;
    let registry = Arc::new(prometheus::Registry::new());
    let mut proxy = start(config(&[url], false), Some(registry.clone())).await;
    let addr = proxy.http_addr().unwrap_or_else(|| panic!("addr"));
    let r = client()
        .get(format!("http://{addr}/ready"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(r.text().await.unwrap_or_default(), "ready");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let families = registry.gather();
        let duration = families
            .iter()
            .find(|f| f.get_name() == "cortex_querytee_request_duration_seconds")
            .and_then(|f| {
                f.get_metric().iter().find(|m| {
                    let l: Vec<(&str, &str)> = m
                        .get_label()
                        .iter()
                        .map(|l| (l.get_name(), l.get_value()))
                        .collect();
                    l.contains(&("route", "ready"))
                        && l.contains(&("status_code", "200"))
                        && l.contains(&("method", "GET"))
                        && l.contains(&("ws", "false"))
                })
            });
        if duration.is_some() {
            for name in [
                "cortex_querytee_request_message_bytes",
                "cortex_querytee_response_message_bytes",
                "cortex_querytee_inflight_requests",
                "cortex_querytee_tcp_connections",
                "cortex_querytee_tcp_connections_limit",
                "cortex_querytee_grpc_concurrent_streams_limit",
            ] {
                assert!(
                    families.iter().any(|f| f.get_name() == name),
                    "missing {name}"
                );
            }
            break;
        }
        assert!(
            Instant::now() < deadline,
            "request_duration_seconds never populated"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    proxy.stop().await;
}

// Go: io.ReadAll(req.Body) failure => 500 with the error text instead of a silently empty body.
#[tokio::test]
async fn failed_request_body_read_is_a_500_not_an_empty_forward() {
    let (url, seen) = spawn_backend().await;
    let mut proxy = start(config(&[url], false), None).await;
    let addr = proxy.http_addr().unwrap_or_else(|| panic!("addr"));
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    stream
        .write_all(b"POST /api/v1/query HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: 100\r\n\r\nquery=up")
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    stream.shutdown().await.unwrap_or_else(|e| panic!("{e}"));
    let mut out = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut out)).await;
    let text = String::from_utf8_lossy(&out);
    assert!(text.starts_with("HTTP/1.1 500"), "{text}");
    assert_eq!(hits(&seen), 0);
    proxy.stop().await;
}

// Go: /debug/pprof serves real net/http/pprof; profiles that cannot be produced must not pretend to succeed.
#[tokio::test]
async fn metrics_port_pprof_is_not_a_silent_fake() {
    let registry = Arc::new(prometheus::Registry::new());
    let mut server = mimir_query_tee::instrumentation::InstrumentationServer::new(
        0,
        registry,
        common::MockLogger::new(),
    );
    server.start().await.unwrap_or_else(|e| panic!("{e}"));
    let port = server.addr().unwrap_or_else(|| panic!("addr")).port();
    let c = client();
    let heap = c
        .get(format!("http://127.0.0.1:{port}/debug/pprof/heap"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(heap.status().as_u16(), 501);
    let cmdline = c
        .get(format!("http://127.0.0.1:{port}/debug/pprof/cmdline"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(cmdline.status().as_u16(), 200);
    assert!(!cmdline.text().await.unwrap_or_default().is_empty());
    let other = c
        .get(format!("http://127.0.0.1:{port}/nope"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(other.status().as_u16(), 404);
    server.stop().await;
}

fn metric_gauge_value(reg: &prometheus::Registry, name: &str) -> Option<f64> {
    reg.gather()
        .into_iter()
        .find(|mf| mf.get_name() == name)
        .and_then(|mf| mf.get_metric().first().map(|m| m.get_gauge().get_value()))
}

fn grpc_inflight_value(reg: &prometheus::Registry) -> f64 {
    reg.gather()
        .into_iter()
        .find(|mf| mf.get_name() == "cortex_querytee_inflight_requests")
        .and_then(|mf| {
            mf.get_metric().iter().find_map(|m| {
                let is_grpc = m
                    .get_label()
                    .iter()
                    .any(|lp| lp.get_name() == "method" && lp.get_value() == "gRPC");
                is_grpc.then(|| m.get_gauge().get_value())
            })
        })
        .unwrap_or(0.0)
}

#[tokio::test]
async fn x_forwarded_for_canonicalizes_ipv4_mapped_ipv6_peer_with_and_without_chain() {
    let (preferred, preferred_seen) = spawn_backend().await;
    let target = mimir_query_tee::server::PassthroughTarget {
        endpoint: preferred.parse().expect("backend url"),
        client: client(),
    };
    let mapped_peer = std::net::IpAddr::V6(std::net::Ipv4Addr::LOCALHOST.to_ipv6_mapped());
    assert_eq!(mapped_peer.to_string(), "::ffff:127.0.0.1");

    // Without preexisting X-Forwarded-For header
    let req1 = http::Request::builder()
        .method("GET")
        .uri("/custom/mapped-only")
        .body(Body::empty())
        .unwrap();
    let resp1 = mimir_query_tee::server::reverse_proxy(&target, req1, Some(mapped_peer)).await;
    assert_eq!(resp1.status().as_u16(), 200);

    // With preexisting X-Forwarded-For chain
    let req2 = http::Request::builder()
        .method("GET")
        .uri("/custom/mapped-chain")
        .header("x-forwarded-for", "10.0.0.1, 10.0.0.2")
        .body(Body::empty())
        .unwrap();
    let resp2 = mimir_query_tee::server::reverse_proxy(&target, req2, Some(mapped_peer)).await;
    assert_eq!(resp2.status().as_u16(), 200);

    {
        let seen = preferred_seen.lock().unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(seen.len(), 2);
        assert_eq!(
            seen[0]
                .headers
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok()),
            Some("127.0.0.1"),
            "mapped IPv6 peer ::ffff:127.0.0.1 must canonicalize to 127.0.0.1"
        );
        assert_eq!(
            seen[1]
                .headers
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok()),
            Some("10.0.0.1, 10.0.0.2, 127.0.0.1"),
            "mapped IPv6 peer must append canonical 127.0.0.1 to existing XFF chain"
        );
    }

    // Also exercise a real dual-stack [::] listener dialed over IPv4 when supported by host OS.
    if let Ok(probe) = tokio::net::TcpListener::bind(("::", 0)).await {
        drop(probe);
        let mut dual_cfg = config(&[preferred], true);
        dual_cfg.deprecated_server_http_service_address = String::new();
        let mut proxy = start(dual_cfg, None).await;
        let port = proxy.http_addr().expect("dual addr").port();
        let r = client()
            .get(format!("http://127.0.0.1:{port}/custom/dual-stack"))
            .send()
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(r.status().as_u16(), 200);
        {
            let seen = preferred_seen.lock().unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(
                seen.last()
                    .and_then(|s| s.headers.get("x-forwarded-for"))
                    .and_then(|v| v.to_str().ok()),
                Some("127.0.0.1")
            );
        }
        proxy.stop().await;
    }
}

#[tokio::test]
async fn grpc_concurrent_streams_by_conn_max_tracks_per_conn_max_cancellation_and_flags() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let arrived = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let arrived_notify = Arc::new(tokio::sync::Notify::new());

    let app = Router::new().fallback(any({
        let gate = Arc::clone(&gate);
        let arrived = Arc::clone(&arrived);
        let arrived_notify = Arc::clone(&arrived_notify);
        move |_req: AxumRequest| {
            let gate = Arc::clone(&gate);
            let arrived = Arc::clone(&arrived);
            let arrived_notify = Arc::clone(&arrived_notify);
            async move {
                arrived.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                arrived_notify.notify_waiters();
                gate.notified().await;
                Response::builder()
                    .status(200)
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap_or_else(|_| Response::new(Body::empty()))
            }
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_url = format!("http://{}", listener.local_addr().unwrap());
    let backend_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let reg = Arc::new(prometheus::Registry::new());
    let mut proxy = start(config(std::slice::from_ref(&backend_url), true), Some(reg.clone())).await;
    let grpc_addr = proxy.grpc_addr().expect("grpc addr");
    assert_eq!(
        metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
        Some(0.0)
    );

    let endpoint = format!("http://{grpc_addr}");
    let ch1 = tonic::transport::Endpoint::from_shared(endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let ch2 = tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();

    let wait_arrived = |target: usize| {
        let arrived = Arc::clone(&arrived);
        let arrived_notify = Arc::clone(&arrived_notify);
        async move {
            let deadline = Instant::now() + Duration::from_secs(5);
            while arrived.load(std::sync::atomic::Ordering::SeqCst) < target {
                assert!(Instant::now() < deadline, "timed out waiting for {target} backend arrivals");
                let _ = tokio::time::timeout(Duration::from_millis(50), arrived_notify.notified()).await;
            }
        }
    };

    let make_req = || HttpRequest {
        method: "GET".to_string(),
        url: "/custom/blocked".to_string(),
        headers: Vec::new(),
        body: Default::default(),
    };

    // 1 stream on conn 1 + 1 stream on conn 2 => max per conn is 1, total inflight is 2.
    let mut c1_a = HttpClient::new(ch1.clone());
    let mut c2_a = HttpClient::new(ch2.clone());
    let h1 = tokio::spawn(async move { c1_a.handle(make_req()).await });
    let h2 = tokio::spawn(async move { c2_a.handle(make_req()).await });
    wait_arrived(2).await;
    assert_eq!(
        metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
        Some(1.0),
        "1 stream on each of 2 connections must report max=1, not sum=2"
    );
    assert_eq!(grpc_inflight_value(&reg), 2.0);

    // Add a 2nd concurrent stream on conn 1 => conn 1 has 2, conn 2 has 1 => max is 2, inflight is 3.
    let mut c1_b = HttpClient::new(ch1.clone());
    let h3 = tokio::spawn(async move { c1_b.handle(make_req()).await });
    wait_arrived(3).await;
    assert_eq!(
        metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
        Some(2.0),
        "2 streams on conn 1 + 1 on conn 2 must report max=2"
    );
    assert_eq!(grpc_inflight_value(&reg), 3.0);

    // Cancel one stream on conn 1 mid-flight => RAII guard must decrement both gauges without leaking.
    h3.abort();
    let _ = h3.await;
    let cancel_deadline = Instant::now() + Duration::from_secs(5);
    while metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max") != Some(1.0)
        || grpc_inflight_value(&reg) != 2.0
    {
        assert!(
            Instant::now() < cancel_deadline,
            "cancelled stream leaked counts: max={:?}, inflight={}",
            metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
            grpc_inflight_value(&reg)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Release remaining streams and verify drain to 0.
    gate.notify_waiters();
    assert_eq!(h1.await.unwrap().unwrap().into_inner().code, 200);
    assert_eq!(h2.await.unwrap().unwrap().into_inner().code, 200);
    let drain_deadline = Instant::now() + Duration::from_secs(5);
    while metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max") != Some(0.0)
        || grpc_inflight_value(&reg) != 0.0
    {
        assert!(
            Instant::now() < drain_deadline,
            "drained streams did not return to 0: max={:?}, inflight={}",
            metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
            grpc_inflight_value(&reg)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    proxy.stop().await;

    // Verify metric is NOT registered when either config flag is disabled.
    let mut cfg_no_stats = config(std::slice::from_ref(&backend_url), true);
    cfg_no_stats.server.server.grpc_server_stats_tracking_enabled = false;
    let reg_no_stats = Arc::new(prometheus::Registry::new());
    let mut p_no_stats = start(cfg_no_stats, Some(reg_no_stats.clone())).await;
    assert_eq!(
        metric_gauge_value(&reg_no_stats, "grpc_concurrent_streams_by_conn_max"),
        None,
        "metric must be absent when grpc_server_stats_tracking_enabled=false"
    );
    p_no_stats.stop().await;

    let mut cfg_no_max = config(&[backend_url], true);
    cfg_no_max.server.server.grpc_collect_max_streams_by_conn = false;
    let reg_no_max = Arc::new(prometheus::Registry::new());
    let mut p_no_max = start(cfg_no_max, Some(reg_no_max.clone())).await;
    assert_eq!(
        metric_gauge_value(&reg_no_max, "grpc_concurrent_streams_by_conn_max"),
        None,
        "metric must be absent when grpc_collect_max_streams_by_conn=false"
    );
    p_no_max.stop().await;

    backend_task.abort();
}

#[test]
fn stream_tracker_last_close_racing_replacement_open_never_orphans_count() {
    let tracker = Arc::new(mimir_query_tee::server_metrics::StreamTracker::new());
    for _ in 0..2000 {
        tracker.open_stream(42);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let t_close = Arc::clone(&tracker);
        let b_close = Arc::clone(&barrier);
        let closer = std::thread::spawn(move || {
            b_close.wait();
            t_close.close_stream(42);
        });
        let t_open = Arc::clone(&tracker);
        let b_open = Arc::clone(&barrier);
        let opener = std::thread::spawn(move || {
            b_open.wait();
            t_open.open_stream(42);
        });
        closer.join().unwrap();
        opener.join().unwrap();
        assert_eq!(
            tracker.max_streams(),
            1,
            "replacement open racing last close must leave max_streams=1 while replacement is open"
        );
        tracker.close_stream(42);
        assert_eq!(
            tracker.max_streams(),
            0,
            "closing replacement stream must drain max_streams back to 0"
        );
    }
}

#[tokio::test]
async fn grpc_stream_tracking_counts_streams_before_unary_decode_and_cleans_up_on_cancel_or_decode_error() {
    let (backend_url, _captured) = spawn_backend().await;
    let mut cfg = config(&[backend_url], true);
    cfg.server.server.grpc_server_stats_tracking_enabled = true;
    cfg.server.server.grpc_collect_max_streams_by_conn = true;
    let reg = Arc::new(prometheus::Registry::new());
    let mut proxy = start(cfg, Some(reg.clone())).await;
    let grpc_addr = proxy.grpc_addr().unwrap();

    // Open a raw HTTP/2 connection so we can send headers + a partial gRPC frame
    // without ending the request stream (blocking tonic's unary decoder before GrpcService::handle runs).
    let stream = tokio::net::TcpStream::connect(grpc_addr).await.unwrap();
    let io = hyper_util::rt::TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        io,
    )
    .await
    .unwrap();
    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });

    struct ChannelBody {
        rx: tokio::sync::mpsc::Receiver<bytes::Bytes>,
    }
    impl hyper::body::Body for ChannelBody {
        type Data = bytes::Bytes;
        type Error = std::convert::Infallible;
        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
            match self.rx.poll_recv(cx) {
                std::task::Poll::Ready(Some(chunk)) => {
                    std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk))))
                }
                std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
                std::task::Poll::Pending => std::task::Poll::Pending,
            }
        }
    }

    // 1. Partial/stalled unary body: stream is active before protobuf decode finishes.
    let (tx_partial, rx_partial) = tokio::sync::mpsc::channel::<bytes::Bytes>(4);
    // Send a 5-byte gRPC frame header declaring a 100-byte payload, with only 2 bytes sent so far.
    tx_partial
        .send(bytes::Bytes::from_static(&[0, 0, 0, 0, 100, 1, 2]))
        .await
        .unwrap();
    let req = http::Request::builder()
        .method("POST")
        .uri("/httpgrpc.HTTP/Handle")
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(ChannelBody { rx: rx_partial })
        .unwrap();
    let pending_resp = tokio::spawn(sender.send_request(req));

    let deadline = Instant::now() + Duration::from_secs(5);
    while metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max") != Some(1.0)
        || grpc_inflight_value(&reg) != 1.0
    {
        assert!(
            Instant::now() < deadline,
            "stalled pre-decode unary stream was not counted: max={:?}, inflight={}",
            metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
            grpc_inflight_value(&reg)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 2. End the truncated stream => unary decoder rejects the malformed frame, and both gauges must drain to 0.
    drop(tx_partial);
    let resp = pending_resp.await.unwrap().unwrap();
    let _ = http_body_util::BodyExt::collect(resp.into_body()).await;
    let drain_deadline = Instant::now() + Duration::from_secs(5);
    while metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max") != Some(0.0)
        || grpc_inflight_value(&reg) != 0.0
    {
        assert!(
            Instant::now() < drain_deadline,
            "decode-rejected stream leaked counts: max={:?}, inflight={}",
            metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
            grpc_inflight_value(&reg)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 3. Cancellation mid-body must also decrement both gauges cleanly.
    let (tx_cancel, rx_cancel) = tokio::sync::mpsc::channel::<bytes::Bytes>(4);
    tx_cancel
        .send(bytes::Bytes::from_static(&[0, 0, 0, 0, 100, 1, 2]))
        .await
        .unwrap();
    let req2 = http::Request::builder()
        .method("POST")
        .uri("/httpgrpc.HTTP/Handle")
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(ChannelBody { rx: rx_cancel })
        .unwrap();
    let cancel_fut = tokio::spawn(sender.send_request(req2));
    let deadline2 = Instant::now() + Duration::from_secs(5);
    while metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max") != Some(1.0)
        || grpc_inflight_value(&reg) != 1.0
    {
        assert!(Instant::now() < deadline2, "second pre-decode stream not counted");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cancel_fut.abort();
    drop(tx_cancel);
    drop(sender);
    conn_task.abort();
    let drain_deadline2 = Instant::now() + Duration::from_secs(5);
    while metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max") != Some(0.0)
        || grpc_inflight_value(&reg) != 0.0
    {
        assert!(
            Instant::now() < drain_deadline2,
            "cancelled pre-decode stream leaked counts: max={:?}, inflight={}",
            metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
            grpc_inflight_value(&reg)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 4. Unknown RPC methods under /httpgrpc.HTTP/* must not allocate unbounded metric labels (F1).
    for i in 0..12 {
        let unknown_path = format!("/httpgrpc.HTTP/UnknownMethod{i}");
        let req_unknown = http::Request::builder()
            .method("POST")
            .uri(&unknown_path)
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(http_body_util::Empty::<bytes::Bytes>::new())
            .unwrap();
        let stream_u = tokio::net::TcpStream::connect(grpc_addr).await.unwrap();
        let io_u = hyper_util::rt::TokioIo::new(stream_u);
        let (mut sender_u, conn_u) = hyper::client::conn::http2::handshake(
            hyper_util::rt::TokioExecutor::new(),
            io_u,
        )
        .await
        .unwrap();
        let conn_u_task = tokio::spawn(async move {
            let _ = conn_u.await;
        });
        let resp_u = sender_u.send_request(req_unknown).await.unwrap();
        let _ = http_body_util::BodyExt::collect(resp_u.into_body()).await;
        drop(sender_u);
        conn_u_task.abort();
    }
    let drain_unknown_deadline = Instant::now() + Duration::from_secs(5);
    while metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max") != Some(0.0)
        || grpc_inflight_value(&reg) != 0.0
    {
        assert!(
            Instant::now() < drain_unknown_deadline,
            "unknown RPC method leaked counts: max={:?}, inflight={}",
            metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
            grpc_inflight_value(&reg)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let fams = reg.gather();
    let inflight_routes: Vec<String> = fams
        .iter()
        .find(|mf| mf.get_name() == "cortex_querytee_inflight_requests")
        .into_iter()
        .flat_map(|mf| mf.get_metric().iter())
        .filter(|m| {
            m.get_label()
                .iter()
                .any(|lp| lp.get_name() == "method" && lp.get_value() == "gRPC")
        })
        .filter_map(|m| {
            m.get_label()
                .iter()
                .find(|lp| lp.get_name() == "route")
                .map(|lp| lp.get_value().to_string())
        })
        .collect();
    assert!(
        inflight_routes
            .iter()
            .all(|r| r == mimir_query_tee::server::HTTPGRPC_HANDLE_METHOD
                || r == mimir_query_tee::server::UNKNOWN_GRPC_METHOD),
        "unknown RPC methods created unbounded metric routes: {inflight_routes:?}"
    );
    assert!(
        inflight_routes.len() <= 2,
        "expected bounded gRPC route cardinality (<=2), got {inflight_routes:?}"
    );

    proxy.stop().await;
}

#[tokio::test]
async fn grpc_stats_service_holds_inflight_and_stream_guards_until_response_body_completes_errors_or_drops() {
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::task::{Context, Poll};
    use tower::Service;

    type FrameRx =
        tokio::sync::mpsc::Receiver<Result<hyper::body::Frame<bytes::Bytes>, tonic::Status>>;

    struct ControlledRespBody {
        rx: FrameRx,
    }

    impl hyper::body::Body for ControlledRespBody {
        type Data = bytes::Bytes;
        type Error = tonic::Status;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
            self.rx.poll_recv(cx)
        }
    }

    #[derive(Clone)]
    struct ControlledSvc {
        next_rx: Arc<Mutex<Option<FrameRx>>>,
    }

    impl Service<http::Request<tonic::body::BoxBody>> for ControlledSvc {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: http::Request<tonic::body::BoxBody>) -> Self::Future {
            let rx = self
                .next_rx
                .lock()
                .unwrap()
                .take()
                .expect("test must supply body receiver");
            let body = tonic::body::BoxBody::new(ControlledRespBody { rx });
            std::future::ready(Ok(http::Response::new(body)))
        }
    }

    let reg = Arc::new(prometheus::Registry::new());
    let metrics = Arc::new(
        mimir_query_tee::server_metrics::ServerMetrics::new_with_grpc_stats(
            Some(&reg),
            "bytes",
            0,
            true,
            true,
        ),
    );
    let next_rx = Arc::new(Mutex::new(None));
    let mut svc = mimir_query_tee::server::GrpcStatsService::new(
        ControlledSvc {
            next_rx: Arc::clone(&next_rx),
        },
        metrics,
        true,
    );

    let make_req = |path: &str| {
        http::Request::builder()
            .method("POST")
            .uri(path)
            .body(tonic::body::empty_body())
            .unwrap()
    };

    // Case 1: Normal body completion — gauges stay 1 after headers AND after a non-terminal frame,
    // dropping to 0 only once the body returns None.
    let (tx1, rx1) = tokio::sync::mpsc::channel(4);
    *next_rx.lock().unwrap() = Some(rx1);
    let resp1 = svc
        .call(make_req(mimir_query_tee::server::HTTPGRPC_HANDLE_METHOD))
        .await
        .unwrap();
    assert_eq!(
        metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
        Some(1.0),
        "stream gauge dropped at response creation instead of body completion"
    );
    assert_eq!(
        grpc_inflight_value(&reg),
        1.0,
        "inflight gauge dropped at response creation instead of body completion"
    );

    let mut body1 = resp1.into_body();
    tx1.send(Ok(hyper::body::Frame::data(bytes::Bytes::from_static(
        b"chunk",
    ))))
    .await
    .unwrap();
    let frame = http_body_util::BodyExt::frame(&mut body1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        frame.into_data().unwrap(),
        bytes::Bytes::from_static(b"chunk")
    );
    assert_eq!(
        metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
        Some(1.0)
    );
    assert_eq!(grpc_inflight_value(&reg), 1.0);

    drop(tx1);
    assert!(http_body_util::BodyExt::frame(&mut body1).await.is_none());
    assert_eq!(
        metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
        Some(0.0)
    );
    assert_eq!(grpc_inflight_value(&reg), 0.0);

    // Case 2: Body error — gauges stay 1 after headers and drop to 0 on body error frame.
    let (tx2, rx2) = tokio::sync::mpsc::channel(4);
    *next_rx.lock().unwrap() = Some(rx2);
    let resp2 = svc
        .call(make_req(mimir_query_tee::server::HTTPGRPC_HANDLE_METHOD))
        .await
        .unwrap();
    assert_eq!(
        metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
        Some(1.0)
    );
    assert_eq!(grpc_inflight_value(&reg), 1.0);
    let mut body2 = resp2.into_body();
    tx2.send(Err(tonic::Status::internal("stream failed")))
        .await
        .unwrap();
    assert!(http_body_util::BodyExt::frame(&mut body2)
        .await
        .unwrap()
        .is_err());
    assert_eq!(
        metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
        Some(0.0)
    );
    assert_eq!(grpc_inflight_value(&reg), 0.0);

    // Case 3: Early body drop — gauges stay 1 after headers and drop to 0 when body is dropped.
    let (_tx3, rx3) = tokio::sync::mpsc::channel(4);
    *next_rx.lock().unwrap() = Some(rx3);
    let resp3 = svc
        .call(make_req(mimir_query_tee::server::HTTPGRPC_HANDLE_METHOD))
        .await
        .unwrap();
    assert_eq!(
        metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
        Some(1.0)
    );
    assert_eq!(grpc_inflight_value(&reg), 1.0);
    drop(resp3);
    assert_eq!(
        metric_gauge_value(&reg, "grpc_concurrent_streams_by_conn_max"),
        Some(0.0)
    );
    assert_eq!(grpc_inflight_value(&reg), 0.0);
}
