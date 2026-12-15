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

#[tokio::test]
async fn metrics_include_grpc_concurrent_streams_by_conn_max_and_canonical_xff() {
    let (preferred, preferred_seen) = spawn_backend().await;
    let reg = Arc::new(prometheus::Registry::new());
    let mut proxy = start(config(&[preferred], true), Some(reg.clone())).await;
    let addr = proxy.http_addr().unwrap_or_else(|| panic!("addr"));
    let c = client();

    let r = c
        .get(format!("http://{addr}/custom/passthrough?foo=bar"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(r.status().as_u16(), 200);
    {
        let seen = preferred_seen.lock().unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            seen[0]
                .headers
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok()),
            Some("127.0.0.1")
        );
    }

    let families = reg.gather();
    let gauge = families
        .iter()
        .find(|mf| mf.get_name() == "grpc_concurrent_streams_by_conn_max")
        .expect("grpc_concurrent_streams_by_conn_max metric must be registered");
    assert_eq!(gauge.get_metric().len(), 1);
    assert_eq!(gauge.get_metric()[0].get_gauge().get_value(), 0.0);

    proxy.stop().await;
}
