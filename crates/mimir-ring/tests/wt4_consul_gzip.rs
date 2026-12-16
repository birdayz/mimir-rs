//! Ported from Go's net/http/transport.go and dskit's kv/consul/client.go (transparent `Accept-Encoding: gzip` handling, multistream
//! `gzip.NewReader`) as used by github.com/grafana/dskit/kv/consul/client.go: the client sends
//! `Accept-Encoding: gzip` and inflates every response, within bounded wire and decoded sizes.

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

mod bounded {
    use super::*;
    use axum::body::Body;
    use axum::http::{Method, Response};
    use mimir_ring::kv::consul::ConsulBodyLimits;

    #[derive(Clone)]
    struct Reply {
        status: u16,
        gzip: bool,
        stream: bool,
        /// Keep the chunked body open after the last chunk, like a peer that never finishes.
        hold_open: bool,
        body: Vec<u8>,
    }

    async fn reply(State(r): State<Reply>, _m: Method) -> Response<Body> {
        let b = Response::builder()
            .status(r.status)
            .header("X-Consul-Index", "1");
        let b = if r.gzip { b.header("Content-Encoding", "gzip") } else { b };
        if r.stream {
            use futures::StreamExt;
            let chunks: Vec<Result<Vec<u8>, std::io::Error>> =
                r.body.chunks(4096).map(|c| Ok(c.to_vec())).collect();
            let stream = futures::stream::iter(chunks);
            if r.hold_open {
                b.body(Body::from_stream(stream.chain(futures::stream::pending())))
                    .unwrap()
            } else {
                b.body(Body::from_stream(stream)).unwrap()
            }
        } else {
            b.body(Body::from(r.body)).unwrap()
        }
    }

    fn gz(data: &[u8]) -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    fn ok_gz(body: &[u8]) -> Reply {
        Reply { status: 200, gzip: true, stream: false, hold_open: false, body: gz(body) }
    }

    fn pairs_json() -> String {
        serde_json::json!([{
            "Key": "some/key",
            "Value": base64::engine::general_purpose::STANDARD.encode(b"\"hello\""),
            "CreateIndex": 1,
            "ModifyIndex": 1,
        }])
        .to_string()
    }

    async fn kv_for(r: Reply, limits: Option<ConsulBodyLimits>) -> ConsulKv {
        let app = Router::new().fallback(reply).with_state(r);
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
        match limits {
            Some(l) => kv.with_body_limits(l),
            None => kv,
        }
    }

    fn err_text<T>(r: Result<T, mimir_ring::kv::KvError>) -> String {
        match r {
            Ok(_) => panic!("expected an error"),
            Err(e) => e.to_string(),
        }
    }

    #[tokio::test]
    async fn gzip_single_key_get_is_inflated() {
        let kv = kv_for(ok_gz(pairs_json().as_bytes()), None).await;
        let v = kv.get("some/key").await.unwrap().unwrap();
        assert_eq!("\"hello\"", v.downcast_ref::<String>().unwrap());
    }

    #[tokio::test]
    async fn gzip_cas_put_and_delete_replies_are_inflated() {
        let kv = kv_for(ok_gz(b"true"), None).await;
        kv.put("some/key", &"v".to_string()).await.unwrap();
        kv.delete("some/key").await.unwrap();
    }

    #[tokio::test]
    async fn gzip_error_bodies_are_inflated() {
        let kv = kv_for(
            Reply { status: 500, ..ok_gz(b"kaboom from consul") },
            None,
        )
        .await;
        for e in [
            err_text(kv.get("some/key").await),
            err_text(kv.list("some/").await),
            err_text(kv.delete("some/key").await),
            err_text(kv.put("some/key", &"v".to_string()).await),
        ] {
            assert!(e.contains("500") && e.contains("kaboom from consul"), "{e}");
        }
    }

    #[tokio::test]
    async fn multi_member_gzip_is_fully_decoded() {
        let json = pairs_json();
        let (a, b) = json.as_bytes().split_at(json.len() / 2);
        let mut body = gz(a);
        body.extend(gz(b));
        let kv = kv_for(Reply { body, ..ok_gz(b"") }, None).await;
        assert_eq!(vec!["some/key".to_string()], kv.list("some/").await.unwrap());
    }

    #[tokio::test]
    async fn truncated_and_invalid_gzip_are_errors() {
        let mut truncated = gz(pairs_json().as_bytes());
        truncated.truncate(truncated.len() - 6);
        let kv = kv_for(Reply { body: truncated, ..ok_gz(b"") }, None).await;
        assert!(err_text(kv.list("some/").await).contains("gzip"));

        let kv = kv_for(Reply { body: b"not gzip at all".to_vec(), ..ok_gz(b"") }, None).await;
        assert!(err_text(kv.list("some/").await).contains("gzip"));
    }

    #[tokio::test]
    async fn decoded_size_is_bounded_at_the_limit() {
        let limits = ConsulBodyLimits { wire_bytes: 1 << 20, decoded_bytes: 64 << 10 };
        let at_limit = vec![b'a'; 64 << 10];
        let kv = kv_for(ok_gz(&at_limit), Some(limits)).await;
        kv.delete("some/key").await.unwrap();

        let over = vec![b'a'; (64 << 10) + 1];
        let kv = kv_for(ok_gz(&over), Some(limits)).await;
        let e = err_text(kv.delete("some/key").await);
        assert!(e.contains("decoded response exceeds"), "{e}");

        // A valid over-limit member followed by garbage: the size error must come from the first
        // member, before the malformed suffix is ever decoded.
        let mut over_then_garbage = gz(&over);
        over_then_garbage.extend_from_slice(b"\x1f\x8b\x08not a gzip member");
        let kv = kv_for(
            Reply { body: over_then_garbage, ..ok_gz(b"") },
            Some(limits),
        )
        .await;
        let e = err_text(kv.delete("some/key").await);
        assert!(e.contains("decoded response exceeds"), "{e}");

        let bomb = gz(&vec![0u8; 8 << 20]);
        assert!(bomb.len() < limits.wire_bytes);
        let kv = kv_for(Reply { body: bomb, ..ok_gz(b"") }, Some(limits)).await;
        let e = err_text(kv.get("some/key").await);
        assert!(e.contains("decoded response exceeds"), "{e}");
    }

    #[tokio::test]
    async fn decoded_bound_applies_to_error_bodies() {
        let limits = ConsulBodyLimits { wire_bytes: 1 << 20, decoded_bytes: 64 << 10 };
        let kv = kv_for(
            Reply { status: 500, ..ok_gz(&vec![b'e'; 1 << 20]) },
            Some(limits),
        )
        .await;
        let e = err_text(kv.delete("some/key").await);
        assert!(e.contains("Unexpected response code: 500"), "{e}");
        assert!(e.len() < 1 << 10, "error text must not carry the oversized body");
    }

    #[tokio::test]
    async fn wire_limit_rejects_before_the_stream_ends() {
        let limits = ConsulBodyLimits { wire_bytes: 64 << 10, decoded_bytes: 1 << 20 };
        let kv = kv_for(
            Reply {
                status: 200,
                gzip: false,
                stream: true,
                hold_open: true,
                body: vec![b'x'; 256 << 10],
            },
            Some(limits),
        )
        .await;
        let res = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            kv.delete("some/key"),
        )
        .await
        .expect("the oversized body must be rejected without waiting for the stream to end");
        let e = err_text(res);
        assert!(e.contains("response body exceeds"), "{e}");
    }

    #[tokio::test]
    async fn wire_size_is_bounded_with_and_without_content_length() {
        let limits = ConsulBodyLimits { wire_bytes: 64 << 10, decoded_bytes: 1 << 20 };
        for stream in [false, true] {
            let plain = |n: usize| Reply {
                status: 200,
                gzip: false,
                stream,
                hold_open: false,
                body: vec![b'x'; n],
            };
            let kv = kv_for(plain(64 << 10), Some(limits)).await;
            kv.delete("some/key").await.unwrap();

            let kv = kv_for(plain((64 << 10) + 1), Some(limits)).await;
            let e = err_text(kv.delete("some/key").await);
            assert!(e.contains("response body exceeds"), "stream={stream}: {e}");

            let kv = kv_for(Reply { gzip: true, ..plain((64 << 10) + 1) }, Some(limits)).await;
            let e = err_text(kv.delete("some/key").await);
            assert!(e.contains("response body exceeds"), "stream={stream}: {e}");
        }
    }
}
