//! Wire regressions for dskit/kv/etcd/etcd.go and go.etcd.io/etcd/client/v3/{client,watch}.go.
use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::{body::Body, extract::Request, response::IntoResponse, routing::post, Router};
use bytes::{Buf, BufMut, Bytes};
use futures::{stream, StreamExt};
use mimir_common::backoff::BackoffConfig;
use mimir_common::services::ServiceContext;
use mimir_config::{EtcdConfig, GoDuration};
use mimir_proto::ringpb::Desc;
use parking_lot::Mutex;
use prost::Message;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::{
    codec::{DecodeBuf, Decoder, EncodeBuf, Encoder, Streaming},
    server::Grpc,
    transport::Server,
    Code, Status,
};

use super::{rpc::Rpc, wire, Backend, EtcdKv};
use crate::kv::{CasOutcome, Codec, KvClient, ProtoSnappyCodec, StringCodec};

const RANGE: &str = "/etcdserverpb.KV/Range";
const TXN: &str = "/etcdserverpb.KV/Txn";
const DELETE: &str = "/etcdserverpb.KV/DeleteRange";
const WATCH: &str = "/etcdserverpb.Watch/Watch";
const AUTH: &str = "/etcdserverpb.Auth/Authenticate";
const KEY: &[u8] = b"\x0a\x01k";
const CREDS: &[u8] = b"\x0a\x04root\x12\x02pw";
const TOKEN: &[u8] = b"\x12\x03one";
const EMPTY: &[u8] = b"";
const LIMIT: Duration = Duration::from_secs(15);

// Tonic handles framing, trailers and HTTP/2 flow control. Keep the protobuf payloads
// visible to the fixture so a wrong field number in the client cannot round-trip unnoticed.
struct Payload;
impl tonic::codec::Codec for Payload {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = Self;
    type Decoder = Self;
    fn encoder(&mut self) -> Self {
        Self
    }
    fn decoder(&mut self) -> Self {
        Self
    }
}
impl Encoder for Payload {
    type Item = Bytes;
    type Error = Status;
    fn encode(&mut self, item: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put(item);
        Ok(())
    }
}
impl Decoder for Payload {
    type Item = Bytes;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        Ok(Some(src.copy_to_bytes(src.remaining())))
    }
}

struct Exchange {
    path: &'static str,
    request: Bytes,
    token: Option<&'static str>,
    reply: Result<Vec<Bytes>, Status>,
    /// Status delivered on the stream after `reply`'s messages.
    then_error: Option<Status>,
    /// Shut the connection down instead of replying: the client sees no gRPC status.
    lose: bool,
}
impl Exchange {
    fn unary(path: &'static str, req: &'static [u8], reply: &'static [u8]) -> Self {
        Self {
            path,
            request: req.into(),
            token: None,
            reply: Ok(vec![reply.into()]),
            then_error: None,
            lose: false,
        }
    }
    fn lost(path: &'static str, req: &'static [u8]) -> Self {
        Self {
            lose: true,
            ..Self::unary(path, req, EMPTY)
        }
    }
    fn error(path: &'static str, req: &'static [u8], status: Status) -> Self {
        Self {
            reply: Err(status),
            ..Self::unary(path, req, EMPTY)
        }
    }
    fn watch(req: Vec<u8>, messages: Vec<wire::WatchResponse>) -> Self {
        Self {
            path: WATCH,
            request: req.into(),
            token: None,
            reply: Ok(messages
                .into_iter()
                .map(|m| m.encode_to_vec().into())
                .collect()),
            then_error: None,
            lose: false,
        }
    }
    fn then_error(mut self, status: Status) -> Self {
        self.then_error = Some(status);
        self
    }
    fn token(mut self, token: &'static str) -> Self {
        self.token = Some(token);
        self
    }
}

#[derive(Default)]
struct Script {
    steps: VecDeque<Exchange>,
    errors: Vec<String>,
    conns: Vec<std::net::TcpStream>,
}
impl Script {
    /// Keeps a handle on each accepted connection so a lost step can shut it down.
    fn track(script: &Mutex<Self>, sock: TcpStream) -> std::io::Result<TcpStream> {
        let sock = sock.into_std()?;
        script.lock().conns.push(sock.try_clone()?);
        TcpStream::from_std(sock)
    }
    fn router(script: Arc<Mutex<Self>>) -> Router {
        Router::new().fallback(post(move |req: Request| {
            let script = Arc::clone(&script);
            async move {
                let path = req.uri().path().to_owned();
                Grpc::new(Payload)
                    .streaming(
                        tower::service_fn(move |req: tonic::Request<Streaming<Bytes>>| {
                            let script = Arc::clone(&script);
                            let path = path.clone();
                            async move {
                                let token =
                                    req.metadata().get("token").map(|v| v.as_bytes().to_vec());
                                let request =
                                    req.into_inner().message().await?.ok_or_else(|| {
                                        Status::invalid_argument("missing request")
                                    })?;
                                let reply =
                                    {
                                        let mut state = script.lock();
                                        let Some(step) = state.steps.pop_front() else {
                                            state.errors.push(format!("unexpected {path}"));
                                            return Err(Status::unimplemented("unexpected RPC"));
                                        };
                                        if path != step.path
                                            || step.request != request
                                            || token.as_deref() != step.token.map(str::as_bytes)
                                        {
                                            state.errors.push(format!(
                                        "expected {} {:?} token {:?}, got {} {:?} token {:?}",
                                        step.path, step.request, step.token, path, request, token
                                    ));
                                            return Err(Status::invalid_argument("RPC mismatch"));
                                        }
                                        if step.lose {
                                            for conn in state.conns.drain(..) {
                                                let _ = conn.shutdown(std::net::Shutdown::Both);
                                            }
                                            None
                                        } else {
                                            Some((step.reply, step.then_error))
                                        }
                                    };
                                let Some((reply, then_error)) = reply else {
                                    return std::future::pending().await;
                                };
                                Ok(tonic::Response::new(stream::iter(
                                    reply?.into_iter().map(Ok).chain(then_error.map(Err)),
                                )))
                            }
                        }),
                        req,
                    )
                    .await
            }
        }))
    }
}
struct Peer {
    endpoint: String,
    script: Arc<Mutex<Script>>,
    server: tokio::task::JoinHandle<()>,
}
impl Peer {
    async fn tcp(steps: Vec<Exchange>) -> Self {
        Self::with_router(steps, |r| r).await
    }
    async fn with_router(steps: Vec<Exchange>, f: impl FnOnce(Router) -> Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let script = Arc::new(Mutex::new(Script {
            steps: steps.into(),
            ..Default::default()
        }));
        let router = f(Script::router(script.clone()));
        let tracked = script.clone();
        let incoming = stream::unfold(listener, move |l| {
            let tracked = tracked.clone();
            async move {
                let s = l.accept().await.and_then(|p| Script::track(&tracked, p.0));
                Some((s, l))
            }
        });
        let server = tokio::spawn(async move {
            Server::builder()
                .add_routes(router.into())
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        Self {
            endpoint,
            script,
            server,
        }
    }
    fn cfg(&self) -> EtcdConfig {
        EtcdConfig {
            endpoints: vec![self.endpoint.clone()],
            dial_timeout: GoDuration::from_secs(2),
            ..Default::default()
        }
    }
    fn auth_cfg(&self) -> EtcdConfig {
        EtcdConfig {
            username: "root".into(),
            password: "pw".into(),
            ..self.cfg()
        }
    }
    fn check(&self) {
        let s = self.script.lock();
        assert!(s.errors.is_empty(), "{:?}", s.errors);
        assert!(s.steps.is_empty(), "{} unused requests", s.steps.len());
    }
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn watch_request(key: &[u8], end: &[u8], rev: i64) -> Vec<u8> {
    wire::WatchRequest {
        create_request: Some(wire::WatchCreateRequest {
            key: key.to_vec(),
            range_end: end.to_vec(),
            start_revision: rev,
        }),
    }
    .encode_to_vec()
}
fn watch_response(header: i64, created: bool, events: Vec<wire::Event>) -> wire::WatchResponse {
    wire::WatchResponse {
        header: Some(wire::ResponseHeader { revision: header }),
        created,
        events,
        ..Default::default()
    }
}
fn event(key: &str, val: Option<&[u8]>, rev: i64) -> wire::Event {
    wire::Event {
        event_type: i32::from(val.is_none()),
        kv: Some(wire::KeyValue {
            key: key.as_bytes().to_vec(),
            value: val.unwrap_or_default().to_vec(),
            mod_revision: rev,
            version: i64::from(val.is_some()),
        }),
    }
}
async fn read_watch(kv: &EtcdKv, key: &str, count: usize) -> Vec<String> {
    let values = Arc::new(Mutex::new(Vec::new()));
    let seen = values.clone();
    timeout(
        LIMIT,
        kv.watch_key(
            key,
            ServiceContext::background(),
            Box::new(move |v| {
                let mut seen = seen.lock();
                seen.push(*v.downcast::<String>().unwrap());
                seen.len() < count
            }),
        ),
    )
    .await
    .expect("watch failed to deliver");
    Arc::try_unwrap(values).unwrap().into_inner()
}

#[tokio::test]
async fn native_kv_range_list_txn_and_delete() {
    // etcdserverpb/rpc.proto + mvccpb/kv.proto: version=3 and mod_revision=9.
    const OLD: &[u8] = b"\x12\x0a\x0a\x01k\x18\x09\x20\x03\x2a\x01v";
    let peer = Peer::tcp(vec![
        Exchange::unary(RANGE, KEY, OLD),
        Exchange::unary(RANGE, b"\x0a\x01p\x12\x01q\x40\x01", b"\x12\x03\x0a\x01p"),
        Exchange::unary(RANGE, b"\x0a\x01\0\x12\x01\0\x40\x01", EMPTY),
        Exchange::unary(RANGE, KEY, OLD),
        Exchange::unary(
            TXN,
            b"\x0a\x05\x1a\x01k\x20\x03\x12\x08\x12\x06\x0a\x01k\x12\x01u",
            b"\x10\x01",
        ),
        Exchange::unary(DELETE, KEY, EMPTY),
    ])
    .await;
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    assert_eq!(
        *kv.get("k")
            .await
            .unwrap()
            .unwrap()
            .downcast::<String>()
            .unwrap(),
        "v"
    );
    assert_eq!(kv.list("p").await.unwrap(), ["p"]);
    assert!(kv.list("").await.unwrap().is_empty());
    kv.cas(
        "k",
        Box::new(|old| {
            assert_eq!(old.unwrap().downcast_ref::<String>().unwrap(), "v");
            Ok(CasOutcome::Update(Box::new("u".to_owned())))
        }),
    )
    .await
    .unwrap();
    kv.delete("k").await.unwrap();
    peer.check();
}

#[cfg(unix)]
#[tokio::test]
async fn native_range_over_absolute_unix_socket() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("etcd.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let script = Arc::new(Mutex::new(Script {
        steps: vec![Exchange::unary(RANGE, KEY, b"\x12\x06\x0a\x01k\x2a\x01v")].into(),
        ..Default::default()
    }));
    let router = Script::router(script.clone());
    let incoming = stream::unfold(listener, |l| async {
        let s = l.accept().await.map(|p| p.0);
        Some((s, l))
    });
    let server = tokio::spawn(async move {
        Server::builder()
            .add_routes(router.into())
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let peer = Peer {
        endpoint: format!("unix://{}", path.display()),
        script,
        server,
    };
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    assert_eq!(
        *kv.get("k")
            .await
            .unwrap()
            .unwrap()
            .downcast::<String>()
            .unwrap(),
        "v"
    );
    peer.check();
}

#[tokio::test]
async fn resumed_creation_ack_does_not_skip_undelivered_revision() {
    let req = |rev| watch_request(b"k", b"", rev);
    // Store revisions 12/14 in the headers are ahead of the delivered events.
    let peer = Peer::tcp(vec![
        Exchange::watch(req(0), vec![watch_response(8, true, vec![])]),
        Exchange::watch(
            req(8),
            vec![
                watch_response(12, true, vec![]),
                watch_response(12, false, vec![event("k", Some(b"10"), 10)]),
            ],
        ),
        Exchange::watch(req(11), vec![watch_response(12, true, vec![])]),
        Exchange::watch(
            req(11),
            vec![
                watch_response(14, true, vec![]),
                watch_response(14, false, vec![event("k", Some(b"11"), 11)]),
                watch_response(14, false, vec![]),
            ],
        ),
        Exchange::watch(
            req(15),
            vec![
                watch_response(15, true, vec![]),
                watch_response(15, false, vec![event("k", Some(b"15"), 15)]),
            ],
        ),
    ])
    .await;
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    assert_eq!(read_watch(&kv, "k", 3).await, ["10", "11", "15"]);
    peer.check();
}

const REJECT: &str = "etcdserver: authentication failed, invalid user ID or password";
const OLD_REVISION: &str = "etcdserver: revision of auth store is old";
const NO_AUTH: &str = "etcdserver: authentication is not enabled";
const WATCH_K: &[u8] = b"\x0a\x03\x0a\x01k";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn credential_rejection_fails_client_construction() {
    let peer = Peer::tcp(vec![
        Exchange::error(AUTH, CREDS, Status::invalid_argument(REJECT)),
        Exchange::error(AUTH, CREDS, Status::unauthenticated(REJECT)),
    ])
    .await;
    let err = EtcdKv::new(peer.auth_cfg(), Arc::new(StringCodec))
        .err()
        .expect("sync factory published client");
    assert!(err.to_string().contains(REJECT), "{err}");
    let err = EtcdKv::connect(peer.auth_cfg(), Arc::new(StringCodec))
        .await
        .err()
        .expect("async factory published client");
    assert!(err.to_string().contains(REJECT), "{err}");
    peer.check();
}

#[tokio::test]
async fn initial_authentication_is_bounded_by_dial_timeout() {
    let stalled = Peer::with_router(vec![], |r| {
        r.route(AUTH, post(|| async { std::future::pending::<()>().await }))
    })
    .await;
    let cfg = EtcdConfig {
        dial_timeout: GoDuration::from_millis(100),
        ..stalled.auth_cfg()
    };
    let err = timeout(
        Duration::from_secs(3),
        EtcdKv::connect(cfg, Arc::new(StringCodec)),
    )
    .await
    .expect("startup auth never timed out")
    .err()
    .expect("stalled auth was accepted");
    assert!(
        err.to_string().to_ascii_lowercase().contains("deadline"),
        "{err}"
    );
}

#[tokio::test]
async fn empty_credentials_and_auth_not_enabled_use_no_token() {
    let peer = Peer::tcp(vec![
        Exchange::unary(RANGE, KEY, EMPTY),
        Exchange::unary(RANGE, KEY, EMPTY),
        Exchange::error(AUTH, CREDS, Status::failed_precondition(NO_AUTH)),
        Exchange::unary(RANGE, KEY, EMPTY),
        Exchange::error(
            RANGE,
            KEY,
            Status::invalid_argument("etcdserver: user name is empty"),
        ),
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::unary(RANGE, KEY, EMPTY).token("one"),
    ])
    .await;
    for (username, password) in [("root", ""), ("", "pw")] {
        let cfg = EtcdConfig {
            username: username.into(),
            password: password.into(),
            ..peer.cfg()
        };
        let kv = EtcdKv::connect(cfg, Arc::new(StringCodec)).await.unwrap();
        assert!(kv.get("k").await.unwrap().is_none());
    }
    let kv = EtcdKv::connect(peer.auth_cfg(), Arc::new(StringCodec))
        .await
        .unwrap();
    assert!(kv.get("k").await.unwrap().is_none());
    assert!(kv.get("k").await.unwrap().is_none());
    peer.check();
}

#[tokio::test]
async fn initial_authentication_fails_over_on_unavailable() {
    let unavailable = Peer::tcp(vec![Exchange::error(
        AUTH,
        CREDS,
        Status::unavailable("connection lost"),
    )])
    .await;
    let good = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::unary(RANGE, KEY, EMPTY).token("one"),
    ])
    .await;
    let cfg = EtcdConfig {
        endpoints: vec![unavailable.endpoint.clone(), good.endpoint.clone()],
        ..good.auth_cfg()
    };
    let kv = EtcdKv::connect(cfg, Arc::new(StringCodec)).await.unwrap();
    assert!(kv.get("k").await.unwrap().is_none());
    unavailable.check();
    good.check();
}

#[tokio::test]
async fn stale_token_refreshes_unary_and_watch_but_rejected_refresh_fails() {
    let peer = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::error(RANGE, KEY, Status::invalid_argument(OLD_REVISION)).token("one"),
        Exchange::unary(AUTH, CREDS, b"\x12\x03two"),
        Exchange::unary(RANGE, KEY, EMPTY).token("two"),
        Exchange::error(WATCH, WATCH_K, Status::invalid_argument(OLD_REVISION)).token("two"),
        Exchange::unary(AUTH, CREDS, b"\x12\x05three"),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        )
        .token("three"),
        Exchange::error(
            RANGE,
            KEY,
            Status::unauthenticated("etcdserver: invalid auth token"),
        )
        .token("three"),
        Exchange::error(AUTH, CREDS, Status::invalid_argument(REJECT)),
    ])
    .await;
    let kv = EtcdKv::connect(peer.auth_cfg(), Arc::new(StringCodec))
        .await
        .unwrap();
    assert!(kv.get("k").await.unwrap().is_none());
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    let err = kv.get("k").await.unwrap_err();
    assert!(err.to_string().contains(REJECT), "{err}");
    peer.check();
}

#[tokio::test]
async fn transient_watch_reauthentication_failure_reconnects() {
    let expired = || {
        Exchange::error(
            WATCH,
            WATCH_K,
            Status::unauthenticated("etcdserver: invalid auth token"),
        )
        .token("one")
    };
    let peer = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        expired(),
        Exchange::error(AUTH, CREDS, Status::unavailable("etcdserver: no leader")),
        expired(),
        Exchange::unary(AUTH, CREDS, b"\x12\x03two"),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        )
        .token("two"),
    ])
    .await;
    let kv = EtcdKv::connect(peer.auth_cfg(), Arc::new(StringCodec))
        .await
        .unwrap();
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    peer.check();
}

fn stale_watch(token: &'static str) -> Exchange {
    Exchange::error(
        WATCH,
        WATCH_K,
        Status::unauthenticated("etcdserver: invalid auth token"),
    )
    .token(token)
}

fn two_peer_auth_cfg(first: &Peer, second: &Peer) -> EtcdConfig {
    EtcdConfig {
        endpoints: vec![first.endpoint.clone(), second.endpoint.clone()],
        ..first.auth_cfg()
    }
}

#[tokio::test]
async fn watch_fails_over_from_a_peer_that_keeps_rejecting_refreshed_tokens() {
    let lagging = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        stale_watch("one"),
        Exchange::unary(AUTH, CREDS, b"\x12\x03two"),
    ])
    .await;
    let healthy = Peer::tcp(vec![Exchange::watch(
        WATCH_K.to_vec(),
        vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
    )
    .token("two")])
    .await;
    let kv = EtcdKv::connect(two_peer_auth_cfg(&lagging, &healthy), Arc::new(StringCodec))
        .await
        .unwrap();
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    lagging.check();
    healthy.check();
}

#[tokio::test]
async fn watch_keeps_sweeping_peers_after_a_refresh_when_the_first_peer_rejects_the_token() {
    let lagging = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::error(WATCH, WATCH_K, Status::unavailable("etcdserver: no leader")).token("one"),
        Exchange::unary(AUTH, CREDS, b"\x12\x03two"),
        stale_watch("two"),
    ])
    .await;
    let healthy = Peer::tcp(vec![
        stale_watch("one"),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        )
        .token("two"),
    ])
    .await;
    let kv = EtcdKv::connect(two_peer_auth_cfg(&lagging, &healthy), Arc::new(StringCodec))
        .await
        .unwrap();
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    lagging.check();
    healthy.check();
}

#[tokio::test]
async fn watch_survives_a_recovering_peer_while_another_keeps_rejecting_the_refreshed_token() {
    let recovering = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::error(WATCH, WATCH_K, Status::unavailable("etcdserver: no leader")).token("one"),
        Exchange::unary(AUTH, CREDS, b"\x12\x03two"),
        Exchange::error(WATCH, WATCH_K, Status::unavailable("etcdserver: no leader")).token("two"),
        Exchange::error(WATCH, WATCH_K, Status::unavailable("etcdserver: no leader")).token("two"),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        )
        .token("two"),
    ])
    .await;
    let rejecting = Peer::tcp(vec![
        stale_watch("one"),
        stale_watch("two"),
        stale_watch("two"),
    ])
    .await;
    let kv = EtcdKv::connect(
        two_peer_auth_cfg(&recovering, &rejecting),
        Arc::new(StringCodec),
    )
    .await
    .unwrap();
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    recovering.check();
    rejecting.check();
}

#[tokio::test]
async fn watch_fails_over_after_a_mid_stream_stale_token() {
    let first = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::watch(WATCH_K.to_vec(), vec![watch_response(5, true, vec![])])
            .then_error(Status::unauthenticated("etcdserver: invalid auth token"))
            .token("one"),
        Exchange::unary(AUTH, CREDS, b"\x12\x03two"),
    ])
    .await;
    let second = Peer::tcp(vec![Exchange::watch(
        watch_request(b"k", b"", 5),
        vec![watch_response(6, false, vec![event("k", Some(b"ok"), 6)])],
    )
    .token("two")])
    .await;
    let kv = EtcdKv::connect(two_peer_auth_cfg(&first, &second), Arc::new(StringCodec))
        .await
        .unwrap();
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    first.check();
    second.check();
}

#[tokio::test]
async fn watch_stops_once_every_peer_rejects_the_refreshed_token() {
    let first = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        stale_watch("one"),
        Exchange::unary(AUTH, CREDS, b"\x12\x03two"),
        stale_watch("two"),
    ])
    .await;
    let second = Peer::tcp(vec![stale_watch("two")]).await;
    let kv = EtcdKv::connect(two_peer_auth_cfg(&first, &second), Arc::new(StringCodec))
        .await
        .unwrap();
    let delivered = Arc::new(AtomicBool::new(false));
    let seen = delivered.clone();
    timeout(
        LIMIT,
        kv.watch_key(
            "k",
            ServiceContext::background(),
            Box::new(move |_| {
                seen.store(true, Ordering::Relaxed);
                false
            }),
        ),
    )
    .await
    .expect("watch must give up once every peer rejected the refreshed token");
    assert!(!delivered.load(Ordering::Relaxed));
    first.check();
    second.check();
}

#[tokio::test]
async fn w22_watch_delete_parity_for_key_and_prefix() {
    let codec = Arc::new(ProtoSnappyCodec::<Desc>::new("ringDesc"));
    let mut desc = Desc::default();
    desc.ingesters.insert("live".into(), Default::default());
    let encoded = codec.encode(&desc).unwrap();
    let peer = Peer::tcp(vec![
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(
                2,
                false,
                vec![event("k", Some(b"v"), 1), event("k", None, 2)],
            )],
        ),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(
                2,
                false,
                vec![event("k", None, 1), event("k", Some(&encoded), 2)],
            )],
        ),
        Exchange::watch(
            watch_request(b"p/", b"p0", 0),
            vec![watch_response(
                2,
                false,
                vec![event("p/1", None, 1), event("p/2", Some(b"ok"), 2)],
            )],
        ),
    ])
    .await;
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    assert_eq!(read_watch(&kv, "k", 2).await, ["v", ""]);
    let proto = EtcdKv::new(peer.cfg(), codec).unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    timeout(
        LIMIT,
        proto.watch_key(
            "k",
            ServiceContext::background(),
            Box::new(move |v| {
                tx.send(v.downcast::<Desc>().unwrap().ingesters.contains_key("live"))
                    .unwrap();
                false
            }),
        ),
    )
    .await
    .unwrap();
    assert!(rx.try_recv().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    timeout(
        LIMIT,
        kv.watch_prefix(
            "p/",
            ServiceContext::background(),
            Box::new(move |k, v| {
                tx.send((k.to_owned(), *v.downcast::<String>().unwrap()))
                    .unwrap();
                false
            }),
        ),
    )
    .await
    .unwrap();
    assert_eq!(rx.try_recv().unwrap(), ("p/2".into(), "ok".into()));
    peer.check();
}

#[tokio::test]
async fn rkw07_etcd_range_waits_on_an_endpoint_that_only_answers_keepalive() {
    // Withhold a Range reply indefinitely, even though the HTTP/2 connection stays healthy. clientv3
    // has no timeout of its own and no failover here: the caller's context ends the wait.
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let stalled = Peer::with_router(vec![], move |r| {
        r.route(
            RANGE,
            post(move || {
                h.fetch_add(1, Ordering::Relaxed);
                async { std::future::pending::<()>().await }
            }),
        )
    })
    .await;
    let other = Peer::tcp(vec![]).await;
    let cfg = EtcdConfig {
        endpoints: vec![stalled.endpoint.clone(), other.endpoint.clone()],
        dial_timeout: GoDuration::from_millis(250),
        ..Default::default()
    };
    let kv = EtcdKv::new(cfg, Arc::new(StringCodec)).unwrap();
    assert!(timeout(Duration::from_secs(2), kv.get("k")).await.is_err());
    assert_eq!(hits.load(Ordering::Relaxed), 1, "Range was replayed");
    other.check();
}

#[tokio::test]
async fn w34_etcd_watch_64mib_cap_and_multi_message_drain() {
    let first = Arc::new(AtomicBool::new(true));
    // Never send the payload or end the stream. Only rejecting the advertised gRPC
    // length can get us to the second Watch; EOF is not a substitute for the cap.
    let peer = Peer::with_router(
        vec![Exchange::watch(
            WATCH_K.to_vec(),
            vec![
                watch_response(2, false, vec![event("k", Some(b"v1"), 2)]),
                watch_response(3, false, vec![event("k", Some(b"v2"), 3)]),
            ],
        )],
        move |r| {
            r.layer(axum::middleware::from_fn(
                move |req: Request, next: axum::middleware::Next| {
                    let oversized = first.swap(false, Ordering::Relaxed);
                    async move {
                        if oversized {
                            assert_eq!(req.uri().path(), WATCH);
                            let header = Bytes::from_static(b"\x00\x04\x00\x00\x01");
                            let body = Body::from_stream(
                                stream::iter([Ok::<_, Infallible>(header)])
                                    .chain(stream::pending()),
                            );
                            ([("content-type", "application/grpc")], body).into_response()
                        } else {
                            next.run(req).await
                        }
                    }
                },
            ))
        },
    )
    .await;
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    assert_eq!(read_watch(&kv, "k", 2).await, ["v1", "v2"]);
    peer.check();
}

// Regression: initial authentication shared one dial timeout across serial peer attempts,
// so a peer 0 that stalled for the whole timeout failed startup before the healthy peer 1
// was ever tried. client/v3 dials every endpoint through its balancer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_authentication_fails_over_from_stalled_peer() {
    // Accepts TCP but never speaks HTTP/2.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_endpoint = format!("http://{}", silent.local_addr().unwrap());
    let silent_server = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = silent.accept().await {
            held.push(sock);
        }
    });
    // Completes the HTTP/2 handshake but never answers Authenticate.
    let auth_hits = Arc::new(AtomicUsize::new(0));
    let hits = auth_hits.clone();
    let stalled_rpc = Peer::with_router(vec![], move |r| {
        r.route(
            AUTH,
            post(move || {
                hits.fetch_add(1, Ordering::Relaxed);
                async { std::future::pending::<()>().await }
            }),
        )
    })
    .await;

    for stalled in [silent_endpoint.clone(), stalled_rpc.endpoint.clone()] {
        let good = Peer::tcp(vec![
            Exchange::unary(AUTH, CREDS, TOKEN),
            Exchange::unary(RANGE, KEY, EMPTY).token("one"),
            Exchange::unary(RANGE, KEY, EMPTY).token("one"),
        ])
        .await;
        let cfg = EtcdConfig {
            endpoints: vec![stalled.clone(), good.endpoint.clone()],
            dial_timeout: GoDuration::from_millis(300),
            ..good.auth_cfg()
        };
        let kv = timeout(
            Duration::from_secs(5),
            EtcdKv::connect(cfg, Arc::new(StringCodec)),
        )
        .await
        .expect("startup hung")
        .unwrap_or_else(|e| panic!("stalled peer {stalled} blocked failover: {e}"));
        for _ in 0..2 {
            assert!(timeout(Duration::from_secs(5), kv.get("k"))
                .await
                .unwrap()
                .unwrap()
                .is_none());
        }
        good.check();
    }
    assert_eq!(auth_hits.load(Ordering::Relaxed), 1);
    silent_server.abort();
}

fn large_range_response() -> (wire::RangeResponse, usize) {
    const SIZE: usize = 65 * 1024 * 1024;
    let resp = wire::RangeResponse {
        header: Some(wire::ResponseHeader { revision: 7 }),
        kvs: vec![wire::KeyValue {
            key: b"k".to_vec(),
            value: vec![b'x'; SIZE],
            mod_revision: 6,
            version: 1,
        }],
    };
    (resp, SIZE)
}

// Regression: a 64 MiB receive cap on unary RPCs rejected large unpaged Range responses,
// wedging prefix-watch recovery after compaction on the same revision forever. client/v3
// receives up to math.MaxInt32 bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_and_compacted_watch_recovery_accept_responses_over_64mib() {
    let (range, size) = large_range_response();
    let range = Bytes::from(range.encode_to_vec());
    assert!(range.len() > 64 * 1024 * 1024);
    let compacted = wire::WatchResponse {
        header: Some(wire::ResponseHeader { revision: 7 }),
        canceled: true,
        compact_revision: 5,
        cancel_reason: "mvcc: required revision has been compacted".into(),
        ..Default::default()
    };
    let large_range = || Exchange {
        path: RANGE,
        request: Bytes::from_static(KEY),
        token: None,
        reply: Ok(vec![range.clone()]),
        then_error: None,
        lose: false,
    };
    let peer = Peer::tcp(vec![
        large_range(),
        Exchange::watch(WATCH_K.to_vec(), vec![compacted]),
        large_range(),
    ])
    .await;
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    let value = timeout(LIMIT, kv.get("k"))
        .await
        .expect("range hung")
        .expect("large range rejected")
        .expect("missing key");
    assert_eq!(value.downcast::<String>().unwrap().len(), size);
    let recovered = read_watch(&kv, "k", 1).await;
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].len(), size);
    peer.check();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_does_not_exit_when_concurrent_unary_refresh_occurs_between_peer_rejections() {
    // Peer 0 starts with token "one", rejects watch -> watch refreshes to "two".
    // Peer 1 rejects "two" (stale_peers = {1}), Peer 0 is transiently unavailable -> watch backs off.
    // While watch is in backoff, a concurrent unary Range hits stale token "two" and refreshes to "three".
    // On the next sweep with "three", Peer 1 is unavailable and Peer 0 rejects "three".
    // Without clearing stale_peers on token change, {1} U {0} would reach peer_count (2) and exit.
    let first = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        stale_watch("one"),
        Exchange::unary(AUTH, CREDS, b"\x12\x03two"),
        Exchange::error(WATCH, WATCH_K, Status::unavailable("etcdserver: no leader")).token("two"),
        // Concurrent unary get("k") refreshes "two" -> "three".
        Exchange::error(RANGE, KEY, Status::invalid_argument(OLD_REVISION)).token("two"),
        Exchange::unary(AUTH, CREDS, b"\x12\x05three"),
        Exchange::unary(RANGE, KEY, EMPTY).token("three"),
        // Watch sweeps with "three": peer 0 rejects "three".
        stale_watch("three"),
    ])
    .await;
    let second = Peer::tcp(vec![
        stale_watch("two"),
        Exchange::error(WATCH, WATCH_K, Status::unavailable("etcdserver: no leader"))
            .token("three"),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        )
        .token("three"),
    ])
    .await;

    let kv = Arc::new(
        EtcdKv::connect(two_peer_auth_cfg(&first, &second), Arc::new(StringCodec))
            .await
            .unwrap(),
    );
    let watch_kv = Arc::clone(&kv);
    let watch_task = tokio::spawn(async move { read_watch(&watch_kv, "k", 1).await });

    // Wait until Peer 1 rejected "two" and Peer 0 returned Unavailable for "two" (4 steps left on first).
    timeout(LIMIT, async {
        while first.script.lock().steps.len() > 4 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for first sweep on token two");

    // Trigger concurrent unary refresh from "two" -> "three" before the next watch attempt.
    assert!(timeout(LIMIT, kv.get("k"))
        .await
        .unwrap()
        .unwrap()
        .is_none());

    let delivered = timeout(LIMIT, watch_task)
        .await
        .expect("watch hung")
        .unwrap();
    assert_eq!(delivered, ["ok"]);
    first.check();
    second.check();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_rechecks_current_token_before_exiting_after_all_peers_reject_old_token() {
    // Both peers reject "two", but while peer 0 is handling its "two" watch request, a concurrent
    // unary get("k") refreshes the shared token to "three". Re-checking rpc.token() == token before
    // exiting lets the watch retry immediately with "three" instead of abandoning the watch.
    let reject_reached = Arc::new(tokio::sync::Notify::new());
    let unary_done = Arc::new(tokio::sync::Notify::new());
    let watch_hits = Arc::new(AtomicUsize::new(0));
    let auth_hits = Arc::new(AtomicUsize::new(0));
    let range_hits = Arc::new(AtomicUsize::new(0));

    let rr = Arc::clone(&reject_reached);
    let ud = Arc::clone(&unary_done);
    let wh = Arc::clone(&watch_hits);
    let ah = Arc::clone(&auth_hits);
    let rh = Arc::clone(&range_hits);

    let first = Peer::with_router(vec![], move |router| {
        let rr_w = Arc::clone(&rr);
        let ud_w = Arc::clone(&ud);
        let wh_w = Arc::clone(&wh);
        let ah_a = Arc::clone(&ah);
        let rh_r = Arc::clone(&rh);
        router
            .route(
                AUTH,
                post(move |req: Request| {
                    let ah = Arc::clone(&ah_a);
                    async move {
                        let n = ah.fetch_add(1, Ordering::SeqCst);
                        let tok: &'static [u8] = match n {
                            0 => TOKEN,
                            1 => b"\x12\x03two",
                            _ => b"\x12\x05three",
                        };
                        Grpc::new(Payload)
                            .unary(
                                tower::service_fn(move |_r: tonic::Request<Bytes>| async move {
                                    Ok::<_, Status>(tonic::Response::new(Bytes::from_static(tok)))
                                }),
                                req,
                            )
                            .await
                            .into_response()
                    }
                }),
            )
            .route(
                RANGE,
                post(move |req: Request| {
                    let rh = Arc::clone(&rh_r);
                    async move {
                        let n = rh.fetch_add(1, Ordering::SeqCst);
                        Grpc::new(Payload)
                            .unary(
                                tower::service_fn(move |_r: tonic::Request<Bytes>| async move {
                                    if n == 0 {
                                        Err(Status::invalid_argument(OLD_REVISION))
                                    } else {
                                        Ok(tonic::Response::new(Bytes::from_static(EMPTY)))
                                    }
                                }),
                                req,
                            )
                            .await
                            .into_response()
                    }
                }),
            )
            .route(
                WATCH,
                post(move |req: Request| {
                    let rr = Arc::clone(&rr_w);
                    let ud = Arc::clone(&ud_w);
                    let wh = Arc::clone(&wh_w);
                    async move {
                        let n = wh.fetch_add(1, Ordering::SeqCst);
                        Grpc::new(Payload)
                            .streaming(
                                tower::service_fn(move |_r: tonic::Request<Streaming<Bytes>>| {
                                    let rr = Arc::clone(&rr);
                                    let ud = Arc::clone(&ud);
                                    async move {
                                        if n == 1 {
                                            // Second watch hit on peer 0 is with token "two"
                                            // after peer 1 already rejected "two". Pause until
                                            // the concurrent unary RPC refreshes to "three".
                                            rr.notify_one();
                                            ud.notified().await;
                                        }
                                        Err::<
                                            tonic::Response<
                                                stream::Iter<
                                                    std::vec::IntoIter<Result<Bytes, Status>>,
                                                >,
                                            >,
                                            Status,
                                        >(
                                            Status::unauthenticated(
                                                "etcdserver: invalid auth token",
                                            ),
                                        )
                                    }
                                }),
                                req,
                            )
                            .await
                            .into_response()
                    }
                }),
            )
    })
    .await;

    let second = Peer::tcp(vec![
        stale_watch("two"),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        )
        .token("three"),
    ])
    .await;

    let kv = Arc::new(
        EtcdKv::connect(two_peer_auth_cfg(&first, &second), Arc::new(StringCodec))
            .await
            .unwrap(),
    );
    let watch_kv = Arc::clone(&kv);
    let watch_task = tokio::spawn(async move { read_watch(&watch_kv, "k", 1).await });

    timeout(LIMIT, reject_reached.notified())
        .await
        .expect("peer 0 never saw second watch attempt");

    // Concurrent unary RPC refreshes token from "two" to "three" while peer 0 is mid-rejection.
    assert!(timeout(LIMIT, kv.get("k"))
        .await
        .unwrap()
        .unwrap()
        .is_none());
    unary_done.notify_one();

    let delivered = timeout(LIMIT, watch_task)
        .await
        .expect("watch hung")
        .unwrap();
    assert_eq!(delivered, ["ok"]);
    second.check();
}

#[path = "retry_tests.rs"]
mod retry_tests;
