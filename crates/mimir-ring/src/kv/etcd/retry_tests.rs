//! Retry-budget and readiness regressions for go.etcd.io/etcd/client/v3/retry_interceptor.go.
use super::super::transport::Link;
use super::*;

/// Exponential backoff short enough that retry loops finish within a test.
const FAST: BackoffConfig = BackoffConfig {
    min_backoff: Duration::from_millis(10),
    max_backoff: Duration::from_millis(40),
    max_retries: 0,
};

fn native(kv: &mut EtcdKv) -> &mut Rpc {
    match &mut kv.backend {
        Backend::Native(rpc) => rpc,
        Backend::Mock(_) => unreachable!(),
    }
}

fn range_request() -> wire::RangeRequest {
    wire::RangeRequest {
        key: b"k".to_vec(),
        ..Default::default()
    }
}

#[derive(Clone, Copy)]
enum Abort {
    /// Close the connection without sending response headers, trailers or GOAWAY.
    Close,
    /// Answer with RST_STREAM(CANCEL) before any headers and keep the connection usable.
    Reset,
}

/// Completes the HTTP/2 handshake on the connections its plan assigns an `Abort` to and aborts
/// every request it receives there, after recording its path. Other connections are served by
/// a scripted peer.
struct Flaky {
    endpoint: String,
    connections: Arc<AtomicUsize>,
    aborted: Arc<Mutex<Vec<String>>>,
    script: Arc<Mutex<Script>>,
    tasks: [tokio::task::JoinHandle<()>; 2],
}
impl Flaky {
    async fn new(aborted_connections: usize, abort: Abort, steps: Vec<Exchange>) -> Self {
        Self::planned(move |i| (i < aborted_connections).then_some(abort), steps).await
    }
    /// Connection `i` aborts with `aborts[i]`; later connections are served by the script.
    async fn sequence(aborts: Vec<Abort>, steps: Vec<Exchange>) -> Self {
        Self::planned(move |i| aborts.get(i).copied(), steps).await
    }
    async fn planned(
        plan: impl Fn(usize) -> Option<Abort> + Send + 'static,
        steps: Vec<Exchange>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let script = Arc::new(Mutex::new(Script {
            steps: steps.into(),
            ..Default::default()
        }));
        let router = Script::router(script.clone());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_routes(router.into())
                .serve_with_incoming(UnboundedReceiverStream::new(rx).map(Ok::<_, std::io::Error>))
                .await
                .unwrap();
        });
        let connections = Arc::new(AtomicUsize::new(0));
        let aborted = Arc::new(Mutex::new(Vec::new()));
        let (count, seen) = (connections.clone(), aborted.clone());
        let acceptor = tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                let Some(abort) = plan(count.fetch_add(1, Ordering::SeqCst)) else {
                    let _ = tx.send(sock);
                    continue;
                };
                let seen = seen.clone();
                tokio::spawn(async move {
                    let Ok(mut conn) = h2::server::handshake(sock).await else {
                        return;
                    };
                    while let Some(Ok((req, mut respond))) = conn.accept().await {
                        seen.lock().push(req.uri().path().to_owned());
                        match abort {
                            Abort::Close => return,
                            Abort::Reset => respond.send_reset(h2::Reason::CANCEL),
                        }
                    }
                });
            }
        });
        Self {
            endpoint,
            connections,
            aborted,
            script,
            tasks: [acceptor, server],
        }
    }
    fn aborted(&self) -> Vec<String> {
        self.aborted.lock().clone()
    }
    fn check(&self) {
        let s = self.script.lock();
        assert!(s.errors.is_empty(), "{:?}", s.errors);
        assert!(s.steps.is_empty(), "{} unused requests", s.steps.len());
    }
}
impl Drop for Flaky {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

fn cfg(endpoints: &[&str], dial_ms: i64) -> EtcdConfig {
    EtcdConfig {
        endpoints: endpoints.iter().map(|e| (*e).to_owned()).collect(),
        dial_timeout: GoDuration::from_millis(dial_ms),
        ..Default::default()
    }
}

fn auth(cfg: EtcdConfig) -> EtcdConfig {
    EtcdConfig {
        username: "root".into(),
        password: "pw".into(),
        ..cfg
    }
}

#[tokio::test]
async fn stale_channel_invalidation_keeps_replacement() {
    let peer = Peer::tcp(vec![]).await;
    let rpc = Rpc::new(&peer.cfg()).unwrap();
    let transport = &rpc.peers[0];
    let (a, ..) = transport.channel().await.unwrap();
    assert_eq!(transport.channel().await.unwrap().0, a, "cached channel");
    transport.invalidate_channel(a);
    let (b, ..) = transport.channel().await.unwrap();
    assert_ne!(a, b);
    // A late failure reported against channel a must not evict channel b.
    transport.invalidate_channel(a);
    assert_eq!(transport.channel().await.unwrap().0, b);
    transport.invalidate_channel(b);
    assert_ne!(transport.channel().await.unwrap().0, b);
}

#[tokio::test]
async fn range_returns_wire_status_without_retry() {
    for code in [Code::Unavailable, Code::Unknown, Code::Cancelled] {
        let peer = Peer::tcp(vec![Exchange::error(
            RANGE,
            KEY,
            Status::new(code, "etcdserver: from the wire"),
        )])
        .await;
        let rpc = Rpc::new(&peer.cfg()).unwrap();
        let err = timeout(
            Duration::from_secs(2),
            rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &range_request(), &None),
        )
        .await
        .unwrap_or_else(|_| panic!("{code:?} from etcd was retried"))
        .expect_err("error status accepted");
        assert_eq!(err.code(), code);
        assert_eq!(err.message(), "etcdserver: from the wire");
        // Exactly one Range: a repeat would be recorded as an unexpected RPC.
        peer.check();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authentication_fails_over_when_connection_drops_after_dispatch() {
    let flaky = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let good = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::unary(RANGE, KEY, EMPTY).token("one"),
    ])
    .await;
    let kv = timeout(
        Duration::from_secs(5),
        EtcdKv::connect(
            auth(cfg(&[&flaky.endpoint, &good.endpoint], 300)),
            Arc::new(StringCodec),
        ),
    )
    .await
    .expect("startup hung")
    .expect("startup failed instead of failing over");
    assert!(kv.get("k").await.unwrap().is_none());
    assert_eq!(flaky.aborted(), [AUTH]);
    good.check();

    let only = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let err = timeout(
        Duration::from_secs(5),
        EtcdKv::connect(auth(cfg(&[&only.endpoint], 300)), Arc::new(StringCodec)),
    )
    .await
    .expect("startup hung")
    .err()
    .expect("authenticated against a dropping peer");
    assert!(err.to_string().contains("DeadlineExceeded"), "{err}");
    let aborted = only.aborted();
    assert!(
        aborted.len() >= 2,
        "Authenticate was not retried: {aborted:?}"
    );
    assert!(aborted.iter().all(|p| p == AUTH), "{aborted:?}");
}

#[tokio::test]
async fn dispatched_range_transport_retries_are_bounded() {
    let flaky = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let mut rpc = Rpc::new(&cfg(&[&flaky.endpoint], 500)).unwrap();
    rpc.max_dispatched = 3;
    rpc.reconnect_backoff = FAST;
    let err = timeout(
        Duration::from_secs(10),
        rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &range_request(), &None),
    )
    .await
    .expect("Range retried without bound")
    .expect_err("dropped Range succeeded");
    assert!(
        std::error::Error::source(&*err).is_some(),
        "expected the last transport error, got {err}"
    );
    assert_eq!(flaky.aborted(), [RANGE; 3]);
    assert_eq!(flaky.connections.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn mutation_lost_after_dispatch_is_not_replayed() {
    let flaky = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let fallback = Peer::tcp(vec![]).await;
    let kv = EtcdKv::new(
        cfg(&[&flaky.endpoint, &fallback.endpoint], 500),
        Arc::new(StringCodec),
    )
    .unwrap();
    timeout(Duration::from_secs(5), kv.delete("k"))
        .await
        .expect("delete hung")
        .expect_err("lost Delete reported success");
    timeout(
        Duration::from_secs(5),
        kv.compare_put("k", 0, b"v".to_vec()),
    )
    .await
    .expect("txn hung")
    .expect_err("lost Txn reported success");
    assert_eq!(flaky.aborted(), [DELETE, TXN]);
    // The fallback peer saw no request at all.
    fallback.check();
}

#[tokio::test]
async fn range_retries_after_connection_drops_with_request_in_flight() {
    const VALUE: &[u8] = b"\x12\x06\x0a\x01k\x2a\x01v";
    let flaky = Flaky::new(1, Abort::Close, vec![Exchange::unary(RANGE, KEY, VALUE)]).await;
    let mut kv = EtcdKv::new(cfg(&[&flaky.endpoint], 500), Arc::new(StringCodec)).unwrap();
    native(&mut kv).reconnect_backoff = FAST;
    let value = timeout(LIMIT, kv.get("k"))
        .await
        .expect("range hung")
        .expect("range failed instead of retrying")
        .expect("missing key");
    assert_eq!(*value.downcast::<String>().unwrap(), "v");
    // Attempt 1 reached the aborting connection, attempt 2 a fresh one.
    assert_eq!(flaky.aborted(), [RANGE]);
    assert_eq!(flaky.connections.load(Ordering::SeqCst), 2);
    flaky.check();

    let flaky = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let good = Peer::tcp(vec![Exchange::unary(RANGE, KEY, EMPTY)]).await;
    let kv = EtcdKv::new(
        cfg(&[&flaky.endpoint, &good.endpoint], 500),
        Arc::new(StringCodec),
    )
    .unwrap();
    assert!(timeout(LIMIT, kv.get("k"))
        .await
        .expect("failover hung")
        .expect("failover failed")
        .is_none());
    assert_eq!(flaky.aborted(), [RANGE]);
    good.check();
}

#[tokio::test]
async fn watch_reset_before_headers_reconnects_on_fresh_channel() {
    let flaky = Flaky::new(
        1,
        Abort::Reset,
        vec![Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        )],
    )
    .await;
    let kv = EtcdKv::new(cfg(&[&flaky.endpoint], 500), Arc::new(StringCodec)).unwrap();
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    // The reset connection stays usable; only discarding the channel reaches connection 2.
    assert_eq!(flaky.aborted(), [WATCH]);
    assert!(flaky.connections.load(Ordering::SeqCst) >= 2);
    flaky.check();
}

/// Caches a channel whose tower buffer worker is gone, so `ready()` fails on it locally. Its link
/// still looks ready: a closed one would be redialed first.
fn poison_cached_channel(rpc: &mut Rpc, idx: usize) {
    rpc.peers[idx].clear_channel();
    let rpc = &*rpc;
    std::thread::scope(|s| {
        s.spawn(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let (_, channel, _) = rt.block_on(rpc.peers[idx].channel()).unwrap();
            rpc.peers[idx].install_channel(channel, Link::manual().1);
        })
        .join()
        .unwrap();
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readiness_failure_on_cached_channel_reconnects() {
    const VALUE: &[u8] = b"\x12\x06\x0a\x01k\x2a\x01v";
    let peer = Peer::tcp(vec![
        Exchange::unary(RANGE, KEY, VALUE),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        ),
    ])
    .await;
    let mut kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    native(&mut kv).reconnect_backoff = FAST;

    poison_cached_channel(native(&mut kv), 0);
    let value = timeout(LIMIT, kv.get("k"))
        .await
        .expect("range hung")
        .expect("readiness failure returned as an etcd response")
        .expect("missing key");
    assert_eq!(*value.downcast::<String>().unwrap(), "v");

    poison_cached_channel(native(&mut kv), 0);
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    peer.check();
}

/// Reset answers `Cancelled` with an h2 source; Close loses the connection with another code.
fn assert_transport_error(err: &Status, last: Abort) {
    assert!(
        std::error::Error::source(err).is_some(),
        "expected a transport error, got {err}"
    );
    match last {
        Abort::Reset => assert_eq!(err.code(), Code::Cancelled, "{err}"),
        Abort::Close => assert_ne!(err.code(), Code::Cancelled, "{err}"),
    }
}

#[tokio::test]
async fn dispatched_retries_return_the_final_transport_error() {
    use Abort::{Close, Reset};
    for (aborts, last) in [
        ([Close, Close, Reset], Reset),
        ([Reset, Reset, Close], Close),
    ] {
        let flaky = Flaky::sequence(aborts.to_vec(), vec![]).await;
        let mut rpc = Rpc::new(&cfg(&[&flaky.endpoint], 500)).unwrap();
        rpc.max_dispatched = 3;
        rpc.reconnect_backoff = FAST;
        let err = timeout(
            LIMIT,
            rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &range_request(), &None),
        )
        .await
        .expect("Range retried without bound")
        .expect_err("dropped Range succeeded");
        assert_transport_error(&err, last);
        assert_eq!(flaky.aborted(), [RANGE; 3]);
        assert_eq!(flaky.connections.load(Ordering::SeqCst), 3);
        flaky.check();

        let flaky = Flaky::sequence(aborts.to_vec(), vec![]).await;
        let mut rpc = Rpc::new(&auth(cfg(&[&flaky.endpoint], 5000))).unwrap();
        rpc.max_dispatched = 3;
        let start = tokio::time::Instant::now();
        let err = timeout(Duration::from_secs(3), rpc.authenticate(&None))
            .await
            .expect("Authenticate retried until the dial deadline")
            .expect_err("dropped Authenticate succeeded");
        assert!(start.elapsed() < Duration::from_secs(3));
        assert_ne!(err.code(), Code::DeadlineExceeded, "{err}");
        assert_transport_error(&err, last);
        assert_eq!(flaky.aborted(), [AUTH; 3]);
        flaky.check();
    }
}

// Without the cap, the sweep would end on the earlier wire Unavailable from peer 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn final_lost_reply_wins_over_earlier_wire_unavailable() {
    const FIRST: &str = "etcdserver: first";
    for path in [RANGE, AUTH] {
        let req = if path == RANGE { KEY } else { CREDS };
        let first = Peer::tcp(vec![Exchange::error(path, req, Status::unavailable(FIRST))]).await;
        let last = Peer::tcp(vec![Exchange::lost(path, req)]).await;
        let endpoints = [first.endpoint.as_str(), last.endpoint.as_str()];
        let mut rpc = if path == RANGE {
            Rpc::new(&cfg(&endpoints, 2000))
        } else {
            Rpc::new(&auth(cfg(&endpoints, 2000)))
        }
        .unwrap();
        rpc.max_dispatched = 2;
        rpc.reconnect_backoff = FAST;
        let call = async {
            if path == RANGE {
                rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &range_request(), &None)
                    .await
                    .map(drop)
            } else {
                rpc.authenticate(&None).await
            }
        };
        let err = timeout(LIMIT, call)
            .await
            .expect("hung")
            .expect_err("lost reply succeeded");
        assert_ne!(err.message(), FIRST, "{path} returned the first error");
        assert!(
            std::error::Error::source(&*err).is_some(),
            "{path}: expected the final transport error, got {err}"
        );
        first.check();
        last.check();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_wire_unavailable_at_dispatch_cap_is_not_sent_to_next_peer() {
    // Peer 0 loses dispatch 1, peer 1 cannot be dispatched to in that sweep, and peer 0
    // answers dispatch 2 with a wire Unavailable. Peer 1 would receive dispatch 3.
    let flaky = Flaky::new(
        1,
        Abort::Close,
        vec![Exchange::error(
            RANGE,
            KEY,
            Status::unavailable("etcdserver: no leader"),
        )],
    )
    .await;
    let next = Peer::tcp(vec![]).await;
    let mut rpc = Rpc::new(&cfg(&[&flaky.endpoint, &next.endpoint], 500)).unwrap();
    rpc.max_dispatched = 2;
    rpc.reconnect_backoff = FAST;
    poison_cached_channel(&mut rpc, 1);
    let err = timeout(
        LIMIT,
        rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &range_request(), &None),
    )
    .await
    .expect("range hung")
    .expect_err("Range succeeded");
    assert_eq!(err.code(), Code::Unavailable);
    assert_eq!(err.message(), "etcdserver: no leader");
    assert_eq!(flaky.aborted(), [RANGE]);
    flaky.check();
    next.check();
}

// At the cap, each retryable outcome on peer 0 is returned instead of being sent to peer 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn final_dispatch_outcomes_are_not_sent_to_the_next_peer() {
    let stall = |path: &'static str, hits: Arc<AtomicUsize>| {
        move |r: Router| {
            r.route(
                path,
                post(move || {
                    hits.fetch_add(1, Ordering::Relaxed);
                    async { std::future::pending::<()>().await }
                }),
            )
        }
    };

    let first = Peer::tcp(vec![Exchange::error(
        AUTH,
        CREDS,
        Status::unavailable("etcdserver: no leader"),
    )])
    .await;
    let next = Peer::tcp(vec![]).await;
    let mut rpc = Rpc::new(&auth(cfg(&[&first.endpoint, &next.endpoint], 2000))).unwrap();
    rpc.max_dispatched = 1;
    let err = timeout(LIMIT, rpc.authenticate(&None))
        .await
        .expect("authenticate hung")
        .expect_err("Authenticate succeeded");
    assert_eq!(err.code(), Code::Unavailable);
    assert_eq!(err.message(), "etcdserver: no leader");
    first.check();
    next.check();

    let hits = Arc::new(AtomicUsize::new(0));
    let first = Peer::with_router(vec![], stall(AUTH, hits.clone())).await;
    let next = Peer::tcp(vec![]).await;
    let mut rpc = Rpc::new(&auth(cfg(&[&first.endpoint, &next.endpoint], 500))).unwrap();
    rpc.max_dispatched = 1;
    let err = timeout(LIMIT, rpc.authenticate(&None))
        .await
        .expect("authenticate hung")
        .expect_err("stalled Authenticate succeeded");
    assert_eq!(err.code(), Code::DeadlineExceeded);
    assert_eq!(
        err.message(),
        "etcd authenticate: context deadline exceeded"
    );
    assert_eq!(hits.load(Ordering::Relaxed), 1);
    next.check();

    let hits = Arc::new(AtomicUsize::new(0));
    let first = Peer::with_router(vec![], stall(RANGE, hits.clone())).await;
    let next = Peer::tcp(vec![]).await;
    let mut rpc = Rpc::new(&cfg(&[&first.endpoint, &next.endpoint], 250)).unwrap();
    rpc.max_dispatched = 1;
    rpc.reconnect_backoff = FAST;
    // Unlike Authenticate, Range has no deadline of its own in clientv3: it ends with its caller.
    timeout(
        Duration::from_secs(2),
        rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &range_request(), &None),
    )
    .await
    .expect_err("Range did not wait for its caller");
    assert_eq!(hits.load(Ordering::Relaxed), 1);
    next.check();
}

// Rust charges Range, its stale-token Authenticate and the replay against one cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_token_refresh_and_replay_share_the_dispatch_cap() {
    let stale = || Exchange::error(RANGE, KEY, Status::invalid_argument(OLD_REVISION)).token("one");
    let refresh = || Exchange::unary(AUTH, CREDS, b"\x12\x03two");
    for dial_ms in [0, 2000] {
        let cases = [
            (1, vec![stale()], "one", true),
            (2, vec![stale(), refresh()], "two", true),
            (2, vec![stale(), Exchange::lost(AUTH, CREDS)], "one", false),
            (
                3,
                vec![stale(), refresh(), Exchange::lost(RANGE, KEY).token("two")],
                "two",
                false,
            ),
        ];
        for (cap, steps, token, stale_error) in cases {
            let mut script = vec![Exchange::unary(AUTH, CREDS, TOKEN)];
            script.extend(steps);
            let peer = Peer::tcp(script).await;
            let cfg = auth(cfg(&[&peer.endpoint], dial_ms));
            let mut kv = EtcdKv::connect(cfg, Arc::new(StringCodec)).await.unwrap();
            let rpc = native(&mut kv);
            rpc.max_dispatched = cap;
            rpc.reconnect_backoff = FAST;
            let err = timeout(LIMIT, kv.get("k"))
                .await
                .expect("get hung")
                .expect_err("get succeeded")
                .to_string();
            let case = format!("dial {dial_ms}ms, cap {cap}: {err}");
            assert_eq!(err.contains(OLD_REVISION), stale_error, "{case}");
            if !stale_error {
                assert!(
                    err.contains("transport") || err.contains("connection"),
                    "{case}"
                );
            }
            assert_eq!(
                native(&mut kv).token().await.unwrap().to_str().unwrap(),
                token,
                "{case}"
            );
            peer.check();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authentication_ready_error_on_cached_channel_redials() {
    let peer = Peer::tcp(vec![Exchange::unary(AUTH, CREDS, TOKEN)]).await;
    let mut rpc = Rpc::new(&auth(cfg(&[&peer.endpoint], 2000))).unwrap();
    poison_cached_channel(&mut rpc, 0);
    let (poisoned, ..) = rpc.peers[0].channel().await.unwrap();
    timeout(LIMIT, rpc.authenticate(&None))
        .await
        .expect("authenticate hung")
        .expect("ready() error was returned as an etcd response");
    assert_eq!(rpc.token().await.unwrap().to_str().unwrap(), "one");
    assert_ne!(rpc.peers[0].channel().await.unwrap().0, poisoned);
    peer.check();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authentication_ready_timeout_invalidates_channel_and_retries() {
    use tower::{Service, ServiceExt};
    let peer = Peer::tcp(vec![Exchange::unary(AUTH, CREDS, TOKEN)]).await;
    // Both slots point at the one scripted server. Peer 1 fails readiness at once, so the first
    // sweep reaches no server and the retry of peer 0 has a whole dial timeout of margin.
    let mut rpc = Rpc::new(&auth(cfg(&[&peer.endpoint, &peer.endpoint], 2000))).unwrap();
    poison_cached_channel(&mut rpc, 1);

    // A one-slot buffer whose only message waits forever for a connection: ready() never resolves.
    let stuck = tonic::transport::Endpoint::from_static("http://127.0.0.1:1")
        .buffer_size(1)
        .connect_with_connector_lazy(tower::service_fn(|_: tonic::transport::Uri| {
            std::future::pending::<
                Result<hyper_util::rt::TokioIo<tokio::net::TcpStream>, std::io::Error>,
            >()
        }));
    let mut holder = stuck.clone();
    holder.ready().await.unwrap();
    let _queued = holder.call(tonic::codegen::http::Request::new(tonic::body::empty_body()));
    let (_, link) = Link::manual();
    let hung = rpc.peers[0].install_channel(stuck, link);

    timeout(LIMIT, rpc.authenticate(&None))
        .await
        .expect("authenticate hung")
        .expect("ready() timeout was returned as an etcd response");
    assert_eq!(rpc.token().await.unwrap().to_str().unwrap(), "one");
    assert_eq!(
        rpc.current.load(Ordering::Relaxed),
        0,
        "retry did not reach peer 0"
    );
    assert_ne!(rpc.peers[0].channel().await.unwrap().0, hung);
    peer.check();
}

/// Completes the TCP connection and records what the client sends, but never answers.
struct Silent {
    endpoint: String,
    connections: Arc<AtomicUsize>,
    received: Arc<Mutex<Vec<Vec<u8>>>>,
    script: Arc<Mutex<Script>>,
    tasks: [tokio::task::JoinHandle<()>; 2],
}
impl Silent {
    /// The first `silent` connections stay without a SETTINGS frame; `close` ends them after the
    /// client preface, like a server that rejects the client certificate with TLS 1.3.
    async fn new(silent: usize, close: bool, steps: Vec<Exchange>) -> Self {
        use tokio::io::AsyncReadExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let script = Arc::new(Mutex::new(Script {
            steps: steps.into(),
            ..Default::default()
        }));
        let router = Script::router(script.clone());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_routes(router.into())
                .serve_with_incoming(UnboundedReceiverStream::new(rx).map(Ok::<_, std::io::Error>))
                .await
                .unwrap();
        });
        let connections = Arc::new(AtomicUsize::new(0));
        let received = Arc::new(Mutex::new(Vec::new()));
        let (count, seen) = (connections.clone(), received.clone());
        let acceptor = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let i = count.fetch_add(1, Ordering::SeqCst);
                if i >= silent {
                    let _ = tx.send(sock);
                    continue;
                }
                seen.lock().push(Vec::new());
                let seen = seen.clone();
                tokio::spawn(async move {
                    let mut buf = [0; 4096];
                    while let Ok(n @ 1..) = sock.read(&mut buf).await {
                        seen.lock()[i].extend_from_slice(&buf[..n]);
                        if close {
                            return;
                        }
                    }
                });
            }
        });
        Self {
            endpoint,
            connections,
            received,
            script,
            tasks: [acceptor, server],
        }
    }
    /// Types of the HTTP/2 frames received after the 24-byte client preface.
    fn frame_types(&self) -> Vec<u8> {
        let mut types = Vec::new();
        for bytes in self.received.lock().iter() {
            let mut rest = bytes.get(24..).unwrap_or_default();
            while rest.len() >= 9 {
                types.push(rest[3]);
                let len = u32::from_be_bytes([0, rest[0], rest[1], rest[2]]) as usize;
                rest = rest.get(9 + len..).unwrap_or_default();
            }
        }
        types
    }
    fn check(&self) {
        let s = self.script.lock();
        assert!(s.errors.is_empty(), "{:?}", s.errors);
        assert!(s.steps.is_empty(), "{} unused requests", s.steps.len());
    }
}
impl Drop for Silent {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

// grpc-go sends nothing on a connection before the server's SETTINGS frame. An etcd that rejects
// the client certificate never sends one, so the RPC waits for a ready connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_is_not_sent_before_the_server_accepts_the_connection() {
    const HEADERS: u8 = 1;
    const VALUE: &[u8] = b"\x12\x06\x0a\x01k\x2a\x01v";
    for close in [false, true] {
        let peer = Silent::new(3, close, vec![Exchange::unary(RANGE, KEY, VALUE)]).await;
        let mut kv = EtcdKv::new(cfg(&[&peer.endpoint], 100), Arc::new(StringCodec)).unwrap();
        native(&mut kv).reconnect_backoff = FAST;
        // Waiting for a connection does not use up the dispatch budget.
        native(&mut kv).max_dispatched = 1;
        let value = timeout(LIMIT, kv.get("k"))
            .await
            .expect("range hung")
            .expect("range failed instead of waiting for a ready connection")
            .expect("missing key");
        assert_eq!(*value.downcast::<String>().unwrap(), "v");
        assert_eq!(peer.connections.load(Ordering::SeqCst), 4);
        assert!(!peer.frame_types().contains(&HEADERS), "close {close}");
        peer.check();
    }
}

#[tokio::test]
async fn range_waits_longer_than_the_dial_timeout_for_a_slow_answer() {
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let slow = Peer::with_router(vec![], move |r| {
        r.layer(axum::middleware::from_fn(
            move |req: Request, next: axum::middleware::Next| {
                h.fetch_add(1, Ordering::Relaxed);
                async move {
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                    next.run(req).await
                }
            },
        ))
    })
    .await;
    slow.script.lock().steps = vec![Exchange::unary(RANGE, KEY, EMPTY)].into();
    let kv = EtcdKv::new(cfg(&[&slow.endpoint], 100), Arc::new(StringCodec)).unwrap();
    assert!(timeout(LIMIT, kv.get("k"))
        .await
        .expect("range hung")
        .expect("slow Range failed")
        .is_none());
    assert_eq!(hits.load(Ordering::Relaxed), 1);
    slow.check();
}

// hyper can lose a request that is queued while its connection task ends: neither an answer nor an
// error follows, and keepalive has no connection left to check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_lost_with_its_connection_is_retried() {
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
    let good = Peer::tcp(vec![Exchange::unary(RANGE, KEY, EMPTY)]).await;
    let mut rpc = Rpc::new(&cfg(&[&good.endpoint], 100)).unwrap();
    rpc.reconnect_backoff = FAST;
    let other = Rpc::new(&cfg(&[&stalled.endpoint], 100)).unwrap();
    let (_, channel, _) = other.peers[0].channel().await.unwrap();
    let (set_open, link) = Link::manual();
    rpc.peers[0].install_channel(channel, link);
    let request = range_request();
    let call = rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &request, &None);
    let close = async {
        while hits.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        set_open(false);
    };
    let (result, ()) = timeout(LIMIT, futures::future::join(call, close))
        .await
        .expect("lost Range hung");
    result.expect("lost Range was not retried");
    assert_eq!(hits.load(Ordering::Relaxed), 1);
    good.check();
}

/// Accepts one HTTP/2 connection, reports its first request and then stops serving the
/// connection without closing it. Later connections reach the scripted server.
async fn dead_after_first_request(
    steps: Vec<Exchange>,
) -> (String, Arc<AtomicUsize>, Arc<Mutex<Script>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let script = Arc::new(Mutex::new(Script {
        steps: steps.into(),
        ..Default::default()
    }));
    let router = Script::router(script.clone());
    let requests = Arc::new(AtomicUsize::new(0));
    let seen = requests.clone();
    tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let mut dead = h2::server::handshake(sock).await.unwrap();
        let _request = dead.accept().await.unwrap().unwrap();
        seen.fetch_add(1, Ordering::Relaxed);
        let incoming = stream::unfold(listener, |l| async {
            let s = l.accept().await.map(|p| p.0);
            Some((s, l))
        });
        Server::builder()
            .add_routes(router.into())
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    (endpoint, requests, script)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keepalive_ends_the_wait_on_a_dead_connection() {
    let (endpoint, requests, script) =
        dead_after_first_request(vec![Exchange::unary(RANGE, KEY, EMPTY)]).await;
    let mut rpc = Rpc::new(&cfg(&[&endpoint], 2000)).unwrap();
    rpc.reconnect_backoff = FAST;
    rpc.peers[0].set_keep_alive(Duration::from_millis(100), Duration::from_millis(300));
    let start = tokio::time::Instant::now();
    timeout(
        LIMIT,
        rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &range_request(), &None),
    )
    .await
    .expect("Range hung on a dead connection")
    .expect("Range was not retried after keepalive failed");
    // Well before the 4 s that a non-repeatable RPC may take.
    assert!(start.elapsed() < Duration::from_secs(3));
    assert_eq!(requests.load(Ordering::Relaxed), 1);
    let s = script.lock();
    assert!(s.errors.is_empty() && s.steps.is_empty(), "{:?}", s.errors);
}

#[tokio::test]
async fn dropping_a_waiting_range_cancels_it_on_the_server() {
    struct Gone(Arc<AtomicUsize>);
    impl Drop for Gone {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let (started, gone) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (s, g) = (started.clone(), gone.clone());
    let stalled = Peer::with_router(vec![], move |r| {
        r.route(
            RANGE,
            post(move || {
                s.fetch_add(1, Ordering::Relaxed);
                let guard = Gone(g.clone());
                async move {
                    let _guard = guard;
                    std::future::pending::<()>().await
                }
            }),
        )
    })
    .await;
    let kv = EtcdKv::new(cfg(&[&stalled.endpoint], 100), Arc::new(StringCodec)).unwrap();
    assert!(timeout(Duration::from_secs(1), kv.get("k")).await.is_err());
    timeout(LIMIT, async {
        while gone.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the server still works on a canceled Range");
    assert_eq!(started.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn unanswered_mutation_times_out_and_is_not_replayed() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = seen.clone();
    let stalled = Peer::with_router(vec![], move |r| {
        r.layer(axum::middleware::from_fn(
            move |req: Request, _: axum::middleware::Next| {
                s.lock().push(req.uri().path().to_owned());
                std::future::pending::<axum::response::Response>()
            },
        ))
    })
    .await;
    let next = Peer::tcp(vec![]).await;
    let kv = EtcdKv::new(
        cfg(&[&stalled.endpoint, &next.endpoint], 100),
        Arc::new(StringCodec),
    )
    .unwrap();
    let delete = timeout(LIMIT, kv.delete("k")).await.expect("delete hung");
    let txn = timeout(LIMIT, kv.compare_put("k", 0, b"v".to_vec()))
        .await
        .expect("txn hung");
    for err in [delete.err(), txn.err()] {
        let err = err.expect("unanswered mutation succeeded").to_string();
        assert!(err.contains("etcd request timed out"), "{err}");
    }
    assert_eq!(*seen.lock(), [DELETE, TXN]);
    next.check();
}
