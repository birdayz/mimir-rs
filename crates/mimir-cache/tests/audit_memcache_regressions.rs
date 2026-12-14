//! Regressions for per-operation network timeouts and connection pool hygiene
//! (gomemcache `memcache.go` `extendDeadline` / `condRelease`).

use std::collections::HashMap;
use std::fmt::Debug;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_cache::cache::{Cache, CacheContext};
use mimir_cache::memcache::{Item, MemcacheClient, MemcacheError, ServerList};
use mimir_cache::memcached_client::{create_memcached_client, MemcachedClientConfig};
use mimir_cache::memcached_client_metrics::OP_GET_MULTI;
use parking_lot::Mutex;
use prometheus::Registry;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Stall,
    SlowK1,
    Trickle,
}

const WATCHDOG: Duration = Duration::from_secs(10);

async fn bounded<T>(fut: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(WATCHDOG, fut)
        .await
        .expect("watchdog expired: client operation hung")
}

struct Server {
    addr: SocketAddr,
    accepted: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
    commands: Arc<AtomicUsize>,
    values_sent: Arc<AtomicUsize>,
}

impl Server {
    async fn wait_commands(&self, want: usize) {
        bounded(async {
            while self.commands.load(Ordering::SeqCst) < want {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
    }

    async fn wait_values_sent(&self, want: usize) {
        bounded(async {
            while self.values_sent.load(Ordering::SeqCst) < want {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
    }

    async fn wait_closed(&self, want: usize) {
        for _ in 0..100 {
            if self.closed.load(Ordering::SeqCst) >= want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!(
            "server saw {} closed connections, want {want}",
            self.closed.load(Ordering::SeqCst)
        );
    }
}

async fn serve_conn(
    socket: TcpStream,
    mode: Mode,
    store: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    commands: Arc<AtomicUsize>,
    values_sent: Arc<AtomicUsize>,
) {
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        let parts: Vec<String> = line.split_whitespace().map(str::to_string).collect();
        let Some(cmd) = parts.first() else { continue };
        let mut data = Vec::new();
        if cmd == "set" {
            let size: usize = parts[4].parse().unwrap();
            data = vec![0u8; size + 2];
            if reader.read_exact(&mut data).await.is_err() {
                return;
            }
            data.truncate(size);
        }
        commands.fetch_add(1, Ordering::SeqCst);
        if mode == Mode::Stall {
            continue;
        }
        let sock = reader.get_mut();
        let slow = parts.get(1).map(String::as_str) == Some("k1");
        let res = match cmd.as_str() {
            "gets" if mode == Mode::Trickle => {
                let mut res = Ok(());
                for key in &parts[1..] {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    let frame = format!("VALUE {key} 0 {} 1\r\n{key}\r\n", key.len());
                    res = sock.write_all(frame.as_bytes()).await;
                    if res.is_err() {
                        break;
                    }
                    let _ = sock.flush().await;
                    values_sent.fetch_add(1, Ordering::SeqCst);
                }
                if res.is_ok() {
                    res = sock.write_all(b"END\r\n").await;
                }
                res
            }
            "set" => {
                store.lock().insert(parts[1].clone(), data);
                if slow {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                sock.write_all(b"STORED\r\n").await
            }
            "gets" => {
                let mut out = Vec::new();
                for key in &parts[1..] {
                    let value = if key == "k1" {
                        b"val1".to_vec()
                    } else if key == "k2" {
                        b"val2".to_vec()
                    } else if let Some(v) = store.lock().get(key) {
                        v.clone()
                    } else {
                        continue;
                    };
                    out.extend_from_slice(
                        format!("VALUE {key} 0 {} 1\r\n", value.len()).as_bytes(),
                    );
                    out.extend_from_slice(&value);
                    out.extend_from_slice(b"\r\n");
                }
                if slow {
                    if sock.write_all(&out).await.is_err() {
                        return;
                    }
                    let _ = sock.flush().await;
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    sock.write_all(b"END\r\n").await
                } else {
                    out.extend_from_slice(b"END\r\n");
                    sock.write_all(&out).await
                }
            }
            "version" => sock.write_all(b"VERSION 1.6.0\r\n").await,
            _ => sock.write_all(b"ERROR\r\n").await,
        };
        if res.is_err() {
            return;
        }
    }
}

async fn spawn_server(mode: Mode) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let store = Arc::new(Mutex::new(HashMap::new()));
    let commands = Arc::new(AtomicUsize::new(0));
    let values_sent = Arc::new(AtomicUsize::new(0));
    let (acc, clo) = (Arc::clone(&accepted), Arc::clone(&closed));
    let (cmds, vals) = (Arc::clone(&commands), Arc::clone(&values_sent));
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            acc.fetch_add(1, Ordering::SeqCst);
            let clo = Arc::clone(&clo);
            let store = Arc::clone(&store);
            let (cmds, vals) = (Arc::clone(&cmds), Arc::clone(&vals));
            tokio::spawn(async move {
                serve_conn(socket, mode, store, cmds, vals).await;
                clo.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    Server {
        addr,
        accepted,
        closed,
        commands,
        values_sent,
    }
}

fn new_client(addr: SocketAddr, timeout: Duration) -> Arc<MemcacheClient> {
    let list = Arc::new(ServerList::new());
    list.set_servers(&[addr.to_string()]).unwrap();
    let mut client = MemcacheClient::unstarted(list, 1);
    client.timeout = timeout;
    client.start_idle_reaper()
}

fn item(key: &str, value: &[u8]) -> Item {
    Item {
        key: key.to_string(),
        value: value.to_vec(),
        ..Item::default()
    }
}

fn assert_timed_out<T: Debug>(res: Result<T, MemcacheError>, start: Instant) {
    let elapsed = start.elapsed();
    assert!(
        elapsed >= Duration::from_millis(40),
        "timed out early: {elapsed:?}"
    );
    let err = res.expect_err("operation against stalled server must fail");
    assert!(err.is_timeout(), "expected timeout, got {err:?}");
    match &err {
        MemcacheError::Io(e) => assert_eq!(e.kind(), ErrorKind::TimedOut),
        other => panic!("expected Io(TimedOut), got {other:?}"),
    }
    assert!(!err.resumable());
}

#[tokio::test]
async fn get_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(bounded(client.get("k1", &[])).await, start);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn get_multi_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let keys = vec!["k1".to_string(), "k2".to_string()];
    let start = Instant::now();
    assert_timed_out(
        bounded(client.get_multi(&CacheContext::background(), &keys, &[])).await,
        start,
    );
    server.wait_closed(1).await;
}

#[tokio::test]
async fn set_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(bounded(client.set(&item("k1", b"val1"))).await, start);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn delete_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(bounded(client.delete("k1")).await, start);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn ping_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(bounded(client.ping()).await, start);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn touch_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(bounded(client.touch("k1", 10)).await, start);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn increment_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(bounded(client.increment("k1", 1)).await, start);
    server.wait_closed(1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn memcached_client_reports_request_timeout() {
    let server = spawn_server(Mode::Stall).await;
    let registry = Registry::new();
    let config = MemcachedClientConfig {
        addresses: server.addr.to_string(),
        timeout: Duration::from_millis(50),
        ..Default::default()
    };
    let client = create_memcached_client("audit", config, None, Some(registry.clone())).unwrap();
    let keys = vec!["k1".to_string()];
    let (hits, err) = bounded(client.get_multi_with_error(
        &CacheContext::background(),
        &keys,
        &[],
    ))
    .await;
    assert!(hits.is_empty());
    assert!(err.is_some());

    let mut timeouts = 0.0;
    let mut other = 0.0;
    for family in registry.gather() {
        if !family.get_name().ends_with("operation_failures_total") {
            continue;
        }
        for metric in family.get_metric() {
            let label = |name: &str| {
                metric
                    .get_label()
                    .iter()
                    .find(|l| l.get_name() == name)
                    .map(|l| l.get_value().to_string())
            };
            let value = metric.get_counter().get_value();
            if label("reason").as_deref() == Some("request-timeout")
                && label("operation").as_deref() == Some(OP_GET_MULTI)
            {
                timeouts += value;
            } else {
                other += value;
            }
        }
    }
    assert_eq!(timeouts, 1.0, "get_multi request-timeout failures");
    assert_eq!(other, 0.0, "failures charged elsewhere");
    client.stop();
    server.wait_closed(1).await;
}

#[derive(Clone, Copy)]
enum Op {
    Get,
    GetMulti,
    Set,
}

async fn run_op(client: &MemcacheClient, op: Op) -> Result<(), MemcacheError> {
    match op {
        Op::Get => client.get("k1", &[]).await.map(|_| ()),
        Op::GetMulti => client
            .get_multi(&CacheContext::background(), &["k1".to_string()], &[])
            .await
            .map(|_| ()),
        Op::Set => client.set(&item("k1", b"val1")).await,
    }
}

async fn cancelled_op_does_not_poison_pool(op: Op, warm: bool) {
    let server = spawn_server(Mode::SlowK1).await;
    let client = new_client(server.addr, Duration::from_millis(500));
    let mut commands = 0;
    if warm {
        bounded(client.set(&item("k3", b"val3"))).await.unwrap();
        commands = 1;
        assert_eq!(server.accepted.load(Ordering::SeqCst), 1);
    }
    tokio::select! {
        res = run_op(&client, op) => panic!("operation finished before cancellation: {res:?}"),
        () = server.wait_commands(commands + 1) => {}
    }
    let got = bounded(client.get("k2", &[])).await.unwrap();
    assert_eq!(got.value, b"val2");
    assert_eq!(server.accepted.load(Ordering::SeqCst), 2);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn cancelled_get_does_not_poison_pool() {
    cancelled_op_does_not_poison_pool(Op::Get, false).await;
}

#[tokio::test]
async fn cancelled_get_multi_does_not_poison_pool() {
    cancelled_op_does_not_poison_pool(Op::GetMulti, false).await;
}

#[tokio::test]
async fn cancelled_set_does_not_poison_pool() {
    cancelled_op_does_not_poison_pool(Op::Set, false).await;
}

#[tokio::test]
async fn cancelled_get_on_warm_connection_does_not_poison_pool() {
    cancelled_op_does_not_poison_pool(Op::Get, true).await;
}

#[tokio::test]
async fn cancelled_get_multi_on_warm_connection_does_not_poison_pool() {
    cancelled_op_does_not_poison_pool(Op::GetMulti, true).await;
}

#[tokio::test]
async fn cancelled_set_on_warm_connection_does_not_poison_pool() {
    cancelled_op_does_not_poison_pool(Op::Set, true).await;
}

fn trickle_keys() -> Vec<String> {
    (1..=5).map(|i| format!("t{i}")).collect()
}

#[tokio::test]
async fn progressing_get_multi_is_not_bounded_by_one_interval() {
    let server = spawn_server(Mode::Trickle).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    let got = bounded(client.get_multi(&CacheContext::background(), &trickle_keys(), &[]))
        .await
        .unwrap();
    assert!(start.elapsed() >= Duration::from_millis(100));
    assert_eq!(got.len(), 5);
    for key in trickle_keys() {
        assert_eq!(got[&key].value, key.as_bytes());
    }
    assert_eq!(server.accepted.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancelled_get_multi_drains_under_longer_deadline_and_keeps_socket() {
    let server = spawn_server(Mode::Trickle).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let (ctx, handle) = CacheContext::with_cancel();
    let keys = trickle_keys();
    let start = Instant::now();
    let (res, ()) = tokio::join!(
        bounded(client.get_multi(&ctx, &keys, &[])),
        async {
            server.wait_values_sent(1).await;
            handle.cancel();
        }
    );
    let err = res.expect_err("cancelled get_multi must fail");
    assert!(!err.is_timeout(), "drain timed out: {err:?}");
    assert!(err.to_string().contains("memcache GetMulti"), "{err}");
    assert!(start.elapsed() >= Duration::from_millis(100));
    assert_eq!(server.values_sent.load(Ordering::SeqCst), 5);

    let got = bounded(client.get("t9", &[])).await.unwrap();
    assert_eq!(got.value, b"t9");
    assert_eq!(server.accepted.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn completed_operations_reuse_pooled_connection() {
    let server = spawn_server(Mode::SlowK1).await;
    let client = new_client(server.addr, Duration::from_millis(500));
    client.set(&item("k3", b"val3")).await.unwrap();
    let got = client.get("k3", &[]).await.unwrap();
    assert_eq!(got.value, b"val3");
    assert_eq!(server.accepted.load(Ordering::SeqCst), 1);
}
