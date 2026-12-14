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
use parking_lot::Mutex;
use prometheus::Registry;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Stall,
    SlowK1,
}

struct Server {
    addr: SocketAddr,
    accepted: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
}

impl Server {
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

async fn serve_conn(socket: TcpStream, mode: Mode, store: Arc<Mutex<HashMap<String, Vec<u8>>>>) {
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
        if mode == Mode::Stall {
            continue;
        }
        let sock = reader.get_mut();
        let slow = parts.get(1).map(String::as_str) == Some("k1");
        let res = match cmd.as_str() {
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
    let (acc, clo) = (Arc::clone(&accepted), Arc::clone(&closed));
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            acc.fetch_add(1, Ordering::SeqCst);
            let clo = Arc::clone(&clo);
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                serve_conn(socket, mode, store).await;
                clo.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    Server {
        addr,
        accepted,
        closed,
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
    let err = res.expect_err("operation against stalled server must fail");
    assert!(err.is_timeout(), "expected timeout, got {err:?}");
    match &err {
        MemcacheError::Io(e) => assert_eq!(e.kind(), ErrorKind::TimedOut),
        other => panic!("expected Io(TimedOut), got {other:?}"),
    }
    assert!(!err.resumable());
    assert!(elapsed < Duration::from_millis(500), "took {elapsed:?}");
}

#[tokio::test]
async fn get_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(client.get("k1", &[]).await, start);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn get_multi_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let keys = vec!["k1".to_string(), "k2".to_string()];
    let start = Instant::now();
    assert_timed_out(
        client
            .get_multi(&CacheContext::background(), &keys, &[])
            .await,
        start,
    );
    server.wait_closed(1).await;
}

#[tokio::test]
async fn set_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(client.set(&item("k1", b"val1")).await, start);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn delete_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(client.delete("k1").await, start);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn ping_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(client.ping().await, start);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn touch_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(client.touch("k1", 10).await, start);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn increment_times_out_and_closes_connection() {
    let server = spawn_server(Mode::Stall).await;
    let client = new_client(server.addr, Duration::from_millis(50));
    let start = Instant::now();
    assert_timed_out(client.increment("k1", 1).await, start);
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
    let start = Instant::now();
    let (hits, err) = client
        .get_multi_with_error(&CacheContext::background(), &keys, &[])
        .await;
    assert!(start.elapsed() < Duration::from_millis(500));
    assert!(hits.is_empty());
    assert!(err.is_some());

    let mut timeouts = 0.0;
    for family in registry.gather() {
        if !family.get_name().ends_with("operation_failures_total") {
            continue;
        }
        for metric in family.get_metric() {
            if metric
                .get_label()
                .iter()
                .any(|l| l.get_name() == "reason" && l.get_value() == "request-timeout")
            {
                timeouts += metric.get_counter().get_value();
            }
        }
    }
    assert!(timeouts >= 1.0, "request-timeout failures: {timeouts}");
    client.stop();
    server.wait_closed(1).await;
}

#[tokio::test]
async fn dropped_get_does_not_poison_pool() {
    let server = spawn_server(Mode::SlowK1).await;
    let client = new_client(server.addr, Duration::from_millis(500));
    let res = tokio::time::timeout(Duration::from_millis(20), client.get("k1", &[])).await;
    assert!(res.is_err(), "get should still be in flight");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let got = client.get("k2", &[]).await.unwrap();
    assert_eq!(got.value, b"val2");
    assert!(server.accepted.load(Ordering::SeqCst) >= 2);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn dropped_get_multi_does_not_poison_pool() {
    let server = spawn_server(Mode::SlowK1).await;
    let client = new_client(server.addr, Duration::from_millis(500));
    let ctx = CacheContext::background();
    let first = vec!["k1".to_string()];
    let res = tokio::time::timeout(
        Duration::from_millis(20),
        client.get_multi(&ctx, &first, &[]),
    )
    .await;
    assert!(res.is_err(), "get_multi should still be in flight");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let second = vec!["k2".to_string()];
    let got = client.get_multi(&ctx, &second, &[]).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got["k2"].value, b"val2");
    assert!(server.accepted.load(Ordering::SeqCst) >= 2);
    server.wait_closed(1).await;
}

#[tokio::test]
async fn dropped_set_does_not_poison_pool() {
    let server = spawn_server(Mode::SlowK1).await;
    let client = new_client(server.addr, Duration::from_millis(500));
    let res = tokio::time::timeout(
        Duration::from_millis(20),
        client.set(&item("k1", b"val1")),
    )
    .await;
    assert!(res.is_err(), "set should still be in flight");
    tokio::time::sleep(Duration::from_millis(100)).await;
    client.set(&item("k3", b"val3")).await.unwrap();
    let got = client.get("k3", &[]).await.unwrap();
    assert_eq!(got.value, b"val3");
    assert!(server.accepted.load(Ordering::SeqCst) >= 2);
    server.wait_closed(1).await;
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
