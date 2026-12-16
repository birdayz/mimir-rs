//! Wave-3 Memcached `get_multi` microbenchmark: the high-level client against loopback fake
//! servers, one server and three servers (the sharded index-cache layout). Run with
//! `cargo test --release -p mimir-cache --test perf_w3_memcached_bench -- --nocapture`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_cache::cache::{Cache, CacheContext};
use mimir_cache::memcache::ServerSelector;
use mimir_cache::memcached_client::{MemcachedClient, MemcachedClientConfig};
use mimir_cache::memcached_server_selector::MemcachedJumpHashSelector;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

const NUM_KEYS: usize = 1500;

fn value_for(i: usize) -> Vec<u8> {
    let len = 120 + (i * 37) % 900;
    (0..len).map(|b| ((b * 31 + i) % 251) as u8).collect()
}

type Received = Arc<parking_lot::Mutex<Vec<String>>>;

fn serve(listener: TcpListener, entries: Arc<HashMap<String, Vec<u8>>>, received: Received) {
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            let _ = sock.set_nodelay(true);
            let entries = Arc::clone(&entries);
            let received = Arc::clone(&received);
            tokio::spawn(async move {
                let (rd, mut wr) = sock.into_split();
                let mut rd = BufReader::new(rd);
                let mut line = String::new();
                loop {
                    line.clear();
                    if rd.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut out = Vec::new();
                    for key in line.trim_end().split(' ').skip(1) {
                        received.lock().push(key.to_string());
                        if let Some(value) = entries.get(key) {
                            out.extend_from_slice(
                                format!("VALUE {key} 0 {} 7\r\n", value.len()).as_bytes(),
                            );
                            out.extend_from_slice(value);
                            out.extend_from_slice(b"\r\n");
                        }
                    }
                    out.extend_from_slice(b"END\r\n");
                    if wr.write_all(&out).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
}

async fn run(name: &str, servers: usize) {
    let keys: Vec<String> = (0..NUM_KEYS)
        .map(|i| format!("S:tenant-1:01J9ZQ4X8V3M2K7N5P6R1T0WAB:{:020}", i as u64 * 4096 + 17))
        .collect();
    let hit = |i: usize| i % 5 != 4;

    let mut listeners = Vec::new();
    let mut addrs = Vec::new();
    for _ in 0..servers {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        addrs.push(listener.local_addr().unwrap().to_string());
        listeners.push(listener);
    }

    // Expected owner of every key, from an independent selector over the same server list.
    let selector = MemcachedJumpHashSelector::new();
    selector.set_servers(&addrs).unwrap();
    let mut owned_keys: HashMap<String, Vec<String>> = HashMap::new();
    let mut owned_entries: HashMap<String, HashMap<String, Vec<u8>>> = HashMap::new();
    for (i, key) in keys.iter().enumerate() {
        let owner = selector.pick_server(key).unwrap().as_string();
        owned_keys.entry(owner.clone()).or_default().push(key.clone());
        if hit(i) {
            owned_entries
                .entry(owner)
                .or_default()
                .insert(key.clone(), value_for(i));
        }
    }
    let entries: HashMap<String, Vec<u8>> = owned_entries
        .values()
        .flat_map(|server| server.iter().map(|(k, v)| (k.clone(), v.clone())))
        .collect();
    if servers > 1 {
        assert_eq!(servers, owned_keys.len(), "every server must own some keys");
        for (server, owned) in &owned_keys {
            assert!(
                owned.len() > NUM_KEYS / (servers * 3),
                "server {server} owns only {} of {NUM_KEYS} keys",
                owned.len()
            );
        }
    }

    let mut received_by_addr: HashMap<String, Received> = HashMap::new();
    for (listener, addr) in listeners.into_iter().zip(&addrs) {
        let received: Received = Arc::default();
        received_by_addr.insert(addr.clone(), Arc::clone(&received));
        let own = Arc::new(owned_entries.remove(addr).unwrap_or_default());
        serve(listener, own, received);
    }

    let config = MemcachedClientConfig {
        addresses: addrs.join(","),
        timeout: Duration::from_secs(5),
        max_idle_connections: 64,
        ..Default::default()
    };
    let client = MemcachedClient::new_with_config(None, name, config).unwrap();
    let ctx = CacheContext::background();

    let warm = client.get_multi(&ctx, &keys, &[]).await;
    assert_eq!(warm.len(), entries.len());
    for (k, v) in entries.iter() {
        assert_eq!(warm.get(k), Some(v), "value mismatch for {k}");
    }
    for (addr, received) in &received_by_addr {
        let mut got = received.lock().clone();
        let mut want = owned_keys.get(addr).cloned().unwrap_or_default();
        got.sort();
        want.sort();
        assert_eq!(want, got, "server {addr} must receive exactly the keys it owns");
        received.lock().clear();
    }

    let rounds = 40;
    let mut samples = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        let start = Instant::now();
        let hits = client.get_multi(&ctx, &keys, &[]).await;
        samples.push(start.elapsed().as_secs_f64() * 1e3);
        assert_eq!(hits.len(), entries.len());
    }
    for (addr, received) in &received_by_addr {
        let want = owned_keys.get(addr).map_or(0, Vec::len) * rounds;
        assert_eq!(want, received.lock().len(), "server {addr} request volume");
    }
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!(
        "[BENCH memcached {name}] servers={servers} keys={NUM_KEYS} hits={} median={:.3}ms p10={:.3}ms",
        entries.len(),
        samples[samples.len() / 2],
        samples[samples.len() / 10],
    );
    client.stop_client();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_get_multi_single_server() {
    run("single", 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_get_multi_three_servers() {
    run("three", 3).await;
}
