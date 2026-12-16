//! Wave-3 Memcached `get_multi` microbenchmark: the high-level client against loopback fake
//! servers, one server and three servers (the sharded index-cache layout). Run with
//! `cargo test --release -p mimir-cache --test perf_w3_memcached_bench -- --nocapture`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_cache::cache::{Cache, CacheContext};
use mimir_cache::memcached_client::{MemcachedClient, MemcachedClientConfig};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

const NUM_KEYS: usize = 1500;

fn value_for(i: usize) -> Vec<u8> {
    let len = 120 + (i * 37) % 900;
    (0..len).map(|b| ((b * 31 + i) % 251) as u8).collect()
}

async fn spawn_server(entries: Arc<HashMap<String, Vec<u8>>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            let _ = sock.set_nodelay(true);
            let entries = Arc::clone(&entries);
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
    addr
}

async fn run(name: &str, servers: usize) {
    let keys: Vec<String> = (0..NUM_KEYS)
        .map(|i| format!("S:tenant-1:01J9ZQ4X8V3M2K7N5P6R1T0WAB:{:020}", i as u64 * 4096 + 17))
        .collect();
    let entries: Arc<HashMap<String, Vec<u8>>> = Arc::new(
        keys.iter()
            .enumerate()
            .filter(|(i, _)| i % 5 != 4)
            .map(|(i, k)| (k.clone(), value_for(i)))
            .collect(),
    );
    let mut addrs = Vec::new();
    for _ in 0..servers {
        addrs.push(spawn_server(Arc::clone(&entries)).await);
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

    let rounds = 40;
    let mut samples = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        let start = Instant::now();
        let hits = client.get_multi(&ctx, &keys, &[]).await;
        samples.push(start.elapsed().as_secs_f64() * 1e3);
        assert_eq!(hits.len(), entries.len());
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
