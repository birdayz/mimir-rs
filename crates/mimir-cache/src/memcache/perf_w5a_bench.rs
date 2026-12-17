//! Perf Wave 5A microbenchmark for the memcached get response hot path.
//!
//! Run with:
//! `cargo test --release -p mimir-cache memcache::perf_w5a_bench -- --nocapture`

use super::*;
use crate::cache::Cache;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const KEYS: usize = 10_000;
const VALUE_BYTES: usize = 256;

#[derive(Default)]
struct CountingAllocator {
    gets: AtomicUsize,
    get_bytes: AtomicUsize,
    puts: AtomicUsize,
}

impl Allocator for CountingAllocator {
    fn get(&self, size: usize) -> Vec<u8> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.get_bytes.fetch_add(size, Ordering::Relaxed);
        Vec::with_capacity(size)
    }

    fn put(&self, _buf: Vec<u8>) {
        self.puts.fetch_add(1, Ordering::Relaxed);
    }
}

fn build_keys() -> Vec<String> {
    (0..KEYS)
        .map(|i| format!("S:tenant-1:01J9ZQ4X8V3M2K7N5P6R1T0WAB:{i:020}"))
        .collect()
}

fn build_response(keys: &[String]) -> Vec<u8> {
    let value = vec![b'x'; VALUE_BYTES];
    let mut resp = Vec::with_capacity(keys.len() * (VALUE_BYTES + 64));
    for (i, key) in keys.iter().enumerate() {
        resp.extend_from_slice(format!("VALUE {key} 0 {VALUE_BYTES} {}\r\n", i + 1).as_bytes());
        resp.extend_from_slice(&value);
        resp.extend_from_slice(b"\r\n");
    }
    resp.extend_from_slice(b"END\r\n");
    resp
}

async fn serve(resp: Arc<Vec<u8>>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let resp = Arc::clone(&resp);
            tokio::spawn(async move {
                let _ = socket.set_nodelay(true);
                let mut reader = tokio::io::BufReader::new(socket);
                let mut line = Vec::new();
                loop {
                    line.clear();
                    match reader.read_until(b'\n', &mut line).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                    if reader.get_mut().write_all(&resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    addr
}

async fn make_client(resp: Arc<Vec<u8>>) -> Arc<Client> {
    let addr = serve(resp).await;
    let list = Arc::new(ServerList::new());
    list.set_servers(&[addr.to_string()]).unwrap();
    let mut client = Client::unstarted(list, 1);
    client.timeout = Duration::from_secs(10);
    client.max_idle_conns = 4;
    Arc::new(client)
}

async fn run_bench(api: &str, rounds: usize, use_pairs: bool) {
    let keys = build_keys();
    let client = make_client(Arc::new(build_response(&keys))).await;
    let ctx = CacheContext::background();
    let alloc = Arc::new(CountingAllocator::default());
    let opts = [with_allocator(alloc.clone())];

    let warm = client
        .get_multi_value_pairs(&ctx, &keys, &opts)
        .await
        .unwrap();
    assert_eq!(warm.len(), KEYS);
    std::hint::black_box(warm);

    alloc.gets.store(0, Ordering::Relaxed);
    alloc.get_bytes.store(0, Ordering::Relaxed);
    alloc.puts.store(0, Ordering::Relaxed);

    let mut samples = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        let start = Instant::now();
        if use_pairs {
            let out = client
                .get_multi_value_pairs(&ctx, &keys, &opts)
                .await
                .unwrap();
            assert_eq!(out.len(), KEYS);
            std::hint::black_box(out);
        } else {
            let out = client.get_multi(&ctx, &keys, &opts).await.unwrap();
            assert_eq!(out.len(), KEYS);
            std::hint::black_box(out);
        }
        samples.push(start.elapsed().as_secs_f64() * 1e6);
    }
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!(
        "[BENCH w5a memcache] api={api} items={KEYS} value_bytes={VALUE_BYTES} rounds={rounds} median_us={:.1} p10_us={:.1} alloc_get_calls={} alloc_get_bytes={} alloc_puts={}",
        samples[samples.len() / 2],
        samples[samples.len() / 10],
        alloc.gets.load(Ordering::Relaxed),
        alloc.get_bytes.load(Ordering::Relaxed),
        alloc.puts.load(Ordering::Relaxed),
    );
    client.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_get_multi_value_pairs_10k() {
    let rounds = std::env::var("PERF_W5A_MC_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(20);
    run_bench("get_multi_value_pairs", rounds, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_get_multi_10k() {
    let rounds = std::env::var("PERF_W5A_MC_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(20);
    run_bench("get_multi", rounds, false).await;
}

async fn serve_entries(entries: Arc<HashMap<String, Vec<u8>>>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let entries = Arc::clone(&entries);
            tokio::spawn(async move {
                let _ = socket.set_nodelay(true);
                let (rd, mut wr) = socket.into_split();
                let mut reader = tokio::io::BufReader::new(rd);
                let mut line = String::new();
                loop {
                    line.clear();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut out = Vec::new();
                    for key in line.trim_end().split(' ').skip(1) {
                        if let Some(value) = entries.get(key) {
                            out.extend_from_slice(
                                format!("VALUE {key} 0 {} 1\r\n", value.len()).as_bytes(),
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

async fn run_high_level(keys_count: usize, value_bytes: usize) {
    let keys: Vec<String> = (0..keys_count)
        .map(|i| format!("S:tenant-1:01J9ZQ4X8V3M2K7N5P6R1T0WAB:{i:020}"))
        .collect();
    let value = vec![b'x'; value_bytes];
    let entries: HashMap<String, Vec<u8>> = keys
        .iter()
        .map(|key| (key.clone(), value.clone()))
        .collect();
    let addr = serve_entries(Arc::new(entries)).await;
    let config = crate::memcached_client::MemcachedClientConfig {
        addresses: addr.to_string(),
        timeout: Duration::from_secs(10),
        max_idle_connections: 256,
        max_get_multi_batch_size: 100,
        ..Default::default()
    };
    let client =
        crate::memcached_client::MemcachedClient::new_with_config(None, "perf-w5a", config)
            .unwrap();
    let ctx = CacheContext::background();
    let (warm, err) = client.get_multi_with_error(&ctx, &keys, &[]).await;
    assert!(err.is_none(), "warm error: {err:?}");
    assert_eq!(warm.len(), keys_count);

    let rounds = std::env::var("PERF_W5A_MC_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(10);
    let mut samples = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        let start = Instant::now();
        let (out, err) = client.get_multi_with_error(&ctx, &keys, &[]).await;
        assert!(err.is_none(), "bench error: {err:?}");
        assert_eq!(out.len(), keys_count);
        std::hint::black_box(out);
        samples.push(start.elapsed().as_secs_f64() * 1e6);
    }
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!(
        "[BENCH w5a high-level] keys={keys_count} batch=100 value_bytes={value_bytes} rounds={rounds} median_us={:.1} p10_us={:.1}",
        samples[samples.len() / 2],
        samples[samples.len() / 10],
    );
    client.stop_client();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_high_level_get_multi_value_pairs_10k() {
    run_high_level(10_000, 256).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_high_level_get_multi_value_pairs_1500() {
    run_high_level(1500, 512).await;
}
