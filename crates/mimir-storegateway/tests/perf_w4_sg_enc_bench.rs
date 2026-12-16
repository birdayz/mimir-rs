//! Wave-4 store-gateway microbenchmark: the `Series` stream built as `SeriesResponse` structs and
//! encoded with `prost` (the previous gRPC path) versus pre-encoded raw frames. Run with
//! `cargo test --release -p mimir-storegateway --test perf_w4_sg_enc_bench -- --nocapture`.

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use common::*;
use mimir_tsdb::labels::Labels;
use prost::Message as _;

/// Bumped by an optional counting allocator that a local probe can install around this file.
pub static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
pub static ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);

fn wide_series(count: usize) -> Vec<SeriesSpec> {
    (0..count)
        .map(|i| {
            let instance = format!("10.0.{}.{}:9100", i / 250, i % 250);
            let pod = format!("app-{i:05}-abcde");
            let node = format!("node-{}", i % 97);
            let labels = Labels::from_pairs([
                ("__name__", "metric"),
                ("job", "kubernetes-pods"),
                ("namespace", "mimir-prod"),
                ("cluster", "prod-eu-west-1"),
                ("zone", ["a", "b", "c"][i % 3]),
                ("container", "app"),
                ("instance", instance.as_str()),
                ("pod", pod.as_str()),
                ("node", node.as_str()),
                ("version", "v1.2.3"),
            ]);
            SeriesSpec {
                labels,
                samples: float_samples(0..400, 10, i as f64),
            }
        })
        .collect()
}

fn rounds() -> usize {
    std::env::var("PERF_W4_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(15)
}

fn process_cpu_ms() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let after_comm = stat.rsplit(')').next().unwrap_or("");
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    let ticks = |i: usize| fields.get(i).and_then(|f| f.parse::<f64>().ok()).unwrap_or(0.0);
    (ticks(11) + ticks(12)) * 10.0
}

struct Measure {
    wall_ms: f64,
    cpu_ms: f64,
    alloc_bytes: f64,
    alloc_count: f64,
    out_bytes: usize,
    frames: usize,
}

fn measure(mut one: impl FnMut() -> (usize, usize)) -> Measure {
    let n = rounds();
    let mut walls = Vec::new();
    one();
    let cpu0 = process_cpu_ms();
    let b0 = ALLOC_BYTES.load(Ordering::Relaxed);
    let c0 = ALLOC_COUNT.load(Ordering::Relaxed);
    let (mut out_bytes, mut frames) = (0, 0);
    for _ in 0..n {
        let start = Instant::now();
        (out_bytes, frames) = one();
        walls.push(start.elapsed().as_secs_f64() * 1e3);
    }
    let cpu = process_cpu_ms() - cpu0;
    let bytes = ALLOC_BYTES.load(Ordering::Relaxed) - b0;
    let count = ALLOC_COUNT.load(Ordering::Relaxed) - c0;
    walls.sort_by(|a, b| a.partial_cmp(b).unwrap());
    Measure {
        wall_ms: walls[walls.len() / 2],
        cpu_ms: cpu / n as f64,
        alloc_bytes: bytes as f64 / n as f64,
        alloc_count: count as f64 / n as f64,
        out_bytes,
        frames,
    }
}

fn run(name: &str, series: usize, skip_chunks: bool) {
    let dir = tempfile::tempdir().unwrap();
    let staged = stage_block(dir.path(), 0, 400, wide_series(series), 20, 0);
    let store = store_from_staged(TENANT, &[&staged]);
    let req = series_request("metric", 0, 400, skip_chunks, 0);

    let prost_path = measure(|| {
        let mut total = 0usize;
        let mut frames = 0usize;
        let mut buf = Vec::new();
        store
            .series_with_sink(&req, &mut |resp| {
                buf.clear();
                resp.encode(&mut buf).unwrap();
                total += buf.len();
                frames += 1;
                Ok(())
            })
            .unwrap();
        (total, frames)
    });
    let raw_path = measure(|| {
        let mut total = 0usize;
        let mut frames = 0usize;
        store
            .series_with_raw_sink_cancelable(
                &req,
                &mut |frame| {
                    total += frame.len();
                    frames += 1;
                    Ok(())
                },
                &|| false,
            )
            .unwrap();
        (total, frames)
    });
    assert_eq!(prost_path.out_bytes, raw_path.out_bytes);
    assert_eq!(prost_path.frames, raw_path.frames);
    for (label, m) in [("struct+prost", &prost_path), ("raw-frames", &raw_path)] {
        println!(
            "[BENCH sg-enc {name}] {label:<12} series={series} skip_chunks={skip_chunks} wall_median={:.2}ms cpu={:.2}ms/query alloc={:.0}B/query allocs={:.0}/query frames={} out_bytes={}",
            m.wall_ms, m.cpu_ms, m.alloc_bytes, m.alloc_count, m.frames, m.out_bytes
        );
    }
}

#[test]
fn bench_series_encoding_labels_only_40k() {
    run("labels-40k", 40_000, true);
}

#[test]
fn bench_series_encoding_with_chunks_40k() {
    run("chunks-40k", 40_000, false);
}
