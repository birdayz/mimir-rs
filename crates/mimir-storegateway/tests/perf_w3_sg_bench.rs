//! Wave-3 store-gateway microbenchmark: end-to-end `BucketStore::series` over generated
//! blocks (series entry decode, symbol resolution, shard hash cache). Run with
//! `cargo test --release -p mimir-storegateway --test perf_w3_sg_bench -- --nocapture`.

mod common;

use std::time::Instant;

use common::*;
use mimir_tsdb::labels::Labels;

fn wide_series(block: usize, count: usize) -> Vec<SeriesSpec> {
    (0..count)
        .map(|i| {
            let instance = format!("10.{}.{}.{}:9100", block, i / 250, i % 250);
            let pod = format!("app-{block}-{i:05}-abcde");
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
                samples: float_samples(
                    (block as i64) * 1000..(block as i64) * 1000 + 40,
                    10,
                    i as f64,
                ),
            }
        })
        .collect()
}

fn shard_request(shard: usize, count: usize) -> mimir_proto::storepb::SeriesRequest {
    let mut req = series_request("metric", 0, 400, true, 0);
    req.matchers.push(eq_matcher(
        mimir_storage::sharding::SHARD_LABEL,
        &format!("{}_of_{count}", shard + 1),
    ));
    req
}

fn rounds() -> usize {
    std::env::var("PERF_W3_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(9)
}

fn median_ms(mut samples: Vec<f64>) -> f64 {
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    samples[samples.len() / 2]
}

fn run(name: &str, blocks: usize, series_per_block: usize) {
    let dirs: Vec<_> = (0..blocks).map(|_| tempfile::tempdir().unwrap()).collect();
    let staged: Vec<_> = dirs
        .iter()
        .enumerate()
        .map(|(b, dir)| {
            stage_block(
                dir.path(),
                (b as i64) * 1000,
                (b as i64) * 1000 + 400,
                wide_series(b, series_per_block),
                20,
                0,
            )
        })
        .collect();
    let refs: Vec<&StagedBlock> = staged.iter().collect();
    let store = store_from_staged(TENANT, &refs);
    let full = series_request("metric", 0, (blocks as i64) * 1000, true, 0);

    let first = decode_series(&store.series(&full).unwrap());
    assert_eq!(blocks * series_per_block, first.len());
    let unsharded: Vec<f64> = (0..rounds())
        .map(|_| {
            let start = Instant::now();
            let responses = store.series(&full).unwrap();
            let ms = start.elapsed().as_secs_f64() * 1e3;
            drop(responses);
            ms
        })
        .collect();

    let mut sharded_req = shard_request(0, 16);
    sharded_req.max_time = (blocks as i64) * 1000;
    let cold = Instant::now();
    let shard_cold = decode_series(&store.series(&sharded_req).unwrap());
    let cold_ms = cold.elapsed().as_secs_f64() * 1e3;
    let sharded: Vec<f64> = (0..rounds())
        .map(|_| {
            let start = Instant::now();
            let responses = store.series(&sharded_req).unwrap();
            let ms = start.elapsed().as_secs_f64() * 1e3;
            drop(responses);
            ms
        })
        .collect();
    println!(
        "[BENCH sg {name}] blocks={blocks} series/block={series_per_block} unsharded_median={:.2}ms shard1of16_cold={:.2}ms shard1of16_warm_median={:.2}ms shard_series={}",
        median_ms(unsharded),
        cold_ms,
        median_ms(sharded),
        shard_cold.len()
    );
}

#[test]
fn bench_series_one_big_block() {
    run("1x40k", 1, 40_000);
}

#[test]
fn bench_series_many_blocks() {
    run("6x8k", 6, 8_000);
}
