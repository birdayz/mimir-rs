//! Release-only store-gateway hot-path benchmarks from the bench30-r4 profile.
//!
//! Run on the VM with:
//!   CARGO_TARGET_DIR=/workspace/mimir-rs/target cargo bench --locked --release --bench sg_hotpaths

#[path = "../tests/common/mod.rs"]
mod common;

use std::hint::black_box;
use std::time::Instant;

use common::{series_request, stage_block, store_from_staged, SeriesSpec, StagedBlock, TENANT};
use mimir_storage::tsdb_blocks::indexcache::remote::series_for_ref_cache_key;
use mimir_storegateway::hashcache::{SeriesHashCache, APPROX_BYTES_PER_ENTRY, NUM_GENERATIONS};
use mimir_tsdb::labels::Labels;
use ulid::Ulid;

const KEYS: usize = 50_000;
const POSTINGS: usize = 50_000;
const SHARDS: u64 = 16;
const BLOCKS: usize = 4;
const SERIES_PER_BLOCK: usize = 10_000;

fn measure(name: &str, items: usize, mut one: impl FnMut() -> u64) {
    for _ in 0..2 {
        black_box(one());
    }
    let mut runs = [0.0f64; 7];
    for run in &mut runs {
        let start = Instant::now();
        black_box(one());
        *run = start.elapsed().as_secs_f64() * 1000.0;
    }
    runs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median_ms = runs[runs.len() / 2];
    let ns_per_item = median_ms * 1e6 / items as f64;
    let throughput = items as f64 / (median_ms / 1000.0);
    println!(
        "BENCH {name} median_ms={median_ms:.6} ns_per_item={ns_per_item:.3} throughput={throughput:.3}"
    );
}

fn bench_series_for_ref_keys() {
    let block = Ulid::from_parts(7, 7).to_string();
    let rounds = 25usize;
    measure("sg_series_for_ref_key_format", KEYS * rounds, || {
        let mut checksum = 0usize;
        for round in 0..rounds {
            let user = format!("tenant-{}", round % 8);
            for id in 0..KEYS as u64 {
                let key = series_for_ref_cache_key(&user, &block, id);
                checksum = checksum.wrapping_add(key.len());
                black_box(key);
            }
        }
        checksum as u64
    });
}

fn warm_hashcache_single() -> SeriesHashCache {
    let cache =
        SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * POSTINGS as u64);
    let block = cache.get_block_cache(TENANT, "block-0");
    let entries: Vec<(u64, u64)> = (0..POSTINGS as u64)
        .map(|id| (id, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA))
        .collect();
    block.store_many(&entries);
    assert_eq!(cache.entry_count(), POSTINGS as u64);
    cache
}

fn warm_hashcache_three_generations() -> SeriesHashCache {
    let cache =
        SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * POSTINGS as u64);
    let targets = [
        (0..16_667u64).collect::<Vec<_>>(),
        (16_667..33_334u64).collect::<Vec<_>>(),
        (33_334..POSTINGS as u64).collect::<Vec<_>>(),
    ];
    for (generation, target) in targets.iter().enumerate() {
        let block = cache.get_block_cache(TENANT, "block-0");
        let mut entries = Vec::with_capacity(POSTINGS);
        entries.extend(target.iter().map(|&id| {
            (
                id,
                id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (generation as u64 + 1),
            )
        }));
        entries.extend((target.len()..POSTINGS).map(|offset| {
            let id = 1_000_000 + generation as u64 * POSTINGS as u64 + offset as u64;
            (id, id.wrapping_mul(0x9E37_79B9_7F4A_7C15))
        }));
        block.store_many(&entries);
        assert_eq!(block.fetch(target[0]), Some(entries[0].1));
    }
    cache
}

fn bench_hashcache(cache: &SeriesHashCache, name: &str) {
    let block = cache.get_block_cache(TENANT, "block-0");
    let base: Vec<u64> = (0..POSTINGS as u64).collect();
    let mut postings = Vec::with_capacity(POSTINGS);
    let mut known_owned = Vec::with_capacity(POSTINGS);
    let rounds = 16usize;
    measure(name, POSTINGS * SHARDS as usize * rounds, || {
        let mut checksum = 0usize;
        for round in 0..rounds {
            for shard in 0..SHARDS {
                postings.clear();
                postings.extend_from_slice(&base);
                let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
                    &mut postings,
                    shard,
                    SHARDS,
                    Some(&mut known_owned),
                );
                assert_eq!(requests, POSTINGS);
                assert_eq!(hits, POSTINGS);
                checksum = checksum
                    .wrapping_add(postings.len())
                    .wrapping_add(known_owned.iter().filter(|&&owned| owned).count());
                black_box(&postings);
            }
            black_box(round);
        }
        checksum as u64
    });
}

fn wide_series(block: usize, count: usize) -> Vec<SeriesSpec> {
    (0..count)
        .map(|i| {
            let instance = format!("10.{block}.{}.{}:9100", i / 250, i % 250);
            let pod = format!("app-{block}-{i:05}-abcde");
            let node = format!("node-{}", i % 97);
            let labels = Labels::from_pairs([
                ("__name__", "http_requests_total"),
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
                samples: common::float_samples(
                    block as i64 * 165_000..(block as i64 + 1) * 165_000,
                    15_000,
                    i as f64 + block as f64,
                ),
            }
        })
        .collect()
}

fn build_store() -> (
    tempfile::TempDir,
    Vec<StagedBlock>,
    mimir_storegateway::bucket::BucketStore,
) {
    let dirs: Vec<_> = (0..BLOCKS).map(|_| tempfile::tempdir().unwrap()).collect();
    let staged: Vec<_> = dirs
        .iter()
        .enumerate()
        .map(|(block, dir)| {
            stage_block(
                dir.path(),
                block as i64 * 165_000,
                (block as i64 + 1) * 165_000,
                wide_series(block, SERIES_PER_BLOCK),
                12,
                0,
            )
        })
        .collect();
    let refs: Vec<&StagedBlock> = staged.iter().collect();
    let store = store_from_staged(TENANT, &refs);
    let dir = tempfile::tempdir().unwrap();
    drop(dirs);
    (dir, staged, store)
}

fn stream_checksum(
    store: &mimir_storegateway::bucket::BucketStore,
    req: &mimir_proto::storepb::SeriesRequest,
) -> u64 {
    let mut checksum = 0u64;
    let mut frames = 0u64;
    store
        .series_with_raw_sink_cancelable(
            req,
            &mut |frame| {
                frames += 1;
                checksum = checksum
                    .wrapping_add(frame.len() as u64)
                    .wrapping_add(frame.first().copied().unwrap_or(0) as u64);
                black_box(frame);
                Ok(())
            },
            &|| false,
        )
        .expect("series stream");
    assert!(frames > 0);
    checksum.wrapping_add(frames)
}

fn assert_series_fixture(store: &mimir_storegateway::bucket::BucketStore) {
    use prost::Message as _;

    let req = series_request("http_requests_total", 0, BLOCKS as i64 * 165_000, false, 0);
    let expected = store.series(&req).expect("series");
    let mut raw = Vec::new();
    store
        .series_with_raw_sink_cancelable(
            &req,
            &mut |frame| {
                raw.push(frame);
                Ok(())
            },
            &|| false,
        )
        .expect("raw series");
    assert_eq!(raw.len(), expected.len());
    let mut label_sets = Vec::new();
    for (want, got) in expected.iter().zip(&raw) {
        assert_eq!(&want.encode_to_vec(), got);
        if let Some(mimir_proto::storepb::series_response::Result::StreamingSeries(batch)) =
            &want.result
        {
            for series in &batch.series {
                let mut pairs: Vec<(String, String)> = series
                    .labels
                    .iter()
                    .map(|l| (l.name.clone(), l.value.clone()))
                    .collect();
                pairs.sort();
                label_sets.push(pairs);
            }
        }
    }
    assert_eq!(label_sets.len(), BLOCKS * SERIES_PER_BLOCK);
    label_sets.sort();
    label_sets.dedup();
    assert_eq!(label_sets.len(), BLOCKS * SERIES_PER_BLOCK);
}

fn bench_multi_block_stream() {
    let (_tmp, _staged, store) = build_store();
    assert_series_fixture(&store);
    let full = series_request("http_requests_total", 0, BLOCKS as i64 * 165_000, false, 0);
    let mut sharded = full.clone();
    sharded.matchers.push(common::eq_matcher(
        mimir_storage::sharding::SHARD_LABEL,
        "1_of_16",
    ));
    let warm_shard = stream_checksum(&store, &sharded);
    assert!(warm_shard != 0);

    let rounds = 2usize;
    measure(
        "sg_series_streaming_multi_block",
        BLOCKS * SERIES_PER_BLOCK * 2 * rounds,
        || {
            let mut checksum = 0u64;
            for _ in 0..rounds {
                checksum = checksum.wrapping_add(stream_checksum(&store, &full));
                checksum = checksum.wrapping_add(stream_checksum(&store, &sharded));
            }
            checksum
        },
    );
}

fn main() {
    bench_series_for_ref_keys();
    let single = warm_hashcache_single();
    bench_hashcache(&single, "sg_hashcache_filter_single_gen_50k");
    let multi = warm_hashcache_three_generations();
    bench_hashcache(&multi, "sg_hashcache_filter_multi_gen_50k");
    bench_multi_block_stream();
}
