//! Wave 6G-1 loopback benchmark for the allocation-free SeriesForRef path.
//!
//! Upstream: pkg/storage/tsdb/indexcache/remote.go (FetchMultiSeriesForRefs),
//! pkg/storegateway/bucket_index_reader.go (preloadSeries / loadSeries).
//!
//! 5,000 sorted refs, 68% hits, 46 B values, 100-key gets batches against an
//! in-process fake memcached. Reports median ms for fetch, decode, and the
//! combined path over 2 warm runs.
//!
//! Run on the VM:
//!   CARGO_TARGET_DIR=/workspace/mimir-rs/target cargo bench --locked --profile release \
//!     --bench series_arena_loopback

#[path = "../tests/common/mod.rs"]
mod common;

use std::hint::black_box;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Instant;

use mimir_storage::tsdb_blocks::indexcache::{
    cache::new_index_cache_from_config, IndexCache, SeriesForRefArena,
};
use mimir_storegateway::bucket_index_postings::{
    PostingsSelectionStrategy, WorstCaseFetchedDataStrategy,
};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

const REFS: usize = 5_000;
const BATCH: usize = 100;
const VALUE_LEN: usize = 46;
const ROUNDS: usize = 10;
const HIT_PERCENT: usize = 68;

fn spawn_fake_memcached() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let Ok(socket) = socket else { break };
            std::thread::spawn(move || {
                let mut reader = BufReader::new(socket);
                let mut line = String::new();
                loop {
                    line.clear();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    let keys: Vec<&str> = line.trim_end().split(' ').skip(1).collect();
                    let mut out = Vec::with_capacity(keys.len() * (VALUE_LEN + 32) + 5);
                    for (i, key) in keys.iter().enumerate() {
                        if i % BATCH < (BATCH * HIT_PERCENT / 100) {
                            out.extend_from_slice(
                                format!("VALUE {key} 0 {VALUE_LEN}\r\n").as_bytes(),
                            );
                            out.extend(std::iter::repeat_n(b'v', VALUE_LEN));
                            out.extend_from_slice(b"\r\n");
                        }
                    }
                    out.extend_from_slice(b"END\r\n");
                    if reader.get_mut().write_all(&out).is_err() {
                        return;
                    }
                    let _ = reader.get_mut().flush();
                }
            });
        }
    });
    addr
}

fn remote_cache(addr: String) -> Arc<dyn IndexCache> {
    new_index_cache_from_config(
        &mimir_config::IndexCacheConfig {
            backend: "memcached".to_string(),
            memcached: mimir_config::MemcachedClientConfig {
                addresses: addr,
                timeout: mimir_config::GoDuration::from_secs(5),
                connect_timeout: mimir_config::GoDuration::from_secs(5),
                max_get_multi_batch_size: BATCH as i64,
                ..Default::default()
            },
            ..Default::default()
        },
        None,
    )
    .unwrap()
}

fn one_block(
    store: &mimir_storegateway::bucket::BucketStore,
) -> Arc<mimir_storegateway::bucket::BucketBlock> {
    let mut blocks = Vec::new();
    store.block_set.for_each(|block| blocks.push(block.clone()));
    blocks.pop().unwrap()
}

fn main() {
    let cache = remote_cache(spawn_fake_memcached());
    let dir = tempfile::tempdir().unwrap();
    let staged = common::stage_block(
        dir.path(),
        0,
        1000,
        (0..REFS)
            .map(|i| common::SeriesSpec {
                labels: common::labels_of("series_arena_bench", i),
                samples: common::float_samples(0..1000, 1000, i as f64),
            })
            .collect(),
        1,
        0,
    );
    let store = common::store_from_staged_with_cache(common::TENANT, &[&staged], cache.clone());
    let block = one_block(&store);
    let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    });
    let index = block.index_reader(strategy);
    let matcher = LabelMatcher::new(MatchType::Equal, "__name__", "series_arena_bench").unwrap();
    let (refs, _) = index.expanded_postings_with_pending(&[matcher]).unwrap();
    assert_eq!(refs.len(), REFS);
    assert!(refs.windows(2).all(|w| w[0] <= w[1]));

    let mem_cache = mimir_storegateway::bucket::new_in_memory_index_cache();
    let mem_store = common::store_from_staged_with_cache(common::TENANT, &[&staged], mem_cache);
    let mem_block = one_block(&mem_store);
    let mem_index = mem_block.index_reader(Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    }) as Arc<dyn PostingsSelectionStrategy>);
    let full_entries = mem_index.preload_series_entries(&refs).unwrap();
    assert_eq!(full_entries.len(), REFS);
    let decode_arena = {
        let mut arena = SeriesForRefArena::new();
        arena.reserve(
            full_entries.len(),
            full_entries.values().map(Vec::len).sum(),
        );
        for (id, value) in &full_entries {
            arena.push(*id, value);
        }
        arena.finish_last_wins();
        arena
    };
    let expected_misses = REFS - (REFS / BATCH) * (BATCH * HIT_PERCENT / 100);

    let fetch = || {
        let (arena, misses) =
            cache.FetchMultiSeriesForRefsArena(&(), "user-1", block.meta.ulid, &refs);
        assert_eq!(misses.len(), expected_misses);
        black_box(arena);
    };
    let decode = || {
        let decoded = index
            .decode_series_batch_for_bench(&refs, &decode_arena, 0, 1000)
            .unwrap();
        black_box(decoded);
    };
    for _ in 0..2 {
        fetch();
        decode();
    }

    let print_median = |name: &str, one: &dyn Fn()| {
        let mut samples = [0.0f64; 7];
        for sample in &mut samples {
            let start = Instant::now();
            for _ in 0..ROUNDS {
                one();
            }
            *sample = start.elapsed().as_secs_f64() * 1000.0;
        }
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        println!(
            "BENCH series_for_ref_arena_loopback {name}_median_ms={:.3} rounds={ROUNDS}",
            samples[samples.len() / 2]
        );
    };
    print_median("fetch", &fetch);
    print_median("decode", &decode);
    print_median("combined", &|| {
        fetch();
        decode();
    });
}
