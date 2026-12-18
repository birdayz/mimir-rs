//! Sorted-run generation tests for the series hash cache.
//!
//! Upstream: vendor/github.com/prometheus/prometheus/tsdb/hashcache/series_hash_cache.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use super::*;

fn cache_with_capacity(entries: u64) -> SeriesHashCache {
    SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * entries)
}

fn generation_blocks(generation: &Arc<CacheGeneration>) -> Vec<Arc<BlockCacheGeneration>> {
    generation.blocks.read().values().cloned().collect()
}

fn mutable_unique_ids(mutable: &MutableSorted) -> usize {
    let mut ids: Vec<u64> = mutable
        .base
        .iter()
        .chain(mutable.l1.iter())
        .chain(mutable.l0.iter())
        .map(|&(id, _)| id)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ids.len()
}

fn block_unique_ids(block: &Arc<BlockCacheGeneration>) -> usize {
    if let Some(entries) = block.frozen.get() {
        return entries.len();
    }
    block.mutable.read().as_ref().map_or(0, mutable_unique_ids)
}

fn assert_generation_budget_matches_blocks(cache: &SeriesHashCache) {
    let generations = cache.generations.read();
    for (index, generation) in generations.iter().enumerate() {
        let tracked: usize = generation_blocks(generation)
            .iter()
            .map(block_unique_ids)
            .sum();
        assert_eq!(
            generation.length.load(Ordering::Acquire),
            tracked as u64,
            "generation {index} budget does not match its blocks"
        );
    }
}

fn snapshot_reader(cache: &SeriesHashCache, user_id: &str, block_id: &str) -> BlockSeriesHashCache {
    let generations = cache.generations.read();
    let key = BlockCacheKey {
        user_id: user_id.to_string(),
        block_id: block_id.to_string(),
    };
    let current_block = generations[0].blocks.read().get(&key).cloned();
    let older = std::array::from_fn(|idx| generations[idx + 1].blocks.read().get(&key).cloned());
    BlockSeriesHashCache {
        older,
        current: Some(Arc::new(CurrentBlock {
            block: current_block.map_or_else(OnceLock::new, OnceLock::from),
            gen0: Weak::new(),
            key,
            max_entries: cache.max_entries_per_generation,
        })),
    }
}

#[test]
fn duplicate_updates_do_not_charge_budget_in_any_tier() {
    let cache = cache_with_capacity(8);
    let block = cache.get_block_cache("tenant", "blk");

    block.store_many(&[(0, 10), (1, 11), (0, 12), (2, 13), (1, 14)]);
    assert_eq!(cache.entry_count(), 3);
    assert_eq!(block.fetch(0), Some(12));
    assert_eq!(block.fetch(1), Some(14));
    assert_eq!(block.fetch(2), Some(13));

    block.store_many(
        &(3..8)
            .map(|id| (id, id + 10))
            .chain([(0, 100), (7, 700), (7, 701)])
            .collect::<Vec<_>>(),
    );
    assert_eq!(cache.entry_count(), 8);
    assert_eq!(block.fetch(0), Some(100));
    assert_eq!(block.fetch(7), Some(701));

    block.store(8, 18);
    assert_eq!(cache.entry_count(), 8);
    assert_eq!(block.fetch(8), None);
    block.store(0, 102);
    assert_eq!(cache.entry_count(), 8);
    assert_eq!(block.fetch(0), Some(102));
    assert_generation_budget_matches_blocks(&cache);
}

#[test]
fn sorted_runs_compact_and_freeze_with_newer_l0_winning() {
    let cache = cache_with_capacity(100_000);
    let block = cache.get_block_cache("tenant", "blk");

    let initial: Vec<(u64, u64)> = (0..10_000).map(|id| (id, id + 1)).collect();
    block.store_many(&initial);
    let generation = block.current.as_ref().unwrap().block.get().unwrap().clone();
    {
        let mutable = generation.mutable.read();
        let mutable = mutable.as_ref().unwrap();
        assert!(mutable.base.is_empty());
        assert_eq!(mutable.l1.len(), 10_000);
        assert!(mutable.l0.is_empty());
    }

    block.store_many(&(10_000..10_100).map(|id| (id, id + 1)).collect::<Vec<_>>());
    block.store_many(
        &(0..50)
            .map(|id| (id, id + 1_000_000))
            .chain((10_000..10_050).map(|id| (id, id + 2_000_000)))
            .collect::<Vec<_>>(),
    );
    assert_eq!(cache.entry_count(), 10_100);
    assert_eq!(block.fetch(0), Some(1_000_000));
    assert_eq!(block.fetch(10_000), Some(2_010_000));
    {
        let mutable = generation.mutable.read();
        let mutable = mutable.as_ref().unwrap();
        assert!(mutable.base.is_empty());
        assert_eq!(mutable.l1.len(), 10_000);
        assert_eq!(mutable.l0.len(), 150);
        assert!(mutable.l0.windows(2).all(|pair| pair[0].0 < pair[1].0));
    }

    block.store_many(&(20_000..25_000).map(|id| (id, id + 1)).collect::<Vec<_>>());
    assert_eq!(cache.entry_count(), 15_100);
    {
        let mutable = generation.mutable.read();
        let mutable = mutable.as_ref().unwrap();
        assert!(mutable.l0.is_empty());
        assert_eq!(mutable.l1.len(), 15_100);
        assert!(mutable.base.is_empty());
        assert!(mutable.l1.windows(2).all(|pair| pair[0].0 < pair[1].0));
    }

    generation.freeze();
    assert!(generation.mutable.read().is_none());
    let frozen = generation.frozen.get().expect("frozen run");
    assert_eq!(frozen.len(), 15_100);
    assert!(frozen.windows(2).all(|pair| pair[0].0 < pair[1].0));
    assert_eq!(block.fetch(0), Some(1_000_000));
    assert_eq!(block.fetch(10_000), Some(2_010_000));
    assert_eq!(block.fetch(20_000), Some(20_001));

    block.store(30_000, 30_001);
    assert_eq!(cache.entry_count(), 15_100);
    assert_eq!(block.fetch(30_000), None);
    assert_generation_budget_matches_blocks(&cache);
}

#[test]
fn gc_rotation_and_evict_reclaim_only_live_unique_entries() {
    let cache = cache_with_capacity(64);
    let old = cache.get_block_cache("tenant", "blk");
    old.store_many(&(0..64).map(|id| (id, id + 1)).collect::<Vec<_>>());
    assert_eq!(cache.entry_count(), 64);

    let rotated = cache.get_block_cache("tenant", "blk");
    assert_eq!(cache.entry_count(), 64);
    assert_eq!(rotated.fetch(63), Some(64));
    rotated.store_many(&[(64, 65), (0, 999)]);
    assert_eq!(cache.entry_count(), 66);
    assert_generation_budget_matches_blocks(&cache);

    cache.evict_block("tenant", "blk");
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(cache.tracked_block_count(), 0);

    old.store(70, 70);
    rotated.store(71, 71);
    assert_eq!(cache.entry_count(), 0);
    assert_generation_budget_matches_blocks(&cache);
}

#[test]
fn non_monotonic_duplicate_empty_and_known_owned_postings_are_exact() {
    let cache = cache_with_capacity(1024);
    let block = cache.get_block_cache("tenant", "blk");
    let entries: Vec<(u64, u64)> = (0..512u64)
        .map(|id| (id * 3, id.wrapping_mul(0x9E37_79B9_7F4A_7C15)))
        .collect();
    block.store_many(&entries);
    let oracle: HashMap<u64, u64> = entries.iter().copied().collect();

    let postings = vec![
        90,
        0,
        90,
        7,
        1_533,
        3,
        3,
        u64::MAX,
        0,
        1_533,
        30,
        31,
        60,
        60,
    ];
    for &shard_count in &[1u64, 2, 3, 16, 17] {
        for shard_index in 0..shard_count {
            let mut expected_postings = Vec::new();
            let mut expected_known = Vec::new();
            let mut expected_hits = 0usize;
            for &id in &postings {
                match oracle.get(&id) {
                    Some(&hash) => {
                        expected_hits += 1;
                        if hash % shard_count == shard_index {
                            expected_postings.push(id);
                            expected_known.push(true);
                        }
                    }
                    None => {
                        expected_postings.push(id);
                        expected_known.push(false);
                    }
                }
            }

            let mut got = postings.clone();
            let mut known = vec![true; 9];
            let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
                &mut got,
                shard_index,
                shard_count,
                Some(&mut known),
            );
            assert_eq!(requests, postings.len());
            assert_eq!(hits, expected_hits, "shard {shard_index}/{shard_count}");
            assert_eq!(got, expected_postings, "shard {shard_index}/{shard_count}");
            assert_eq!(known, expected_known, "shard {shard_index}/{shard_count}");
        }
    }

    let mut empty = Vec::new();
    let mut known = vec![true; 5];
    assert_eq!(
        block.filter_postings_by_shard_in_place_with_known_owned(
            &mut empty,
            3,
            7,
            Some(&mut known),
        ),
        (0, 0)
    );
    assert!(empty.is_empty());
    assert!(known.is_empty());
}

#[test]
fn concurrent_writers_and_readers_keep_sorted_runs_and_budget_exact() {
    const WRITERS: usize = 4;
    const PER_WRITER: u64 = 2_000;
    const READERS: usize = 4;

    let cache = Arc::new(cache_with_capacity(WRITERS as u64 * PER_WRITER));
    let start = Arc::new(Barrier::new(WRITERS + READERS));
    let done = Arc::new(AtomicBool::new(false));

    let readers: Vec<_> = (0..READERS)
        .map(|reader| {
            let cache = Arc::clone(&cache);
            let start = Arc::clone(&start);
            let done = Arc::clone(&done);
            thread::spawn(move || {
                let block = cache.get_block_cache("tenant", "shared");
                start.wait();
                let mut ids = Vec::new();
                let mut known = Vec::new();
                while !done.load(Ordering::Relaxed) {
                    for id in 0..PER_WRITER * WRITERS as u64 {
                        if let Some(hash) = block.fetch(id) {
                            assert_eq!(hash, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA);
                        }
                    }
                    ids.clear();
                    ids.extend((0..256).map(|id| id * 31 + reader as u64));
                    known.clear();
                    let (requests, hits) = block
                        .filter_postings_by_shard_in_place_with_known_owned(
                            &mut ids,
                            reader as u64,
                            READERS as u64,
                            Some(&mut known),
                        );
                    assert_eq!(requests, 256);
                    assert!(hits <= requests);
                    assert_eq!(ids.len(), known.len());
                    for (&id, &known) in ids.iter().zip(&known) {
                        let expected = block
                            .fetch(id)
                            .map(|hash| hash % READERS as u64 == reader as u64);
                        assert_eq!(known, expected == Some(true), "id {id}");
                    }
                }
            })
        })
        .collect();

    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let cache = Arc::clone(&cache);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                let block = cache.get_block_cache("tenant", "shared");
                start.wait();
                let base = writer as u64 * PER_WRITER;
                for chunk_start in (0..PER_WRITER).step_by(64) {
                    let chunk_len = (PER_WRITER - chunk_start).min(64);
                    let entries: Vec<(u64, u64)> = (0..chunk_len)
                        .map(|offset| {
                            let id = base + chunk_start + offset;
                            (id, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA)
                        })
                        .collect();
                    block.store_many(&entries);
                    if chunk_start % 512 == 0 {
                        block.store_many(&entries[..entries.len().min(8)]);
                    }
                }
            })
        })
        .collect();

    for writer in writers {
        writer.join().unwrap();
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().unwrap();
    }

    let reader = snapshot_reader(&cache, "tenant", "shared");
    let mut missing = Vec::new();
    let mut wrong = Vec::new();
    for id in 0..WRITERS as u64 * PER_WRITER {
        match reader.fetch(id) {
            Some(hash) if hash == id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA => {}
            Some(hash) => wrong.push((id, hash)),
            None => missing.push(id),
        }
    }
    let generations = cache.generations.read();
    let generation_lengths: Vec<u64> = generations
        .iter()
        .map(|generation| generation.length.load(Ordering::Acquire))
        .collect();
    let block_counts: Vec<usize> = generations
        .iter()
        .map(|generation| generation_blocks(generation).len())
        .collect();
    drop(generations);
    assert!(
        missing.is_empty() && wrong.is_empty(),
        "entry_count={} lengths={generation_lengths:?} blocks={block_counts:?} missing={} wrong={} first_missing={:?} missing_by_writer={:?}",
        cache.entry_count(),
        missing.len(),
        wrong.len(),
        &missing[..missing.len().min(20)],
        (0..WRITERS)
            .map(|writer| {
                let range = writer as u64 * PER_WRITER..(writer as u64 + 1) * PER_WRITER;
                missing.iter().filter(|id| range.contains(id)).count()
            })
            .collect::<Vec<_>>()
    );
    assert_eq!(cache.entry_count(), WRITERS as u64 * PER_WRITER);
    assert_generation_budget_matches_blocks(&cache);
}

#[test]
fn concurrent_gc_freeze_and_evict_keep_budget_and_lookup_consistent() {
    const WRITERS: usize = 4;
    const PER_WRITER: u64 = 1_000;
    const MAX_PER_GEN: u64 = 256;

    let cache = Arc::new(cache_with_capacity(MAX_PER_GEN));
    let start = Arc::new(Barrier::new(WRITERS + 1));
    let done = Arc::new(AtomicBool::new(false));

    let maintenance = {
        let cache = Arc::clone(&cache);
        let start = Arc::clone(&start);
        let done = Arc::clone(&done);
        thread::spawn(move || {
            start.wait();
            let mut round = 0usize;
            while !done.load(Ordering::Relaxed) {
                cache.gc();
                if round.is_multiple_of(7) {
                    cache.evict_block("tenant", "blk-0");
                }
                if round.is_multiple_of(11) {
                    cache.evict_tenant("tenant");
                }
                round = round.wrapping_add(1);
                thread::yield_now();
            }
        })
    };

    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let cache = Arc::clone(&cache);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                let block_id = format!("blk-{writer}");
                start.wait();
                let base = writer as u64 * PER_WRITER;
                for id in base..base + PER_WRITER {
                    let block = cache.get_block_cache("tenant", &block_id);
                    block.store(id, id ^ 0xA5A5_5A5A_DEAD_BEEF);
                }
            })
        })
        .collect();

    for writer in writers {
        writer.join().unwrap();
    }
    done.store(true, Ordering::Relaxed);
    maintenance.join().unwrap();

    let mut hits = 0u64;
    for writer in 0..WRITERS {
        let block = snapshot_reader(&cache, "tenant", &format!("blk-{writer}"));
        for id in writer as u64 * PER_WRITER..(writer as u64 + 1) * PER_WRITER {
            if let Some(hash) = block.fetch(id) {
                assert_eq!(hash, id ^ 0xA5A5_5A5A_DEAD_BEEF);
                hits += 1;
            }
        }
    }
    assert_eq!(hits, cache.entry_count());
    assert!(cache.entry_count() <= MAX_PER_GEN * NUM_GENERATIONS as u64);
    assert_generation_budget_matches_blocks(&cache);

    let block = snapshot_reader(&cache, "tenant", "blk-0");
    let mut postings: Vec<u64> = (0..PER_WRITER).collect();
    let mut known = Vec::new();
    let (requests, filter_hits) = block.filter_postings_by_shard_in_place_with_known_owned(
        &mut postings,
        1,
        7,
        Some(&mut known),
    );
    let expected_hits = (0..PER_WRITER)
        .filter(|&id| block.fetch(id).is_some())
        .count();
    assert_eq!(requests, PER_WRITER as usize);
    assert_eq!(filter_hits, expected_hits);
    assert_eq!(postings.len(), known.len());
    for (&id, &known) in postings.iter().zip(&known) {
        assert_eq!(known, block.fetch(id).map(|h| h % 7 == 1) == Some(true));
    }
}
