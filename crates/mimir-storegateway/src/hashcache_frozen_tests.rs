//! Frozen-generation regression tests for the series hash cache.
//!
//! Upstream: vendor/github.com/prometheus/prometheus/tsdb/hashcache/series_hash_cache.go

use std::collections::HashMap;

use super::*;

fn cache_with_entries(entries: &[(u64, u64)]) -> (SeriesHashCache, BlockSeriesHashCache) {
    let cache = SeriesHashCache::new(
        APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * (entries.len().max(1) as u64),
    );
    let block = cache.get_block_cache("tenant", "blk");
    block.store_many(entries);
    // A full generation rotates and freezes on the first handle lookup, and the
    // rotated (full) generation freezes on the second.
    let _ = cache.get_block_cache("tenant", "blk");
    let frozen = cache.get_block_cache("tenant", "blk");
    (cache, frozen)
}

fn expected(
    entries: &[(u64, u64)],
    postings: &[u64],
    shard_index: u64,
    shard_count: u64,
) -> (Vec<u64>, Vec<bool>, usize) {
    let map: HashMap<u64, u64> = entries.iter().copied().collect();
    let mut expected_postings = Vec::new();
    let mut known = Vec::new();
    let mut hits = 0;
    for &id in postings {
        match map.get(&id) {
            Some(&hash) => {
                hits += 1;
                if hash % shard_count == shard_index {
                    expected_postings.push(id);
                    known.push(true);
                }
            }
            None => {
                expected_postings.push(id);
                known.push(false);
            }
        }
    }
    (expected_postings, known, hits)
}

fn check(entries: &[(u64, u64)], postings: &[u64]) {
    let (_cache, block) = cache_with_entries(entries);
    for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
        for shard_index in 0..shard_count {
            let (expected_postings, expected_known, expected_hits) =
                expected(entries, postings, shard_index, shard_count);
            let mut got = postings.to_vec();
            let mut known = vec![true; 11];
            let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
                &mut got,
                shard_index,
                shard_count,
                Some(&mut known),
            );
            assert_eq!(requests, postings.len());
            assert_eq!(hits, expected_hits, "shard {shard_index}/{shard_count}");
            assert_eq!(
                got, expected_postings,
                "postings shard {shard_index}/{shard_count}"
            );
            assert_eq!(
                known, expected_known,
                "known shard {shard_index}/{shard_count}"
            );
        }
    }
}

#[test]
fn empty_and_single_entry() {
    check(&[], &[]);
    check(&[], &[1, 2, 3]);
    check(&[(7, 0x1234)], &[]);
    check(&[(7, 0x1234)], &[7]);
    check(&[(7, 0x1234)], &[6, 7, 8]);
    check(&[(u64::MAX, u64::MAX)], &[u64::MAX, 0, u64::MAX]);
}

#[test]
fn dense_sparse_all_hit_all_miss_and_mixed() {
    let dense: Vec<(u64, u64)> = (0..512u64)
        .map(|id| (id * 2, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA))
        .collect();
    let dense_postings: Vec<u64> = (0..1024u64).map(|id| id * 2).collect();
    check(&dense, &dense_postings);
    check(
        &dense,
        &(0..1024u64).map(|id| id * 2 + 1).collect::<Vec<_>>(),
    );
    let sparse: Vec<(u64, u64)> = dense.iter().copied().step_by(7).collect();
    let sparse_postings: Vec<u64> = (0..64u64).map(|i| i * 113 * 2).collect();
    check(&sparse, &sparse_postings);
    check(&dense, &(0..2048u64).map(|id| id * 2).collect::<Vec<_>>());
    let mixed_postings: Vec<u64> = (0..1024u64)
        .map(|id| if id % 3 == 0 { id * 2 } else { id * 2 + 1 })
        .collect();
    check(&dense, &mixed_postings);
}

#[test]
fn unsorted_postings_are_exact() {
    let entries: Vec<(u64, u64)> = (0..256u64)
        .map(|id| (id * 3, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5))
        .collect();
    let mut postings: Vec<u64> = (0..300u64).map(|id| id * 3).collect();
    postings.extend([9, 3, 700, 0, 9, 3, u64::MAX, 1, 2]);
    postings.reverse();
    check(&entries, &postings);
}

#[test]
fn multi_generation_precedence_matches_mutable() {
    let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 64);
    let old = cache.get_block_cache("tenant", "blk");
    let old_entries: Vec<(u64, u64)> = (0..64u64).map(|id| (id, 100 + id)).collect();
    old.store_many(&old_entries);
    let rotated = cache.get_block_cache("tenant", "blk");
    let new_entries: Vec<(u64, u64)> = (8..20u64).map(|id| (id, 500 + id)).collect();
    rotated.store_many(&new_entries);
    let reader = cache.get_block_cache("tenant", "blk");

    let mut expected_map: HashMap<u64, u64> = old_entries.iter().copied().collect();
    for (id, hash) in &new_entries {
        expected_map.insert(*id, *hash);
    }
    let expected_entries: Vec<(u64, u64)> =
        expected_map.iter().map(|(&id, &hash)| (id, hash)).collect();
    let postings: Vec<u64> = (0..80u64).chain([3, 3, 9, u64::MAX]).collect();
    for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
        for shard_index in 0..shard_count {
            let (expected_postings, expected_known, expected_hits) =
                expected(&expected_entries, &postings, shard_index, shard_count);
            let mut got = postings.clone();
            let mut known = Vec::new();
            let (requests, hits) = reader.filter_postings_by_shard_in_place_with_known_owned(
                &mut got,
                shard_index,
                shard_count,
                Some(&mut known),
            );
            assert_eq!(requests, postings.len());
            assert_eq!(hits, expected_hits);
            assert_eq!(got, expected_postings, "shard {shard_index}/{shard_count}");
            assert_eq!(known, expected_known, "shard {shard_index}/{shard_count}");
            for &id in &postings {
                assert_eq!(
                    reader.fetch(id),
                    expected_map.get(&id).copied(),
                    "fetch {id}"
                );
            }
        }
    }
}

#[test]
fn extreme_sparse_unsorted_duplicates_and_large_ids() {
    let entries: Vec<(u64, u64)> = (0..2048u64)
        .map(|i| (i * 1_000_000_007, i.wrapping_mul(0xDEAD_BEEF_CAFE_BABE)))
        .collect();
    let mut postings: Vec<u64> = (0..2048u64)
        .rev()
        .step_by(3)
        .map(|i| i * 1_000_000_007)
        .collect();
    postings.extend([
        u64::MAX,
        0,
        1_000_000_007,
        1_000_000_007,
        5,
        0,
        u64::MAX,
        999_999_999_999,
    ]);
    check(&entries, &postings);
    let _ = &check;
}

#[test]
fn frozen_fetch_matches_map() {
    let entries: Vec<(u64, u64)> = (0..1000u64)
        .map(|id| (id * 7, id.wrapping_mul(31) ^ 0xABCD))
        .collect();
    let map: HashMap<u64, u64> = entries.iter().copied().collect();
    let (_cache, block) = cache_with_entries(&entries);
    for id in 0..7100u64 {
        assert_eq!(block.fetch(id), map.get(&id).copied(), "id {id}");
    }
}

#[test]
fn empty_entries_helpers_keep_postings_state_and_ownership() {
    let postings = vec![10u64, 20, 30];
    for &shard_count in &[1u64, 3, 8] {
        for shard_index in 0..shard_count {
            let mut got = postings.clone();
            let mut known = Vec::new();
            let (requests, hits) =
                filter_single_sorted(&[], &mut got, shard_index, shard_count, Some(&mut known));
            assert_eq!((postings.len(), 0), (requests, hits));
            assert_eq!(got, postings);
            assert_eq!(known, vec![false; postings.len()]);
        }
    }

    let mut state = vec![0u8, 1, 2, 0];
    let before = state.clone();
    let (hits, remaining) = probe_sorted_into_state(&[], &postings, &mut state, 0, 1);
    assert_eq!((0, 2), (hits, remaining));
    assert_eq!(state, before);
}

#[test]
fn gallop_lands_on_known_entries_and_matches_the_map_oracle() {
    let entries: Vec<(u64, u64)> = (0..512u64)
        .map(|index| {
            (
                index * 1_000,
                index.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA,
            )
        })
        .collect();
    let oracle: HashMap<u64, u64> = entries.iter().copied().collect();
    let (_cache, block) = cache_with_entries(&entries);

    // Start on a known entry, then jump forward by 8, 17, 40 and 100 sorted
    // entries so the cursor has to gallop, repeat landed keys and interleave
    // near misses.
    let mut indices = vec![0usize];
    for jump in [8usize, 17, 40, 100] {
        indices.push(indices.last().unwrap() + jump);
    }
    indices.extend([indices[4], indices[2]]);
    let mut postings = Vec::new();
    let mut expected_map_lookups = Vec::new();
    for (position, &index) in indices.iter().enumerate() {
        let id = entries[index].0;
        postings.push(id);
        expected_map_lookups.push(id);
        if position % 2 == 1 {
            postings.push(id);
            expected_map_lookups.push(id);
        }
        if index > 0 {
            let miss = entries[index - 1].0 + 1;
            postings.push(miss);
            expected_map_lookups.push(miss);
        }
    }

    let mut pos = 0usize;
    let mut prev = 0u64;
    let mut cursor_hits = 0usize;
    let mut cursor_values = Vec::new();
    for &id in &postings {
        let got = sorted_cursor_get(&entries, &mut pos, &mut prev, id);
        cursor_hits += usize::from(got.is_some());
        cursor_values.push(got);
    }
    assert_eq!(
        cursor_values,
        postings
            .iter()
            .map(|id| oracle.get(id).copied())
            .collect::<Vec<_>>()
    );
    assert!(cursor_hits >= indices.len());

    let expected_hits = expected_map_lookups
        .iter()
        .filter(|id| oracle.contains_key(id))
        .count();
    let mut expected_postings = Vec::new();
    let mut expected_owned = Vec::new();
    for &id in &expected_map_lookups {
        match oracle.get(&id) {
            Some(&hash) => {
                if hash % 7 == 3 {
                    expected_postings.push(id);
                    expected_owned.push(true);
                }
            }
            None => {
                expected_postings.push(id);
                expected_owned.push(false);
            }
        }
    }

    let mut got = postings.clone();
    let mut known_owned = Vec::new();
    let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
        &mut got,
        3,
        7,
        Some(&mut known_owned),
    );
    assert_eq!(requests, postings.len());
    assert_eq!(hits, expected_hits);
    assert_eq!(got, expected_postings);
    assert_eq!(known_owned, expected_owned);
    for &id in &postings {
        assert_eq!(block.fetch(id), oracle.get(&id).copied(), "id {id}");
    }
}

#[test]
fn frozen_publication_fallback_is_deterministic_for_fetch_and_filter() {
    let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 16);
    let block = cache.get_block_cache("tenant", "blk");
    block.store(7, 77);
    let generation = block
        .current
        .as_ref()
        .unwrap()
        .block
        .get()
        .expect("stored block must be published")
        .clone();
    assert!(generation.frozen_lookup().is_none());
    assert!(generation.mutable.read().is_some());

    // Pause the reader after its first frozen miss. The hook publishes the
    // frozen array and clears the mutable map; the reader must then observe
    // the frozen fallback instead of returning a transient miss.
    let hook_generation = generation.clone();
    set_test_lookup_hook(move || hook_generation.freeze());
    assert_eq!(block.fetch(7), Some(77));
    assert!(generation.mutable.read().is_none());
    assert!(generation.frozen_lookup().is_some());

    let filter_cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 16);
    let filter_block = filter_cache.get_block_cache("tenant", "filter-blk");
    filter_block.store(7, 77);
    let filter_generation = filter_block
        .current
        .as_ref()
        .unwrap()
        .block
        .get()
        .expect("stored filter block must be published")
        .clone();
    assert!(filter_generation.frozen_lookup().is_none());
    let mut postings = vec![7u64, 8];
    let mut known_owned = Vec::new();
    let hook_generation = filter_generation.clone();
    set_test_lookup_hook(move || hook_generation.freeze());
    let (requests, hits) = filter_block.filter_postings_by_shard_in_place_with_known_owned(
        &mut postings,
        0,
        1,
        Some(&mut known_owned),
    );
    assert_eq!((requests, hits), (2, 1));
    assert_eq!(postings, vec![7, 8]);
    assert_eq!(known_owned, vec![true, false]);
    assert!(filter_generation.mutable.read().is_none());
    assert!(filter_generation.frozen_lookup().is_some());
}

#[test]
fn frozen_sorted_filter_handles_duplicate_postings_and_tsdb_offset_strides() {
    // Real TSDB v2 SeriesRef byte offsets are 16-byte aligned and spaced by 64..320 bytes.
    let mut entries = Vec::with_capacity(2048);
    let mut offset = 1024u64;
    for i in 0..2048u64 {
        entries.push((offset, i.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (i >> 7)));
        offset += 64 + (i % 5) * 48;
    }
    let oracle: HashMap<u64, u64> = entries.iter().copied().collect();

    // Include duplicates, misses between strides, and realistic TSDB offset batches.
    let mut base_postings = Vec::new();
    for &(id, _) in entries.iter().step_by(3) {
        base_postings.push(id);
        if id % 128 == 0 {
            base_postings.push(id); // duplicate consecutive hit
        }
        base_postings.push(id + 16); // miss between offsets
        if id % 256 == 0 {
            base_postings.push(id + 16); // duplicate consecutive miss
        }
    }
    for shard_count in [2u64, 16, 3] {
        for shard_index in 0..shard_count {
            let mut want_p = Vec::new();
            let mut want_owned = Vec::new();
            let mut want_hits = 0usize;
            for &id in &base_postings {
                match oracle.get(&id) {
                    Some(&hash) => {
                        want_hits += 1;
                        if hash % shard_count == shard_index {
                            want_p.push(id);
                            want_owned.push(true);
                        }
                    }
                    None => {
                        want_p.push(id);
                        want_owned.push(false);
                    }
                }
            }
            let mut got_p = base_postings.clone();
            let mut got_owned = Vec::new();
            let got_res = filter_single_sorted(
                &entries,
                &mut got_p,
                shard_index,
                shard_count,
                Some(&mut got_owned),
            );
            assert_eq!(
                got_res,
                (base_postings.len(), want_hits),
                "shard={shard_index}/{shard_count}"
            );
            assert_eq!(got_p, want_p, "shard={shard_index}/{shard_count}");
            assert_eq!(got_owned, want_owned, "shard={shard_index}/{shard_count}");
        }
    }
}
