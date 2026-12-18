//! Unit tests for the series hash cache.
//!
//! Upstream: vendor/github.com/prometheus/prometheus/tsdb/hashcache/series_hash_cache.go

use super::*;
mod perf_w2_hashcache_tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn filter_postings_correctness_pow2_and_non_pow2_multi_gen() {
        let per_gen = 512u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);

        let b0 = cache.get_block_cache("t", "blk");
        for id in 0..per_gen {
            b0.store(id, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA);
        }
        let b1 = cache.get_block_cache("t", "blk");
        for id in per_gen..per_gen * 2 {
            b1.store(id, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA);
        }

        let all_ids: Vec<u64> = (0..per_gen * 2 + 100).collect();
        for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
            for shard_index in 0..shard_count {
                let mut got = all_ids.clone();
                let (reqs, hits) =
                    b1.filter_postings_by_shard_in_place(&mut got, shard_index, shard_count);
                assert_eq!(reqs, all_ids.len());
                assert_eq!(hits, (per_gen * 2) as usize);

                let expected: Vec<u64> = all_ids
                    .iter()
                    .copied()
                    .filter(|&id| match b1.fetch(id) {
                        Some(h) => h % shard_count == shard_index,
                        None => true,
                    })
                    .collect();
                assert_eq!(got, expected, "mismatch shard {shard_index}/{shard_count}");
            }
        }
    }

    #[test]
    fn bench_filter_postings_in_place() {
        let per_gen = 65_536u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
        let b0 = cache.get_block_cache("tenant", "block-0");
        for id in 0..per_gen {
            b0.store(id * 3, id.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        }

        let base_postings: Vec<u64> = (0..16_384u64).map(|i| i * 3).collect();
        let rounds: usize = std::env::var("PERF_W2_BENCH_ROUNDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(1);

        let mut work = Vec::with_capacity(base_postings.len());
        let t0 = Instant::now();
        let mut total_kept = 0usize;
        for _ in 0..rounds {
            for shard in 0..16u64 {
                work.clear();
                work.extend_from_slice(&base_postings);
                let (reqs, hits) = b0.filter_postings_by_shard_in_place(&mut work, shard, 16);
                assert_eq!(reqs, base_postings.len());
                assert_eq!(hits, base_postings.len());
                total_kept += work.len();
            }
        }
        let gen0_elapsed = t0.elapsed();
        assert_eq!(total_kept, rounds * base_postings.len());

        // Rotate gen0 into gen1 (older generation) and benchmark again.
        let b_rot = cache.get_block_cache("tenant", "block-0");
        let t1 = Instant::now();
        let mut rot_kept = 0usize;
        for _ in 0..rounds {
            for shard in 0..16u64 {
                work.clear();
                work.extend_from_slice(&base_postings);
                let (reqs, hits) = b_rot.filter_postings_by_shard_in_place(&mut work, shard, 16);
                assert_eq!(reqs, base_postings.len());
                assert_eq!(hits, base_postings.len());
                rot_kept += work.len();
            }
        }
        let gen1_elapsed = t1.elapsed();
        assert_eq!(rot_kept, rounds * base_postings.len());

        let total_ops = (rounds * 16 * base_postings.len()) as f64;
        eprintln!(
            "[BENCH hashcache] gen0={:.2}ms ({:.2} ns/posting) gen1={:.2}ms ({:.2} ns/posting) rounds={rounds}",
            gen0_elapsed.as_secs_f64() * 1000.0,
            gen0_elapsed.as_nanos() as f64 / total_ops,
            gen1_elapsed.as_secs_f64() * 1000.0,
            gen1_elapsed.as_nanos() as f64 / total_ops,
        );
    }

    #[test]
    fn rotated_old_handle_ignores_overwrite_after_single_rotation() {
        let per_gen = 8u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
        let old_handle = cache.get_block_cache("tenant", "blk");
        for id in 0..per_gen {
            old_handle.store(id, 1000 + id);
        }
        // Exactly one rotation: gen0 becomes frozen gen1 (still alive, not evicted).
        let fresh_handle = cache.get_block_cache("tenant", "blk");
        assert_eq!(fresh_handle.fetch(0), Some(1000));

        // Overwrite via old handle must be ignored because its generation is frozen.
        old_handle.store(0, 9999);
        assert_eq!(old_handle.fetch(0), Some(1000));
        assert_eq!(fresh_handle.fetch(0), Some(1000));
    }

    #[test]
    fn overlapping_key_across_generations_uses_newer_hash_precedence() {
        let per_gen = 8u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
        let b0 = cache.get_block_cache("tenant", "blk");
        for id in 0..per_gen {
            b0.store(id, 100 + id);
        }
        // Trigger rotation; b1 writes overlapping ID 0 with a hash mapping to a different shard.
        let b1 = cache.get_block_cache("tenant", "blk");
        let stale_hash = 100u64; // 100 % 4 == 0, 100 % 7 == 2
        let newer_hash = 103u64; // 103 % 4 == 3, 103 % 7 == 5
        assert_eq!(b0.fetch(0), Some(stale_hash));
        b1.store(0, newer_hash);
        assert_eq!(b1.fetch(0), Some(newer_hash));

        // Include duplicates of overlapping key 0, another gen1 key 1, and a cache miss 999.
        let input = vec![0u64, 1, 0, 999];
        for &shard_count in &[4u64, 7] {
            for shard_index in 0..shard_count {
                let mut got = input.clone();
                let (reqs, hits) =
                    b1.filter_postings_by_shard_in_place(&mut got, shard_index, shard_count);
                assert_eq!(reqs, input.len());
                // Overlapping key 0 appears twice + key 1 once => 3 hits total (one per occurrence, never double-counted across gens).
                assert_eq!(hits, 3, "shard {shard_index}/{shard_count}");

                let expected: Vec<u64> = input
                    .iter()
                    .copied()
                    .filter(|&id| match id {
                        0 => newer_hash % shard_count == shard_index,
                        1 => 101 % shard_count == shard_index,
                        _ => true,
                    })
                    .collect();
                assert_eq!(
                    got, expected,
                    "mismatch for shard {shard_index}/{shard_count}"
                );
            }
        }
    }

    #[test]
    fn single_map_filter_exact_ids_pow2_and_non_pow2_mutable_and_rotated() {
        let per_gen = 64u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
        let b0 = cache.get_block_cache("tenant", "blk");
        let mut stored = std::collections::HashMap::new();
        for id in 0..per_gen {
            let h = id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5;
            b0.store(id, h);
            stored.insert(id, h);
        }
        // Input with duplicates and misses.
        let mut postings: Vec<u64> = (0..per_gen + 16).collect();
        postings.extend([0u64, 5, 17, per_gen + 99, 5]);
        let expected_hits = postings.iter().filter(|id| stored.contains_key(id)).count();

        // Check both active mutable single map (b0) and rotated frozen single map (b_rot).
        let b_rot = cache.get_block_cache("tenant", "blk");
        for (label, handle) in [("mutable_gen0", &b0), ("frozen_gen1", &b_rot)] {
            for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
                for shard_index in 0..shard_count {
                    let mut got = postings.clone();
                    let (reqs, hits) = handle.filter_postings_by_shard_in_place(
                        &mut got,
                        shard_index,
                        shard_count,
                    );
                    assert_eq!(reqs, postings.len(), "{label} {shard_index}/{shard_count}");
                    assert_eq!(hits, expected_hits, "{label} {shard_index}/{shard_count}");
                    let expected: Vec<u64> = postings
                        .iter()
                        .copied()
                        .filter(|id| match stored.get(id) {
                            Some(&h) => h % shard_count == shard_index,
                            None => true,
                        })
                        .collect();
                    assert_eq!(got, expected, "{label} {shard_index}/{shard_count}");
                }
            }
        }
    }
}

#[cfg(test)]
mod perf_w3_hashcache_tests {
    use super::*;

    #[test]
    fn fetch_many_and_store_many_match_per_id_fetch_and_store() {
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * 4 * 64);
        let block = cache.get_block_cache("tenant", "blk");
        let entries: Vec<(u64, u64)> = (0..40u64).map(|id| (id * 3, id * 7919 + 1)).collect();
        block.store_many(&entries);
        block.store_many(&[]);

        let ids: Vec<u64> = (0..130u64).collect();
        let mut got = Vec::new();
        let hits = block.fetch_many(&ids, &mut got);
        assert_eq!(got.len(), ids.len());
        let mut expected_hits = 0;
        for (id, found) in ids.iter().zip(&got) {
            assert_eq!(*found, block.fetch(*id), "id {id}");
            expected_hits += usize::from(found.is_some());
        }
        assert_eq!(hits, expected_hits);
        assert_eq!(hits, entries.len());

        let disabled = BlockSeriesHashCache::disabled();
        assert_eq!(0, disabled.fetch_many(&ids, &mut got));
        assert!(got.iter().all(Option::is_none));
        disabled.store_many(&entries);
    }

    #[test]
    fn fetch_many_prefers_newer_generations_and_reads_rotated_ones() {
        let per_gen = 8u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
        let old = cache.get_block_cache("tenant", "blk");
        old.store_many(&(0..per_gen).map(|id| (id, 100 + id)).collect::<Vec<_>>());
        let newer = cache.get_block_cache("tenant", "blk");
        newer.store_many(&[(2, 999)]);
        let after_rotation = cache.get_block_cache("tenant", "blk");
        let mut got = Vec::new();
        after_rotation.fetch_many(&[0, 2, 100], &mut got);
        assert_eq!(got, vec![Some(100), Some(999), None]);
    }

    #[test]
    fn rotation_reads_old_new_overlapping_and_missing_ids_with_ownership() {
        let per_gen = 16u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);

        // Fill generation 0 to its budget, then rotate it into the older generations.
        let old = cache.get_block_cache("tenant", "blk");
        old.store_many(&(0..per_gen).map(|id| (id, 100 + id)).collect::<Vec<_>>());

        // Store additional IDs through the rotated handle so BOTH generations hold entries:
        // old-only ids 0..8 and 12..16, new-only ids 16..20, and overlapping ids 8..12 which
        // must shadow the old generation.
        let rotated = cache.get_block_cache("tenant", "blk");
        assert_eq!(rotated.fetch(0), Some(100));
        rotated.store_many(
            &(16..20u64)
                .map(|id| (id, 200 + id))
                .chain((8..12u64).map(|id| (id, 300 + id)))
                .collect::<Vec<_>>(),
        );
        let reader = cache.get_block_cache("tenant", "blk");

        let ids: Vec<u64> = (0..20).chain([100, 200]).collect();
        let mut got = Vec::new();
        let hits = reader.fetch_many(&ids, &mut got);
        let expected: Vec<Option<u64>> = (0..8u64)
            .map(|id| Some(100 + id))
            .chain((8..12u64).map(|id| Some(300 + id)))
            .chain((12..16u64).map(|id| Some(100 + id)))
            .chain((16..20u64).map(|id| Some(200 + id)))
            .chain([None, None])
            .collect();
        assert_eq!(got, expected);
        assert_eq!(hits, 20);

        // The postings filter must return exactly the surviving ids with matching ownership
        // flags: cached shard-owned entries are known, cache misses are kept unknown.
        let shard = mimir_storage::sharding::ShardSelector::new(0, 2);
        let mut postings = ids.clone();
        let mut known_owned = Vec::new();
        let (requests, filter_hits) = reader.filter_postings_by_shard_in_place_with_known_owned(
            &mut postings,
            shard.shard_index,
            shard.shard_count,
            Some(&mut known_owned),
        );
        assert_eq!(requests, ids.len());
        assert_eq!(filter_hits, 20);
        let mut expected_postings = Vec::new();
        let mut expected_owned = Vec::new();
        for (&id, hash) in ids.iter().zip(&expected) {
            match hash {
                Some(hash) => {
                    if hash & 1 == shard.shard_index {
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
        assert_eq!(postings, expected_postings);
        assert_eq!(known_owned, expected_owned);
    }

    #[test]
    fn store_many_respects_the_generation_budget() {
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 5);
        let block = cache.get_block_cache("tenant", "blk");
        block.store_many(&(0..20u64).map(|id| (id, id)).collect::<Vec<_>>());
        assert_eq!(5, cache.entry_count());
        let mut got = Vec::new();
        assert_eq!(
            5,
            block.fetch_many(&(0..20u64).collect::<Vec<_>>(), &mut got)
        );
    }

    #[test]
    fn evict_block_returns_its_budget_and_stops_inflight_inserts() {
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 100);
        let doomed = cache.get_block_cache("tenant", "doomed");
        let kept = cache.get_block_cache("tenant", "kept");
        doomed.store_many(&(0..30u64).map(|id| (id, id)).collect::<Vec<_>>());
        kept.store_many(&(0..10u64).map(|id| (id, id)).collect::<Vec<_>>());
        assert_eq!(40, cache.entry_count());
        assert_eq!(2, cache.tracked_block_count());

        cache.evict_block("tenant", "doomed");
        assert_eq!(10, cache.entry_count());
        assert_eq!(1, cache.tracked_block_count());

        // A query that still holds the evicted block reads what it has and cannot grow the cache.
        assert_eq!(Some(3), doomed.fetch(3));
        doomed.store(500, 500);
        assert_eq!(10, cache.entry_count());
        assert_eq!(None, cache.get_block_cache("tenant", "doomed").fetch(3));
        assert_eq!(Some(4), kept.fetch(4));

        cache.evict_block("tenant", "never-seen");
        assert_eq!(10, cache.entry_count());
    }
}

#[cfg(test)]
mod known_owned_filter_tests {
    use super::*;

    #[test]
    fn known_owned_alignment_matches_filtered_postings_for_single_and_multi_generation() {
        let per_gen = 64u64;
        for rotate in [false, true] {
            let cache =
                SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
            let block = cache.get_block_cache("tenant", "blk");
            for id in 0..per_gen {
                block.store(id, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5);
            }
            let handle = if rotate {
                cache.get_block_cache("tenant", "blk")
            } else {
                block
            };
            let input: Vec<u64> = (0..per_gen + 16).collect();
            for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
                for shard_index in 0..shard_count {
                    let mut postings = input.clone();
                    let mut known = vec![true; 99];
                    let (requests, hits) = handle
                        .filter_postings_by_shard_in_place_with_known_owned(
                            &mut postings,
                            shard_index,
                            shard_count,
                            Some(&mut known),
                        );
                    assert_eq!(requests, input.len());
                    assert_eq!(known.len(), postings.len());
                    let expected: Vec<u64> = input
                        .iter()
                        .copied()
                        .filter(|id| match handle.fetch(*id) {
                            Some(h) => h % shard_count == shard_index,
                            None => true,
                        })
                        .collect();
                    assert_eq!(postings, expected, "shard {shard_index}/{shard_count}");
                    for (&id, &known) in postings.iter().zip(&known) {
                        let owned = handle.fetch(id).map(|h| h % shard_count == shard_index);
                        assert_eq!(known, owned == Some(true), "id {id}");
                    }
                    assert_eq!(
                        hits,
                        input
                            .iter()
                            .filter(|id| handle.fetch(**id).is_some())
                            .count()
                    );
                }
            }
        }
    }

    #[test]
    fn empty_input_clears_known_owned_output() {
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * 64);
        let block = cache.get_block_cache("tenant", "blk");
        let mut postings = Vec::new();
        let mut known = vec![true; 7];
        let result = block.filter_postings_by_shard_in_place_with_known_owned(
            &mut postings,
            0,
            4,
            Some(&mut known),
        );
        assert_eq!(result, (0, 0));
        assert!(known.is_empty());
    }
}
