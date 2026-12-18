//! Three-tier mutable-run and multi-generation differential tests.
//!
//! Upstream: vendor/github.com/prometheus/prometheus/tsdb/hashcache/series_hash_cache.go

use std::collections::HashMap;
use std::sync::Arc;

use super::*;

fn expected_filter(
    oracle: &[HashMap<u64, u64>],
    postings: &[u64],
    shard_index: u64,
    shard_count: u64,
) -> (Vec<u64>, Vec<bool>, usize) {
    let mut expected_postings = Vec::new();
    let mut expected_known = Vec::new();
    let mut expected_hits = 0usize;
    for &id in postings {
        let mut found = None;
        for tier in oracle {
            if let Some(&hash) = tier.get(&id) {
                found = Some(hash);
                break;
            }
        }
        match found {
            Some(hash) => {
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
    (expected_postings, expected_known, expected_hits)
}

fn assert_filter_matches_oracle(
    block: &BlockSeriesHashCache,
    oracle: &[HashMap<u64, u64>],
    postings: &[u64],
) {
    for &shard_count in &[1u64, 2, 3, 16, 17] {
        for shard_index in 0..shard_count {
            let (expected_postings, expected_known, expected_hits) =
                expected_filter(oracle, postings, shard_index, shard_count);
            let mut got = postings.to_vec();
            let mut known = vec![true; 3];
            let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
                &mut got,
                shard_index,
                shard_count,
                Some(&mut known),
            );
            assert_eq!(
                requests,
                postings.len(),
                "shard {shard_index}/{shard_count}"
            );
            assert_eq!(hits, expected_hits, "shard {shard_index}/{shard_count}");
            assert_eq!(got, expected_postings, "shard {shard_index}/{shard_count}");
            assert_eq!(known, expected_known, "shard {shard_index}/{shard_count}");
        }
    }
}

fn frozen_generation(entries: &[(u64, u64)]) -> Arc<BlockCacheGeneration> {
    let generation = Arc::new(BlockCacheGeneration::new(Arc::new(AtomicU64::new(0))));
    generation.insert_many(entries, u64::MAX);
    generation.freeze();
    generation
}

#[test]
fn l0_l1_base_and_frozen_generations_match_vec_of_hashmaps() {
    const TIER_ENTRIES: u64 = 20_000;

    let base_entries: Vec<(u64, u64)> = (0..TIER_ENTRIES)
        .map(|id| (id, id.wrapping_mul(37).wrapping_add(3)))
        .collect();
    let l1_entries: Vec<(u64, u64)> = (0..600u64)
        .map(|id| (id, id.wrapping_mul(41).wrapping_add(4)))
        .collect();
    let l0_entries: Vec<(u64, u64)> = (0..100u64)
        .map(|id| (id, id.wrapping_mul(43).wrapping_add(5)))
        .collect();
    let newer_frozen_entries: Vec<(u64, u64)> = (0..100u64)
        .map(|id| (id, id.wrapping_mul(29).wrapping_add(2)))
        .chain((TIER_ENTRIES..2 * TIER_ENTRIES).map(|id| (id, id.wrapping_mul(31))))
        .collect();
    let oldest_entries: Vec<(u64, u64)> = (0..TIER_ENTRIES)
        .map(|id| (id, id.wrapping_mul(11).wrapping_add(1)))
        .collect();

    let generation = Arc::new(BlockCacheGeneration::new(Arc::new(AtomicU64::new(0))));
    generation.insert_many(&base_entries, u64::MAX);
    generation.insert_many(&l1_entries, u64::MAX);
    generation.insert_many(&l0_entries, u64::MAX);
    {
        let guard = generation.mutable.read();
        let mutable = guard.as_ref().expect("mutable generation");
        assert_eq!(mutable.base.len(), TIER_ENTRIES as usize);
        assert_eq!(mutable.l1.len(), 600);
        assert_eq!(mutable.l0.len(), 100);
        assert!(mutable.base.windows(2).all(|pair| pair[0].0 < pair[1].0));
        assert!(mutable.l1.windows(2).all(|pair| pair[0].0 < pair[1].0));
        assert!(mutable.l0.windows(2).all(|pair| pair[0].0 < pair[1].0));
    }
    assert_eq!(
        generation.length.load(Ordering::Acquire),
        TIER_ENTRIES,
        "overwrites in l1/l0 must not charge the generation budget again"
    );

    let newest_frozen = frozen_generation(&newer_frozen_entries);
    let oldest = frozen_generation(&oldest_entries);
    let block = BlockSeriesHashCache {
        older: [Some(newest_frozen), Some(oldest), None],
        current: Some(Arc::new(CurrentBlock {
            block: OnceLock::from(Arc::clone(&generation)),
            gen0: Weak::new(),
            key: BlockCacheKey {
                user_id: "tenant".to_string(),
                block_id: "blk".to_string(),
            },
            max_entries: u64::MAX,
        })),
    };

    // The reference is built only from the input history, newest tier first; it does not
    // inspect the implementation's runs.
    let oracle: Vec<HashMap<u64, u64>> = vec![
        l0_entries.iter().copied().collect(),
        l1_entries.iter().copied().collect(),
        base_entries.iter().copied().collect(),
        newer_frozen_entries.iter().copied().collect(),
        oldest_entries.iter().copied().collect(),
    ];

    let mut postings = Vec::new();
    for id in (0..2 * TIER_ENTRIES + 50).step_by(7) {
        postings.push(id);
        if id % 3 == 0 {
            postings.push(id);
        }
        if id % 5 == 0 {
            postings.push(id.wrapping_add(1));
        }
    }
    postings.extend([
        99,
        0,
        599,
        100,
        19_999,
        20_000,
        39_999,
        u64::MAX,
        u64::MAX,
        1,
    ]);
    for index in (1..postings.len()).step_by(97) {
        postings.swap(0, index);
    }

    // This handle has two frozen older generations, so the multi-generation probe path sees
    // all three mutable tiers before falling back to the frozen runs.
    assert_filter_matches_oracle(&block, &oracle, &postings);

    // Exercise the single-generation mutable filter with all three tiers populated too.
    let single = BlockSeriesHashCache {
        older: std::array::from_fn(|_| None),
        current: block.current.clone(),
    };
    for &shard_count in &[1u64, 3, 16] {
        for shard_index in 0..shard_count {
            let (expected_postings, expected_known, expected_hits) =
                expected_filter(&oracle[..3], &postings, shard_index, shard_count);
            let mut got = postings.clone();
            let mut known = Vec::new();
            let (requests, hits) = single.filter_postings_by_shard_in_place_with_known_owned(
                &mut got,
                shard_index,
                shard_count,
                Some(&mut known),
            );
            assert_eq!(requests, postings.len());
            assert_eq!(hits, expected_hits);
            assert_eq!(got, expected_postings);
            assert_eq!(known, expected_known);
        }
    }

    for &id in &postings {
        let expected = oracle.iter().find_map(|tier| tier.get(&id).copied());
        assert_eq!(block.fetch(id), expected, "fetch {id}");
    }
    let mut out = Vec::new();
    assert_eq!(
        block.fetch_many(&postings, &mut out),
        postings
            .iter()
            .filter(|id| oracle.iter().any(|tier| tier.contains_key(id)))
            .count()
    );
    for (&id, got) in postings.iter().zip(&out) {
        let expected = oracle.iter().find_map(|tier| tier.get(&id).copied());
        assert_eq!(*got, expected, "fetch_many {id}");
    }
}

#[test]
fn freeze_moves_the_only_populated_run_without_copying_it() {
    let base_generation = Arc::new(BlockCacheGeneration::new(Arc::new(AtomicU64::new(0))));
    base_generation.insert_many(
        &(0..20_000u64)
            .map(|id| (id, id.wrapping_mul(37)))
            .collect::<Vec<_>>(),
        u64::MAX,
    );
    let base = Arc::clone(&base_generation.mutable.read().as_ref().unwrap().base);
    base_generation.freeze();
    assert!(Arc::ptr_eq(
        &base,
        base_generation.frozen.get().expect("frozen base")
    ));

    let l1_generation = Arc::new(BlockCacheGeneration::new(Arc::new(AtomicU64::new(0))));
    l1_generation.insert_many(
        &(0..600u64)
            .map(|id| (id, id.wrapping_mul(41)))
            .collect::<Vec<_>>(),
        u64::MAX,
    );
    let l1 = Arc::clone(&l1_generation.mutable.read().as_ref().unwrap().l1);
    l1_generation.freeze();
    assert!(Arc::ptr_eq(
        &l1,
        l1_generation.frozen.get().expect("frozen l1")
    ));

    let l0_generation = Arc::new(BlockCacheGeneration::new(Arc::new(AtomicU64::new(0))));
    l0_generation.insert_many(&[(1, 1), (2, 2)], u64::MAX);
    let l0 = Arc::clone(&l0_generation.mutable.read().as_ref().unwrap().l0);
    l0_generation.freeze();
    assert!(Arc::ptr_eq(
        &l0,
        l0_generation.frozen.get().expect("frozen l0")
    ));
}
