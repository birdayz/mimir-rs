//! LSM tier boundary and warm-write regression tests.
//!
//! Upstream: vendor/github.com/prometheus/prometheus/tsdb/hashcache/series_hash_cache.go

use super::*;

fn cache_with_capacity(entries: u64) -> SeriesHashCache {
    SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * entries)
}

#[test]
fn lsm_tier_boundaries_and_large_batches_keep_lengths_exact() {
    let cache = cache_with_capacity(2_000_000);
    let block = cache.get_block_cache("tenant", "blk");
    let generation = block.current.as_ref().unwrap().block.get();
    assert!(generation.is_none());

    block.store_many(&[(0, 1)]);
    let generation = block.current.as_ref().unwrap().block.get().unwrap().clone();
    assert_eq!(generation.mutable.read().as_ref().unwrap().l0.len(), 1);

    block.store_many(
        &(1..L0_MAX as u64)
            .map(|id| (id, id + 1))
            .collect::<Vec<_>>(),
    );
    {
        let guard = generation.mutable.read();
        let mutable = guard.as_ref().unwrap();
        assert_eq!(mutable.l0.len(), L0_MAX);
        assert!(mutable.l1.is_empty());
    }
    block.store(L0_MAX as u64, 1);
    {
        let guard = generation.mutable.read();
        let mutable = guard.as_ref().unwrap();
        assert!(mutable.l0.is_empty());
        assert_eq!(mutable.l1.len(), L0_MAX + 1);
        assert!(mutable.base.is_empty());
    }
    block.store(9_000_000, 1);
    {
        let guard = generation.mutable.read();
        let mutable = guard.as_ref().unwrap();
        assert_eq!(mutable.l0.len(), 1);
        assert_eq!(mutable.l1.len(), L0_MAX + 1);
    }

    let huge: Vec<(u64, u64)> = (10_000_000..10_000_000 + L1_MAX as u64 + 1)
        .map(|id| (id, id ^ 0x55AA))
        .collect();
    block.store_many(&huge);
    {
        let guard = generation.mutable.read();
        let mutable = guard.as_ref().unwrap();
        assert!(mutable.l0.is_empty());
        assert!(mutable.l1.is_empty());
        assert_eq!(mutable.base.len(), huge.len() + L0_MAX + 2);
        assert_eq!(cache.entry_count(), mutable.base.len() as u64);
    }

    // Warm-cache miss batches must stay bounded by L0 rather than copying base or L1.
    let before_warm_writes = generation.length.load(Ordering::Acquire);
    for batch in 0..1_000u64 {
        let entries: Vec<(u64, u64)> = (0..16u64)
            .map(|offset| {
                let id = 2_000_000_000 + batch * 16 + offset;
                (id, id.wrapping_mul(13))
            })
            .collect();
        block.store_many(&entries);
        let guard = generation.mutable.read();
        let mutable = guard.as_ref().unwrap();
        assert!(mutable.l0.len() <= L0_MAX);
        assert!(mutable.l1.len() <= L1_MAX);
    }
    assert_eq!(
        generation.length.load(Ordering::Acquire),
        before_warm_writes + 16_000
    );
    for &(id, hash) in huge.iter().step_by(997) {
        assert_eq!(block.fetch(id), Some(hash));
    }
    assert_eq!(block.fetch(0), Some(1));
    assert_eq!(block.fetch(9_000_000), Some(1));
    assert_eq!(block.fetch(u64::MAX), None);
}
