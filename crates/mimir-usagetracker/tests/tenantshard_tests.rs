//! Tenant shard test ports. // Ported from github.com/grafana/mimir/pkg/usagetracker/clock/minutes_test.go, tenantshard/tenantshard_test.go, tenantshard/v2/map_test.go, tenantshard/v2/map_nonsimd_test.go
use mimir_usagetracker::clock::{to_minutes, Minutes};
use mimir_usagetracker::tenantshard::v2::{
    self, GROUPS_PER_BLOCK, GROUP_SIZE, LAST, MAX_AVG_GROUP_LOAD,
};
use mimir_usagetracker::tenantshard::{self, Map, Stats};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
fn test_factory() -> tenantshard::Factory {
    tenantshard::Factory::new(
        tenantshard::DEFAULT_IMPL_VERSION,
        tenantshard::DEFAULT_NUM_SHARDS,
    )
    .unwrap()
}
fn items_map(m: &Arc<dyn Map>) -> HashMap<u64, Minutes> {
    let mut got = HashMap::new();
    m.iterate(&mut |k, v| {
        got.insert(k, v);
    });
    got
}

fn items_map_v2(m: &Arc<v2::Map>) -> HashMap<u64, Minutes> {
    let mut got = HashMap::new();
    m.iterate(&mut |k, v| {
        got.insert(k, v);
    });
    got
}

// Upstream: pkg/usagetracker/clock/minutes_test.go::TestMinutes
#[test]
fn test_minutes() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1577836800);
    let t1 = t0 + Duration::from_secs(30 * 60);
    let t2 = t0 - Duration::from_secs(30 * 60);
    let cases = [
        (
            to_minutes(t0),
            to_minutes(t0 - Duration::from_secs(300)),
            true,
        ),
        (
            to_minutes(t1),
            to_minutes(t1 - Duration::from_secs(300)),
            true,
        ),
        (
            to_minutes(t2),
            to_minutes(t2 - Duration::from_secs(300)),
            true,
        ),
        (
            to_minutes(t0),
            to_minutes(t0 + Duration::from_secs(300)),
            false,
        ),
        (
            to_minutes(t1),
            to_minutes(t1 + Duration::from_secs(300)),
            false,
        ),
        (
            to_minutes(t2),
            to_minutes(t2 + Duration::from_secs(300)),
            false,
        ),
        (
            to_minutes(t0),
            to_minutes(t0 - Duration::from_secs(59 * 60)),
            true,
        ),
        (
            to_minutes(t1),
            to_minutes(t1 - Duration::from_secs(59 * 60)),
            true,
        ),
        (
            to_minutes(t2),
            to_minutes(t2 - Duration::from_secs(59 * 60)),
            true,
        ),
        (
            to_minutes(t0),
            to_minutes(t0 + Duration::from_secs(59 * 60)),
            false,
        ),
        (
            to_minutes(t1),
            to_minutes(t1 + Duration::from_secs(59 * 60)),
            false,
        ),
        (
            to_minutes(t2),
            to_minutes(t2 + Duration::from_secs(59 * 60)),
            false,
        ),
    ];
    for (a, b, expected) in cases {
        assert_eq!(expected, a.greater_than(b), "{a} > {b}");
    }
    for a in 0u8..120 {
        for b in 0u8..120 {
            let ahead = (i32::from(a) - i32::from(b) + 120) % 120;
            assert_eq!(
                ahead > 0 && ahead < 60,
                Minutes(a).greater_than(Minutes(b)),
                "{a} > {b}"
            );
            assert_eq!(
                ahead < 60,
                Minutes(a).greater_or_equal_than(Minutes(b)),
                "{a} >= {b}"
            );
        }
    }
}

// Upstream: pkg/usagetracker/tenantshard/tenantshard_test.go::TestNewFactory
#[test]
fn test_new_factory() {
    let f = test_factory();
    assert_eq!(tenantshard::DEFAULT_NUM_SHARDS, f.num_shards());
    assert_eq!(0, f.new_map(8).count());
    for version in [0, 1, 3] {
        let err = tenantshard::Factory::new(version, tenantshard::DEFAULT_NUM_SHARDS).unwrap_err();
        assert_eq!(format!("unsupported tenant shard map implementation version {version}, the only supported version is 2"), err);
    }
    for num_shards in [-1, 0, tenantshard::MAX_NUM_SHARDS * 2, 3, 100, 255] {
        let err =
            tenantshard::Factory::new(tenantshard::DEFAULT_IMPL_VERSION, num_shards).unwrap_err();
        assert_eq!(format!("invalid number of tenant shards {num_shards}, must be a power of 2 between 1 and {}", tenantshard::MAX_NUM_SHARDS), err);
    }
    let few = tenantshard::Factory::new(2, 1).unwrap();
    let many = tenantshard::Factory::new(2, tenantshard::MAX_NUM_SHARDS).unwrap();
    assert_eq!(1, few.num_shards());
    assert_eq!(tenantshard::MAX_NUM_SHARDS, many.num_shards());
    let limit = AtomicU64::new(64 * 1024);
    let grow = |m: Arc<dyn Map>| -> usize {
        for i in 0u64..1024 {
            m.put(
                i << 7,
                Minutes(1),
                Some(&AtomicU64::new(0)),
                Some(&limit),
                false,
            );
        }
        m.stats().length
    };
    assert!(grow(few.new_map(8)) > grow(many.new_map(8)));
}

// Upstream: pkg/usagetracker/tenantshard/tenantshard_test.go::TestMap
#[test]
fn test_map() {
    let series = AtomicU64::new(0);
    const EVENTS: u64 = 5;
    const SERIES_PER_EVENT: u64 = 5;
    let limit = AtomicU64::new(EVENTS * SERIES_PER_EVENT);
    let m = test_factory().new_map(SERIES_PER_EVENT as u32);
    let mut stored = HashMap::new();
    for i in 1..=EVENTS {
        for j in 0..SERIES_PER_EVENT {
            let r = i * 100 + j;
            stored.insert(r, Minutes(i as u8));
            let (created, rejected) =
                m.put(r, Minutes(i as u8), Some(&series), Some(&limit), false);
            assert!(created);
            assert!(!rejected);
        }
    }
    assert_eq!((EVENTS * SERIES_PER_EVENT) as usize, m.count());
    assert_eq!(EVENTS * SERIES_PER_EVENT, series.load(Ordering::Relaxed));
    let (created, rejected) = m.put(65535, Minutes(1), Some(&series), Some(&limit), true);
    assert!(!created);
    assert!(rejected);
    assert_eq!(stored, items_map(&m));
    let removed = m.cleanup(Minutes(1), None);
    series.fetch_sub(removed as u64, Ordering::Relaxed);
    let expected = ((EVENTS - 1) * SERIES_PER_EVENT) as usize;
    assert_eq!(expected, series.load(Ordering::Relaxed) as usize);
    assert_eq!(expected, m.count());
}

// Upstream: pkg/usagetracker/tenantshard/tenantshard_test.go::TestMapValues
#[test]
fn test_map_values() {
    let mut stored = HashMap::new();
    let m = test_factory().new_map(100);
    let total = AtomicU64::new(0);
    let mut rng = rand::thread_rng();
    for i in 0..10_000u64 {
        let key = rng.gen::<u64>();
        let val = Minutes(i as u8);
        if val.0 >= 0xfe {
            continue;
        }
        stored.insert(key, val);
        m.put(key, val, Some(&total), None, false);
    }
    assert_eq!(stored.len(), m.count());
    assert_eq!(stored.len(), total.load(Ordering::Relaxed) as usize);
    assert_eq!(stored, items_map(&m));
}

// Upstream: pkg/usagetracker/tenantshard/tenantshard_test.go::TestMapCleanup
#[test]
fn test_map_cleanup() {
    let m = test_factory().new_map(8);
    assert_eq!(0, m.cleanup(Minutes(100), None));
    assert_eq!(0, m.count());
    m.load(1, Minutes(50));
    m.load(2, Minutes(60));
    m.load(3, Minutes(70));
    assert_eq!(0, m.cleanup(Minutes(10), None));
    assert_eq!(3, m.count());
    assert_eq!(3, m.cleanup(Minutes(70), None));
    assert_eq!(0, m.count());
    assert!(items_map(&m).is_empty());
    let m = test_factory().new_map(16);
    for (k, v) in [(100, 10), (200, 20), (300, 30), (400, 40), (500, 50)] {
        m.load(k, Minutes(v));
    }
    assert_eq!(3, m.cleanup(Minutes(30), None));
    assert_eq!(2, m.count());
    assert_eq!(
        HashMap::from([(400, Minutes(40)), (500, Minutes(50))]),
        items_map(&m)
    );
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_nonsimd_test.go::TestIndex_Match
#[test]
fn test_index_match() {
    let idx: v2::Index = [0x12, 0x34, 0x56, 0xc9, 0xc9, 0x77, 0x77, 0x77];
    assert_eq!(0x0000008080000000, v2::match_prefix(&idx, 0xc9));
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_nonsimd_test.go::TestFindZeroBytes
#[test]
fn test_find_zero_bytes() {
    assert_eq!(
        0,
        v2::find_zero_bytes(v2::group_word(&[7, 8, 9, 10, 11, 12, 13, 14]))
    );
    assert_eq!(
        0x8080808080808080,
        v2::find_zero_bytes(v2::group_word(&[0, 0, 0, 0, 0, 0, 0, 0]))
    );
    assert_eq!(
        0x8000000000000080,
        v2::find_zero_bytes(v2::group_word(&[0, 11, 12, 13, 14, 15, 16, 0]))
    );
    assert_eq!(0, v2::find_zero_bytes(v2::group_word(&[v2::SPILLMARK; 8])));
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_nonsimd_test.go::TestNextMatch
#[test]
fn test_next_match() {
    let mut b = 0x8080808080808080u64;
    for i in 0..8u32 {
        assert_eq!(i, v2::next_match(&mut b));
        let expected = if i < 7 {
            0x8080808080808080u64 << (8 * (i + 1))
        } else {
            0
        };
        assert_eq!(expected, b);
    }
}

fn new_v2(size: u32) -> Arc<v2::Map> {
    Arc::new(v2::Map::new(size, 16))
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_test.go::TestMapStats
#[test]
fn test_map_stats() {
    let series = AtomicU64::new(0);
    let limit = AtomicU64::new(1000);
    let m = new_v2(8);
    let s = m.stats();
    assert_eq!(0, s.resident);
    assert_eq!(0, s.spilled);
    assert_eq!(0, s.rehashes);
    assert!(s.length > 0);
    assert_eq!(s.length as u32 * MAX_AVG_GROUP_LOAD, s.limit);
    const INSERTED: u32 = 50;
    for i in 0..INSERTED {
        let (created, rejected) = m.put(
            u64::from(i + 1),
            Minutes(1),
            Some(&series),
            Some(&limit),
            false,
        );
        assert!(created);
        assert!(!rejected);
    }
    let s: Stats = m.stats();
    assert_eq!(INSERTED, s.resident);
    assert_eq!(INSERTED as usize, m.count());
    assert!(s.spilled <= s.length as u32);
    assert!(s.rehashes > 0);
    assert_eq!(s.length as u32 * MAX_AVG_GROUP_LOAD, s.limit);
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_test.go::TestNextSize
#[test]
fn test_next_size() {
    let m = new_v2(100);
    for i in 0u64..100 {
        m.load(i, Minutes(1));
    }
    let resident = m.inner.lock().resident;
    assert!(resident > 0);
    assert_eq!(
        v2::testing::num_groups_for_test(resident * 5 / 4),
        v2::testing::next_size_for_test(&m, 0)
    );
    assert_eq!(
        v2::testing::num_groups_for_test(1000),
        v2::testing::next_size_for_test(&m, 16 * 1000)
    );
    assert_eq!(
        v2::testing::num_groups_for_test(resident * 5 / 4),
        v2::testing::next_size_for_test(&m, 10)
    );
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_test.go::TestMaxSpilledGroups
#[test]
fn test_max_spilled_groups() {
    for size in [1u32, 8, 100, 1000, 10000] {
        let m = new_v2(size);
        let groups = m.stats().length as u32;
        assert!(v2::testing::max_spilled_for_test(&m) > m.stats().limit / GROUP_SIZE as u32);
        assert!(v2::testing::max_spilled_for_test(&m) <= groups);
    }
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_test.go::TestSpillTriggeredRehashCompacts
#[test]
fn test_spill_triggered_rehash_compacts() {
    let m = new_v2(GROUP_SIZE as u32 * 2);
    let groups = m.stats().length as u32;
    {
        let mut inner = m.inner.lock();
        for g in 0..inner.index.len() {
            inner.index[g][LAST] = v2::SPILLMARK;
            inner.data[g][LAST] = v2::SPILLMARK;
        }
        inner.spilled = groups;
        assert!(inner.spilled > inner.max_spilled_groups());
        assert!(inner.resident < inner.limit);
    }
    let before = m.stats();
    let (created, rejected) = m.put(1, Minutes(10), None, None, false);
    assert!(created);
    assert!(!rejected);
    let after = m.stats();
    assert_eq!(before.length, after.length);
    assert_eq!(before.rehashes + 1, after.rehashes);
    assert_eq!(0, after.spilled);
    assert_eq!(1, m.count());
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_test.go::TestLimitAwareGrowth
#[test]
fn test_limit_aware_growth() {
    const PER_SHARD: u64 = 32 * GROUPS_PER_BLOCK as u64 * MAX_AVG_GROUP_LOAD as u64;
    let m = new_v2(PER_SHARD as u32);
    let total = AtomicU64::new(0);
    for i in 0..PER_SHARD {
        m.put(i, Minutes(1), Some(&total), None, false);
    }
    let before = m.stats().length;
    m.put(PER_SHARD, Minutes(1), Some(&total), None, false);
    let after = m.stats().length;
    assert!(after > before);
    assert!(after < before * 2);
    let m2 = new_v2(PER_SHARD as u32);
    for i in 0..PER_SHARD {
        m2.load(i, Minutes(1));
    }
    let big_limit = u64::from(m2.inner.lock().resident) * 2 * 16;
    assert_eq!(
        v2::testing::num_groups_for_test((big_limit / 16) as u32),
        v2::testing::next_size_for_test(&m2, big_limit)
    );
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_test.go::TestMapCleanup
#[test]
fn test_map_cleanup_v2() {
    let m = new_v2(4);
    m.load(1, Minutes(10));
    m.load(2, Minutes(50));
    assert_eq!(1, m.cleanup(Minutes(10), None));
    assert_eq!(1, m.count());
    assert_eq!(0, m.stats().spilled);
    assert_eq!(1, m.inner.lock().resident);

    let m = new_v2(1);
    {
        let mut inner = m.inner.lock();
        for j in 0..GROUP_SIZE as u32 {
            inner.index[0][j as usize] = (j + 2) as u8;
            inner.keys[0][j as usize] = u64::from(j + 1);
            inner.data[0][j as usize] = if j == 0 {
                v2::xor(Minutes(10))
            } else {
                v2::xor(Minutes(50))
            };
            inner.resident += 1;
        }
        inner.spilled += 1;
    }
    assert_eq!(1, m.cleanup(Minutes(10), None));
    assert_eq!(0, m.stats().rehashes);
    let inner = m.inner.lock();
    assert_eq!(v2::EMPTY, inner.index[0][0]);
    assert_eq!(v2::EMPTY, inner.data[0][0]);

    let m = new_v2(1);
    {
        let mut inner = m.inner.lock();
        for j in 0..GROUP_SIZE as u32 {
            inner.index[0][j as usize] = (j + 2) as u8;
            inner.keys[0][j as usize] = u64::from(j + 1);
            inner.data[0][j as usize] = if j as usize == LAST {
                v2::xor(Minutes(10))
            } else {
                v2::xor(Minutes(50))
            };
            inner.resident += 1;
        }
        inner.spilled += 1;
    }
    assert_eq!(1, m.cleanup(Minutes(10), None));
    let inner = m.inner.lock();
    assert_eq!(v2::SPILLMARK, inner.index[0][LAST]);
    assert_eq!(v2::SPILLMARK, inner.data[0][LAST]);

    let m = new_v2(200);
    for i in 0u64..200 {
        m.load(i, Minutes(10));
    }
    let before = m.stats();
    assert_eq!(200, m.cleanup(Minutes(10), Some(&AtomicU64::new(1000))));
    assert_eq!(0, m.count());
    let after = m.stats();
    assert!(after.length < before.length);
    assert_eq!(
        v2::testing::num_groups_for_test(1000 / 16) as usize,
        after.length
    );
    assert_eq!(before.rehashes + 1, after.rehashes);

    let m = new_v2(2000);
    for i in 0u64..200 {
        m.load(i, Minutes(50));
    }
    let before = m.stats();
    assert_eq!(0, m.cleanup(Minutes(10), Some(&AtomicU64::new(16))));
    assert_eq!(200, m.count());
    let after = m.stats();
    assert!(after.length < before.length);
    assert!(after.limit >= 200);
    let got = items_map_v2(&m);
    assert_eq!(200, got.len());
    for i in 0u64..200 {
        assert_eq!(Minutes(50), got[&i]);
    }
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_test.go::TestMapIterate
#[test]
fn test_map_iterate() {
    let n = 10_000usize;
    let m = new_v2(n as u32);
    let mut want = HashMap::new();
    let mut rng = StdRng::seed_from_u64(n as u64);
    while want.len() < n {
        let key: u64 = rng.gen();
        if want.contains_key(&key) {
            continue;
        }
        m.load(key, Minutes(7));
        want.insert(key, Minutes(7));
    }
    let mut got = HashMap::new();
    m.iterate(&mut |k, v| {
        got.insert(k, v);
    });
    assert_eq!(want, got);
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_test.go::TestIndexMatchEmptyOrSpillmark
#[test]
fn test_index_match_empty_or_spillmark() {
    let mut idx: v2::Index = [0; GROUP_SIZE];
    let mut set = v2::match_empty_or_spillmark(&idx);
    for i in 0..GROUP_SIZE as u32 {
        assert_eq!(i, v2::next_match(&mut set));
    }
    idx[0] = 42;
    let mut set = v2::match_empty_or_spillmark(&idx);
    for i in 0..GROUP_SIZE as u32 {
        if i == 0 {
            continue;
        }
        assert_eq!(i, v2::next_match(&mut set));
    }
    for (i, slot) in idx.iter_mut().enumerate() {
        *slot = (2 + i) as u8;
    }
    assert_eq!(0, v2::match_empty_or_spillmark(&idx));
    idx[LAST] = v2::SPILLMARK;
    let mut set = v2::match_empty_or_spillmark(&idx);
    assert_ne!(0, set);
    assert_eq!(LAST as u32, v2::next_match(&mut set));
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_test.go::TestMatchOccupied
#[test]
fn test_match_occupied() {
    let mut idx: v2::Index = [0; GROUP_SIZE];
    assert_eq!(0, v2::match_occupied(&idx));
    idx[0] = 42;
    let mut set = v2::match_occupied(&idx);
    assert_ne!(0, set);
    assert_eq!(0, v2::next_match(&mut set));
    assert_eq!(0, set);
    idx = [0; GROUP_SIZE];
    for (i, v) in [(0, 42), (2, 43), (4, 44), (5, 44)] {
        idx[i] = v;
    }
    let mut set = v2::match_occupied(&idx);
    for i in [0u32, 2, 4, 5] {
        assert_eq!(i, v2::next_match(&mut set));
    }
    assert_eq!(0, set);
    let mut idx: v2::Index = [0; GROUP_SIZE];
    for (i, slot) in idx.iter_mut().enumerate() {
        *slot = (2 + i) as u8;
    }
    idx[LAST] = v2::SPILLMARK;
    let mut set = v2::match_occupied(&idx);
    for i in 0..LAST as u32 {
        assert_eq!(i, v2::next_match(&mut set));
    }
    assert_eq!(0, set);
}

fn reference_cleanup_group(idx: &mut v2::Index, d: &mut v2::Data, watermark: Minutes) -> usize {
    let mut removed = 0;
    for j in 0..GROUP_SIZE {
        if d[j] == v2::EMPTY || d[j] == v2::SPILLMARK {
            continue;
        }
        if !watermark.greater_or_equal_than(Minutes(d[j] ^ 0xff)) {
            continue;
        }
        removed += 1;
        if j == LAST {
            idx[j] = v2::SPILLMARK;
            d[j] = v2::SPILLMARK;
        } else {
            idx[j] = v2::EMPTY;
            d[j] = v2::EMPTY;
        }
    }
    removed
}

// Upstream: pkg/usagetracker/tenantshard/v2/map_test.go::TestMapCleanupBlock
#[test]
fn test_map_cleanup_block() {
    let m = new_v2(1);
    assert_eq!(GROUPS_PER_BLOCK, m.stats().length);
    const RESIDENT: u32 = 1000;
    let check = |idx: [v2::Index; GROUPS_PER_BLOCK],
                 d: [v2::Data; GROUPS_PER_BLOCK],
                 watermark: Minutes| {
        let mut want_idx = idx;
        let mut want_data = d;
        let mut want_removed = 0;
        for g in 0..GROUPS_PER_BLOCK {
            want_removed += reference_cleanup_group(&mut want_idx[g], &mut want_data[g], watermark);
        }
        {
            let mut inner = m.inner.lock();
            inner.index[..GROUPS_PER_BLOCK].copy_from_slice(&idx);
            inner.data[..GROUPS_PER_BLOCK].copy_from_slice(&d);
            inner.resident = RESIDENT;
        }
        let got_removed = m.cleanup(watermark, None);
        let inner = m.inner.lock();
        let got_idx: [v2::Index; GROUPS_PER_BLOCK] =
            inner.index[..GROUPS_PER_BLOCK].try_into().unwrap();
        let got_data: [v2::Data; GROUPS_PER_BLOCK] =
            inner.data[..GROUPS_PER_BLOCK].try_into().unwrap();
        assert_eq!(want_removed, got_removed);
        assert_eq!(want_idx, got_idx);
        assert_eq!(want_data, got_data);
        assert_eq!(RESIDENT - want_removed as u32, inner.resident);
    };
    for w in 0..256u16 {
        let watermark = Minutes(w as u8);
        for v in 0..0xfeu16 {
            let value = Minutes(v as u8);
            let g = (w as usize + v as usize) % GROUPS_PER_BLOCK;
            for j in 0..GROUP_SIZE {
                let mut idx = [[0u8; GROUP_SIZE]; GROUPS_PER_BLOCK];
                let mut d = [[0u8; GROUP_SIZE]; GROUPS_PER_BLOCK];
                idx[g][j] = 2 + j as u8;
                d[g][j] = v2::xor(value);
                check(idx, d, watermark);
            }
        }
    }
    let mut rng = StdRng::seed_from_u64(1);
    for _ in 0..100_000 {
        let mut idx = [[0u8; GROUP_SIZE]; GROUPS_PER_BLOCK];
        let mut d = [[0u8; GROUP_SIZE]; GROUPS_PER_BLOCK];
        for g in 0..GROUPS_PER_BLOCK {
            for j in 0..GROUP_SIZE {
                match rng.gen_range(0..10) {
                    0..=2 => {}
                    3 => {
                        idx[g][j] = v2::SPILLMARK;
                        d[g][j] = v2::SPILLMARK;
                    }
                    _ => {
                        idx[g][j] = 2 + rng.gen_range(0..128);
                        d[g][j] = v2::xor(Minutes(rng.gen_range(0..0xfe)));
                    }
                }
            }
        }
        check(idx, d, Minutes(rng.gen_range(0..=255)));
    }
}
