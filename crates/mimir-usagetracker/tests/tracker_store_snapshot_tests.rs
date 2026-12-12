//! Ports of the upstream tracker store tests.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/usagetracker/tracker_store_test.go
//! - github.com/grafana/mimir/pkg/usagetracker/tracker_store_snapshot_test.go

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_usagetracker::clock::{to_minutes, Minutes};
use mimir_usagetracker::tenantshard::{self, Factory};
use mimir_usagetracker::tracker_store::{Events, Limiter, TrackerStore};
use mimir_usagetracker::tracker_store_snapshot::{
    put_padded_uvarint, RefTimestamp, LOAD_SNAPSHOT_BATCH_SIZE, SNAPSHOT_ENCODING_VERSION,
    SNAPSHOT_ENCODING_VERSION_V1,
};

const SHARDS: i32 = tenantshard::DEFAULT_NUM_SHARDS;
const TEST_IDLE_TIMEOUT: Duration = Duration::from_secs(20 * 60);
const SNAPSHOT_TEST_USER: &str = "user1";

fn test_shard_factory() -> Factory {
    test_shard_factory_with_shards(SHARDS)
}

fn test_shard_factory_with_shards(num_shards: i32) -> Factory {
    Factory::new(tenantshard::DEFAULT_IMPL_VERSION, num_shards).unwrap()
}

struct LimiterMock(HashMap<String, u64>);

impl Limiter for LimiterMock {
    fn local_series_limit(&self, user_id: &str) -> u64 {
        self.0.get(user_id).copied().unwrap_or(0)
    }
    fn zones_count(&self) -> u64 {
        2
    }
}

struct NoopEvents;
impl Events for NoopEvents {
    fn publish_created_series(
        &self,
        _tenant_id: &str,
        _series: &mut Vec<u64>,
        _timestamp: SystemTime,
    ) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Default)]
struct CreatedSeriesCounter {
    count: AtomicU64,
}
impl Events for CreatedSeriesCounter {
    fn publish_created_series(
        &self,
        _tenant_id: &str,
        series: &mut Vec<u64>,
        _timestamp: SystemTime,
    ) -> Result<(), String> {
        self.count.fetch_add(series.len() as u64, Ordering::Relaxed);
        Ok(())
    }
}

fn new_store(
    idle: Duration,
    limiter: HashMap<String, u64>,
    events: Arc<dyn Events>,
    verbose: bool,
    min_cleanup: Duration,
) -> Arc<TrackerStore> {
    TrackerStore::new(
        idle,
        85,
        Arc::new(LimiterMock(limiter)),
        events,
        verbose,
        min_cleanup,
        test_shard_factory(),
    )
}

fn new_store_with_shards(
    idle: Duration,
    limiter: HashMap<String, u64>,
    events: Arc<dyn Events>,
    verbose: bool,
    min_cleanup: Duration,
    num_shards: i32,
) -> Arc<TrackerStore> {
    TrackerStore::new(
        idle,
        85,
        Arc::new(LimiterMock(limiter)),
        events,
        verbose,
        min_cleanup,
        test_shard_factory_with_shards(num_shards),
    )
}

fn snapshot_all_shards(store: &TrackerStore, now: SystemTime) -> Vec<Vec<u8>> {
    (0..store.num_shards())
        .map(|s| store.snapshot(s as u8, now, Vec::new()))
        .collect()
}

fn decode_snapshot(data: &[u8]) -> BTreeMap<String, BTreeMap<u64, Minutes>> {
    let mut out = BTreeMap::new();
    let mut pos;
    let read_uvarint = |pos: &mut usize| -> u64 {
        let mut v = 0u64;
        let mut shift = 0;
        loop {
            let b = data[*pos];
            *pos += 1;
            if b < 0x80 {
                v |= u64::from(b) << shift;
                return v;
            }
            v |= u64::from(b & 0x7f) << shift;
            shift += 7;
        }
    };
    let _version = data[0];
    pos = 1;
    let _num_shards = read_uvarint(&mut pos);
    let _shard = data[pos];
    pos += 1;
    pos += 8;
    let tenants = read_uvarint(&mut pos);
    for _ in 0..tenants {
        let len = read_uvarint(&mut pos) as usize;
        let tenant = String::from_utf8(data[pos..pos + len].to_vec()).unwrap();
        pos += len;
        let series_len = read_uvarint(&mut pos);
        let mut series = BTreeMap::new();
        for _ in 0..series_len {
            let r = u64::from_be_bytes(data[pos..pos + 8].try_into().unwrap());
            pos += 8;
            let ts = Minutes(data[pos]);
            pos += 1;
            series.insert(r, ts);
        }
        out.insert(tenant, series);
    }
    out
}

fn encode_snapshot(
    version: u8,
    num_shards: i32,
    shard: u8,
    now: SystemTime,
    tenants: &BTreeMap<String, BTreeMap<u64, Minutes>>,
) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(version);
    let put_uv = |v: u64, buf: &mut Vec<u8>| {
        let mut v = v;
        while v >= 0x80 {
            buf.push((v as u8) | 0x80);
            v >>= 7;
        }
        buf.push(v as u8);
    };
    if version >= 2 {
        put_uv(num_shards as u64, &mut buf);
    }
    buf.push(shard);
    buf.extend_from_slice(
        &now.duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .to_be_bytes(),
    );
    put_uv(tenants.len() as u64, &mut buf);
    for (tenant, series) in tenants.iter() {
        put_uv(tenant.len() as u64, &mut buf);
        buf.extend_from_slice(tenant.as_bytes());
        put_uv(series.len() as u64, &mut buf);
        for (&r, ts) in series {
            buf.extend_from_slice(&r.to_be_bytes());
            buf.push(ts.0);
        }
    }
    buf
}

fn series_counts(store: &TrackerStore) -> BTreeMap<String, u64> {
    store.series_counts_for_tests()
}

fn snapshot_test_series(shard: u8, num_shards: i32) -> BTreeMap<u64, Minutes> {
    let mut series = BTreeMap::new();
    let now = UNIX_EPOCH + Duration::from_secs(1577840523);
    for i in 0..3u64 {
        series.insert(u64::from(shard) + i * num_shards as u64, to_minutes(now));
    }
    series
}

fn snapshot_test_now() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1577840523)
}

fn track_snapshot_test_series(store: &TrackerStore, shard: u8, num_shards: i32) {
    let mut series: Vec<u64> = snapshot_test_series(shard, num_shards)
        .into_keys()
        .collect();
    let rejected = store
        .track_series(SNAPSHOT_TEST_USER, &mut series, snapshot_test_now())
        .unwrap();
    assert!(rejected.is_empty());
}

fn require_series_in_their_shards(
    store: &TrackerStore,
) -> BTreeMap<String, BTreeMap<u64, Minutes>> {
    let mut all: BTreeMap<String, BTreeMap<u64, Minutes>> = BTreeMap::new();
    for (shard, data) in snapshot_all_shards(store, snapshot_test_now())
        .iter()
        .enumerate()
    {
        let tenants = decode_snapshot(data);
        for (tenant, series) in tenants.iter() {
            for (&r, &ts) in series {
                assert_eq!(shard as u64, r % store.num_shards() as u64);
                all.entry(tenant.clone()).or_default().insert(r, ts);
            }
        }
    }
    all
}

// Upstream: pkg/usagetracker/tracker_store_snapshot_test.go::TestPutPaddedUvarint
#[test]
fn test_put_padded_uvarint() {
    for v in [
        0u64,
        1,
        127,
        128,
        300,
        16383,
        16384,
        1 << 20,
        (1 << 32) - 1,
        1 << 32,
        (1 << 56) - 1,
        1 << 56,
        (1 << 63) - 1,
        1 << 63,
        u64::MAX,
    ] {
        let mut buf = vec![0xAA];
        buf.extend_from_slice(&[0u8; 10]);
        buf.push(0xBB);
        put_padded_uvarint(&mut buf[1..11], v);
        let (got, n) = decode_uvarint(&buf[1..]);
        assert_eq!(v, got);
        assert_eq!(10, n);
        let mut pos;
        let uv = |pos: &mut usize| -> u64 {
            let mut v = 0u64;
            let mut shift = 0;
            loop {
                let b = buf[*pos];
                *pos += 1;
                if b < 0x80 {
                    v |= u64::from(b) << shift;
                    return v;
                }
                v |= u64::from(b & 0x7f) << shift;
                shift += 7;
            }
        };
        assert_eq!(0xAA, buf[0]);
        pos = 1;
        assert_eq!(v, uv(&mut pos));
        assert_eq!(0xBB, buf[pos]);
        pos += 1;
        assert_eq!(buf.len(), pos);
    }
}

fn decode_uvarint(b: &[u8]) -> (u64, usize) {
    let mut v = 0u64;
    for (i, &byte) in b.iter().enumerate().take(10) {
        if byte < 0x80 {
            return (v | (u64::from(byte) << (7 * i)), i + 1);
        }
        v |= u64::from(byte & 0x7f) << (7 * i);
    }
    (0, 0)
}

// Upstream: pkg/usagetracker/tracker_store_snapshot_test.go::TestTrackerStore_Snapshot_PublishedFormat
#[test]
fn test_tracker_store_snapshot_published_format() {
    for num_shards in [1, 16, 32] {
        let store = new_store_with_shards(
            TEST_IDLE_TIMEOUT,
            HashMap::new(),
            Arc::new(NoopEvents),
            false,
            Duration::ZERO,
            num_shards,
        );
        track_snapshot_test_series(&store, 0, num_shards);
        let data = store.snapshot(0, snapshot_test_now(), Vec::new());
        let mut pos = 0usize;
        assert_eq!(SNAPSHOT_ENCODING_VERSION, data[pos]);
        pos += 1;
        let (ns, n) = decode_uvarint(&data[pos..]);
        pos += n;
        assert_eq!(num_shards as u64, ns);
        assert_eq!(0, data[pos]);
        pos += 1;
        let decoded = decode_snapshot(&data);
        let _ = pos;
        assert_eq!(
            snapshot_test_series(0, num_shards),
            decoded[SNAPSHOT_TEST_USER]
        );
    }
}

// Upstream: pkg/usagetracker/tracker_store_snapshot_test.go::TestTrackerStore_LoadSnapshot_ReadsBothVersions
#[test]
fn test_tracker_store_load_snapshot_reads_both_versions() {
    let cases = [
        (SNAPSHOT_ENCODING_VERSION_V1, 16, 16, "v1 legacy"),
        (SNAPSHOT_ENCODING_VERSION_V1, 16, 32, "v1 more"),
        (SNAPSHOT_ENCODING_VERSION_V1, 16, 1, "v1 one"),
        (SNAPSHOT_ENCODING_VERSION, 32, 32, "v2 same"),
        (SNAPSHOT_ENCODING_VERSION, 16, 16, "v2 legacy"),
        (SNAPSHOT_ENCODING_VERSION, 32, 16, "v2 fewer"),
        (SNAPSHOT_ENCODING_VERSION, 256, 2, "v2 max"),
    ];
    for (version, snap_shards, store_shards, name) in cases {
        let shard = 3u8;
        let series = snapshot_test_series(shard, snap_shards);
        let data = encode_snapshot(
            version,
            snap_shards,
            shard,
            snapshot_test_now(),
            &BTreeMap::from([(SNAPSHOT_TEST_USER.to_string(), series.clone())]),
        );
        let store = new_store_with_shards(
            TEST_IDLE_TIMEOUT,
            HashMap::new(),
            Arc::new(NoopEvents),
            false,
            Duration::ZERO,
            store_shards,
        );
        store.load_snapshot(&data, snapshot_test_now()).unwrap();
        assert_eq!(
            BTreeMap::from([(SNAPSHOT_TEST_USER.to_string(), series.len() as u64)]),
            series_counts(&store),
            "{name}"
        );
        assert_eq!(
            BTreeMap::from([(SNAPSHOT_TEST_USER.to_string(), series)]),
            require_series_in_their_shards(&store),
            "{name}"
        );
    }
}

// Upstream: pkg/usagetracker/tracker_store_snapshot_test.go::TestTrackerStore_Snapshot_ShardCountMigration
#[test]
fn test_tracker_store_snapshot_shard_count_migration() {
    let series: Vec<u64> = (0..4 * 256).collect();
    let expected = BTreeMap::from([(SNAPSHOT_TEST_USER.to_string(), series.len() as u64)]);
    let source = new_store_with_shards(
        TEST_IDLE_TIMEOUT,
        HashMap::new(),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
        SHARDS,
    );
    let mut s = series.clone();
    assert!(source
        .track_series(SNAPSHOT_TEST_USER, &mut s, snapshot_test_now())
        .unwrap()
        .is_empty());
    let mut snapshots = snapshot_all_shards(&source, snapshot_test_now());
    for num_shards in [32, 256, 1, SHARDS] {
        let counter = Arc::new(CreatedSeriesCounter::default());
        let target = new_store_with_shards(
            TEST_IDLE_TIMEOUT,
            HashMap::new(),
            counter.clone(),
            false,
            Duration::ZERO,
            num_shards,
        );
        target
            .load_snapshots(&snapshots, snapshot_test_now())
            .unwrap();
        assert_eq!(expected, series_counts(&target));
        require_series_in_their_shards(&target);
        let mut s = series.clone();
        assert!(target
            .track_series(SNAPSHOT_TEST_USER, &mut s, snapshot_test_now())
            .unwrap()
            .is_empty());
        assert_eq!(0, counter.count.load(Ordering::Relaxed));
        assert_eq!(expected, series_counts(&target));
        snapshots = snapshot_all_shards(&target, snapshot_test_now());
    }
}

// Upstream: pkg/usagetracker/tracker_store_snapshot_test.go::TestTrackerStore_LoadSnapshot_Invalid
#[test]
fn test_tracker_store_load_snapshot_invalid() {
    let cases: Vec<(&str, Vec<u8>, String)> = vec![
        (
            "unsupported encoding version",
            encode_snapshot(
                SNAPSHOT_ENCODING_VERSION + 1,
                16,
                0,
                snapshot_test_now(),
                &BTreeMap::new(),
            ),
            "unexpected snapshot version 3".to_string(),
        ),
        (
            "zero shard count",
            encode_snapshot(
                SNAPSHOT_ENCODING_VERSION,
                0,
                0,
                snapshot_test_now(),
                &BTreeMap::new(),
            ),
            "invalid snapshot format, shard count 0 is not a power of 2 between 1 and 256"
                .to_string(),
        ),
        (
            "shard count above the maximum",
            encode_snapshot(
                SNAPSHOT_ENCODING_VERSION,
                512,
                0,
                snapshot_test_now(),
                &BTreeMap::new(),
            ),
            "invalid snapshot format, shard count 512 is not a power of 2 between 1 and 256"
                .to_string(),
        ),
        (
            "shard count not a power of 2",
            encode_snapshot(
                SNAPSHOT_ENCODING_VERSION,
                24,
                0,
                snapshot_test_now(),
                &BTreeMap::new(),
            ),
            "invalid snapshot format, shard count 24 is not a power of 2 between 1 and 256"
                .to_string(),
        ),
        (
            "shard index out of bounds",
            encode_snapshot(
                SNAPSHOT_ENCODING_VERSION,
                2,
                7,
                snapshot_test_now(),
                &BTreeMap::new(),
            ),
            "invalid snapshot format, shard 7 out of bounds".to_string(),
        ),
        (
            "v1 shard index out of bounds",
            encode_snapshot(
                SNAPSHOT_ENCODING_VERSION_V1,
                16,
                16,
                snapshot_test_now(),
                &BTreeMap::new(),
            ),
            "invalid snapshot format, shard 16 out of bounds".to_string(),
        ),
    ];
    for (name, data, expected) in cases {
        let store = new_store(
            TEST_IDLE_TIMEOUT,
            HashMap::new(),
            Arc::new(NoopEvents),
            false,
            Duration::ZERO,
        );
        assert_eq!(
            expected,
            store.load_snapshot(&data, snapshot_test_now()).unwrap_err(),
            "{name}"
        );
        assert!(series_counts(&store).is_empty());
    }
}

// Upstream: pkg/usagetracker/tracker_store_snapshot_test.go::TestTrackerStore_LoadSnapshot_RoundTripForEveryShardCount
#[test]
fn test_tracker_store_load_snapshot_round_trip_for_every_shard_count() {
    for num_shards in [1, 2, 16, 32, 256] {
        let source = new_store_with_shards(
            TEST_IDLE_TIMEOUT,
            HashMap::new(),
            Arc::new(NoopEvents),
            false,
            Duration::ZERO,
            num_shards,
        );
        let mut series: Vec<u64> = (0..4 * num_shards as u64).collect();
        assert!(source
            .track_series(SNAPSHOT_TEST_USER, &mut series, snapshot_test_now())
            .unwrap()
            .is_empty());
        let target = new_store_with_shards(
            TEST_IDLE_TIMEOUT,
            HashMap::new(),
            Arc::new(NoopEvents),
            false,
            Duration::ZERO,
            num_shards,
        );
        for shard in 0..num_shards {
            let data = source.snapshot(shard as u8, snapshot_test_now(), Vec::new());
            target.load_snapshot(&data, snapshot_test_now()).unwrap();
        }
        assert_eq!(series_counts(&source), series_counts(&target));
        for shard in 0..num_shards {
            let ss =
                decode_snapshot(&source.snapshot(shard as u8, snapshot_test_now(), Vec::new()));
            let tt =
                decode_snapshot(&target.snapshot(shard as u8, snapshot_test_now(), Vec::new()));
            if ss != tt {
                eprintln!(
                    "num_shards={num_shards} shard={shard} source={:?} target={:?}",
                    ss.get(SNAPSHOT_TEST_USER).map(|m| m.len()),
                    tt.get(SNAPSHOT_TEST_USER).map(|m| m.len())
                );
            }
            assert_eq!(ss, tt);
        }
    }
}

// Upstream: pkg/usagetracker/tracker_store_snapshot_test.go::TestTrackerStore_LoadSnapshot_TruncatedData
#[test]
fn test_tracker_store_load_snapshot_truncated_data() {
    let full = encode_snapshot(
        SNAPSHOT_ENCODING_VERSION,
        32,
        3,
        snapshot_test_now(),
        &BTreeMap::from([(SNAPSHOT_TEST_USER.to_string(), snapshot_test_series(3, 32))]),
    );
    let cases: Vec<(&str, Vec<u8>, &str)> = vec![
        (
            "empty",
            vec![],
            "invalid snapshot format, expected version: ",
        ),
        (
            "cut after the version byte",
            full[..1].to_vec(),
            "invalid snapshot format, shard count expected: ",
        ),
        (
            "cut after the shard count",
            full[..2].to_vec(),
            "invalid snapshot format, shard expected: ",
        ),
    ];
    for (name, data, expected) in cases {
        let store = new_store_with_shards(
            TEST_IDLE_TIMEOUT,
            HashMap::new(),
            Arc::new(NoopEvents),
            false,
            Duration::ZERO,
            32,
        );
        let err = store.load_snapshot(&data, snapshot_test_now()).unwrap_err();
        assert!(err.contains(expected), "{name}: {err}");
    }
}

// Upstream: pkg/usagetracker/tracker_store_snapshot_test.go::TestLoadSnapshotSeries
#[test]
fn test_load_snapshot_series() {
    let shard = 1u8;
    let num_shards = 4i32;
    let refs = |n: usize| -> Vec<RefTimestamp> {
        (0..n)
            .map(|i| RefTimestamp {
                reference: u64::from(shard) + i as u64 * num_shards as u64,
                timestamp: to_minutes(snapshot_test_now()),
            })
            .collect()
    };
    let store = new_store_with_shards(
        TEST_IDLE_TIMEOUT,
        HashMap::new(),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
        num_shards,
    );
    let tenant = store.get_or_create_tenant(SNAPSHOT_TEST_USER);
    let tenant = tenant.read();
    let n = 2 * LOAD_SNAPSHOT_BATCH_SIZE + 1;
    store.load_snapshot_series(&tenant, shard, &refs(n), store.shard_mask(), n);
    assert_eq!(n, tenant.shards[shard as usize].count());
    assert_eq!(n as u64, tenant.series.load(Ordering::Relaxed));
    drop(tenant);

    let store = new_store_with_shards(
        TEST_IDLE_TIMEOUT,
        HashMap::new(),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
        num_shards,
    );
    track_snapshot_test_series(&store, shard, num_shards);
    let tenant = store.get_or_create_tenant(SNAPSHOT_TEST_USER);
    let tenant = tenant.read();
    let n = 2 * LOAD_SNAPSHOT_BATCH_SIZE + 1;
    store.load_snapshot_series(&tenant, shard, &refs(n), store.shard_mask(), n);
    assert_eq!(n, tenant.shards[shard as usize].count());
    assert_eq!(n as u64, tenant.series.load(Ordering::Relaxed));
}
