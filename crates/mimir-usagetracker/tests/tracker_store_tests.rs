//! Ports of the upstream tracker store tests.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/usagetracker/tracker_store_test.go
//! - github.com/grafana/mimir/pkg/usagetracker/tracker_store_snapshot_test.go

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rand::{Rng, SeedableRng};

use mimir_usagetracker::clock::{to_minutes, Minutes};
use mimir_usagetracker::tenantshard::{self, Factory};
use mimir_usagetracker::tracker_store::{
    current_series_limit, group_by_modulo_shards, shard_cleanup_duration_sample_count, Events,
    Limiter, TrackerStore,
};
use mimir_usagetracker::tracker_store_collector::TrackerStoreCollector;

const SHARDS: i32 = tenantshard::DEFAULT_NUM_SHARDS;
const TEST_IDLE_TIMEOUT: Duration = Duration::from_secs(20 * 60);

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

struct EventPipe {
    events: Mutex<Vec<(String, Vec<u64>, SystemTime)>>,
    listeners: Mutex<Vec<Arc<TrackerStore>>>,
}
impl EventPipe {
    fn new() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
            listeners: Mutex::new(Vec::new()),
        }
    }
    fn transmit(&self) {
        let events = std::mem::take(&mut *self.events.lock().unwrap());
        for listener in self.listeners.lock().unwrap().iter() {
            for (tenant, series, ts) in &events {
                listener.process_created_series_event(tenant, &mut series.clone(), *ts, *ts);
            }
        }
    }
}
impl Events for EventPipe {
    fn publish_created_series(
        &self,
        tenant_id: &str,
        series: &mut Vec<u64>,
        timestamp: SystemTime,
    ) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push((tenant_id.to_string(), series.clone(), timestamp));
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

fn require_trackers_same_data(a: &TrackerStore, b: &TrackerStore) {
    for s in 0..SHARDS as u8 {
        let sa = decode_snapshot(&a.snapshot(s, UNIX_EPOCH, Vec::new()));
        let sb = decode_snapshot(&b.snapshot(s, UNIX_EPOCH, Vec::new()));
        assert_eq!(sa, sb, "shard {s}");
    }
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

fn series_counts(store: &TrackerStore) -> BTreeMap<String, u64> {
    store.series_counts_for_tests()
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_HappyCase
#[test]
fn test_tracker_store_happy_case() {
    let store = new_store(
        TEST_IDLE_TIMEOUT,
        HashMap::from([("user1".to_string(), 3)]),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
    );
    let mut now = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut series = vec![1, 2];
    assert!(store
        .track_series("user1", &mut series, now)
        .unwrap()
        .is_empty());
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 2)]),
        series_counts(&store)
    );
    store.update_limits();
    now += TEST_IDLE_TIMEOUT / 2;
    let mut series = vec![3, 4];
    assert_eq!(
        1,
        store.track_series("user1", &mut series, now).unwrap().len()
    );
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 3)]),
        series_counts(&store)
    );
    store.cleanup(now);
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 3)]),
        series_counts(&store)
    );
    let mut series = vec![2];
    assert!(store
        .track_series("user1", &mut series, now)
        .unwrap()
        .is_empty());
    now += TEST_IDLE_TIMEOUT / 2;
    store.cleanup(now);
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 2)]),
        series_counts(&store)
    );
    let mut series = vec![3, 4];
    assert!(store
        .track_series("user1", &mut series, now)
        .unwrap()
        .is_empty());
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 3)]),
        series_counts(&store)
    );
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_SeriesCreationRateLimit
#[test]
fn test_tracker_store_series_creation_rate_limit() {
    let store = new_store(
        TEST_IDLE_TIMEOUT,
        HashMap::from([("user1".to_string(), 10)]),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
    );
    let mut now = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut series: Vec<u64> = (1..=10).collect();
    assert_eq!(
        5,
        store.track_series("user1", &mut series, now).unwrap().len()
    );
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 5)]),
        series_counts(&store)
    );
    store.update_limits();
    now += TEST_IDLE_TIMEOUT / 2;
    let mut series: Vec<u64> = (1..=10).collect();
    assert_eq!(
        2,
        store.track_series("user1", &mut series, now).unwrap().len()
    );
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 8)]),
        series_counts(&store)
    );
    store.update_limits();
    now += TEST_IDLE_TIMEOUT / 2;
    let mut series: Vec<u64> = (1..=10).collect();
    assert_eq!(
        1,
        store.track_series("user1", &mut series, now).unwrap().len()
    );
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 9)]),
        series_counts(&store)
    );
    store.update_limits();
    now += TEST_IDLE_TIMEOUT / 2;
    let mut series: Vec<u64> = (1..=10).collect();
    assert!(store
        .track_series("user1", &mut series, now)
        .unwrap()
        .is_empty());
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 10)]),
        series_counts(&store)
    );
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_CreatedSeriesCommunication
#[test]
fn test_tracker_store_created_series_communication() {
    let pipe1 = Arc::new(EventPipe::new());
    let pipe2 = Arc::new(EventPipe::new());
    let t1 = new_store(
        TEST_IDLE_TIMEOUT,
        HashMap::from([("user1".to_string(), 3)]),
        pipe1.clone(),
        false,
        Duration::ZERO,
    );
    let t2 = new_store(
        TEST_IDLE_TIMEOUT,
        HashMap::from([("user1".to_string(), 3)]),
        pipe2.clone(),
        false,
        Duration::ZERO,
    );
    pipe1.listeners.lock().unwrap().push(t2.clone());
    pipe2.listeners.lock().unwrap().push(t1.clone());
    let mut now = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut series = vec![1, 2];
    assert!(t1
        .track_series("user1", &mut series, now)
        .unwrap()
        .is_empty());
    pipe1.transmit();
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 2)]),
        series_counts(&t2)
    );
    require_trackers_same_data(&t1, &t2);
    t1.update_limits();
    now += TEST_IDLE_TIMEOUT / 4;
    let mut series = vec![3, 4];
    assert_eq!(1, t1.track_series("user1", &mut series, now).unwrap().len());
    t2.update_limits();
    now += TEST_IDLE_TIMEOUT / 4;
    let mut series = vec![5, 6];
    assert_eq!(1, t2.track_series("user1", &mut series, now).unwrap().len());
    now += TEST_IDLE_TIMEOUT / 4;
    pipe1.transmit();
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 4)]),
        series_counts(&t2)
    );
    pipe2.transmit();
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 4)]),
        series_counts(&t1)
    );
    require_trackers_same_data(&t1, &t2);
    now += TEST_IDLE_TIMEOUT / 4;
    t1.cleanup(now);
    t2.cleanup(now);
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 2)]),
        series_counts(&t1)
    );
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 2)]),
        series_counts(&t2)
    );
    now += TEST_IDLE_TIMEOUT / 4;
    t1.cleanup(now);
    t2.cleanup(now);
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 1)]),
        series_counts(&t1)
    );
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 1)]),
        series_counts(&t2)
    );
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_Snapshot_E2E
#[test]
fn test_tracker_store_snapshot_e2e() {
    let now0 = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut now = now0;
    let t1 = new_store(
        Duration::from_secs(20 * 60),
        HashMap::new(),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
    );
    for i in 0..60u64 {
        let mut s1 = vec![i];
        assert!(t1.track_series("user1", &mut s1, now).unwrap().is_empty());
        let mut s2 = vec![i * 1000, i * 10000];
        assert!(t1.track_series("user2", &mut s2, now).unwrap().is_empty());
        t1.cleanup(now);
        now += Duration::from_secs(60);
    }
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 20), ("user2".to_string(), 40)]),
        series_counts(&t1)
    );
    let t2 = new_store(
        Duration::from_secs(20 * 60),
        HashMap::new(),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
    );
    for s in 0..SHARDS as u8 {
        let data = t1.snapshot(s, now, Vec::new());
        t2.load_snapshot(&data, now).unwrap();
    }
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 20), ("user2".to_string(), 40)]),
        series_counts(&t2)
    );
    require_trackers_same_data(&t1, &t2);
    for s in 0..SHARDS as u8 {
        let data = t1.snapshot(s, now, Vec::new());
        t2.load_snapshot(&data, now).unwrap();
    }
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 20), ("user2".to_string(), 40)]),
        series_counts(&t2)
    );
    require_trackers_same_data(&t1, &t2);
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_Snapshot_Size
#[test]
fn test_tracker_store_snapshot_size() {
    let mut rng = rand::rngs::StdRng::seed_from_u64(0);
    let total = 1_000_000usize;
    let users = 1_000usize;
    let per_user = total / users;
    let store = new_store(
        Duration::from_secs(20 * 60),
        HashMap::new(),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
    );
    let now = UNIX_EPOCH + Duration::from_secs(1577840523);
    for _ in 0..users {
        let user = (rng.gen::<i64>() % (1 << 16)).to_string();
        let mut series = Vec::with_capacity(per_user);
        for _ in 0..per_user {
            let v: i64 = rng.gen();
            series.push((v as u64) << SHARDS.trailing_zeros());
        }
        assert!(store
            .track_series(&user, &mut series, now)
            .unwrap()
            .is_empty());
    }
    let snap = store.snapshot(0, now, Vec::new());
    assert!(!snap.is_empty());
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_Cleanup_OffByOneError
#[test]
fn test_tracker_store_cleanup_off_by_one_error() {
    let store = new_store(
        Duration::from_secs(60),
        HashMap::new(),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
    );
    let mut now = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut s = vec![1];
    assert!(store.track_series("user1", &mut s, now).unwrap().is_empty());
    now += Duration::from_secs(60);
    let mut s = vec![2];
    assert!(store.track_series("user1", &mut s, now).unwrap().is_empty());
    store.cleanup(now);
    assert_eq!(
        BTreeMap::from([("user1".to_string(), 1)]),
        series_counts(&store)
    );
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_Cleanup_MinTimeBetweenShardsCleanup
#[test]
fn test_tracker_store_cleanup_min_time_between_shards_cleanup() {
    let delay = Duration::from_millis(10);
    let store = new_store(
        Duration::from_secs(60),
        HashMap::new(),
        Arc::new(NoopEvents),
        false,
        delay,
    );
    let now = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut s = vec![1];
    assert!(store.track_series("user1", &mut s, now).unwrap().is_empty());
    let start = std::time::Instant::now();
    store.cleanup(now);
    assert!(start.elapsed() >= delay * SHARDS as u32 / 2);
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_Cleanup_Tenants
#[test]
fn test_tracker_store_cleanup_tenants() {
    let store = new_store(
        TEST_IDLE_TIMEOUT,
        HashMap::from([("user1".to_string(), 3)]),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
    );
    let mut now = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut s = vec![1, 2];
    store.track_series("user1", &mut s, now).unwrap();
    let mut s = vec![1, 2, 3];
    store.track_series("user2", &mut s, now).unwrap();
    now += TEST_IDLE_TIMEOUT / 2;
    let last_update = now;
    let mut s = vec![1, 2];
    store.track_series("user2", &mut s, now).unwrap();
    now += TEST_IDLE_TIMEOUT / 2;
    store.cleanup(now);
    assert_eq!(
        BTreeMap::from([("user2".to_string(), 2)]),
        series_counts(&store)
    );
    assert_eq!(
        BTreeMap::from([(1u64, to_minutes(last_update))]),
        decode_snapshot(&store.snapshot(1, now, Vec::new()))["user2"]
    );
    assert_eq!(
        BTreeMap::from([(2u64, to_minutes(last_update))]),
        decode_snapshot(&store.snapshot(2, now, Vec::new()))["user2"]
    );
    assert!(decode_snapshot(&store.snapshot(3, now, Vec::new()))["user2"].is_empty());
    now += TEST_IDLE_TIMEOUT / 2;
    store.cleanup(now);
    assert!(series_counts(&store).is_empty());
    for i in 0..SHARDS as u8 {
        assert!(decode_snapshot(&store.snapshot(i, now, Vec::new())).is_empty());
    }
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_Cleanup_Concurrency
#[test]
fn test_tracker_store_cleanup_concurrency() {
    let now_minutes = Arc::new(AtomicU64::new(0));
    let now = {
        let n = now_minutes.clone();
        move || UNIX_EPOCH + Duration::from_secs(n.load(Ordering::Relaxed) * 60)
    };
    let counter = Arc::new(CreatedSeriesCounter::default());
    let store = new_store(
        Duration::from_secs(5 * 60),
        HashMap::new(),
        counter.clone(),
        false,
        Duration::ZERO,
    );
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let worker = {
        let store = store.clone();
        let stop = stop.clone();
        let now = now.clone();
        std::thread::spawn(move || {
            let mut rng = rand::thread_rng();
            while !stop.load(Ordering::Relaxed) {
                let id: u64 = rand::Rng::gen_range(&mut rng, 0..10000);
                let mut s = vec![id];
                let _ = store.track_series("user", &mut s, now());
            }
        })
    };
    let mut cleanups = 0;
    while counter.count.load(Ordering::Relaxed) < 100 * 10000 {
        now_minutes.fetch_add(1, Ordering::Relaxed);
        store.cleanup(now());
        cleanups += 1;
    }
    stop.store(true, Ordering::Relaxed);
    worker.join().unwrap();
    now_minutes.fetch_add(5, Ordering::Relaxed);
    store.cleanup(now());
    assert!(series_counts(&store).is_empty(), "cleanups={cleanups}");
    for i in 0..SHARDS as u8 {
        assert!(decode_snapshot(&store.snapshot(i, now(), Vec::new())).is_empty());
    }
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_PrometheusCollector
#[test]
fn test_tracker_store_prometheus_collector() {
    let store = new_store(
        TEST_IDLE_TIMEOUT,
        HashMap::new(),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
    );
    let reg = prometheus::Registry::new();
    reg.register(Box::new(TrackerStoreCollector(store.clone())))
        .unwrap();
    let now = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut s = vec![1, 2];
    store.track_series("user1", &mut s, now).unwrap();
    let mut s = vec![1, 2, 3];
    store.track_series("user2", &mut s, now).unwrap();
    assert_eq!(
        vec![("user1".to_string(), 2), ("user2".to_string(), 3)],
        mimir_usagetracker::tracker_store::active_series_metrics(&store)
    );
    assert_eq!(0, shard_cleanup_duration_sample_count(&store));
    let mut now = now + TEST_IDLE_TIMEOUT / 2;
    let mut s = vec![1, 2];
    store.track_series("user2", &mut s, now).unwrap();
    now += TEST_IDLE_TIMEOUT / 2;
    store.cleanup(now);
    assert_eq!(
        vec![("user2".to_string(), 2)],
        mimir_usagetracker::tracker_store::active_series_metrics(&store)
    );
    assert_eq!(
        2 * SHARDS as u64,
        shard_cleanup_duration_sample_count(&store)
    );
    now += TEST_IDLE_TIMEOUT / 2;
    store.cleanup(now);
    assert!(mimir_usagetracker::tracker_store::active_series_metrics(&store).is_empty());
    assert_eq!(
        3 * SHARDS as u64,
        shard_cleanup_duration_sample_count(&store)
    );
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestCurrentSeriesLimit
#[test]
fn test_current_series_limit() {
    let cases = [
        (100, 1000, 2, 550),
        (100, 1000, 1, 1000),
        (1000, 1000, 2, 1000),
        (1500, 1000, 2, 1000),
        (10000, 100, 3, 100),
        (100, 0, 2, 0),
        (100, 1005, 2, 553),
    ];
    for (series, limit, zones, expected) in cases {
        assert_eq!(expected, current_series_limit(series, limit, zones));
    }
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_VerboseSeriesMetrics_Enabled
#[test]
fn test_tracker_store_verbose_series_metrics_enabled() {
    let store = new_store(
        TEST_IDLE_TIMEOUT,
        HashMap::new(),
        Arc::new(NoopEvents),
        true,
        Duration::ZERO,
    );
    let now = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut s = vec![1, 2];
    store.track_series("user1", &mut s, now).unwrap();
    let mut s = vec![1, 2, 3];
    store.track_series("user2", &mut s, now).unwrap();
    let inner = store.inner_read();
    assert_eq!(
        2,
        inner.tenants["user1"]
            .read()
            .series_created
            .load(Ordering::Relaxed)
    );
    assert_eq!(
        3,
        inner.tenants["user2"]
            .read()
            .series_created
            .load(Ordering::Relaxed)
    );
    drop(inner);
    let mut now = now + TEST_IDLE_TIMEOUT / 2;
    let mut s = vec![1, 2];
    store.track_series("user2", &mut s, now).unwrap();
    now += TEST_IDLE_TIMEOUT / 2;
    store.cleanup(now);
    let inner = store.inner_read();
    assert!(!inner.tenants.contains_key("user1"));
    assert_eq!(
        3,
        inner.tenants["user2"]
            .read()
            .series_created
            .load(Ordering::Relaxed)
    );
    assert_eq!(
        1,
        inner.tenants["user2"]
            .read()
            .series_removed
            .load(Ordering::Relaxed)
    );
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestTrackerStore_VerboseSeriesMetrics_Disabled
#[test]
fn test_tracker_store_verbose_series_metrics_disabled() {
    let store = new_store(
        TEST_IDLE_TIMEOUT,
        HashMap::new(),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
    );
    let now = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut s = vec![1, 2];
    store.track_series("user1", &mut s, now).unwrap();
    store.cleanup(now + TEST_IDLE_TIMEOUT);
    assert!(series_counts(&store).is_empty());
}

// Upstream: pkg/usagetracker/tracker_store_test.go::TestGroupByModuloShards
#[test]
fn test_group_by_modulo_shards() {
    for num_shards in [1usize, 2, 4, 16, 64, tenantshard::MAX_NUM_SHARDS as usize] {
        let mut empty: Vec<u64> = Vec::new();
        group_by_modulo_shards(&mut empty, num_shards);
        assert!(empty.is_empty());
        let mut one = vec![42];
        group_by_modulo_shards(&mut one, num_shards);
        assert_eq!(vec![42], one);
        let mut basic = vec![30, 50, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let original = basic.clone();
        group_by_modulo_shards(&mut basic, num_shards);
        require_grouped(&basic, num_shards);
        let mut sorted_a = basic.clone();
        sorted_a.sort();
        let mut sorted_b = original.clone();
        sorted_b.sort();
        assert_eq!(sorted_a, sorted_b);
        let mut rng = rand::rngs::StdRng::seed_from_u64(0);
        for _ in 0..1000 {
            let len = rand::Rng::gen_range(&mut rng, 0..1024);
            let mut series: Vec<u64> = (0..len).map(|_| rand::Rng::gen(&mut rng)).collect();
            let orig = series.clone();
            group_by_modulo_shards(&mut series, num_shards);
            require_grouped(&series, num_shards);
            let mut a = series.clone();
            a.sort();
            let mut b = orig.clone();
            b.sort();
            assert_eq!(a, b);
        }
    }
}

fn require_grouped(series: &[u64], num_shards: usize) {
    if series.is_empty() {
        return;
    }
    let mut current = series[0] % num_shards as u64;
    let mut seen = vec![false; num_shards];
    seen[current as usize] = true;
    for &s in &series[1..] {
        let m = s % num_shards as u64;
        if m != current {
            assert!(!seen[m as usize], "modulo {m} seen already");
            current = m;
            seen[m as usize] = true;
        }
    }
}
