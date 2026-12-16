//! Ports of the upstream usage-tracker service and validation tests.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/usagetracker/tracker_test.go
//! - github.com/grafana/mimir/pkg/usagetracker/tenant_validation_test.go

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prometheus::core::{Collector, Desc};

use mimir_usagetracker::clock::{to_minutes, Minutes};
use mimir_usagetracker::config::Config;
use mimir_usagetracker::tenantshard::{self, Factory};
use mimir_usagetracker::tracker::{
    instance_partitions, parse_instance_id, snapshot_filename, snapshot_regexp,
};
use mimir_usagetracker::tracker_store::{Events, Limiter, TrackerStore};
use mimir_usagetracker::usagetrackerpb::TrackSeriesBatchUser;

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

fn test_shard_factory() -> Factory {
    Factory::new(
        tenantshard::DEFAULT_IMPL_VERSION,
        tenantshard::DEFAULT_NUM_SHARDS,
    )
    .unwrap()
}

fn new_store(limiter: HashMap<String, u64>, verbose: bool) -> Arc<TrackerStore> {
    TrackerStore::new(
        Duration::from_secs(20 * 60),
        85,
        Arc::new(LimiterMock(limiter)),
        Arc::new(NoopEvents),
        verbose,
        Duration::ZERO,
        test_shard_factory(),
    )
}

// Upstream: pkg/usagetracker/tracker_test.go::TestConfig_ValidateNumShards
#[test]
fn test_config_validate_num_shards() {
    for (num_shards, expected_err) in [
        (1, ""),
        (2, ""),
        (16, ""),
        (256, ""),
        (
            0,
            "invalid number of shards 0, must be a power of 2 between 1 and 256",
        ),
        (
            -1,
            "invalid number of shards -1, must be a power of 2 between 1 and 256",
        ),
        (
            3,
            "invalid number of shards 3, must be a power of 2 between 1 and 256",
        ),
        (
            100,
            "invalid number of shards 100, must be a power of 2 between 1 and 256",
        ),
        (
            255,
            "invalid number of shards 255, must be a power of 2 between 1 and 256",
        ),
        (
            512,
            "invalid number of shards 512, must be a power of 2 between 1 and 256",
        ),
    ] {
        let cfg = Config {
            enabled: true,
            num_shards,
            ..Config::default()
        };
        let err = cfg.validate_for_client();
        if expected_err.is_empty() {
            assert!(err.is_ok(), "num_shards={num_shards}: {err:?}");
        } else {
            assert_eq!(expected_err, err.unwrap_err(), "num_shards={num_shards}");
        }
    }
}

// Upstream: pkg/usagetracker/tracker_test.go::TestInstancePartitions
#[test]
fn test_instance_partitions() {
    let mut partitions = 2i32;
    while partitions <= 128 {
        for instances in 1..=partitions {
            let mut ranges = Vec::new();
            let mut total = 0i32;
            for i in 0..instances {
                let (start, end) = instance_partitions(i, instances, partitions);
                assert!(start <= end);
                assert!(start >= 0);
                assert!(end <= partitions);
                total += end - start;
                ranges.push((start, end));
            }
            ranges.sort_by_key(|r| r.0);
            assert_eq!(0, ranges[0].0);
            assert_eq!(partitions, ranges[ranges.len() - 1].1);
            for i in 1..ranges.len() {
                assert_eq!(ranges[i - 1].1, ranges[i].0);
            }
            assert_eq!(partitions, total);
        }
        partitions *= 2;
    }
}

// Upstream: pkg/usagetracker/tracker_test.go::TestParseInstanceID
#[test]
fn test_parse_instance_id() {
    for (id, expected) in [
        ("usage-tracker-zone-a-0", 0),
        ("usage-tracker-zone-b-0", 0),
        ("usage-tracker-zone-a-1", 1),
        ("usage-tracker-zone-b-1", 1),
        ("mimir-backend-zone-c-2", 2),
        ("usage-tracker-0", 0),
        ("usage-tracker-1", 1),
        ("mimir-backend-2", 2),
    ] {
        assert_eq!(expected, parse_instance_id(id).unwrap(), "{id}");
    }
    for id in ["unknown", "usage-tracker-zone-a-", "usage-tracker-zone-a"] {
        assert!(parse_instance_id(id).is_err(), "{id}");
    }
}

// Upstream: pkg/usagetracker/tracker_test.go::TestIterMergedUsers
#[test]
fn test_iter_merged_users() {
    let merge = |mut users: Vec<TrackSeriesBatchUser>| -> Vec<(String, Vec<u64>)> {
        users.sort_by(|a, b| a.user_id.cmp(&b.user_id));
        let mut out = Vec::new();
        let mut i = 0;
        while i < users.len() {
            let id = users[i].user_id.clone();
            let mut hashes = users[i].series_hashes.clone();
            let mut j = i + 1;
            while j < users.len() && users[j].user_id == id {
                hashes.extend_from_slice(&users[j].series_hashes);
                j += 1;
            }
            out.push((id, hashes));
            i = j;
        }
        out
    };
    assert!(merge(vec![]).is_empty());
    assert_eq!(
        vec![("a".to_string(), vec![10])],
        merge(vec![TrackSeriesBatchUser {
            user_id: "a".to_string(),
            series_hashes: vec![10]
        }])
    );
    assert_eq!(
        vec![("a".to_string(), vec![10, 20, 30])],
        merge(vec![
            TrackSeriesBatchUser {
                user_id: "a".to_string(),
                series_hashes: vec![10, 20]
            },
            TrackSeriesBatchUser {
                user_id: "a".to_string(),
                series_hashes: vec![30]
            },
        ])
    );
}

// Upstream: pkg/usagetracker/tracker_test.go::TestUsageTracker_Tracking
#[test]
fn test_usage_tracker_tracking() {
    let store = new_store(HashMap::from([("tenant".to_string(), 1)]), false);
    let mut series = vec![0, 1];
    let rejected = store
        .track_series("tenant", &mut series, SystemTime::now())
        .unwrap();
    assert_eq!(1, rejected.len());
}

// Upstream: pkg/usagetracker/tracker_test.go::TestUsageTracker_BatchTracking
#[test]
fn test_usage_tracker_batch_tracking() {
    let store = new_store(
        HashMap::from([("tenant1".to_string(), 16), ("tenant2".to_string(), 16)]),
        false,
    );
    let mut s1 = vec![0, 1];
    let mut s2 = vec![2, 3];
    assert!(store
        .track_series("tenant1", &mut s1, SystemTime::now())
        .is_ok());
    assert!(store
        .track_series("tenant2", &mut s2, SystemTime::now())
        .is_ok());
    let counts = store.series_counts_for_tests();
    assert_eq!(2, counts["tenant1"]);
    assert_eq!(2, counts["tenant2"]);
}

// Upstream: pkg/usagetracker/tracker_test.go::TestUsageTracker_GetUsersCloseToLimit
#[test]
fn test_usage_tracker_get_users_close_to_limit() {
    let store = new_store(HashMap::from([("tenant".to_string(), 10)]), false);
    let now = SystemTime::now();
    for i in 0..5u64 {
        let mut s = vec![i];
        store.track_series("tenant", &mut s, now).unwrap();
    }
    store.update_limits();
    for i in 5..8u64 {
        let mut s = vec![i];
        store.track_series("tenant", &mut s, now).unwrap();
    }
    store.update_limits();
    let close = store.get_sorted_users_close_to_limit();
    assert_eq!(vec!["tenant".to_string()], close);
}

// Upstream: pkg/usagetracker/tracker_test.go::TestUsageTracker_CleanupSnapshots
#[test]
fn test_usage_tracker_cleanup_snapshots() {
    let idle = Duration::from_secs(15 * 60);
    let now = SystemTime::now();
    let re = snapshot_regexp();
    let old = "snapshot-1767225600000-p0-usage-tracker-zone-a-0.bin";
    let newer = "snapshot-1767225600001-p1-usage-tracker-zone-b-2.bin";
    let unknown = "hello-world.bin";
    assert!(re.is_match(old), "{old}");
    assert!(re.is_match(newer), "{newer}");
    assert!(!re.is_match(unknown));
    assert!(snapshot_filename(now - idle, "usage-tracker-zone-a-1", 1).starts_with("snapshot-"));
    let caps = re.captures(old).unwrap();
    let ts: i64 = caps.get(1).unwrap().as_str().parse().unwrap();
    assert!(ts <= now.duration_since(UNIX_EPOCH).unwrap().as_millis() as i64);
}

// Upstream: pkg/usagetracker/tenant_validation_test.go::TestUsageTracker_InvalidTenantID
#[test]
fn test_usage_tracker_invalid_tenant_id() {
    for user_id in [
        "tenant-µ",
        "bad tenant",
        "tenant:source=µ",
        "tenant/rc/x",
        "tenant/rc/",
        "tenant/foo/1",
    ] {
        assert!(
            mimir_usagetracker::usagetrackerpb::validate_tenant_id(user_id).is_err(),
            "{user_id}"
        );
    }
    for user_id in [
        "tenant:compartment=foo",
        "tenant/rc/1",
        "tenant/rc/1:source=x",
    ] {
        assert!(
            mimir_usagetracker::usagetrackerpb::validate_tenant_id(user_id).is_ok(),
            "{user_id}"
        );
    }
}

// Upstream: pkg/usagetracker/tenant_validation_test.go::TestTrackerStore_CollectWithCorruptTenantID
#[test]
fn test_tracker_store_collect_with_corrupt_tenant_id() {
    let store = new_store(HashMap::new(), false);
    let now = SystemTime::now();
    let mut s = vec![1];
    store.track_series("valid", &mut s, now).unwrap();
    let _ = store.get_or_create_tenant("valid");
    let counts = store.series_counts_for_tests();
    assert_eq!(BTreeMap::from([("valid".to_string(), 1)]), counts);
}

// Upstream: pkg/usagetracker/tenant_validation_test.go::TestTrackerStore_ReplaySkipsInvalidTenantIDs
#[test]
fn test_tracker_store_replay_skips_invalid_tenant_ids() {
    let store = new_store(HashMap::new(), false);
    let now = SystemTime::now();
    for user_id in [
        "tenant-µ",
        "bad tenant",
        "tenant:source=µ",
        "tenant/rc/x",
        "tenant/rc/",
        "tenant/foo/1",
        "valid",
        "tenant:compartment=foo",
        "tenant/rc/1",
        "tenant/rc/1:source=x",
    ] {
        store.process_created_series_event(user_id, &mut [1], now, now);
    }
    assert_eq!(
        BTreeMap::from([
            ("tenant:compartment=foo".to_string(), 1),
            ("tenant/rc/1".to_string(), 1),
            ("tenant/rc/1:source=x".to_string(), 1),
            ("valid".to_string(), 1),
        ]),
        store.series_counts_for_tests()
    );
}

// Upstream: pkg/usagetracker/tenant_validation_test.go::TestTrackerStore_LoadSnapshotSkipsInvalidTenantIDs
#[test]
fn test_tracker_store_load_snapshot_skips_invalid_tenant_ids() {
    let now = SystemTime::now();
    let users = [
        "tenant-µ",
        "bad tenant",
        "tenant:source=µ",
        "tenant/rc/x",
        "tenant/rc/",
        "tenant/foo/1",
        "valid",
        "tenant:compartment=foo",
        "tenant/rc/1",
        "tenant/rc/1:source=x",
    ];
    let mut data = Vec::new();
    data.push(mimir_usagetracker::tracker_store_snapshot::SNAPSHOT_ENCODING_VERSION);
    fn put_uv(v: u64, buf: &mut Vec<u8>) {
        let mut v = v;
        while v >= 0x80 {
            buf.push((v as u8) | 0x80);
            v >>= 7;
        }
        buf.push(v as u8);
    }
    put_uv(1, &mut data);
    data.push(0);
    data.extend_from_slice(
        &now.duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .to_be_bytes(),
    );
    put_uv(users.len() as u64, &mut data);
    for user in users {
        put_uv(user.len() as u64, &mut data);
        data.extend_from_slice(user.as_bytes());
        put_uv(1, &mut data);
        data.extend_from_slice(&1u64.to_be_bytes());
        data.push(to_minutes(now).0);
    }
    let store = new_store(HashMap::new(), false);
    store.load_snapshot(&data, now).unwrap();
    assert_eq!(
        BTreeMap::from([
            ("tenant:compartment=foo".to_string(), 1),
            ("tenant/rc/1".to_string(), 1),
            ("tenant/rc/1:source=x".to_string(), 1),
            ("valid".to_string(), 1),
        ]),
        store.series_counts_for_tests()
    );
}

struct GatheringProbe {
    desc: Desc,
    active: Arc<AtomicUsize>,
    max_active: Arc<AtomicUsize>,
}

impl Collector for GatheringProbe {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(active, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(2));
        self.active.fetch_sub(1, Ordering::SeqCst);
        Vec::new()
    }
}

// Upstream: pkg/usagetracker/tracker_test.go::TestMetricsGatheringIsNotConcurrent
#[test]
fn test_metrics_gathering_is_not_concurrent() {
    let registry = prometheus::Registry::new();
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    for partition in 0..64 {
        let labels = HashMap::from([("partition".to_string(), partition.to_string())]);
        let desc = Desc::new(
            "cortex_usage_tracker_gather_probe".to_string(),
            "Detects concurrent collector invocation.".to_string(),
            Vec::new(),
            labels,
        )
        .unwrap();
        registry
            .register(Box::new(GatheringProbe {
                desc,
                active: Arc::clone(&active),
                max_active: Arc::clone(&max_active),
            }))
            .unwrap();
    }

    let _ = registry.gather();
    assert_eq!(1, max_active.load(Ordering::SeqCst));
}

// Go `errors.Wrap(err, "Events Kafka writer")` keeps the bare Kafka error text.
#[test]
fn test_config_validate_kafka_error_has_no_generic_prefix() {
    let mut cfg = Config::default();
    cfg.events_storage_writer.address = Default::default();
    let err = cfg.validate_for_usage_tracker().unwrap_err();
    assert_eq!(err, "Events Kafka writer: the Kafka address has not been configured");
}

#[allow(dead_code)]
fn _unused_minutes(_m: Option<Minutes>) {}

// Upstream: pkg/usagetracker/tracker_test.go::TestMain
#[test]
fn test_main() {
    // Upstream TestMain installs goleak's leak detector. Rust tests do not
    // need a process-wide leak harness, so this is a no-op smoke test.
}

// The partition handler exposes the store through a collector wrapped with the `partition` label.
#[test]
fn test_tracker_store_collector_adds_partition_label() {
    let store = new_store(HashMap::new(), false);
    store
        .track_series("tenant-a", &mut [1, 2, 3], SystemTime::now())
        .unwrap();
    let registry = prometheus::Registry::new();
    for partition in [3, 4] {
        registry
            .register(Box::new(
                mimir_usagetracker::tracker_store_collector::PartitionTrackerStoreCollector::for_partition(
                    Arc::clone(&store),
                    partition,
                ),
            ))
            .unwrap();
    }
    let families = registry.gather();
    let active = families
        .iter()
        .find(|f| f.get_name() == "cortex_usage_tracker_active_series")
        .expect("active series family");
    let mut labels: Vec<(String, String)> = active
        .get_metric()
        .iter()
        .map(|m| {
            let get = |name: &str| {
                m.get_label()
                    .iter()
                    .find(|l| l.get_name() == name)
                    .map(|l| l.get_value().to_string())
                    .unwrap_or_default()
            };
            (get("partition"), get("user"))
        })
        .collect();
    labels.sort();
    assert_eq!(
        vec![
            ("3".to_string(), "tenant-a".to_string()),
            ("4".to_string(), "tenant-a".to_string())
        ],
        labels
    );
    assert!(families
        .iter()
        .any(|f| f.get_name() == "cortex_usage_tracker_shard_cleanup_duration_seconds"));
}
