//! Ports of the upstream usage-tracker partition assignment test.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker_test.go

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use mimir_proto::ringpb::{Desc, InstanceDesc, InstanceState, PartitionRingDesc};
use mimir_ring::kv::inmemory::{InMemoryKv, InMemoryStore};
use mimir_ring::kv::KvClient;
use mimir_ring::partition_ring::model::{partition_ring_desc_codec, PartitionRingDescExt};
use mimir_ring::partition_ring::{MultiPartitionInstanceRing, PartitionRing, PartitionRingOptions};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
use mimir_ring::ring::{Ring, RingSettings};
use mimir_storage::bucket::BucketClient;
use mimir_usagetracker::config::Config;
use mimir_usagetracker::partition_handler::{KafkaRecord, PartitionBroker};
use mimir_usagetracker::tracker::{instance_partitions, new_partition_ring_watcher, UsageTracker};

const PARTITIONS: i32 = 16;

#[derive(Default)]
struct FakeBroker;
#[async_trait]
impl PartitionBroker for FakeBroker {
    async fn produce(
        &self,
        _partition: i32,
        _headers: Vec<(String, Vec<u8>)>,
        _value: Vec<u8>,
    ) -> Result<i64, String> {
        Ok(0)
    }
    async fn end_offset(&self, _partition: i32) -> Result<i64, String> {
        Ok(0)
    }
    async fn first_offset_after(&self, _partition: i32, _millis: i64) -> Result<i64, String> {
        Ok(0)
    }
    async fn fetch(
        &self,
        _partition: i32,
        _offset: i64,
        _max_records: usize,
        _max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>, String> {
        Ok(vec![])
    }
    async fn close(&self) {}
}

struct Fixture {
    instance_kv: Arc<InMemoryKv>,
    partition_kv: Arc<InMemoryKv>,
    bucket: Arc<BucketClient>,
}

fn fixture() -> Fixture {
    let instance_store = Arc::new(InMemoryStore::new());
    let partition_store = Arc::new(InMemoryStore::new());
    Fixture {
        instance_kv: Arc::new(InMemoryKv::with_store(instance_store, ring_desc_codec())),
        partition_kv: Arc::new(InMemoryKv::with_store(
            partition_store,
            partition_ring_desc_codec(),
        )),
        bucket: Arc::new(BucketClient::new_in_memory("snapshots")),
    }
}

fn instance_ring(kv: Arc<dyn KvClient>, zone: &str) -> Arc<Ring> {
    let mut cfg = Config::default();
    cfg.instance_ring.instance_availability_zone = zone.to_string();
    cfg.instance_ring.heartbeat_timeout = Duration::from_secs(60);
    let _ = cfg;
    let settings = RingSettings {
        heartbeat_timeout: Duration::from_secs(60),
        replication_factor: 1,
        zone_awareness_enabled: false,
        excluded_zones: Vec::new(),
        subring_cache_disabled: true,
    };
    Ring::with_store_and_strategy(
        settings,
        "usage-tracker-instances",
        "usage-tracker-instances",
        kv,
        Arc::new(DefaultReplicationStrategy),
        None,
    )
    .unwrap()
}

fn test_tracker(
    fixture: &Fixture,
    instance_id: &str,
    zone: &str,
    configure: impl FnOnce(&mut Config),
) -> Arc<UsageTracker> {
    test_tracker_with_overrides(
        fixture,
        instance_id,
        zone,
        Arc::new(mimir_config::Overrides::new(
            mimir_config::LimitsConfig::default(),
        )),
        configure,
    )
}

fn test_tracker_with_overrides(
    fixture: &Fixture,
    instance_id: &str,
    zone: &str,
    overrides: Arc<mimir_config::Overrides>,
    configure: impl FnOnce(&mut Config),
) -> Arc<UsageTracker> {
    let mut cfg = Config {
        partitions: i64::from(PARTITIONS),
        ..Config::default()
    };
    cfg.instance_ring.instance_id = instance_id.to_string();
    cfg.instance_ring.instance_availability_zone = zone.to_string();
    cfg.instance_ring.heartbeat_timeout = Duration::from_secs(60);
    cfg.max_partitions_to_create_per_reconcile = PARTITIONS as i64;
    cfg.partition_reconcile_interval = Duration::from_secs(3600);
    cfg.lost_partitions_shutdown_grace_period = Duration::from_secs(1);
    cfg.partition_ring.lifecycler_polling_interval = Duration::from_millis(10);
    cfg.events_storage_writer.auto_create_topic_enabled = false;
    cfg.snapshots_metadata_writer.auto_create_topic_enabled = false;
    configure(&mut cfg);

    let instance_ring = instance_ring(Arc::clone(&fixture.instance_kv) as Arc<dyn KvClient>, zone);
    let watcher = new_partition_ring_watcher(
        Arc::clone(&fixture.partition_kv) as Arc<dyn KvClient>,
        PartitionRingOptions::default(),
    );
    let partition_ring = Arc::new(MultiPartitionInstanceRing::new(
        watcher.clone(),
        instance_ring.clone(),
        Duration::from_secs(60),
    ));
    let broker_factory: Arc<dyn Fn(i32) -> Arc<dyn PartitionBroker> + Send + Sync> =
        Arc::new(|_| Arc::new(FakeBroker));
    UsageTracker::new(
        cfg,
        instance_ring,
        partition_ring,
        Arc::clone(&fixture.partition_kv) as Arc<dyn KvClient>,
        Arc::clone(&fixture.instance_kv) as Arc<dyn KvClient>,
        watcher,
        Arc::clone(&fixture.bucket),
        broker_factory,
        overrides,
        None,
    )
    .unwrap()
}

async fn register_instance(kv: &Arc<InMemoryKv>, id: &str, zone: &str, token: u32) {
    let mut desc = Desc::default();
    desc.ingesters.insert(
        id.to_string(),
        InstanceDesc {
            addr: format!("{id}.example:9095"),
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64,
            state: InstanceState::Active as i32,
            tokens: vec![token],
            zone: zone.to_string(),
            registered_timestamp: 0,
            id: id.to_string(),
            read_only_updated_timestamp: 0,
            read_only: false,
            versions: HashMap::new(),
        },
    );
    kv.put_any("usage-tracker-instances", &desc).await.unwrap();
}

async fn partition_ring_desc(kv: &Arc<InMemoryKv>) -> PartitionRingDesc {
    let val = kv.get("usage-tracker-partitions").await.unwrap();
    match val {
        Some(v) => *v.downcast::<PartitionRingDesc>().unwrap(),
        None => PartitionRingDesc::default(),
    }
}

#[allow(dead_code)]
async fn instance_ring_desc(kv: &Arc<InMemoryKv>) -> Desc {
    let val = kv.get("usage-tracker-instances").await.unwrap();
    match val {
        Some(v) => *v.downcast::<Desc>().unwrap(),
        None => Desc::default(),
    }
}

// Upstream: pkg/usagetracker/tracker_test.go::TestUsageTracker_PartitionAssignment
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_usage_tracker_partition_assignment() {
    // Initial assignment: two instances in two zones, each owns half the
    // partitions, and every partition has two owners.
    let f = fixture();
    register_instance(&f.instance_kv, "usage-tracker-zone-a-0", "zone-a", 1).await;
    register_instance(&f.instance_kv, "usage-tracker-zone-b-0", "zone-b", 2).await;

    let a0 = test_tracker(&f, "usage-tracker-zone-a-0", "zone-a", |_| {});
    let b0 = test_tracker(&f, "usage-tracker-zone-b-0", "zone-b", |_| {});
    a0.start_and_await_running().await.unwrap();
    b0.start_and_await_running().await.unwrap();
    a0.reconcile_partitions().await.unwrap();
    b0.reconcile_partitions().await.unwrap();
    a0.reconcile_partitions().await.unwrap();
    b0.reconcile_partitions().await.unwrap();

    let mut desc = partition_ring_desc(&f.partition_kv).await;
    for _ in 0..200 {
        if desc.active_partitions_count() == PARTITIONS as usize {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        desc = partition_ring_desc(&f.partition_kv).await;
    }
    assert_eq!(PARTITIONS as usize, desc.active_partitions_count());
    let ring = PartitionRing::new(desc.clone()).unwrap();
    let mut owned = BTreeMap::new();
    for pid in 0..PARTITIONS {
        let owners = ring.multi_partition_owner_ids(pid);
        assert_eq!(2, owners.len(), "partition {pid} owners {owners:?}");
        for o in owners {
            *owned.entry(o).or_insert(0usize) += 1;
        }
    }
    assert_eq!(PARTITIONS as usize, owned["usage-tracker-zone-a-0"]);
    assert_eq!(PARTITIONS as usize, owned["usage-tracker-zone-b-0"]);
    a0.stop_and_await_terminated().await;
    b0.stop_and_await_terminated().await;

    // MaxPartitionsToCreatePerReconcile is honored, and CheckReady stays
    // false until all partitions are created.
    let f = fixture();
    register_instance(&f.instance_kv, "usage-tracker-zone-a-0", "zone-a", 1).await;
    let a0 = test_tracker(&f, "usage-tracker-zone-a-0", "zone-a", |cfg| {
        cfg.max_partitions_to_create_per_reconcile = 4;
    });
    a0.start_and_await_running().await.unwrap();
    a0.reconcile_partitions().await.unwrap();
    assert_eq!(4, a0.partitions.read().len());
    assert!(a0.check_ready().is_err());
    for _ in 0..3 {
        a0.reconcile_partitions().await.unwrap();
    }
    assert_eq!(PARTITIONS as usize, a0.partitions.read().len());
    assert!(a0.check_ready().is_ok());
    a0.stop_and_await_terminated().await;

    // New instance takes partitions from an older one.
    let f = fixture();
    register_instance(&f.instance_kv, "usage-tracker-zone-a-0", "zone-a", 1).await;
    let a0 = test_tracker(&f, "usage-tracker-zone-a-0", "zone-a", |_| {});
    a0.start_and_await_running().await.unwrap();
    a0.reconcile_partitions().await.unwrap();
    register_instance(&f.instance_kv, "usage-tracker-zone-a-1", "zone-a", 2).await;
    let a1 = test_tracker(&f, "usage-tracker-zone-a-1", "zone-a", |_| {});
    a1.start_and_await_running().await.unwrap();
    a0.reconcile_partitions().await.unwrap();
    a1.reconcile_partitions().await.unwrap();
    assert_eq!(16, a0.partitions.read().len());
    assert_eq!(8, a1.partitions.read().len());
    a0.stop_and_await_terminated().await;
    a1.stop_and_await_terminated().await;

    // Prepare-downscale endpoint changes read-only state.
    let f = fixture();
    register_instance(&f.instance_kv, "usage-tracker-zone-a-0", "zone-a", 1).await;
    let a0 = test_tracker(&f, "usage-tracker-zone-a-0", "zone-a", |_| {});
    a0.start_and_await_running().await.unwrap();
    let res = a0.prepare_instance_ring_downscale("POST").await.unwrap();
    assert!(res["timestamp"].as_i64().unwrap() >= 0);
    assert!(a0.instance_lifecycler.get_read_only_state().0);
    let res = a0.prepare_instance_ring_downscale("DELETE").await.unwrap();
    assert_eq!(0, res["timestamp"].as_i64().unwrap());
    assert!(!a0.instance_lifecycler.get_read_only_state().0);
    a0.stop_and_await_terminated().await;

    // Instance partitions helper covers all partitions for every instance
    // count, mirroring the upstream range checks.
    for instances in 1..=4 {
        let mut ranges = Vec::new();
        let mut total = 0;
        for i in 0..instances {
            let (start, end) = instance_partitions(i, instances, PARTITIONS);
            assert!(start <= end && start >= 0 && end <= PARTITIONS);
            total += end - start;
            ranges.push((start, end));
        }
        ranges.sort();
        assert_eq!(0, ranges[0].0);
        assert_eq!(PARTITIONS, ranges.last().unwrap().1);
        for w in ranges.windows(2) {
            assert_eq!(w[0].1, w[1].0);
        }
        assert_eq!(PARTITIONS, total);
    }
}

// P0-4: the tracker takes its series limits from the overrides.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_usage_tracker_enforces_overrides_limits() {
    let f = fixture();
    register_instance(&f.instance_kv, "usage-tracker-zone-a-0", "zone-a", 1).await;
    let limits = mimir_config::LimitsConfig {
        max_global_series_per_user: 64,
        ..mimir_config::LimitsConfig::default()
    };
    let overrides = Arc::new(mimir_config::Overrides::new(limits));
    let a0 = test_tracker_with_overrides(&f, "usage-tracker-zone-a-0", "zone-a", overrides, |cfg| {
        cfg.partitions = 4;
        cfg.max_partitions_to_create_per_reconcile = 4;
    });
    assert_eq!(16, a0.local_series_limit("tenant-1"));
    a0.start_and_await_running().await.unwrap();
    a0.reconcile_partitions().await.unwrap();

    let partition = a0.running_partition(0).unwrap();
    let mut over: Vec<u64> = (1..=20).collect();
    let rejected = partition
        .store()
        .track_series("tenant-1", &mut over, SystemTime::now())
        .unwrap();
    assert!(!rejected.is_empty());

    let mut near: Vec<u64> = (1..=15).collect();
    assert!(partition
        .store()
        .track_series("tenant-2", &mut near, SystemTime::now())
        .unwrap()
        .is_empty());
    partition.store().update_limits();
    assert!(partition
        .store()
        .get_sorted_users_close_to_limit()
        .contains(&"tenant-2".to_string()));
    a0.stop_and_await_terminated().await;
}

// Go creates the events and snapshots-metadata topics at startup when auto-create is enabled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_usage_tracker_creates_kafka_topics_at_startup() {
    let f = fixture();
    let events = test_tracker(&f, "usage-tracker-zone-a-0", "zone-a", |cfg| {
        cfg.events_storage_writer.auto_create_topic_enabled = true;
        cfg.events_storage_writer.address.set("127.0.0.1:1");
    });
    let err = events.start_and_await_running().await.unwrap_err();
    assert!(
        err.contains("failed to create Kafka topic for usage-tracker events"),
        "{err}"
    );

    let snapshots = test_tracker(&f, "usage-tracker-zone-a-0", "zone-a", |cfg| {
        cfg.snapshots_metadata_writer.auto_create_topic_enabled = true;
        cfg.snapshots_metadata_writer.address.set("127.0.0.1:1");
    });
    let err = snapshots.start_and_await_running().await.unwrap_err();
    assert!(
        err.contains("failed to create Kafka topic for usage-tracker snapshots metadata"),
        "{err}"
    );
}
