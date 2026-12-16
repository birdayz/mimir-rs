//! Ports of the upstream usage-tracker partition assignment test.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker_test.go

#[path = "../../mimir-storage/tests/upstream_storage_part2_helpers.rs"]
mod kafka;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use kafka::{FakeKafkaCluster, HookAction};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::CreateTopicsResponse;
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
use mimir_usagetracker::tracker::{
    instance_partitions, new_partition_ring_watcher, BrokerFactory, UsageTracker,
};
use prometheus::Registry;

const PARTITIONS: i32 = 16;

/// Carries per-partition Kafka reader metric registries built exactly like the production broker
/// factory does, so the handler's ownership of them can be observed.
#[derive(Default)]
struct FakeBroker {
    reader_registries: Vec<Registry>,
}

impl FakeBroker {
    fn with_reader_metrics() -> Self {
        use mimir_storage::ingest::kprom::KpromMetrics;
        use mimir_usagetracker::kafka_metrics::{
            EVENTS_KAFKA_READER_COMPONENT, READER_METRICS_PREFIX, SNAPSHOTS_KAFKA_READER_COMPONENT,
        };
        let mut reader_registries = Vec::new();
        for component in [EVENTS_KAFKA_READER_COMPONENT, SNAPSHOTS_KAFKA_READER_COMPONENT] {
            let reg = Registry::new();
            let _ = KpromMetrics::new(READER_METRICS_PREFIX, component, Some(&reg));
            reader_registries.push(reg);
        }
        Self { reader_registries }
    }
}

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
    fn metrics_registries(&self) -> Vec<Registry> {
        self.reader_registries.clone()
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
    test_tracker_with_registry(fixture, instance_id, zone, overrides, None, configure)
}

fn test_tracker_with_registry(
    fixture: &Fixture,
    instance_id: &str,
    zone: &str,
    overrides: Arc<mimir_config::Overrides>,
    registry: Option<Arc<Registry>>,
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
    let broker_factory: BrokerFactory =
        Arc::new(|_| Ok(Arc::new(FakeBroker::with_reader_metrics()) as Arc<dyn PartitionBroker>));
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
        registry,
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

type CreateTopicRequests = Arc<Mutex<Vec<(String, i32)>>>;

/// Records every (topic, partitions) CreateTopics asks for and lets the cluster handle it.
fn record_create_topics(cluster: &FakeKafkaCluster) -> CreateTopicRequests {
    let seen: CreateTopicRequests = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    *cluster.hooks.create_topics.lock() = Some(Arc::new(move |req| {
        let sink = Arc::clone(&sink);
        Box::pin(async move {
            for topic in &req.topics {
                sink.lock()
                    .unwrap()
                    .push((topic.name.0.as_str().to_string(), topic.num_partitions));
            }
            HookAction::PassThrough
        })
    }));
    seen
}

fn kafka_topics_config(cfg: &mut Config, events: &FakeKafkaCluster, snapshots: &FakeKafkaCluster) {
    cfg.events_storage_writer.auto_create_topic_enabled = true;
    cfg.events_storage_writer.address.set(&events.addr);
    cfg.events_storage_writer.topic = "ut-events-topic".to_string();
    cfg.events_storage_writer.auto_create_topic_default_partitions = 16;
    cfg.snapshots_metadata_writer.auto_create_topic_enabled = true;
    cfg.snapshots_metadata_writer.address.set(&snapshots.addr);
    cfg.snapshots_metadata_writer.topic = "ut-snapshots-topic".to_string();
    cfg.snapshots_metadata_writer.auto_create_topic_default_partitions = 8;
}

// Go creates the events and snapshots-metadata topics at startup when auto-create is enabled, each
// on its own writer's cluster with its own name and partition count; topics that already exist
// are fine.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_usage_tracker_creates_both_configured_topics_at_startup() {
    let events_kafka = FakeKafkaCluster::start(0, "").await;
    let snapshots_kafka = FakeKafkaCluster::start(0, "").await;
    let events_seen = record_create_topics(&events_kafka);
    let snapshots_seen = record_create_topics(&snapshots_kafka);

    for round in 0..2 {
        let f = fixture();
        register_instance(&f.instance_kv, "usage-tracker-zone-a-0", "zone-a", 1).await;
        let t = test_tracker(&f, "usage-tracker-zone-a-0", "zone-a", |cfg| {
            kafka_topics_config(cfg, &events_kafka, &snapshots_kafka)
        });
        t.start_and_await_running()
            .await
            .unwrap_or_else(|e| panic!("startup round {round}: {e}"));
        t.stop_and_await_terminated().await;

        if round == 0 {
            assert_eq!(vec!["ut-events-topic".to_string()], events_kafka.list_topics());
            assert_eq!(
                vec!["ut-snapshots-topic".to_string()],
                snapshots_kafka.list_topics()
            );
        }
    }

    assert_eq!(
        vec![("ut-events-topic".to_string(), 16); 2],
        *events_seen.lock().unwrap(),
        "the events topic is requested with its own name and partition count on every start"
    );
    assert_eq!(
        vec![("ut-snapshots-topic".to_string(), 8); 2],
        *snapshots_seen.lock().unwrap()
    );
    assert_eq!(vec!["ut-events-topic".to_string()], events_kafka.list_topics());
    assert_eq!(
        vec!["ut-snapshots-topic".to_string()],
        snapshots_kafka.list_topics()
    );
    events_kafka.close();
    snapshots_kafka.close();
}

// The broker's refusal reaches the operator with Kafka's own error text (franz-go kerr), for each
// of the two writers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_usage_tracker_topic_creation_failure_carries_kafka_error_text() {
    for events_fails in [true, false] {
        let events_kafka = FakeKafkaCluster::start(0, "").await;
        let snapshots_kafka = FakeKafkaCluster::start(0, "").await;
        let denied = if events_fails { &events_kafka } else { &snapshots_kafka };
        *denied.hooks.create_topics.lock() = Some(Arc::new(|req| {
            Box::pin(async move {
                let mut resp = CreateTopicsResponse::default();
                for topic in &req.topics {
                    let mut tr = CreatableTopicResult::default();
                    tr.name = topic.name.clone();
                    tr.error_code = ResponseError::TopicAuthorizationFailed.code();
                    resp.topics.push(tr);
                }
                HookAction::Respond(resp)
            })
        }));

        let f = fixture();
        register_instance(&f.instance_kv, "usage-tracker-zone-a-0", "zone-a", 1).await;
        let t = test_tracker(&f, "usage-tracker-zone-a-0", "zone-a", |cfg| {
            kafka_topics_config(cfg, &events_kafka, &snapshots_kafka)
        });
        let err = t.start_and_await_running().await.unwrap_err();
        let (what, topic) = if events_fails {
            ("events", "ut-events-topic")
        } else {
            ("snapshots metadata", "ut-snapshots-topic")
        };
        let want = format!(
            "failed to create Kafka topic for usage-tracker {what}: failed to create topic {topic}: TOPIC_AUTHORIZATION_FAILED: Not authorized to access topics: [Topic authorization failed.]"
        );
        assert!(err.contains(&want), "{err}");
        events_kafka.close();
        snapshots_kafka.close();
    }
}

type Samples = Vec<(BTreeMap<String, String>, f64)>;

fn samples(reg: &Registry, family: &str) -> Samples {
    let mut out = Vec::new();
    for mf in reg.gather() {
        if mf.get_name() != family {
            continue;
        }
        for m in mf.get_metric() {
            let labels = m
                .get_label()
                .iter()
                .map(|l| (l.get_name().to_string(), l.get_value().to_string()))
                .collect();
            let value = if m.has_gauge() {
                m.get_gauge().get_value()
            } else if m.has_counter() {
                m.get_counter().get_value()
            } else {
                0.0
            };
            out.push((labels, value));
        }
    }
    out
}

/// Components of the production reader metric families (`cortex_usage_tracker_kafka_reader__*`)
/// exposed for `partition`.
fn reader_components(reg: &Registry, partition: i32) -> BTreeSet<String> {
    let partition = partition.to_string();
    let mut out = BTreeSet::new();
    for mf in reg.gather() {
        if !mf.get_name().starts_with("cortex_usage_tracker_kafka_reader__") {
            continue;
        }
        for m in mf.get_metric() {
            let get = |name: &str| {
                m.get_label()
                    .iter()
                    .find(|l| l.get_name() == name)
                    .map(|l| l.get_value().to_string())
            };
            if get("partition").as_deref() == Some(partition.as_str()) {
                if let Some(component) = get("component") {
                    out.insert(component);
                }
            }
        }
    }
    out
}

fn for_partition(samples: &Samples, partition: i32) -> Samples {
    samples
        .iter()
        .filter(|(l, _)| l.get("partition").map(String::as_str) == Some(partition.to_string().as_str()))
        .cloned()
        .collect()
}

async fn wait_for_samples(reg: &Registry, family: &str, partition: i32) -> Samples {
    for _ in 0..500 {
        let got = for_partition(&samples(reg, family), partition);
        if !got.is_empty() {
            return got;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("no {family} samples for partition {partition}");
}

// The tracker exposes per-partition handler, store and lifecycler metrics through its real
// registerer and removes them when a partition is released; re-acquiring the partition registers
// fresh ones without touching the other partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_usage_tracker_partition_metrics_follow_partition_ownership() {
    let f = fixture();
    register_instance(&f.instance_kv, "usage-tracker-zone-a-0", "zone-a", 1).await;
    let registry = Arc::new(Registry::new());
    let a0 = test_tracker_with_registry(
        &f,
        "usage-tracker-zone-a-0",
        "zone-a",
        Arc::new(mimir_config::Overrides::new(mimir_config::LimitsConfig::default())),
        Some(Arc::clone(&registry)),
        |cfg| {
            cfg.partitions = 4;
            cfg.max_partitions_to_create_per_reconcile = 4;
        },
    );
    a0.start_and_await_running().await.unwrap();
    a0.reconcile_partitions().await.unwrap();
    assert_eq!(4, a0.partitions.read().len());

    let tenant_series: [(i32, u64); 2] = [(1, 3), (2, 5)];
    for (pid, count) in tenant_series {
        let mut hashes: Vec<u64> = (1..=count).collect();
        a0.running_partition(pid)
            .unwrap()
            .store()
            .track_series("tenant-x", &mut hashes, SystemTime::now())
            .unwrap();
    }

    for pid in 0..4 {
        let loaded = wait_for_samples(&registry, "cortex_usage_tracker_snapshot_load_failed_at_startup", pid).await;
        assert_eq!(1, loaded.len(), "partition {pid}: {loaded:?}");
        assert_eq!(0.0, loaded[0].1);
        wait_for_samples(&registry, "cortex_partition_ring_lifecycler_reconciles_total", pid).await;
    }
    for (pid, count) in tenant_series {
        let active = for_partition(&samples(&registry, "cortex_usage_tracker_active_series"), pid);
        assert_eq!(1, active.len(), "{active:?}");
        assert_eq!("tenant-x", active[0].0["user"]);
        assert_eq!(count as f64, active[0].1);
    }

    for pid in 0..4 {
        assert_eq!(
            BTreeSet::from([
                "usage-tracker-events-reader".to_string(),
                "usage-tracker-snapshots-metadata-reader".to_string()
            ]),
            reader_components(&registry, pid),
            "partition {pid} must expose both Kafka reader components"
        );
    }

    // Release partition 1.
    let released = a0.running_partition(1).unwrap();
    released.stop_and_await_terminated().await;
    a0.partitions.write().remove(&1);
    for family in [
        "cortex_usage_tracker_snapshot_load_failed_at_startup",
        "cortex_partition_ring_lifecycler_reconciles_total",
        "cortex_usage_tracker_active_series",
    ] {
        assert!(
            for_partition(&samples(&registry, family), 1).is_empty(),
            "{family} of the released partition must be gone"
        );
    }
    assert!(
        reader_components(&registry, 1).is_empty(),
        "the released partition's Kafka reader metrics must be gone"
    );
    assert_eq!(2, reader_components(&registry, 2).len(), "partition 2 keeps its reader metrics");
    let still = for_partition(&samples(&registry, "cortex_usage_tracker_active_series"), 2);
    assert_eq!(5.0, still[0].1, "partition 2 is undisturbed");
    wait_for_samples(&registry, "cortex_partition_ring_lifecycler_reconciles_total", 2).await;

    // Re-acquire it: a new handler must register again and its metrics must be scraped.
    a0.reconcile_partitions().await.unwrap();
    assert_eq!(4, a0.partitions.read().len());
    let loaded = wait_for_samples(&registry, "cortex_usage_tracker_snapshot_load_failed_at_startup", 1).await;
    assert_eq!(1, loaded.len());
    wait_for_samples(&registry, "cortex_partition_ring_lifecycler_reconciles_total", 1).await;
    assert_eq!(
        2,
        reader_components(&registry, 1).len(),
        "the re-acquired partition registers fresh Kafka reader metrics"
    );
    assert!(
        for_partition(&samples(&registry, "cortex_usage_tracker_active_series"), 1).is_empty(),
        "the new handler starts with an empty store"
    );
    let still = for_partition(&samples(&registry, "cortex_usage_tracker_active_series"), 2);
    assert_eq!(5.0, still[0].1);

    a0.stop_and_await_terminated().await;
    for family in [
        "cortex_usage_tracker_snapshot_load_failed_at_startup",
        "cortex_usage_tracker_active_series",
    ] {
        assert!(
            samples(&registry, family)
                .iter()
                .all(|(l, _)| !l.contains_key("partition")),
            "{family} must be gone after the tracker stopped"
        );
    }
}
