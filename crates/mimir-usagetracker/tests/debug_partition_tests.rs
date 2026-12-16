//! Ports of the upstream debug HTTP and partition handler tests.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/usagetracker/debug_http_test.go
//! - github.com/grafana/mimir/pkg/usagetracker/partition_handler_test.go

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use mimir_storage::bucket::BucketClient;
use mimir_usagetracker::config::Config;
use mimir_usagetracker::debug_http::{
    render_partition_page, render_partitions_page, PartitionPageContents, PartitionsPageContents,
};
use mimir_usagetracker::partition_handler::{KafkaRecord, PartitionBroker, PartitionHandler};
use mimir_usagetracker::tenantshard::{self, Factory};
use mimir_usagetracker::tracker_store::{Events, Limiter, TrackerStore};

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

fn factory() -> Factory {
    Factory::new(
        tenantshard::DEFAULT_IMPL_VERSION,
        tenantshard::DEFAULT_NUM_SHARDS,
    )
    .unwrap()
}

#[derive(Default)]
struct FakeBroker {
    events: Mutex<Vec<KafkaRecord>>,
    snapshots: Mutex<Vec<KafkaRecord>>,
    next_offset: AtomicI64,
    snapshot_next_offset: AtomicI64,
}

impl FakeBroker {
    fn events_of_type(&self, event_type: &str) -> Vec<KafkaRecord> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|r| {
                r.headers
                    .iter()
                    .any(|(k, v)| k == "event_type" && v == event_type.as_bytes())
            })
            .cloned()
            .collect()
    }
}

#[async_trait]
impl PartitionBroker for FakeBroker {
    async fn produce(
        &self,
        partition: i32,
        headers: Vec<(String, Vec<u8>)>,
        value: Vec<u8>,
    ) -> Result<i64, String> {
        if partition < 0 {
            let offset = self.snapshot_next_offset.fetch_add(1, Ordering::SeqCst);
            self.snapshots.lock().unwrap().push(KafkaRecord {
                offset,
                timestamp_ms: 0,
                headers,
                value,
            });
            return Ok(offset);
        }
        let offset = self.next_offset.fetch_add(1, Ordering::SeqCst);
        self.events.lock().unwrap().push(KafkaRecord {
            offset,
            timestamp_ms: 0,
            headers,
            value,
        });
        Ok(offset)
    }

    async fn end_offset(&self, _partition: i32) -> Result<i64, String> {
        Ok(self.next_offset.load(Ordering::SeqCst))
    }

    async fn first_offset_after(&self, _partition: i32, _millis: i64) -> Result<i64, String> {
        Ok(0)
    }

    async fn fetch(
        &self,
        _partition: i32,
        offset: i64,
        _max_records: usize,
        _max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>, String> {
        let events = self.events.lock().unwrap();
        Ok(events
            .iter()
            .filter(|r| r.offset >= offset)
            .cloned()
            .collect())
    }

    async fn snapshots_end_offset(&self, _partition: i32) -> Result<i64, String> {
        Ok(self.snapshot_next_offset.load(Ordering::SeqCst))
    }

    async fn snapshots_first_offset_after(
        &self,
        _partition: i32,
        _millis: i64,
    ) -> Result<i64, String> {
        Ok(0)
    }

    async fn snapshots_fetch(
        &self,
        _partition: i32,
        offset: i64,
        _max_records: usize,
        _max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>, String> {
        let snapshots = self.snapshots.lock().unwrap();
        Ok(snapshots
            .iter()
            .filter(|r| r.offset >= offset)
            .cloned()
            .collect())
    }

    async fn close(&self) {}
}

fn handler(broker: Arc<FakeBroker>, bucket: Arc<BucketClient>) -> Arc<PartitionHandler> {
    handler_with(broker, bucket, HashMap::new(), |_| {})
}

fn handler_with(
    broker: Arc<FakeBroker>,
    bucket: Arc<BucketClient>,
    limits: HashMap<String, u64>,
    configure: impl FnOnce(&mut Config),
) -> Arc<PartitionHandler> {
    let mut cfg = Config {
        idle_timeout: Duration::from_secs(20 * 60),
        ..Config::default()
    };
    cfg.created_series_events_batch_ttl = Duration::from_millis(50);
    cfg.num_shards = tenantshard::DEFAULT_NUM_SHARDS as i64;
    configure(&mut cfg);
    PartitionHandler::new(
        0,
        Arc::new(cfg),
        broker,
        bucket,
        Arc::new(LimiterMock(limits)),
        factory(),
        "usage-tracker-zone-a-0".to_string(),
        None,
    )
}

async fn track(handler: &Arc<PartitionHandler>, user: &str, hashes: &[u64]) -> Vec<u64> {
    handler
        .store()
        .track_series(user, &mut hashes.to_vec(), SystemTime::now())
        .unwrap()
}

// Upstream: pkg/usagetracker/debug_http_test.go::TestTrackerStore_ShardStats
#[test]
fn test_tracker_store_shard_stats() {
    let store = TrackerStore::new(
        Duration::from_secs(20 * 60),
        85,
        Arc::new(LimiterMock(HashMap::from([
            ("user-a".to_string(), 100),
            ("user-b".to_string(), 100),
        ]))),
        Arc::new(NoopEvents),
        false,
        Duration::ZERO,
        factory(),
    );
    let now = UNIX_EPOCH + Duration::from_secs(1577840523);
    let mut s = vec![1, 2, 3, 4, 5];
    store.track_series("user-b", &mut s, now).unwrap();
    let mut s = vec![10, 20, 30];
    store.track_series("user-a", &mut s, now).unwrap();
    let rows = store.shard_stats();
    assert_eq!(2 * tenantshard::DEFAULT_NUM_SHARDS as usize, rows.len());
    assert!(rows.windows(2).all(|w| {
        w[0].tenant < w[1].tenant || (w[0].tenant == w[1].tenant && w[0].shard <= w[1].shard)
    }));
    let mut resident = BTreeMap::new();
    for r in &rows {
        *resident.entry(r.tenant.clone()).or_insert(0u32) += r.stats.resident;
        assert!(r.stats.limit >= r.stats.resident);
    }
    for (tenant, count) in store.series_counts_for_tests() {
        assert_eq!(count as u32, resident[&tenant], "tenant {tenant}");
    }
}

// Upstream: pkg/usagetracker/debug_http_test.go::TestUsageTrackerPartitionTemplates
#[test]
fn test_usage_tracker_partition_templates() {
    let out = render_partitions_page(&PartitionsPageContents {
        now: SystemTime::now(),
        static_root: "../static/".to_string(),
        instance_id: "usage-tracker-zone-a-0".to_string(),
        partitions: vec![0, 3, 7],
    });
    assert!(out.contains(r#"href="partitions/3""#), "{out}");
    assert!(out.contains("../static/bootstrap-5.1.3.min.css"));
    assert!(out.contains("usage-tracker-zone-a-0"));

    let out = render_partition_page(&PartitionPageContents {
        now: SystemTime::now(),
        static_root: "../../static/".to_string(),
        instance_id: "usage-tracker-zone-a-0".to_string(),
        partition: 7,
        tenant: String::new(),
        shards: vec![mimir_usagetracker::tracker_store::ShardStats {
            tenant: "user-a".to_string(),
            shard: 0,
            stats: tenantshard::Stats {
                resident: 12,
                spilled: 1,
                limit: 32,
                length: 8,
                rehashes: 2,
            },
        }],
    });
    assert!(out.contains("Partition 7"));
    assert!(out.contains("usage-tracker-zone-a-0"));
    assert!(out.contains("user-a"));
    assert!(out.contains("Rehashes"));
    assert!(out.contains("../../static/bootstrap-5.1.3.min.css"));
    assert!(out.contains(r#"class="sortable""#));
    assert!(out.contains(r#"data-col="6""#));
    assert!(out.contains(r#"href="?tenant=user-a""#));
    assert!(out.contains(r#"id="filter""#));
    assert!(!out.contains("Show all tenants"));

    let out = render_partition_page(&PartitionPageContents {
        now: SystemTime::now(),
        static_root: "../../static/".to_string(),
        instance_id: "usage-tracker-zone-a-0".to_string(),
        partition: 7,
        tenant: "user-a".to_string(),
        shards: vec![mimir_usagetracker::tracker_store::ShardStats {
            tenant: "user-a".to_string(),
            shard: 0,
            stats: tenantshard::Stats {
                resident: 12,
                spilled: 1,
                limit: 32,
                length: 8,
                rehashes: 2,
            },
        }],
    });
    assert!(out.contains("Show all tenants"));
    assert!(!out.contains(r#"id="filter""#));
}

// Upstream: pkg/usagetracker/partition_handler_test.go::TestPartitionHandler
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_partition_handler() {
    // Track series, publish events, and reload them in a new handler.
    let broker = Arc::new(FakeBroker::default());
    let bucket = Arc::new(BucketClient::new_in_memory("snapshots"));
    let h = handler_with(
        broker.clone(),
        bucket.clone(),
        HashMap::from([("tenant-1".to_string(), 4)]),
        |_| {},
    );
    h.start_and_await_running().await.unwrap();
    assert!(h.store().series_counts_for_tests().is_empty());
    assert_eq!(vec![3], track(&h, "tenant-1", &[1, 2, 3]).await);
    assert_eq!(
        BTreeMap::from([("tenant-1".to_string(), 2)]),
        h.store().series_counts_for_tests()
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    let events = broker.events_of_type("series_created");
    assert_eq!(1, events.len());
    h.stop_and_await_terminated().await;

    // A new handler consumes the previously published events.
    let h2 = handler(broker.clone(), bucket.clone());
    h2.start_and_await_running().await.unwrap();
    assert_eq!(
        BTreeMap::from([("tenant-1".to_string(), 2)]),
        h2.store().series_counts_for_tests()
    );
    h2.stop_and_await_terminated().await;

    // Snapshots are published and loaded by a new handler.
    let broker = Arc::new(FakeBroker::default());
    let bucket = Arc::new(BucketClient::new_in_memory("snapshots2"));
    let h = handler_with(broker.clone(), bucket.clone(), HashMap::new(), |_| {});
    h.start_and_await_running().await.unwrap();
    let shards = tenantshard::DEFAULT_NUM_SHARDS as u64;
    let series: Vec<u64> = (0..shards).collect();
    assert!(track(&h, "tenant-1", &series).await.is_empty());
    h.publish_snapshot().await.unwrap();
    h.stop_and_await_terminated().await;
    let snapshot_files = bucket.list_all("").await.unwrap();
    assert_eq!(1, snapshot_files.len());

    let h2 = handler(broker.clone(), bucket.clone());
    h2.start_and_await_running().await.unwrap();
    assert_eq!(
        BTreeMap::from([("tenant-1".to_string(), shards)]),
        h2.store().series_counts_for_tests()
    );
    h2.stop_and_await_terminated().await;
}

// Go emits a real closing script tag; a literal \/script escape breaks the page markup.
#[test]
fn test_usage_tracker_pages_close_script_tags() {
    let partitions = render_partitions_page(&PartitionsPageContents {
        now: SystemTime::now(),
        static_root: "../static/".to_string(),
        instance_id: "usage-tracker-zone-a-0".to_string(),
        partitions: vec![0],
    });
    let partition = render_partition_page(&PartitionPageContents {
        now: SystemTime::now(),
        static_root: "../../static/".to_string(),
        instance_id: "usage-tracker-zone-a-0".to_string(),
        partition: 0,
        tenant: String::new(),
        shards: Vec::new(),
    });
    for (page, scripts) in [(partitions, 1), (partition, 2)] {
        assert!(!page.contains("<\\/script>"), "{page}");
        let opened = page.matches("<script").count();
        assert_eq!(scripts, opened, "bootstrap (and inline) script expected: {page}");
        assert_eq!(
            opened,
            page.matches("</script>").count(),
            "every script tag must be closed: {page}"
        );
    }
}
