//! Regression tests for the usage-tracker partition handler startup and run loops.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/partition_handler.go behavior

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use mimir_config::{BackoffConfig, GoDuration};
use mimir_storage::bucket::BucketClient;
use mimir_usagetracker::config::Config;
use mimir_usagetracker::partition_handler::{KafkaRecord, PartitionBroker, PartitionHandler};
use mimir_usagetracker::tenantshard::{self, Factory};
use mimir_usagetracker::tracker_store::Limiter;
use mimir_usagetracker::usagetrackerpb::{SeriesCreatedEvent, SnapshotEvent};
use prost::Message;

struct NoLimits;
impl Limiter for NoLimits {
    fn local_series_limit(&self, _user_id: &str) -> u64 {
        0
    }
    fn zones_count(&self) -> u64 {
        2
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

struct MockBroker {
    events: Mutex<Vec<KafkaRecord>>,
    snapshots: Mutex<Vec<KafkaRecord>>,
    events_first_after: AtomicI64,
    snapshots_first_after: AtomicI64,
    fetch_delay: Duration,
    fetch_calls: AtomicUsize,
    fetch_offsets: Mutex<Vec<i64>>,
}

impl MockBroker {
    fn new(fetch_delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
            snapshots: Mutex::new(Vec::new()),
            events_first_after: AtomicI64::new(0),
            snapshots_first_after: AtomicI64::new(0),
            fetch_delay,
            fetch_calls: AtomicUsize::new(0),
            fetch_offsets: Mutex::new(Vec::new()),
        })
    }

    fn push_event(&self, headers: Vec<(String, Vec<u8>)>, value: Vec<u8>) {
        let mut events = self.events.lock().unwrap();
        let offset = events.len() as i64;
        events.push(KafkaRecord {
            offset,
            timestamp_ms: now_ms(),
            headers,
            value,
        });
    }

    fn push_snapshot_record(&self, value: Vec<u8>) {
        let mut snapshots = self.snapshots.lock().unwrap();
        let offset = snapshots.len() as i64;
        snapshots.push(KafkaRecord {
            offset,
            timestamp_ms: now_ms(),
            headers: Vec::new(),
            value,
        });
    }
}

#[async_trait]
impl PartitionBroker for MockBroker {
    async fn produce(
        &self,
        partition: i32,
        headers: Vec<(String, Vec<u8>)>,
        value: Vec<u8>,
    ) -> Result<i64, String> {
        if partition < 0 {
            self.push_snapshot_record(value);
            return Ok(self.snapshots.lock().unwrap().len() as i64 - 1);
        }
        self.push_event(headers, value);
        Ok(self.events.lock().unwrap().len() as i64 - 1)
    }

    async fn end_offset(&self, _partition: i32) -> Result<i64, String> {
        Ok(self.events.lock().unwrap().len() as i64)
    }

    async fn first_offset_after(&self, _partition: i32, _millis: i64) -> Result<i64, String> {
        Ok(self.events_first_after.load(Ordering::SeqCst))
    }

    async fn fetch(
        &self,
        _partition: i32,
        offset: i64,
        _max_records: usize,
        _max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>, String> {
        self.fetch_calls.fetch_add(1, Ordering::SeqCst);
        self.fetch_offsets.lock().unwrap().push(offset);
        if !self.fetch_delay.is_zero() {
            tokio::time::sleep(self.fetch_delay).await;
        }
        Ok(self
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.offset >= offset)
            .cloned()
            .collect())
    }

    async fn snapshots_end_offset(&self, _partition: i32) -> Result<i64, String> {
        Ok(self.snapshots.lock().unwrap().len() as i64)
    }

    async fn snapshots_first_offset_after(
        &self,
        _partition: i32,
        _millis: i64,
    ) -> Result<i64, String> {
        Ok(self.snapshots_first_after.load(Ordering::SeqCst))
    }

    async fn snapshots_fetch(
        &self,
        _partition: i32,
        offset: i64,
        _max_records: usize,
        _max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>, String> {
        Ok(self
            .snapshots
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.offset >= offset)
            .cloned()
            .collect())
    }

    async fn close(&self) {}
}

fn new_handler(
    broker: Arc<MockBroker>,
    bucket: Arc<BucketClient>,
    instance_id: &str,
    configure: impl FnOnce(&mut Config),
) -> Arc<PartitionHandler> {
    let mut cfg = Config {
        idle_timeout: Duration::from_secs(20 * 60),
        ..Config::default()
    };
    cfg.created_series_events_batch_ttl = Duration::from_millis(20);
    cfg.num_shards = i64::from(tenantshard::DEFAULT_NUM_SHARDS);
    cfg.snapshots_load_backoff = BackoffConfig {
        min_period: GoDuration::from_millis(1),
        max_period: GoDuration::from_millis(2),
        max_retries: 3,
    };
    configure(&mut cfg);
    PartitionHandler::new(
        0,
        Arc::new(cfg),
        broker,
        bucket,
        Arc::new(NoLimits),
        Factory::new(
            tenantshard::DEFAULT_IMPL_VERSION,
            tenantshard::DEFAULT_NUM_SHARDS,
        )
        .unwrap(),
        instance_id.to_string(),
        None,
    )
}

fn header(name: &str, value: &str) -> (String, Vec<u8>) {
    (name.to_string(), value.as_bytes().to_vec())
}

fn series_created_event(user: &str, hashes: &[u64]) -> Vec<u8> {
    SeriesCreatedEvent {
        user_id: user.to_string(),
        timestamp: now_ms() / 1000,
        series_hashes: hashes.to_vec(),
    }
    .encode_to_vec()
}

struct Snapshot {
    record: Vec<u8>,
    filename: String,
    file: Vec<u8>,
}

async fn make_snapshot(bucket: &Arc<BucketClient>, user: &str, hashes: &[u64]) -> Snapshot {
    let before = bucket.list_all("").await.unwrap();
    let broker = MockBroker::new(Duration::ZERO);
    let h = new_handler(broker.clone(), bucket.clone(), "usage-tracker-zone-c-0", |_| {});
    h.store()
        .track_series(user, &mut hashes.to_vec(), SystemTime::now())
        .unwrap();
    h.publish_snapshot().await.unwrap();
    let after = bucket.list_all("").await.unwrap();
    let filename = after.into_iter().find(|n| !before.contains(n)).unwrap();
    let file = bucket.download(&filename).await.unwrap().to_vec();
    let record = broker.snapshots.lock().unwrap()[0].value.clone();
    Snapshot {
        record,
        filename,
        file,
    }
}

async fn stop(h: &Arc<PartitionHandler>) {
    tokio::time::timeout(Duration::from_secs(5), h.stop_and_await_terminated())
        .await
        .expect("handler did not stop in time");
}

async fn wait_for(
    h: &Arc<PartitionHandler>,
    want: &BTreeMap<String, u64>,
) -> BTreeMap<String, u64> {
    let mut got = h.store().series_counts_for_tests();
    for _ in 0..300 {
        if got == *want {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        got = h.store().series_counts_for_tests();
    }
    got
}

// P0-3 and P1-9: a slow Kafka fetch must not starve or be cancelled by the other loops, and
// snapshot events consumed live must reach the snapshot loader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_run_loops_consume_events_and_snapshots_with_slow_broker() {
    let broker = MockBroker::new(Duration::from_millis(50));
    let bucket = Arc::new(BucketClient::new_in_memory("snapshots"));
    let consumer = new_handler(broker.clone(), bucket.clone(), "usage-tracker-zone-b-0", |_| {});
    let producer = new_handler(broker.clone(), bucket.clone(), "usage-tracker-zone-a-0", |_| {});
    consumer.start_and_await_running().await.unwrap();
    producer.start_and_await_running().await.unwrap();

    let snapshot_hashes: Vec<u64> = (100..110).collect();
    let snap = make_snapshot(&bucket, "snap-tenant", &snapshot_hashes).await;

    let mut tracked = 0u64;
    for round in 0..10u64 {
        let hashes: Vec<u64> = (round * 5..round * 5 + 5).collect();
        producer
            .store()
            .track_series("tenant-1", &mut hashes.clone(), SystemTime::now())
            .unwrap();
        tracked += 5;
        if round == 2 {
            broker.push_event(
                vec![
                    header("event_type", "snapshot"),
                    header("instance", "usage-tracker-zone-c-0"),
                ],
                SnapshotEvent {
                    timestamp: now_ms(),
                    filename: snap.filename.clone(),
                }
                .encode_to_vec(),
            );
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let want = BTreeMap::from([
        ("tenant-1".to_string(), tracked),
        ("snap-tenant".to_string(), 10),
    ]);
    assert_eq!(want, wait_for(&consumer, &want).await);
    assert!(broker.fetch_calls.load(Ordering::SeqCst) > 0);

    stop(&consumer).await;
    stop(&producer).await;
}

// P1-5: a single snapshot record at offset 0 must be loaded at startup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_loads_single_snapshot_at_offset_zero() {
    let bucket = Arc::new(BucketClient::new_in_memory("snapshots"));
    let snap = make_snapshot(&bucket, "tenant-1", &[1, 2, 3, 4, 5]).await;
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_snapshot_record(snap.record.clone());
    broker.snapshots_first_after.store(0, Ordering::SeqCst);

    let h = new_handler(broker, bucket, "usage-tracker-zone-a-0", |_| {});
    h.start_and_await_running().await.unwrap();
    assert_eq!(
        BTreeMap::from([("tenant-1".to_string(), 5)]),
        h.store().series_counts_for_tests()
    );
    stop(&h).await;
}

// P1-6: no record at or after the idle timeout must start cleanly at the end offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_without_events_in_idle_window() {
    for first_after in [-1i64, 1] {
        let broker = MockBroker::new(Duration::ZERO);
        broker.push_event(
            vec![
                header("event_type", "series_created"),
                header("instance", "usage-tracker-zone-b-0"),
            ],
            series_created_event("tenant-old", &[1, 2]),
        );
        broker.events_first_after.store(first_after, Ordering::SeqCst);
        let bucket = Arc::new(BucketClient::new_in_memory("snapshots"));
        let h = new_handler(broker.clone(), bucket, "usage-tracker-zone-a-0", |_| {});
        h.start_and_await_running().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(h.store().series_counts_for_tests().is_empty());
        let offsets = broker.fetch_offsets.lock().unwrap().clone();
        assert!(
            offsets.iter().all(|o| *o >= 1),
            "first_after={first_after} fetched offsets {offsets:?}"
        );
        stop(&h).await;
    }
}

// P1-7: a missing snapshot file is retried and then fails startup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_fails_when_snapshot_file_is_missing() {
    let source_bucket = Arc::new(BucketClient::new_in_memory("source"));
    let snap = make_snapshot(&source_bucket, "tenant-1", &[1, 2, 3]).await;
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_snapshot_record(snap.record.clone());
    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker, bucket, "usage-tracker-zone-a-0", |_| {});
    let err = h.start_and_await_running().await.unwrap_err();
    assert!(err.contains("failed to get snapshot file"), "{err}");
    assert!(err.contains("3 retries"), "{err}");
}

// P1-7: a download that recovers within the retry budget succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_retries_snapshot_download() {
    let source_bucket = Arc::new(BucketClient::new_in_memory("source"));
    let snap = make_snapshot(&source_bucket, "tenant-1", &[1, 2, 3]).await;
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_snapshot_record(snap.record.clone());
    let bucket = Arc::new(BucketClient::new_in_memory("late"));
    let h = new_handler(broker, bucket.clone(), "usage-tracker-zone-a-0", |cfg| {
        cfg.snapshots_load_backoff = BackoffConfig {
            min_period: GoDuration::from_millis(20),
            max_period: GoDuration::from_millis(20),
            max_retries: 50,
        };
    });
    let upload = {
        let bucket = bucket.clone();
        let filename = snap.filename.clone();
        let file = snap.file.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            bucket.upload(&filename, file).await.unwrap();
        })
    };
    h.start_and_await_running().await.unwrap();
    upload.await.unwrap();
    assert_eq!(
        BTreeMap::from([("tenant-1".to_string(), 3)]),
        h.store().series_counts_for_tests()
    );
    stop(&h).await;
}

// P1-7: a corrupt snapshot file fails startup instead of being silently skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_fails_on_corrupt_snapshot_file() {
    let source_bucket = Arc::new(BucketClient::new_in_memory("source"));
    let snap = make_snapshot(&source_bucket, "tenant-1", &[1, 2, 3]).await;
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_snapshot_record(snap.record.clone());
    let bucket = Arc::new(BucketClient::new_in_memory("corrupt"));
    bucket
        .upload(&snap.filename, vec![0x0a, 0xff, 0xff, 0xff, 0xff, 0x0f])
        .await
        .unwrap();
    let h = new_handler(broker, bucket, "usage-tracker-zone-a-0", |_| {});
    let err = h.start_and_await_running().await.unwrap_err();
    assert!(err.contains("failed to unmarshal snapshot file"), "{err}");
}

// P1-8: skipping snapshot loading must still position the event consumer and load the idle window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_skip_snapshot_loading_still_loads_events() {
    let source_bucket = Arc::new(BucketClient::new_in_memory("source"));
    let snap = make_snapshot(&source_bucket, "tenant-s", &[1, 2, 3]).await;
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_snapshot_record(snap.record.clone());
    let other = |kind: &str| {
        vec![
            header("event_type", kind),
            header("instance", "usage-tracker-zone-b-0"),
        ]
    };
    broker.push_event(other("series_created"), series_created_event("user-a", &[1, 2, 3]));
    broker.push_event(other("series_created"), series_created_event("user-b", &[10, 20]));
    broker.push_event(
        other("snapshot"),
        SnapshotEvent {
            timestamp: now_ms(),
            filename: snap.filename.clone(),
        }
        .encode_to_vec(),
    );
    broker.events_first_after.store(1, Ordering::SeqCst);

    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker.clone(), bucket, "usage-tracker-zone-a-0", |cfg| {
        cfg.skip_snapshot_loading_at_startup = true;
    });
    h.start_and_await_running().await.unwrap();
    assert_eq!(
        BTreeMap::from([("user-b".to_string(), 2)]),
        h.store().series_counts_for_tests()
    );
    let offsets = broker.fetch_offsets.lock().unwrap().clone();
    assert!(offsets.iter().all(|o| *o >= 1), "fetched offsets {offsets:?}");
    stop(&h).await;
}
