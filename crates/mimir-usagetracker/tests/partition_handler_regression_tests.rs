//! Regression tests for the usage-tracker partition handler startup and run loops.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/partition_handler.go behavior

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use mimir_config::{BackoffConfig, GoDuration};
use mimir_storage::bucket::BucketClient;
use mimir_usagetracker::config::Config;
use mimir_usagetracker::partition_handler::{
    FetchBatch, KafkaRecord, PartitionBroker, PartitionHandler,
};
use mimir_usagetracker::tenantshard::{self, Factory};
use mimir_usagetracker::tracker_store::Limiter;
use mimir_usagetracker::usagetrackerpb::{SeriesCreatedEvent, SnapshotEvent, SnapshotRecord};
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
    events_base: AtomicI64,
    fetch_closed: AtomicBool,
    fetch_hang: AtomicBool,
    empty_polls: AtomicUsize,
    produce_stall: AtomicBool,
    produce_delay_ms: AtomicI64,
    produce_calls: AtomicUsize,
}

const CONTROL_HEADER: &str = "__control";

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
            events_base: AtomicI64::new(0),
            fetch_closed: AtomicBool::new(false),
            fetch_hang: AtomicBool::new(false),
            empty_polls: AtomicUsize::new(0),
            produce_stall: AtomicBool::new(false),
            produce_delay_ms: AtomicI64::new(0),
            produce_calls: AtomicUsize::new(0),
        })
    }

    fn push_event(&self, headers: Vec<(String, Vec<u8>)>, value: Vec<u8>) {
        let mut events = self.events.lock().unwrap();
        let offset = self.events_base.load(Ordering::SeqCst) + events.len() as i64;
        events.push(KafkaRecord {
            offset,
            timestamp_ms: now_ms(),
            headers,
            value,
        });
    }

    /// An offset that exists in the log but decodes to no record, like a transaction control batch.
    fn push_control(&self) {
        self.push_event(vec![header(CONTROL_HEADER, "1")], Vec::new());
    }

    fn events_len(&self) -> usize {
        self.events.lock().unwrap().len()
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
        self.produce_calls.fetch_add(1, Ordering::SeqCst);
        if self.produce_stall.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let delay = self.produce_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay as u64)).await;
        }
        if partition < 0 {
            self.push_snapshot_record(value);
            return Ok(self.snapshots.lock().unwrap().len() as i64 - 1);
        }
        self.push_event(headers, value);
        Ok(self.events_base.load(Ordering::SeqCst) + self.events_len() as i64 - 1)
    }

    async fn end_offset(&self, _partition: i32) -> Result<i64, String> {
        Ok(self.events_base.load(Ordering::SeqCst) + self.events_len() as i64)
    }

    async fn events_start_offset(&self, _partition: i32) -> Result<i64, String> {
        Ok(self.events_base.load(Ordering::SeqCst))
    }

    async fn first_offset_after(&self, _partition: i32, _millis: i64) -> Result<i64, String> {
        Ok(self.events_first_after.load(Ordering::SeqCst))
    }

    async fn fetch(
        &self,
        partition: i32,
        offset: i64,
        max_records: usize,
        max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>, String> {
        Ok(self
            .fetch_batch(partition, offset, max_records, max_wait)
            .await?
            .records)
    }

    async fn fetch_batch(
        &self,
        _partition: i32,
        offset: i64,
        _max_records: usize,
        _max_wait: Duration,
    ) -> Result<FetchBatch, String> {
        self.fetch_calls.fetch_add(1, Ordering::SeqCst);
        self.fetch_offsets.lock().unwrap().push(offset);
        if !self.fetch_delay.is_zero() {
            tokio::time::sleep(self.fetch_delay).await;
        }
        if self.fetch_hang.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let empty = FetchBatch {
            records: Vec::new(),
            next_offset: offset,
        };
        if self.fetch_closed.load(Ordering::SeqCst) {
            return Ok(empty);
        }
        let remaining_empty_polls = self.empty_polls.load(Ordering::SeqCst);
        if remaining_empty_polls > 0 {
            self.empty_polls
                .store(remaining_empty_polls - 1, Ordering::SeqCst);
            return Ok(empty);
        }
        if offset < self.events_base.load(Ordering::SeqCst) {
            return Err(format!("OFFSET_OUT_OF_RANGE: offset {offset} is below the log start"));
        }
        let mut records = Vec::new();
        let mut next_offset = offset;
        for r in self
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.offset >= offset)
        {
            if r.headers.iter().any(|(k, _)| k == CONTROL_HEADER) {
                if records.is_empty() {
                    next_offset = r.offset + 1;
                }
                break;
            }
            next_offset = r.offset + 1;
            records.push(r.clone());
        }
        Ok(FetchBatch {
            records,
            next_offset,
        })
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
    new_handler_with_registry(broker, bucket, instance_id, None, configure)
}

fn new_handler_with_registry(
    broker: Arc<MockBroker>,
    bucket: Arc<BucketClient>,
    instance_id: &str,
    registry: Option<Arc<prometheus::Registry>>,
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
        registry,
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

    let h = new_handler(broker.clone(), source_bucket, "usage-tracker-zone-a-0", |cfg| {
        cfg.skip_snapshot_loading_at_startup = true;
    });
    h.start_and_await_running().await.unwrap();
    assert_eq!(
        BTreeMap::from([("user-b".to_string(), 2)]),
        h.store().series_counts_for_tests(),
        "the readable snapshot event at or below the startup watermark must be skipped"
    );
    let offsets = broker.fetch_offsets.lock().unwrap().clone();
    assert!(offsets.iter().all(|o| *o >= 1), "fetched offsets {offsets:?}");

    broker.push_event(
        other("snapshot"),
        SnapshotEvent {
            timestamp: now_ms(),
            filename: snap.filename.clone(),
        }
        .encode_to_vec(),
    );
    let want = BTreeMap::from([("user-b".to_string(), 2), ("tenant-s".to_string(), 3)]);
    assert_eq!(want, wait_for(&h, &want).await);
    stop(&h).await;
}

async fn start_expect_err(h: &Arc<PartitionHandler>) -> String {
    tokio::time::timeout(Duration::from_secs(10), h.start_and_await_running())
        .await
        .expect("startup did not finish in time")
        .unwrap_err()
}

async fn start_expect_ok(h: &Arc<PartitionHandler>) {
    tokio::time::timeout(Duration::from_secs(10), h.start_and_await_running())
        .await
        .expect("startup did not finish in time")
        .unwrap();
}

fn peer(kind: &str) -> Vec<(String, Vec<u8>)> {
    vec![
        header("event_type", kind),
        header("instance", "usage-tracker-zone-b-0"),
    ]
}

fn snapshot_event(filename: &str) -> Vec<u8> {
    SnapshotEvent {
        timestamp: now_ms(),
        filename: filename.to_string(),
    }
    .encode_to_vec()
}

// F18: a shard snapshot event that cannot be loaded during startup replay fails startup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_replay_fails_on_unloadable_snapshot_event() {
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_event(peer("series_created"), series_created_event("user-a", &[1]));
    broker.push_event(peer("snapshot"), snapshot_event("missing-snapshot-file"));
    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker, bucket, "usage-tracker-zone-a-0", |_| {});
    let err = start_expect_err(&h).await;
    assert!(
        err.contains("failed to load shard snapshot event at offset 1"),
        "{err}"
    );
    assert!(err.contains("failed to get snapshot file"), "{err}");
}

// F18: the same event loads when its file is readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_replay_loads_snapshot_event() {
    let bucket = Arc::new(BucketClient::new_in_memory("snapshots"));
    let snap = make_snapshot(&bucket, "tenant-1", &[1, 2, 3]).await;
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_event(peer("series_created"), series_created_event("user-a", &[9]));
    broker.push_event(peer("snapshot"), snapshot_event(&snap.filename));
    let h = new_handler(broker, bucket, "usage-tracker-zone-a-0", |_| {});
    start_expect_ok(&h).await;
    assert_eq!(
        BTreeMap::from([("tenant-1".to_string(), 3), ("user-a".to_string(), 1)]),
        h.store().series_counts_for_tests()
    );
    stop(&h).await;
}

// F20: the startup deadline covers bucket downloads that would otherwise retry forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_deadline_interrupts_endless_snapshot_download_retries() {
    let source_bucket = Arc::new(BucketClient::new_in_memory("source"));
    let snap = make_snapshot(&source_bucket, "tenant-1", &[1, 2, 3]).await;
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_snapshot_record(snap.record.clone());
    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker, bucket, "usage-tracker-zone-a-0", |cfg| {
        cfg.idle_timeout = Duration::from_secs(1);
        cfg.snapshots_load_backoff.max_retries = 0;
    });
    start_expect_ok(&h).await;
    assert!(h.store().series_counts_for_tests().is_empty());
    stop(&h).await;
}

// F20: the startup deadline covers a broker fetch that never answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_deadline_interrupts_hung_event_fetch() {
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_event(peer("series_created"), series_created_event("user-a", &[1]));
    broker.fetch_hang.store(true, Ordering::SeqCst);
    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker, bucket, "usage-tracker-zone-a-0", |cfg| {
        cfg.idle_timeout = Duration::from_secs(1);
    });
    start_expect_ok(&h).await;
    stop(&h).await;
}

// F20: only the deadline is tolerated; an error whose text mentions it still fails startup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_error_mentioning_timeout_text_still_fails() {
    let broker = MockBroker::new(Duration::ZERO);
    let record = SnapshotRecord {
        timestamp: now_ms(),
        filenames: vec!["snapshot loading took longer than data range it covers".to_string()],
        last_event_offset_published_before_snapshot: 0,
        last_snapshot_event_offset: 0,
    };
    broker.push_snapshot_record(record.encode_to_vec());
    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker, bucket, "usage-tracker-zone-a-0", |_| {});
    let err = start_expect_err(&h).await;
    assert!(err.contains("failed to get snapshot file"), "{err}");
}

// F21/F17: the snapshot record carries the last published event offset exactly like Go, so the
// snapshot waits until the consumer applied every event up to it instead of checkpointing past an
// unapplied peer event.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_snapshot_waits_for_unconsumed_peer_events_before_checkpointing_published_offset() {
    let broker = MockBroker::new(Duration::ZERO);
    let bucket = Arc::new(BucketClient::new_in_memory("snapshots"));
    broker.fetch_closed.store(true, Ordering::SeqCst);
    let a = new_handler(broker.clone(), bucket.clone(), "usage-tracker-zone-a-0", |_| {});
    start_expect_ok(&a).await;
    broker.push_event(peer("series_created"), series_created_event("peer-tenant", &[1, 2, 3]));
    a.store()
        .track_series("own-tenant", &mut [10, 11], SystemTime::now())
        .unwrap();
    for _ in 0..250 {
        if broker.events_len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(2, broker.events_len(), "own event must be published at offset 1");

    let snapshotting = {
        let a = Arc::clone(&a);
        tokio::spawn(async move { a.publish_snapshot().await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !snapshotting.is_finished(),
        "the snapshot must wait for the peer event at offset 0 to be applied"
    );
    assert!(broker.snapshots.lock().unwrap().is_empty());

    broker.fetch_closed.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), snapshotting)
        .await
        .expect("snapshot did not resume once the consumer caught up")
        .unwrap()
        .unwrap();
    stop(&a).await;

    let record =
        SnapshotRecord::decode(broker.snapshots.lock().unwrap()[0].value.as_slice()).unwrap();
    assert_eq!(
        1, record.last_event_offset_published_before_snapshot,
        "the record carries the published offset, and only after every event up to it was applied"
    );

    let b = new_handler(broker.clone(), bucket, "usage-tracker-zone-c-0", |_| {});
    start_expect_ok(&b).await;
    assert_eq!(
        BTreeMap::from([
            ("own-tenant".to_string(), 2),
            ("peer-tenant".to_string(), 3)
        ]),
        b.store().series_counts_for_tests()
    );
    stop(&b).await;
}

// F20: a positive local producer offset is persisted exactly, also when a later peer event was
// applied after it, and a restoring instance resumes from it without losing either side.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_snapshot_checkpoint_is_exact_positive_published_offset_after_later_peer_event() {
    let broker = MockBroker::new(Duration::ZERO);
    let bucket = Arc::new(BucketClient::new_in_memory("snapshots"));
    let a = new_handler(broker.clone(), bucket.clone(), "usage-tracker-zone-a-0", |_| {});
    start_expect_ok(&a).await;
    broker.push_event(peer("series_created"), series_created_event("peer-tenant", &[1, 2]));
    a.store()
        .track_series("own-tenant", &mut [10, 11], SystemTime::now())
        .unwrap();
    for _ in 0..250 {
        if broker.events_len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(2, broker.events_len(), "own event must be published at offset 1");
    broker.push_event(peer("series_created"), series_created_event("peer-tenant", &[3]));
    let want = BTreeMap::from([("own-tenant".to_string(), 2), ("peer-tenant".to_string(), 3)]);
    assert_eq!(want, wait_for(&a, &want).await);

    a.publish_snapshot().await.unwrap();
    stop(&a).await;
    let record =
        SnapshotRecord::decode(broker.snapshots.lock().unwrap()[0].value.as_slice()).unwrap();
    assert_eq!(1, record.last_event_offset_published_before_snapshot);

    let b = new_handler(broker.clone(), bucket, "usage-tracker-zone-c-0", |_| {});
    start_expect_ok(&b).await;
    assert_eq!(want, b.store().series_counts_for_tests());
    stop(&b).await;
}

// Go stores lastPublishedEventOffset (the last series-created event this instance published), not the
// consume cursor: with nothing published the snapshot record carries 0 even after peer events were consumed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_snapshot_checkpoint_is_last_published_event_offset() {
    let broker = MockBroker::new(Duration::ZERO);
    let bucket = Arc::new(BucketClient::new_in_memory("snapshots"));
    for i in 0..3u64 {
        broker.push_event(peer("series_created"), series_created_event("peer-tenant", &[i]));
    }
    broker.events_first_after.store(3, Ordering::SeqCst);
    let a = new_handler(broker.clone(), bucket, "usage-tracker-zone-a-0", |_| {});
    start_expect_ok(&a).await;
    broker.push_event(peer("series_created"), series_created_event("peer-tenant", &[100]));
    let want = BTreeMap::from([("peer-tenant".to_string(), 1)]);
    assert_eq!(want, wait_for(&a, &want).await);
    a.publish_snapshot().await.unwrap();
    let record =
        SnapshotRecord::decode(broker.snapshots.lock().unwrap()[0].value.as_slice()).unwrap();
    assert_eq!(0, record.last_event_offset_published_before_snapshot);
    stop(&a).await;
}

// F22: a replay cursor from a snapshot that retention has since passed is bounded by the log start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_replay_cursor_is_bounded_by_log_start() {
    let broker = MockBroker::new(Duration::ZERO);
    broker.events_base.store(200, Ordering::SeqCst);
    for i in 0..100u64 {
        broker.push_event(peer("series_created"), series_created_event("user-t", &[i]));
    }
    let record = SnapshotRecord {
        timestamp: now_ms(),
        filenames: Vec::new(),
        last_event_offset_published_before_snapshot: 10,
        last_snapshot_event_offset: 0,
    };
    broker.push_snapshot_record(record.encode_to_vec());
    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker.clone(), bucket, "usage-tracker-zone-a-0", |_| {});
    start_expect_ok(&h).await;
    assert_eq!(
        BTreeMap::from([("user-t".to_string(), 100)]),
        h.store().series_counts_for_tests()
    );
    let offsets = broker.fetch_offsets.lock().unwrap().clone();
    assert!(offsets.iter().all(|o| *o >= 200), "fetched offsets {offsets:?}");
    stop(&h).await;
}

// F23: startup replay advances over control-only batches instead of treating them as the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_replay_advances_over_control_only_batches() {
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_event(peer("series_created"), series_created_event("user-1", &[1, 2]));
    broker.push_control();
    broker.push_event(peer("series_created"), series_created_event("user-2", &[3]));
    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker, bucket, "usage-tracker-zone-a-0", |_| {});
    start_expect_ok(&h).await;
    assert_eq!(
        BTreeMap::from([("user-1".to_string(), 2), ("user-2".to_string(), 1)]),
        h.store().series_counts_for_tests()
    );
    stop(&h).await;
}

// F23: genuinely empty polls before catch-up are retried instead of ending the replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_replay_retries_empty_polls() {
    let broker = MockBroker::new(Duration::ZERO);
    broker.push_event(peer("series_created"), series_created_event("user-1", &[1, 2]));
    broker.empty_polls.store(3, Ordering::SeqCst);
    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker, bucket, "usage-tracker-zone-a-0", |_| {});
    start_expect_ok(&h).await;
    assert_eq!(
        BTreeMap::from([("user-1".to_string(), 2)]),
        h.store().series_counts_for_tests()
    );
    stop(&h).await;
}

async fn stop_within(h: &Arc<PartitionHandler>, limit: Duration) {
    tokio::time::timeout(limit, h.stop_and_await_terminated())
        .await
        .expect("handler did not stop in time");
}

// F17: a stalled produce must not hold shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_shutdown_does_not_wait_for_stalled_produce() {
    let broker = MockBroker::new(Duration::ZERO);
    broker.produce_stall.store(true, Ordering::SeqCst);
    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker.clone(), bucket, "usage-tracker-zone-a-0", |_| {});
    start_expect_ok(&h).await;
    h.store()
        .track_series("user-1", &mut [1, 2], SystemTime::now())
        .unwrap();
    for _ in 0..250 {
        if broker.produce_calls.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(1, broker.produce_calls.load(Ordering::SeqCst));
    stop_within(&h, Duration::from_secs(2)).await;
}

// F17: after cancellation the queued backlog is not published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_shutdown_does_not_drain_queued_events() {
    let broker = MockBroker::new(Duration::ZERO);
    broker.produce_delay_ms.store(300, Ordering::SeqCst);
    let bucket = Arc::new(BucketClient::new_in_memory("empty"));
    let h = new_handler(broker.clone(), bucket, "usage-tracker-zone-a-0", |_| {});
    start_expect_ok(&h).await;
    for i in 0..10u64 {
        h.store()
            .track_series(&format!("user-{i}"), &mut [i], SystemTime::now())
            .unwrap();
    }
    for _ in 0..250 {
        if broker.produce_calls.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop_within(&h, Duration::from_secs(1)).await;
    let calls = broker.produce_calls.load(Ordering::SeqCst);
    assert!(calls < 10, "{calls} produce calls after shutdown began");
}

// A shard snapshot event that fails to load must keep the applied watermark below its offset, so a
// snapshot published meanwhile cannot checkpoint past state this instance never applied; the
// retry advances the watermark once the file becomes readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_failed_shard_load_does_not_advance_applied_offset() {
    let source_bucket = Arc::new(BucketClient::new_in_memory("source"));
    let snap = make_snapshot(&source_bucket, "tenant-1", &[1, 2, 3]).await;
    let broker = MockBroker::new(Duration::ZERO);
    let bucket = Arc::new(BucketClient::new_in_memory("late"));
    let h = new_handler(broker.clone(), bucket.clone(), "usage-tracker-zone-a-0", |_| {});
    start_expect_ok(&h).await;

    broker.push_event(peer("series_created"), series_created_event("peer-tenant", &[1]));
    broker.push_event(peer("snapshot"), snapshot_event(&snap.filename));
    broker.push_event(peer("series_created"), series_created_event("peer-tenant", &[2]));
    let want = BTreeMap::from([("peer-tenant".to_string(), 2)]);
    assert_eq!(want, wait_for(&h, &want).await);

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        0,
        h.applied_event_offset_for_tests(),
        "the failed shard load at offset 1 must stay unapplied although the cursor is at 3"
    );

    bucket.upload(&snap.filename, snap.file.clone()).await.unwrap();
    let want = BTreeMap::from([("peer-tenant".to_string(), 2), ("tenant-1".to_string(), 3)]);
    assert_eq!(want, wait_for(&h, &want).await);
    for _ in 0..250 {
        if h.applied_event_offset_for_tests() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(2, h.applied_event_offset_for_tests());
    stop(&h).await;
}

fn family_sample_count(reg: &prometheus::Registry, family: &str) -> usize {
    reg.gather()
        .iter()
        .filter(|mf| mf.get_name() == family)
        .map(|mf| mf.get_metric().len())
        .sum()
}

// A start that fails after the handler's own collector was registered (here: the tracker store
// collector conflicts with an incumbent) must roll that collector back, leave the incumbent
// registered, and let a replacement start once the conflict is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_failed_start_rolls_back_registered_collectors() {
    use mimir_usagetracker::tracker_store_collector::PartitionTrackerStoreCollector;

    let registry = Arc::new(prometheus::Registry::new());
    let bucket = Arc::new(BucketClient::new_in_memory("snapshots"));
    let incumbent = new_handler(
        MockBroker::new(Duration::ZERO),
        bucket.clone(),
        "usage-tracker-zone-c-0",
        |_| {},
    );
    incumbent
        .store()
        .track_series("tenant-1", &mut [1, 2], SystemTime::now())
        .unwrap();
    registry
        .register(Box::new(PartitionTrackerStoreCollector::for_partition(
            incumbent.store().clone(),
            0,
        )))
        .unwrap();
    assert_eq!(1, family_sample_count(&registry, "cortex_usage_tracker_active_series"));

    let h = new_handler_with_registry(
        MockBroker::new(Duration::ZERO),
        bucket.clone(),
        "usage-tracker-zone-a-0",
        Some(registry.clone()),
        |_| {},
    );
    let err = start_expect_err(&h).await;
    assert!(err.contains("unable to register tracker store"), "{err}");
    assert_eq!(
        0,
        family_sample_count(&registry, "cortex_usage_tracker_snapshot_load_failed_at_startup"),
        "the failed handler's collector must be unregistered"
    );
    assert_eq!(
        1,
        family_sample_count(&registry, "cortex_usage_tracker_active_series"),
        "the incumbent store collector must survive"
    );

    assert!(registry
        .unregister(Box::new(PartitionTrackerStoreCollector::for_partition(
            incumbent.store().clone(),
            0,
        )))
        .is_ok());
    let replacement = new_handler_with_registry(
        MockBroker::new(Duration::ZERO),
        bucket,
        "usage-tracker-zone-b-0",
        Some(registry.clone()),
        |_| {},
    );
    start_expect_ok(&replacement).await;
    assert_eq!(
        1,
        family_sample_count(&registry, "cortex_usage_tracker_snapshot_load_failed_at_startup")
    );
    stop(&replacement).await;
}
