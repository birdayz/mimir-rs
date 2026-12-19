#![allow(clippy::arc_with_non_send_sync, clippy::type_complexity)]
//! Ports of bucket_stores_test.go and bucket_e2e_test.go remaining coverage.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use common::*;
use futures::stream::BoxStream;
use mimir_storage::BucketClient;
use mimir_storegateway::bucket::BucketStore;
use mimir_storegateway::bucket_stores::{
    AllowList, BucketStores, Gate, NopGate, TimeoutGate, ERR_GATE_TIMEOUT,
};
use mimir_storegateway::limiter::{new_chunks_limiter_factory, new_series_limiter_factory};
use mimir_tsdb::compact::DecodedSample;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOpts,
    PutOptions, PutPayload, PutResult,
};
use ulid::Ulid;

const LAZY_SNAPSHOT_FILE: &str = "lazy-loaded.json";

fn wait_until(what: &str, timeout: Duration, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn metric_sum(registry: &prometheus::Registry, suffix: &str) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.get_name().ends_with(suffix))
        .flat_map(|family| family.get_metric().iter())
        .map(|m| {
            if m.has_counter() {
                m.get_counter().get_value()
            } else {
                m.get_gauge().get_value()
            }
        })
        .sum()
}

fn expected_floats(range: std::ops::Range<i64>, step: i64, offset: f64) -> Vec<(i64, String)> {
    digest(&float_samples(range, step, offset))
}

/// `count` series `metric{i="000".."00N"}`, each with the floats `t + i` at every `step`.
fn metric_series(count: usize, range: std::ops::Range<i64>, step: i64) -> Vec<SeriesSpec> {
    (0..count)
        .map(|i| SeriesSpec {
            labels: labels_of("metric", i),
            samples: float_samples(range.clone(), step, i as f64),
        })
        .collect()
}

fn lazy_cfg(lazy: bool) -> mimir_config::BucketStoreConfig {
    let mut cfg = mimir_config::BucketStoreConfig::default();
    cfg.index_header.lazy_loading_enabled = lazy;
    cfg
}

fn stores_for(bucket: BucketClient, sync_dir: &std::path::Path, lazy: bool) -> BucketStores {
    BucketStores::new(bucket)
        .try_with_bucket_store_config(lazy_cfg(lazy))
        .unwrap()
        .with_sync_dir(sync_dir.to_string_lossy().into_owned())
}

fn assert_series_match(
    series: &[SeriesOut],
    count: usize,
    range: std::ops::Range<i64>,
    step: i64,
    chunks_per_series: usize,
) {
    let labels: Vec<_> = series.iter().map(|s| s.labels.clone()).collect();
    let expected: Vec<_> = (0..count).map(|i| label_pairs("metric", i)).collect();
    assert_eq!(
        expected, labels,
        "series must be returned exactly once, sorted"
    );
    for (i, s) in series.iter().enumerate() {
        assert_eq!(
            chunks_per_series,
            s.chunks.len(),
            "chunk count of series {i}"
        );
        assert_eq!(
            expected_floats(range.clone(), step, i as f64),
            digest(&s.samples()),
            "samples of series {i}"
        );
        for pair in s.chunks.windows(2) {
            assert!(
                pair[0].max_time < pair[1].min_time,
                "chunks must be ordered and disjoint: {pair:?}"
            );
        }
        for chunk in &s.chunks {
            assert_eq!(chunk.min_time, chunk.samples.first().unwrap().t);
            assert_eq!(chunk.max_time, chunk.samples.last().unwrap().t);
        }
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestNewBucketStores_PartitionerConfig
fn test_new_bucket_stores_partitioner_config() {
    let stores = BucketStores::new(BucketClient::new_in_memory("test"));
    let p = stores.partitioners;
    let ranges = [(10, 12), (15, 18), (22, 27)];
    let parts = p.chunks.partition(ranges.len(), &|i| ranges[i]);
    assert_eq!(1, parts.len());
    assert_eq!(10, parts[0].start);
    assert_eq!(27, parts[0].end);
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_InitialSync
fn test_bucket_stores_initial_sync() {
    let stage = tempfile::tempdir().unwrap();
    let a = stage_block(stage.path(), 0, 200, metric_series(2, 0..200, 10), 10, 0);
    let b = stage_block(stage.path(), 0, 200, metric_series(3, 0..200, 10), 10, 0);
    let bucket = bucket_with_tenants(&[("user-1", &[&a]), ("user-2", &[&b])]);
    let sync = tempfile::tempdir().unwrap();
    let stores = stores_for(bucket, sync.path(), true);

    stores.initial_sync().unwrap();

    assert_eq!(2, stores.stats().blocks_loaded_total);
    for (user, count) in [("user-1", 2), ("user-2", 3)] {
        assert!(sync.path().join(user).is_dir(), "{user} sync dir");
        let responses = stores
            .series(user, &series_request("metric", 0, 200, false, 0))
            .unwrap();
        assert_series_match(&decode_series(&responses), count, 0..200, 10, 2);
    }
    assert!(stores
        .series("user-3", &series_request("metric", 0, 200, false, 0))
        .unwrap()
        .is_empty());
}

#[derive(Debug)]
struct FailFirstGetStore {
    inner: InMemory,
    armed: AtomicBool,
    gets: AtomicUsize,
    failures: Arc<AtomicUsize>,
}

impl std::fmt::Display for FailFirstGetStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FailFirstGetStore")
    }
}

#[async_trait]
impl ObjectStore for FailFirstGetStore {
    async fn put_opts(
        &self,
        l: &ObjPath,
        p: PutPayload,
        o: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &ObjPath,
        o: PutMultipartOpts,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &ObjPath, o: GetOptions) -> object_store::Result<GetResult> {
        if self.armed.load(Ordering::SeqCst) && self.gets.fetch_add(1, Ordering::SeqCst) == 0 {
            self.failures.fetch_add(1, Ordering::SeqCst);
            return Err(object_store::Error::Generic {
                store: "FailFirstGetStore",
                source: "transient".into(),
            });
        }
        self.inner.get_opts(l, o).await
    }
    async fn delete(&self, l: &ObjPath) -> object_store::Result<()> {
        self.inner.delete(l).await
    }
    fn list(&self, p: Option<&ObjPath>) -> BoxStream<'_, object_store::Result<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&ObjPath>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_InitialSyncShouldRetryOnFailure
fn test_bucket_stores_initial_sync_should_retry_on_failure() {
    let failures = Arc::new(AtomicUsize::new(0));
    let flaky = Arc::new(FailFirstGetStore {
        inner: InMemory::new(),
        armed: AtomicBool::new(false),
        gets: AtomicUsize::new(0),
        failures: failures.clone(),
    });
    let bucket = BucketClient::from_object_store(flaky.clone(), "test", "INMEMORY");
    let stage = tempfile::tempdir().unwrap();
    let block = stage_block(stage.path(), 0, 200, metric_series(1, 0..200, 10), 10, 0);
    upload_blocks(&bucket, &[(TENANT, &[&block])]);
    flaky.armed.store(true, Ordering::SeqCst);

    let sync = tempfile::tempdir().unwrap();
    let mut stores = stores_for(bucket, sync.path(), true);
    stores.sync_backoff_min = Duration::from_millis(10);
    stores.sync_backoff_max = Duration::from_millis(50);

    stores.initial_sync().unwrap();

    assert_eq!(
        1,
        failures.load(Ordering::SeqCst),
        "the first read must have been failed"
    );
    assert_eq!(1, stores.stats().blocks_loaded_total);
    let responses = stores
        .series(TENANT, &series_request("metric", 0, 200, false, 0))
        .unwrap();
    assert_series_match(&decode_series(&responses), 1, 0..200, 10, 2);
    assert!(
        stores.metrics.sync_last_success.get() > 0.0,
        "a successful sync must be recorded"
    );
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_SyncBlocks
fn test_bucket_stores_sync_blocks() {
    let stage = tempfile::tempdir().unwrap();
    let first = stage_block(stage.path(), 0, 100, metric_series(2, 0..100, 10), 10, 0);
    let second = stage_block(
        stage.path(),
        100,
        200,
        metric_series(2, 100..200, 10),
        10,
        0,
    );
    let bucket = bucket_with_tenants(&[(TENANT, &[&first])]);
    let sync = tempfile::tempdir().unwrap();
    let mut cfg = lazy_cfg(true);
    cfg.block_sync_concurrency = 2;
    let stores = BucketStores::new(bucket.clone())
        .try_with_bucket_store_config(cfg)
        .unwrap()
        .with_sync_dir(sync.path().to_string_lossy().into_owned());

    stores.initial_sync().unwrap();
    assert_eq!(1, stores.stats().blocks_loaded_total);
    assert_eq!(1.0, stores.bucket_store_metrics.block_loads.get());
    assert_eq!(0.0, stores.bucket_store_metrics.block_load_failures.get());
    assert!(stores.get_store("missing").is_none());
    assert!(stores.get_store(TENANT).is_some());
    assert_eq!(2, stores.get_store(TENANT).unwrap().block_sync_concurrency);
    let responses = stores
        .series(TENANT, &series_request("metric", 0, 200, false, 0))
        .unwrap();
    assert_series_match(&decode_series(&responses), 2, 0..100, 10, 1);

    upload_blocks(&bucket, &[(TENANT, &[&second])]);
    stores.sync_blocks().unwrap();

    assert_eq!(2, stores.stats().blocks_loaded_total);
    assert_eq!(2.0, stores.bucket_store_metrics.block_loads.get());
    assert_eq!(0.0, stores.bucket_store_metrics.block_load_failures.get());
    let responses = stores
        .series(TENANT, &series_request("metric", 0, 200, false, 0))
        .unwrap();
    assert_series_match(&decode_series(&responses), 2, 0..200, 10, 2);
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_ownedUsers
fn test_bucket_stores_owned_users() {
    let stage = tempfile::tempdir().unwrap();
    let block = stage_block(stage.path(), 0, 100, metric_series(1, 0..100, 10), 10, 0);
    let bucket = bucket_with_tenants(&[
        ("user-1", &[&block]),
        ("user-2", &[&block]),
        ("user-3", &[&block]),
    ]);
    let owned = |allow: AllowList| {
        let mut owned = BucketStores::new(bucket.clone())
            .with_allowed_tenants(allow)
            .owned_users()
            .unwrap();
        owned.sort();
        owned
    };

    assert_eq!(
        vec!["user-1", "user-2", "user-3"],
        owned(AllowList::new(&[], &[]))
    );
    assert_eq!(
        vec!["user-1", "user-3"],
        owned(AllowList::new(&[], &["user-2".to_string()]))
    );
    assert_eq!(
        vec!["user-3"],
        owned(AllowList::new(&["user-3".to_string()], &[]))
    );
    assert!(owned(AllowList::new(&["user-9".to_string()], &[])).is_empty());
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_Series_ShouldCorrectlyQuerySeriesSpanningMultipleChunks
fn test_bucket_stores_series_spanning_multiple_chunks() {
    for lazy in [true, false] {
        let stage = tempfile::tempdir().unwrap();
        let first = stage_block(stage.path(), 0, 150, metric_series(3, 0..150, 10), 4, 0);
        let second = stage_block(stage.path(), 150, 300, metric_series(3, 150..300, 10), 4, 0);
        let bucket = bucket_with_tenants(&[(TENANT, &[&first, &second])]);
        let sync = tempfile::tempdir().unwrap();
        let stores = stores_for(bucket, sync.path(), lazy);
        stores.initial_sync().unwrap();

        let responses = stores
            .series(TENANT, &series_request("metric", 0, 300, false, 0))
            .unwrap();

        let mut queried = queried_blocks(&responses);
        queried.sort();
        let mut want = vec![first.id.to_string(), second.id.to_string()];
        want.sort();
        assert_eq!(want, queried, "lazy={lazy}");
        let series = decode_series(&responses);
        assert_series_match(&series, 3, 0..300, 10, 8);
        assert!(
            series
                .iter()
                .all(|s| s.chunks[..4].iter().all(|c| c.max_time < 150)
                    && s.chunks[4..].iter().all(|c| c.min_time >= 150)),
            "chunks of both blocks must be merged in time order, lazy={lazy}"
        );
    }
}
#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_ChunksAndSeriesLimiterFactoriesInitializedByEnforcedLimits
fn test_bucket_stores_limiter_factories_initialized_by_enforced_limits() {
    let store = Arc::new(BucketStore::new(
        "user-1",
        Arc::new(mimir_storegateway::bucket::ObjectBucketReader::new(
            Default::default(),
        )),
        "/tmp/unused",
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
        Default::default(),
    ));
    assert!(
        (store.chunks_limiter_factory)(prometheus::Counter::new("c", "c").unwrap())
            .reserve(1)
            .is_ok()
    );
    assert!(
        (store.series_limiter_factory)(prometheus::Counter::new("s", "s").unwrap())
            .reserve(1)
            .is_ok()
    );
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStore_Series_ShouldQueryBlockWithOutOfOrderChunks
fn test_bucket_store_series_should_query_block_with_out_of_order_chunks() {
    let block = mimir_storegateway::bucket::BucketBlock::new(
        "user-1".to_string(),
        mimir_storage::BlockMeta {
            ulid: ulid::Ulid::from_bytes([1; 16]),
            min_time: 0,
            max_time: 1,
            stats: Default::default(),
            compaction: Default::default(),
            version: 1,
            out_of_order: true,
            thanos: Default::default(),
        },
        Arc::new(mimir_storegateway::bucket::ObjectBucketReader::new(
            Default::default(),
        )),
        "unused".to_string(),
        mimir_storegateway::bucket::new_noop_index_cache(),
        Arc::new(
            mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader::new(test_index(1))
                .unwrap(),
        ),
        mimir_storegateway::partitioner::new_gap_based_partitioners(1, 1, 1, None),
    );
    assert!(block.overlaps_closed_interval(0, 1));
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_deleteLocalFilesForExcludedTenants
fn test_bucket_stores_delete_local_files_for_excluded_tenants() {
    let tmp = tempfile::tempdir().unwrap();
    let sync = tmp.path().join("sync");
    std::fs::create_dir_all(sync.join("user-1")).unwrap();
    std::fs::create_dir_all(sync.join("user-2")).unwrap();
    let stores = BucketStores::new(BucketClient::new_in_memory("test"))
        .with_sync_dir(sync.to_string_lossy().into_owned());
    stores.close_bucket_store_and_delete_local_files_for_excluded_tenants(&["user-1".to_string()]);
    assert!(sync.join("user-1").exists());
    assert!(!sync.join("user-2").exists());
}

struct DelayedGate {
    delay: Duration,
    outcome: Result<(), String>,
    starts: AtomicUsize,
    dones: AtomicUsize,
    deadline: parking_lot::Mutex<Option<Instant>>,
}

impl DelayedGate {
    fn new(delay: Duration, outcome: Result<(), String>) -> Arc<Self> {
        Arc::new(Self {
            delay,
            outcome,
            starts: AtomicUsize::new(0),
            dones: AtomicUsize::new(0),
            deadline: parking_lot::Mutex::new(None),
        })
    }
}

struct SharedGate(Arc<DelayedGate>);

impl Gate for SharedGate {
    fn start(&self) -> Result<(), String> {
        self.start_until(None)
    }
    fn start_until(&self, deadline: Option<Instant>) -> Result<(), String> {
        self.0.starts.fetch_add(1, Ordering::SeqCst);
        *self.0.deadline.lock() = deadline;
        std::thread::sleep(self.0.delay);
        self.0.outcome.clone()
    }
    fn done(&self) {
        self.0.dones.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestTimeoutGate_CancellationRace
fn test_timeout_gate_cancellation_race() {
    // The delegate only succeeds after the gate's own deadline expired; the slot it handed
    // out must be reported to the caller, who then releases it.
    let delegate = DelayedGate::new(Duration::from_millis(30), Ok(()));
    let gate = Arc::new(TimeoutGate {
        delegate: SharedGate(delegate.clone()),
        timeout: Duration::from_millis(1),
    });
    let before = Instant::now();
    assert_eq!(
        Ok(()),
        gate.start(),
        "success after the timeout expired must not be turned into a failure"
    );
    let deadline = delegate
        .deadline
        .lock()
        .expect("the delegate must receive the gate's deadline");
    assert!(
        deadline <= before + Duration::from_millis(500),
        "deadline derives from the gate timeout"
    );
    assert!(
        Instant::now() > deadline,
        "the delegate returned after the deadline expired"
    );
    gate.done();
    assert_eq!(
        delegate.starts.load(Ordering::SeqCst),
        delegate.dones.load(Ordering::SeqCst)
    );

    let delegate = DelayedGate::new(Duration::from_millis(30), Ok(()));
    let gate = Arc::new(TimeoutGate {
        delegate: SharedGate(delegate.clone()),
        timeout: Duration::from_millis(1),
    });
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let gate = gate.clone();
            std::thread::spawn(move || {
                for _ in 0..5 {
                    assert_eq!(Ok(()), gate.start());
                    gate.done();
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(40, delegate.starts.load(Ordering::SeqCst));
    assert_eq!(
        40,
        delegate.dones.load(Ordering::SeqCst),
        "every granted slot must be released"
    );
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestTimeoutGate_CancellationRace (failure side)
fn test_timeout_gate_failure_after_expiry_and_before_expiry() {
    let delegate = DelayedGate::new(
        Duration::from_millis(30),
        Err("context deadline exceeded".to_string()),
    );
    let gate = TimeoutGate {
        delegate: SharedGate(delegate),
        timeout: Duration::from_millis(1),
    };
    assert_eq!(
        Err(ERR_GATE_TIMEOUT.to_string()),
        gate.start(),
        "delegate failure after our own deadline is the gate timeout"
    );

    let delegate = DelayedGate::new(Duration::ZERO, Err("boom".to_string()));
    let gate = TimeoutGate {
        delegate: SharedGate(delegate),
        timeout: Duration::from_secs(30),
    };
    assert_eq!(
        Err("boom".to_string()),
        gate.start(),
        "a failure before the deadline is passed through"
    );

    let gate = TimeoutGate {
        delegate: NopGate,
        timeout: Duration::from_secs(1),
    };
    assert_eq!(Ok(()), gate.start());
    gate.done();
}

fn store_with(
    name: &str,
    series: Vec<SeriesSpec>,
    samples_per_chunk: usize,
    segment_size: usize,
) -> (BucketStore, StagedBlock, tempfile::TempDir) {
    let stage = tempfile::tempdir().unwrap();
    let _ = name;
    let block = stage_block(
        stage.path(),
        0,
        400,
        series,
        samples_per_chunk,
        segment_size,
    );
    let store = store_from_staged(TENANT, &[&block]);
    (store, block, stage)
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_e2e
fn test_bucket_store_e2e() {
    let (store, block, _stage) = store_with("metric", metric_series(3, 0..400, 10), 10, 0);
    assert_eq!(1, store.stats().blocks_loaded_total);

    let responses = store
        .series(&series_request("metric", 0, 400, false, 0))
        .unwrap();
    assert_eq!(vec![block.id.to_string()], queried_blocks(&responses));
    assert_series_match(&decode_series(&responses), 3, 0..400, 10, 4);

    // Narrow time range: whole overlapping chunks come back and cover every requested sample.
    let responses = store
        .series(&series_request("metric", 100, 199, false, 0))
        .unwrap();
    let series = decode_series(&responses);
    assert_eq!(3, series.len());
    for (i, s) in series.iter().enumerate() {
        assert!(s
            .chunks
            .iter()
            .all(|c| c.max_time >= 100 && c.min_time <= 199));
        let got: Vec<_> = digest(&s.samples())
            .into_iter()
            .filter(|(t, _)| (100..=199).contains(t))
            .collect();
        assert_eq!(expected_floats(100..200, 10, i as f64), got);
    }

    // Labels only.
    let responses = store
        .series(&series_request("metric", 0, 400, true, 0))
        .unwrap();
    let series = decode_series(&responses);
    assert_eq!(3, series.len());
    assert!(series.iter().all(|s| s.chunks.is_empty()));

    // No match: no series and no chunk frames.
    let responses = store
        .series(&series_request("nope", 0, 400, false, 0))
        .unwrap();
    assert!(decode_series(&responses).is_empty());

    // Outside the block's time range nothing is queried.
    let responses = store
        .series(&series_request("metric", 1000, 2000, false, 0))
        .unwrap();
    assert!(queried_blocks(&responses).is_empty());
    assert!(decode_series(&responses).is_empty());
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_e2e_StreamingEdgeCases
fn test_bucket_store_e2e_streaming_edge_cases() {
    let (mut store, _block, _stage) = store_with("metric", metric_series(5, 0..400, 10), 10, 0);
    let baseline = decode_series(
        &store
            .series(&series_request("metric", 0, 400, false, 0))
            .unwrap(),
    );
    assert_series_match(&baseline, 5, 0..400, 10, 4);

    for max_series_per_batch in [1usize, 2, 65_536] {
        store.max_series_per_batch = max_series_per_batch;
        for batch in [0u64, 1, 2, 5, 100] {
            let responses = store
                .series(&series_request("metric", 0, 400, false, batch))
                .unwrap();
            let series = decode_series(&responses);
            assert_series_match(&series, 5, 0..400, 10, 4);

            let series_frames: Vec<_> = responses
                .iter()
                .filter_map(|r| match &r.result {
                    Some(mimir_proto::storepb::series_response::Result::StreamingSeries(b)) => {
                        Some(b)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(
                1,
                series_frames
                    .iter()
                    .filter(|b| b.is_end_of_series_stream)
                    .count()
            );
            assert!(
                series_frames.last().unwrap().is_end_of_series_stream,
                "end marker must be the last series frame"
            );
            if batch > 0 {
                assert!(
                    series_frames.iter().all(|b| b.series.len() as u64 <= batch),
                    "batch={batch}"
                );
            }
            let mut next_index = 0u64;
            for r in &responses {
                if let Some(mimir_proto::storepb::series_response::Result::StreamingChunks(b)) =
                    &r.result
                {
                    for entry in &b.series {
                        assert_eq!(
                            next_index, entry.series_index,
                            "chunk batches must cover series in order"
                        );
                        next_index += 1;
                    }
                    if batch > 0 {
                        assert!(b.series.len() as u64 <= batch);
                    }
                }
            }
            assert_eq!(5, next_index);
        }
    }

    store.max_series_per_batch = 65_536;
    let mut req = series_request("metric", 0, 400, false, 2);
    req.limit = 2;
    let series = decode_series(&store.series(&req).unwrap());
    assert_eq!(
        vec![label_pairs("metric", 0), label_pairs("metric", 1)],
        series.iter().map(|s| s.labels.clone()).collect::<Vec<_>>()
    );
    assert!(series.iter().all(|s| s.chunks.len() == 4));
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_ManyParts_e2e
fn test_bucket_store_many_parts_e2e() {
    let (store, block, _stage) = store_with("metric", metric_series(12, 0..400, 10), 5, 1024);
    let mut segments = 0;
    store
        .block_set
        .for_each(|b| segments = b.chunk_object_paths().len());
    assert!(
        segments > 2,
        "the block must span several chunk segment files, got {segments} for {}",
        block.id
    );

    let series = decode_series(
        &store
            .series(&series_request("metric", 0, 400, false, 0))
            .unwrap(),
    );
    assert_series_match(&series, 12, 0..400, 10, 8);
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_Series_ChunksLimiter_e2e
fn test_bucket_store_series_chunks_limiter_e2e() {
    let (mut store, _block, _stage) = store_with("metric", metric_series(3, 0..400, 10), 10, 0);
    let req = series_request("metric", 0, 400, false, 0);

    store.chunks_limiter_factory = new_chunks_limiter_factory(Arc::new(|| 12));
    assert_series_match(
        &decode_series(&store.series(&req).unwrap()),
        3,
        0..400,
        10,
        4,
    );

    store.chunks_limiter_factory = new_chunks_limiter_factory(Arc::new(|| 11));
    let err = store.series(&req).unwrap_err();
    assert!(err.contains("err-mimir-max-chunks-per-query"), "{err}");
    assert!(err.contains("limit: 11 chunks"), "{err}");

    store.chunks_limiter_factory = new_chunks_limiter_factory(Arc::new(|| 0));
    assert_series_match(
        &decode_series(&store.series(&req).unwrap()),
        3,
        0..400,
        10,
        4,
    );
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_Series_LimitDoesNotTripSeriesLimiter_e2e
fn test_bucket_store_series_limit_does_not_trip_series_limiter_e2e() {
    let (mut store, _block, _stage) = store_with("metric", metric_series(4, 0..400, 10), 10, 0);
    store.series_limiter_factory = new_series_limiter_factory(Arc::new(|| 2));

    for batch in [0u64, 1, 5] {
        let mut req = series_request("metric", 0, 400, false, batch);
        req.limit = 2;
        let series = decode_series(&store.series(&req).unwrap());
        assert_eq!(2, series.len(), "batch={batch}");
        assert!(series.iter().all(|s| s.chunks.len() == 4));
    }

    let err = store
        .series(&series_request("metric", 0, 400, false, 0))
        .unwrap_err();
    assert!(err.contains("err-mimir-max-series-per-query"), "{err}");
}

fn lazy_snapshot(dir: &std::path::Path) -> std::collections::HashSet<Ulid> {
    mimir_storage::indexheader::restore_loaded_blocks(dir).unwrap()
}

fn write_lazy_snapshot(dir: &std::path::Path, blocks: &[Ulid]) {
    std::fs::create_dir_all(dir).unwrap();
    let entries: Vec<_> = blocks.iter().map(|id| format!("\"{id}\":1")).collect();
    std::fs::write(
        dir.join(LAZY_SNAPSHOT_FILE),
        format!(
            "{{\"index_header_last_used_time\":{{{}}},\"user_id\":\"{TENANT}\"}}",
            entries.join(",")
        ),
    )
    .unwrap();
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_LazyLoadingAlwaysEagerLoading
fn test_bucket_store_lazy_loading_always_eager_loading() {
    let stage = tempfile::tempdir().unwrap();
    let block = stage_block(stage.path(), 0, 200, metric_series(2, 0..200, 10), 10, 0);
    let bucket = bucket_with_tenants(&[(TENANT, &[&block])]);
    let unknown = Ulid::from_parts(5, 5);

    let cases: [(&str, bool, Vec<Ulid>, f64); 4] = [
        (
            "snapshotted block is eagerly loaded",
            true,
            vec![block.id],
            1.0,
        ),
        (
            "unknown snapshotted block is ignored",
            true,
            vec![unknown],
            0.0,
        ),
        ("empty snapshot loads nothing", true, vec![], 0.0),
        (
            "snapshot is unused when lazy loading is disabled",
            false,
            vec![block.id],
            0.0,
        ),
    ];
    for (name, lazy, snapshot, expected_loads) in cases {
        let sync = tempfile::tempdir().unwrap();
        write_lazy_snapshot(&sync.path().join(TENANT), &snapshot);
        let registry = prometheus::Registry::new();
        let stores = BucketStores::with_registry(bucket.clone(), Some(&registry))
            .try_with_bucket_store_config(lazy_cfg(lazy))
            .unwrap()
            .with_sync_dir(sync.path().to_string_lossy().into_owned());

        stores.initial_sync().unwrap();

        assert_eq!(
            expected_loads,
            metric_sum(&registry, "indexheader_lazy_load_total"),
            "{name}"
        );
        let responses = stores
            .series(TENANT, &series_request("metric", 0, 200, false, 0))
            .unwrap();
        assert_series_match(&decode_series(&responses), 2, 0..200, 10, 2);
        stores.close_all().unwrap();
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_PersistsLazyLoadedBlocks
fn test_bucket_store_persists_lazy_loaded_blocks() {
    let stage = tempfile::tempdir().unwrap();
    let block = stage_block(stage.path(), 0, 200, metric_series(2, 0..200, 10), 10, 0);
    let bucket = bucket_with_tenants(&[(TENANT, &[&block])]);
    let sync = tempfile::tempdir().unwrap();
    let tenant_dir = sync.path().join(TENANT);

    // Phase 1: loaded blocks are persisted, and dropped again once idle.
    let mut cfg = lazy_cfg(true);
    cfg.index_header.lazy_loading_idle_timeout = mimir_config::GoDuration::from_secs(2);
    let mut stores = BucketStores::new(bucket.clone())
        .try_with_bucket_store_config(cfg)
        .unwrap()
        .with_sync_dir(sync.path().to_string_lossy().into_owned());
    stores.eager_loading_persist_interval = Duration::from_millis(100);
    stores.initial_sync().unwrap();
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        lazy_snapshot(&tenant_dir).is_empty(),
        "nothing is loaded before the first query"
    );

    let responses = stores
        .series(TENANT, &series_request("metric", 0, 200, false, 0))
        .unwrap();
    assert_series_match(&decode_series(&responses), 2, 0..200, 10, 2);
    wait_until(
        "the loaded block in the snapshot",
        Duration::from_secs(10),
        || lazy_snapshot(&tenant_dir) == std::collections::HashSet::from([block.id]),
    );
    wait_until(
        "the idle block to be dropped from the snapshot",
        Duration::from_secs(20),
        || lazy_snapshot(&tenant_dir).is_empty(),
    );
    stores.close_all().unwrap();

    // Phase 2: a restart eagerly loads what the snapshot lists.
    let registry = prometheus::Registry::new();
    let mut cfg = lazy_cfg(true);
    cfg.index_header.lazy_loading_idle_timeout = mimir_config::GoDuration::from_mins(60);
    let mut first = BucketStores::new(bucket.clone())
        .try_with_bucket_store_config(cfg.clone())
        .unwrap()
        .with_sync_dir(sync.path().to_string_lossy().into_owned());
    first.eager_loading_persist_interval = Duration::from_millis(100);
    first.initial_sync().unwrap();
    first
        .series(TENANT, &series_request("metric", 0, 200, false, 0))
        .unwrap();
    wait_until(
        "the loaded block in the snapshot",
        Duration::from_secs(10),
        || lazy_snapshot(&tenant_dir) == std::collections::HashSet::from([block.id]),
    );
    first.close_all().unwrap();

    let restarted = BucketStores::with_registry(bucket, Some(&registry))
        .try_with_bucket_store_config(cfg)
        .unwrap()
        .with_sync_dir(sync.path().to_string_lossy().into_owned());
    restarted.initial_sync().unwrap();
    assert_eq!(
        1.0,
        metric_sum(&registry, "indexheader_lazy_load_total"),
        "the persisted block must be loaded before any query"
    );
    restarted.close_all().unwrap();
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_LabelNames_e2e
fn test_bucket_store_label_names_e2e() {
    let store = test_store_with_indices(vec![test_index(10), test_index(20)]);
    let response = store
        .label_names(&mimir_proto::storepb::LabelNamesRequest {
            start: 0,
            end: i64::MAX,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        vec!["__name__".to_string(), "i".to_string()],
        response.names
    );
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_LabelValues_e2e
fn test_bucket_store_label_values_e2e() {
    let store = test_store_with_indices(vec![test_index(10), test_index(20)]);
    let response = store
        .label_values(&mimir_proto::storepb::LabelValuesRequest {
            label: "i".to_string(),
            start: 0,
            end: i64::MAX,
            ..Default::default()
        })
        .unwrap();
    let mut expected: Vec<String> = (0..20).map(|i| i.to_string()).collect();
    expected.sort();
    assert_eq!(expected, response.values);
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_ValueTypes_e2e
fn test_bucket_store_value_types_e2e() {
    use mimir_tsdb::chunkenc::Encoding;
    let series = vec![
        SeriesSpec {
            labels: labels_of("floats", 0),
            samples: float_samples(0..400, 10, 0.0),
        },
        SeriesSpec {
            labels: labels_of("histograms", 0),
            samples: histogram_samples(0..400, 10),
        },
        SeriesSpec {
            labels: labels_of("float_histograms", 0),
            samples: float_histogram_samples(0..400, 10),
        },
    ];
    let expected: Vec<(&str, Encoding, Vec<DecodedSample>)> = vec![
        ("floats", Encoding::Xor, series[0].samples.clone()),
        ("histograms", Encoding::Histogram, series[1].samples.clone()),
        (
            "float_histograms",
            Encoding::FloatHistogram,
            series[2].samples.clone(),
        ),
    ];
    let (store, _block, _stage) = store_with("values", series, 10, 0);
    for (name, encoding, samples) in expected {
        let out = decode_series(
            &store
                .series(&series_request(name, 0, 400, false, 0))
                .unwrap(),
        );
        assert_eq!(1, out.len(), "{name}");
        assert!(!out[0].chunks.is_empty(), "{name}");
        assert!(
            out[0].chunks.iter().all(|c| c.encoding == encoding),
            "{name} must keep its chunk encoding"
        );
        assert_eq!(digest(&samples), digest(&out[0].samples()), "{name}");
    }
}

fn test_store_with_indices(indices: Vec<Vec<u8>>) -> Arc<BucketStore> {
    let store = Arc::new(BucketStore::new(
        "user-1",
        Arc::new(mimir_storegateway::bucket::ObjectBucketReader::new(
            Default::default(),
        )),
        "/tmp/unused",
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
        Default::default(),
    ));
    for (i, index) in indices.into_iter().enumerate() {
        let id = ulid::Ulid::from_parts(i as u64 + 1, 1);
        let mut objects = std::collections::HashMap::new();
        objects.insert(format!("{id}/index"), index.clone());
        let meta = mimir_storage::BlockMeta {
            ulid: id,
            min_time: 0,
            max_time: 1000,
            stats: Default::default(),
            compaction: Default::default(),
            version: 1,
            out_of_order: false,
            thanos: Default::default(),
        };
        let block = mimir_storegateway::bucket::BucketBlock::new(
            "user-1".to_string(),
            meta,
            Arc::new(mimir_storegateway::bucket::ObjectBucketReader::new(objects)),
            "unused".to_string(),
            mimir_storegateway::bucket::new_noop_index_cache(),
            Arc::new(
                mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader::new(index)
                    .unwrap(),
            ),
            mimir_storegateway::partitioner::new_gap_based_partitioners(1, 1, 1, None),
        );
        store.block_set.add(Arc::new(block)).unwrap();
    }
    store
}

fn test_index(series: usize) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("index");
    let mut writer = mimir_tsdb::index::IndexWriter::new(&path).unwrap();
    let mut labels = Vec::new();
    for i in 0..series {
        let mut b = mimir_tsdb::labels::ScratchBuilder::new(2);
        b.add("__name__", "metric");
        b.add("i", &i.to_string());
        labels.push(b.labels());
    }
    labels.sort();
    let mut symbols: Vec<String> = labels
        .iter()
        .flat_map(|l| l.iter().flat_map(|(n, v)| [n.to_string(), v.to_string()]))
        .collect();
    symbols.sort();
    symbols.dedup();
    for s in &symbols {
        writer.add_symbol(s).unwrap();
    }
    for (i, l) in labels.iter().enumerate() {
        writer
            .add_series(
                i as u64 + 1,
                l,
                &[mimir_tsdb::chunks_block::ChunkMeta {
                    ref_id: 1,
                    min_time: 0,
                    max_time: 1000,
                    chunk: None,
                }],
            )
            .unwrap();
    }
    writer.close().unwrap();
    std::fs::read(path).unwrap()
}
