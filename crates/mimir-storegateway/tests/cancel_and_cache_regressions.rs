#![allow(clippy::type_complexity)]
//! Regression tests for cancelable expanded-postings promises, cancelable chunk loading and
//! caching of empty expanded postings.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use mimir_proto::storepb::{LabelNamesRequest, SeriesResponse};
use mimir_storage::shipper::{BlockMeta as ShipperBlockMeta, SourceType};
use mimir_storage::tsdb_blocks::indexcache::remote::{MockRemoteCache, RemoteIndexCache};
use mimir_storage::tsdb_blocks::indexcache::{
    IndexCache, CACHE_TYPE_EXPANDED_POSTINGS, CACHE_TYPE_SERIES_FOR_POSTINGS,
};
use mimir_storegateway::bucket::{BucketBlock, BucketReader, BucketStore, ObjectBucketReader};
use mimir_storegateway::bucket_index_postings::{
    PostingsSelectionStrategy, WorstCaseFetchedDataStrategy,
};
use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;
use mimir_storegateway::bucket_store_metrics::BucketStoreMetrics;
use mimir_storegateway::bucket_stores::ERR_CONTEXT_CANCELED;
use mimir_storegateway::stats::SafeQueryStats;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

fn strategy() -> Arc<dyn PostingsSelectionStrategy> {
    Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    })
}

fn series_specs(count: usize) -> Vec<SeriesSpec> {
    (0..count)
        .map(|i| SeriesSpec {
            labels: labels_of("metric", i),
            samples: float_samples(0..400, 10, i as f64),
        })
        .collect()
}

struct SlowReader {
    inner: ObjectBucketReader,
    index_reads: AtomicUsize,
    chunk_reads: AtomicUsize,
    index_delay_ms: AtomicU64,
    cancel_on_chunk_read: Arc<AtomicBool>,
}

impl SlowReader {
    fn new(objects: HashMap<String, Vec<u8>>) -> Arc<Self> {
        Arc::new(Self {
            inner: ObjectBucketReader::new(objects),
            index_reads: AtomicUsize::new(0),
            chunk_reads: AtomicUsize::new(0),
            index_delay_ms: AtomicU64::new(0),
            cancel_on_chunk_read: Arc::new(AtomicBool::new(false)),
        })
    }
}

impl BucketReader for SlowReader {
    fn read_range(&self, name: &str, offset: u64, length: u64) -> std::io::Result<Vec<u8>> {
        if name.ends_with("/index") {
            self.index_reads.fetch_add(1, Ordering::SeqCst);
            let delay = self.index_delay_ms.load(Ordering::SeqCst);
            if delay > 0 {
                std::thread::sleep(Duration::from_millis(delay));
            }
        } else if name.contains("/chunks/") {
            self.chunk_reads.fetch_add(1, Ordering::SeqCst);
            self.cancel_on_chunk_read.store(true, Ordering::SeqCst);
        }
        self.inner.read_range(name, offset, length)
    }

    fn object_size(&self, name: &str) -> std::io::Result<Option<u64>> {
        self.inner.object_size(name)
    }
}

fn stage(series: usize) -> (tempfile::TempDir, ShipperBlockMeta, Vec<u8>, HashMap<String, Vec<u8>>) {
    let dir = tempfile::tempdir().unwrap();
    let block = stage_block(dir.path(), 0, 400, series_specs(series), 20, 0);
    let index = std::fs::read(block.dir.join("index")).unwrap();
    let mut objects = HashMap::new();
    let mut segments = Vec::new();
    for entry in std::fs::read_dir(block.dir.join("chunks")).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        objects.insert(format!("{}/chunks/{name}", block.id), std::fs::read(entry.path()).unwrap());
        segments.push(name);
    }
    segments.sort();
    objects.insert(format!("{}/index", block.id), index.clone());
    let mut meta = ShipperBlockMeta::read_from_dir(&block.dir).unwrap();
    meta.thanos.segment_files = segments;
    meta.thanos.source = SourceType::Test;
    (dir, meta, index, objects)
}

fn new_block(
    meta: ShipperBlockMeta,
    index: Vec<u8>,
    bucket: Arc<dyn BucketReader>,
    cache: Arc<dyn IndexCache>,
) -> BucketBlock {
    BucketBlock::new(
        TENANT.to_string(),
        meta,
        bucket,
        "unused".to_string(),
        cache,
        Arc::new(IndexBytesHeaderReader::new(index).unwrap()),
        mimir_storegateway::partitioner::new_gap_based_partitioners(512 * 1024, 512 * 1024, 512 * 1024, None),
    )
}

fn metric_matcher(value: &str) -> Vec<LabelMatcher> {
    vec![LabelMatcher::new(MatchType::Equal, "__name__", value).unwrap()]
}

#[test]
fn canceled_follower_returns_promptly_while_leader_is_stalled() {
    let (_dir, meta, index, objects) = stage(50);
    let reader = SlowReader::new(objects);
    let bucket: Arc<dyn BucketReader> = reader.clone();
    let block = Arc::new(new_block(
        meta,
        index,
        bucket,
        mimir_storegateway::bucket::new_noop_index_cache(),
    ));
    reader.index_delay_ms.store(1500, Ordering::SeqCst);
    let matchers = metric_matcher("metric");

    let leader = {
        let block = block.clone();
        let matchers = matchers.clone();
        std::thread::spawn(move || {
            let pin = block.try_pin().unwrap();
            let stats = SafeQueryStats::new();
            let result = pin
                .index_reader(strategy())
                .expanded_postings_promise_cancelable(&matchers, &stats, &|| false);
            drop(pin);
            result
        })
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while reader.index_reads.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "the leader never reached the bucket");
        std::thread::sleep(Duration::from_millis(2));
    }

    let canceled = Arc::new(AtomicBool::new(false));
    let followers: Vec<_> = (0..30)
        .map(|_| {
            let block = block.clone();
            let matchers = matchers.clone();
            let canceled = canceled.clone();
            std::thread::spawn(move || {
                let pin = block.try_pin().unwrap();
                let stats = SafeQueryStats::new();
                let result = pin
                    .index_reader(strategy())
                    .expanded_postings_promise_cancelable(&matchers, &stats, &|| {
                        canceled.load(Ordering::SeqCst)
                    });
                let returned = Instant::now();
                drop(pin);
                (result, returned)
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(100));
    let canceled_at = Instant::now();
    canceled.store(true, Ordering::SeqCst);

    for follower in followers {
        let (result, returned) = follower.join().unwrap();
        assert_eq!(Err(ERR_CONTEXT_CANCELED.to_string()), result.map(|_| ()));
        assert!(
            returned.duration_since(canceled_at) < Duration::from_millis(500),
            "a canceled follower waited {:?} for the stalled leader",
            returned.duration_since(canceled_at)
        );
    }
    assert_eq!(
        2,
        block.pending_readers.load(Ordering::SeqCst),
        "only the leader's pin and index reader may remain once every follower is canceled"
    );

    let (refs, _) = leader.join().unwrap().unwrap();
    assert_eq!(50, refs.len());
    assert_eq!(0, block.pending_readers.load(Ordering::SeqCst));
}

#[test]
fn follower_retries_after_its_leader_was_canceled() {
    let (_dir, meta, index, objects) = stage(20);
    let reader = SlowReader::new(objects);
    let bucket: Arc<dyn BucketReader> = reader.clone();
    let block = Arc::new(new_block(
        meta,
        index,
        bucket,
        mimir_storegateway::bucket::new_noop_index_cache(),
    ));
    let matchers = metric_matcher("metric");

    let leader_calls = Arc::new(AtomicUsize::new(0));
    let follower_waiting = Arc::new(AtomicBool::new(false));
    let leader = {
        let block = block.clone();
        let matchers = matchers.clone();
        let (calls, waiting) = (leader_calls.clone(), follower_waiting.clone());
        std::thread::spawn(move || {
            let stats = SafeQueryStats::new();
            block.index_reader(strategy()).expanded_postings_promise_cancelable(&matchers, &stats, &|| {
                if calls.fetch_add(1, Ordering::SeqCst) < 1 {
                    return false;
                }
                let deadline = Instant::now() + Duration::from_secs(5);
                while !waiting.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(2));
                }
                true
            })
        })
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while leader_calls.load(Ordering::SeqCst) < 2 {
        assert!(Instant::now() < deadline, "the leader never started");
        std::thread::sleep(Duration::from_millis(2));
    }
    let follower = {
        let block = block.clone();
        let matchers = matchers.clone();
        std::thread::spawn(move || {
            let stats = SafeQueryStats::new();
            block.index_reader(strategy()).expanded_postings_promise_cancelable(&matchers, &stats, &|| false)
        })
    };
    std::thread::sleep(Duration::from_millis(100));
    follower_waiting.store(true, Ordering::SeqCst);

    assert_eq!(Err(ERR_CONTEXT_CANCELED.to_string()), leader.join().unwrap().map(|_| ()));
    let (refs, _) = follower.join().unwrap().unwrap();
    assert_eq!(20, refs.len());
    assert_eq!(0, block.pending_readers.load(Ordering::SeqCst));
}

#[test]
fn series_cancels_during_chunk_fetch_and_releases_pins() {
    let (_dir, meta, index, objects) = stage(100);
    let reader = SlowReader::new(objects);
    let bucket: Arc<dyn BucketReader> = reader.clone();
    let cache: Arc<dyn IndexCache> = mimir_storegateway::bucket::new_noop_index_cache();
    let metrics = Arc::new(BucketStoreMetrics::new(None));
    let store = BucketStore::new(TENANT, bucket.clone(), "unused", metrics, Default::default());
    let block = Arc::new(new_block(meta, index, bucket, cache));
    store.block_set.add(block.clone()).unwrap();

    let cancel = reader.cancel_on_chunk_read.clone();
    let mut sent: Vec<SeriesResponse> = Vec::new();
    let result = store.series_with_sink_cancelable(
        &series_request("metric", 0, 400, false, 0),
        &mut |response| {
            sent.push(response);
            Ok(())
        },
        &|| cancel.load(Ordering::SeqCst),
    );
    assert_eq!(Err(ERR_CONTEXT_CANCELED.to_string()), result);
    assert!(reader.chunk_reads.load(Ordering::SeqCst) >= 1);
    assert_eq!(0, block.pending_readers.load(Ordering::SeqCst), "canceled query leaked a block pin");

    reader.cancel_on_chunk_read.store(false, Ordering::SeqCst);
    let responses = store.series(&series_request("metric", 0, 400, false, 0));
    assert_eq!(100, decode_series(&responses.unwrap()).len(), "the store must stay usable after a canceled query");
}

#[test]
fn empty_expanded_postings_are_cached_like_upstream() {
    let (_dir, meta, index, objects) = stage(10);
    let reader = SlowReader::new(objects);
    let bucket: Arc<dyn BucketReader> = reader.clone();
    let cache = Arc::new(RemoteIndexCache::new(Arc::new(MockRemoteCache::new()), None).unwrap());
    let block = new_block(meta, index, bucket, cache.clone());
    let matchers = metric_matcher("no_such_metric");

    let stats = SafeQueryStats::new();
    let (refs, pending) = block
        .index_reader(strategy())
        .expanded_postings_promise(&matchers, &stats)
        .unwrap();
    assert!(refs.is_empty() && pending.is_empty());
    assert_eq!(1.0, cache.requests(CACHE_TYPE_EXPANDED_POSTINGS));
    assert_eq!(0.0, cache.hits(CACHE_TYPE_EXPANDED_POSTINGS));

    let reads_before = reader.index_reads.load(Ordering::SeqCst);
    let (refs, pending) = block
        .index_reader(strategy())
        .expanded_postings_promise(&matchers, &stats)
        .unwrap();
    assert!(refs.is_empty() && pending.is_empty());
    assert_eq!(2.0, cache.requests(CACHE_TYPE_EXPANDED_POSTINGS));
    assert_eq!(1.0, cache.hits(CACHE_TYPE_EXPANDED_POSTINGS), "the empty result must be served from the cache");
    assert_eq!(reads_before, reader.index_reads.load(Ordering::SeqCst));
}

#[test]
fn label_names_with_matchers_use_series_for_postings_cache() {
    let (_dir, meta, index, objects) = stage(30);
    let reader = SlowReader::new(objects);
    let bucket: Arc<dyn BucketReader> = reader.clone();
    let cache = Arc::new(RemoteIndexCache::new(Arc::new(MockRemoteCache::new()), None).unwrap());
    let metrics = Arc::new(BucketStoreMetrics::new(None));
    let store = BucketStore::new(TENANT, bucket.clone(), "unused", metrics, Default::default());
    store
        .block_set
        .add(Arc::new(new_block(meta, index, bucket, cache.clone())))
        .unwrap();

    let request = |matchers: Vec<mimir_proto::storepb::LabelMatcher>| LabelNamesRequest {
        start: 0,
        end: 400,
        matchers,
        ..Default::default()
    };
    let first = store
        .label_names(&request(vec![eq_matcher("__name__", "metric")]))
        .unwrap();
    assert_eq!(vec!["__name__".to_string(), "i".to_string()], first.names);
    assert_eq!(0.0, cache.hits(CACHE_TYPE_SERIES_FOR_POSTINGS));

    let mut regex = eq_matcher("i", ".+");
    regex.r#type = mimir_proto::storepb::label_matcher::Type::LabelMatcher_RE as i32;
    let second = store
        .label_names(&request(vec![eq_matcher("__name__", "metric"), regex]))
        .unwrap();
    assert_eq!(first.names, second.names);
    assert_eq!(
        1.0,
        cache.hits(CACHE_TYPE_SERIES_FOR_POSTINGS),
        "the series set of the same postings must come from the cache"
    );
}

#[test]
fn blocks_queried_metric_reports_out_of_order_from_compaction_hint() {
    let (_dir, mut meta, index, objects) = stage(10);
    meta.compaction.set_out_of_order();
    assert!(!meta.out_of_order);
    let reader = SlowReader::new(objects);
    let bucket: Arc<dyn BucketReader> = reader.clone();
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(BucketStoreMetrics::new(Some(&registry)));
    let store = BucketStore::new(TENANT, bucket.clone(), "unused", metrics, Default::default());
    store
        .block_set
        .add(Arc::new(new_block(
            meta,
            index,
            bucket,
            mimir_storegateway::bucket::new_noop_index_cache(),
        )))
        .unwrap();
    store
        .series(&series_request("metric", 0, 400, true, 0))
        .unwrap();

    let queried: Vec<_> = registry
        .gather()
        .into_iter()
        .filter(|f| f.get_name() == "cortex_bucket_store_series_blocks_queried")
        .flat_map(|f| f.get_metric().to_vec())
        .filter(|m| {
            m.get_label()
                .iter()
                .any(|l| l.get_name() == "out_of_order" && l.get_value() == "true")
        })
        .collect();
    assert_eq!(1, queried.len());
    assert_eq!(1, queried[0].get_summary().get_sample_count());
}

struct StalledRangeReader {
    stall_from_call: usize,
    calls: AtomicUsize,
    first_response: Vec<u8>,
    release: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

impl BucketReader for StalledRangeReader {
    fn read_range(&self, _name: &str, _offset: u64, _length: u64) -> std::io::Result<Vec<u8>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call < self.stall_from_call {
            return Ok(self.first_response.clone());
        }
        let (lock, cv) = &*self.release;
        let mut released = lock.lock().unwrap();
        while !*released {
            released = cv.wait(released).unwrap();
        }
        Err(std::io::Error::other("released"))
    }
}

fn assert_stalled_load_is_canceled(stall_from_call: usize, first_response: Vec<u8>) {
    let (_dir, meta, index, objects) = stage(1);
    let bucket: Arc<dyn BucketReader> = Arc::new(ObjectBucketReader::new(objects));
    let cache: Arc<dyn IndexCache> = mimir_storegateway::bucket::new_noop_index_cache();
    let block = Arc::new(new_block(meta, index, bucket, cache));

    let release = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let stalled = Arc::new(StalledRangeReader {
        stall_from_call,
        calls: AtomicUsize::new(0),
        first_response,
        release: release.clone(),
    });
    let mut reader = block.chunk_reader();
    reader.reader = stalled.clone();
    reader.add_load(0, 0, 0, 100).unwrap();
    assert_eq!(1, block.pending_readers.load(Ordering::SeqCst));

    let canceled = Arc::new(AtomicBool::new(false));
    let trigger = canceled.clone();
    let canceler = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        trigger.store(true, Ordering::SeqCst);
    });

    let mut result = vec![mimir_storegateway::bucket_chunk_reader::SeriesChunks {
        chunks: vec![Default::default()],
        ..Default::default()
    }];
    let started = Instant::now();
    let err = reader
        .load_with_cancel(&mut result, &SafeQueryStats::default(), &|| {
            canceled.load(Ordering::SeqCst)
        })
        .expect_err("a canceled load must fail");
    let elapsed = started.elapsed();
    canceler.join().unwrap();

    assert_eq!(ERR_CONTEXT_CANCELED, err);
    assert!(elapsed < Duration::from_millis(200), "cancel took {elapsed:?}");
    assert!(
        stalled.calls.load(Ordering::SeqCst) > stall_from_call,
        "the stalled read was never reached"
    );
    drop(reader);
    assert_eq!(0, block.pending_readers.load(Ordering::SeqCst), "canceled load leaked a block pin");

    let (lock, cv) = &*release;
    *lock.lock().unwrap() = true;
    cv.notify_all();
}

#[test]
fn chunk_load_cancels_a_stalled_range_read_and_releases_the_pin() {
    assert_stalled_load_is_canceled(0, Vec::new());
}

#[test]
fn chunk_load_cancels_a_stalled_refetch_and_releases_the_pin() {
    // uvarint(1000) declares a 1000 byte chunk but only 3 bytes follow: the reader refetches.
    assert_stalled_load_is_canceled(1, vec![0xe8, 0x07, 1, 2, 3]);
}
