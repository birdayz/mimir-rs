#![allow(clippy::type_complexity)]
//! Regression tests for Store-Gateway SeriesHashCache and parallel per-block I/O.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;
use mimir_proto::storepb::SeriesRequest;
use mimir_storage::shipper::{BlockMeta as ShipperBlockMeta, SourceType};
use mimir_storage::tsdb_blocks::indexcache::{
    BytesResult, InMemoryIndexCache, InMemoryIndexCacheConfig, IndexCache, Label,
    LabelMatchersKey, SeriesRef, ShardSelector,
};
use mimir_storegateway::bucket::{BucketBlock, BucketReader, BucketStore, ObjectBucketReader};
use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;
use mimir_storegateway::bucket_store_metrics::BucketStoreMetrics;
use mimir_storegateway::bucket_stores::ERR_CONTEXT_CANCELED;
use mimir_storegateway::hashcache::{SeriesHashCache, APPROX_BYTES_PER_ENTRY, NUM_GENERATIONS};
use ulid::Ulid;

#[test]
fn hashcache_four_generation_gc_eviction_and_bounds() {
    let per_generation = 10u64;
    let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_generation);
    assert_eq!(per_generation, cache.max_entries_per_generation());
    assert_eq!(1, SeriesHashCache::new(0).max_entries_per_generation());

    let first = cache.get_block_cache("a");
    for id in 0..per_generation {
        first.store(id, id * 7);
    }
    for round in 1..NUM_GENERATIONS as u64 {
        let current = cache.get_block_cache("a");
        assert_eq!(
            Some(21),
            current.fetch(3),
            "entries must survive {round} rotations"
        );
        for id in round * 100..round * 100 + per_generation {
            current.store(id, id + 1);
        }
    }
    let current = cache.get_block_cache("a");
    assert_eq!(None, current.fetch(3), "the oldest generation must be evicted");
    assert_eq!(Some(101), current.fetch(100));
    assert_eq!(Some(301), current.fetch(300));
    assert_eq!(Some(21), first.fetch(3), "an already handed out reference keeps its generations");

    let dup = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_generation);
    let block = dup.get_block_cache("dup");
    for _ in 0..100 {
        block.store(5, 55);
    }
    for _ in 0..(NUM_GENERATIONS * 2) {
        assert_eq!(Some(55), dup.get_block_cache("dup").fetch(5), "duplicate stores must not rotate generations");
    }

    let isolated = SeriesHashCache::new(1024 * 1024);
    let x = isolated.get_block_cache("x");
    let y = isolated.get_block_cache("y");
    x.store(1, 111);
    y.store(1, 222);
    assert_eq!(Some(111), x.fetch(1));
    assert_eq!(Some(222), y.fetch(1));
    assert_eq!(None, x.fetch(2));
    let shared = Arc::new(isolated);
    let provider = shared.get_block_cache_provider("x");
    assert_eq!(Some(111), provider.series_hash_cache().fetch(1));

    let bounded = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 100);
    let total = 10_000u64;
    for id in 0..total {
        bounded.get_block_cache("b").store(id, id);
    }
    let latest = bounded.get_block_cache("b");
    let live = (0..total).filter(|id| latest.fetch(*id).is_some()).count();
    assert!(live <= NUM_GENERATIONS * 100, "{live} entries exceed the configured bound");
    assert!(live >= 100);
    assert!(latest.fetch(total - 1).is_some());
    assert!(latest.fetch(0).is_none());

    let stress = SeriesHashCache::new(1024 * 1024);
    std::thread::scope(|scope| {
        for worker in 0..8u64 {
            let stress = &stress;
            scope.spawn(move || {
                let block = stress.get_block_cache("stress");
                for id in 0..5_000u64 {
                    let id = id * 8 + worker % 3;
                    if let Some(hash) = block.fetch(id) {
                        assert_eq!(id.wrapping_mul(31), hash);
                    }
                    block.store(id, id.wrapping_mul(31));
                }
            });
        }
    });
    let block = stress.get_block_cache("stress");
    for worker in 0..3u64 {
        for id in 0..5_000u64 {
            let id = id * 8 + worker;
            assert_eq!(Some(id.wrapping_mul(31)), block.fetch(id));
        }
    }

    let churn = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 64);
    std::thread::scope(|scope| {
        for worker in 0..8u64 {
            let churn = &churn;
            scope.spawn(move || {
                for n in 0..2_000u64 {
                    let id = worker * 1_000_000 + n;
                    let block = churn.get_block_cache("churn");
                    block.store(id, id ^ 0xabcd);
                    if let Some(hash) = block.fetch(id) {
                        assert_eq!(id ^ 0xabcd, hash);
                    }
                }
            });
        }
    });
}

struct CountingCache {
    inner: Arc<dyn IndexCache>,
    series_ids_requested: AtomicUsize,
}

#[allow(non_snake_case)]
impl IndexCache for CountingCache {
    fn StorePostings(&self, user_id: &str, block_id: Ulid, label: Label, value: Vec<u8>, ttl: Duration) {
        self.inner.StorePostings(user_id, block_id, label, value, ttl)
    }

    fn FetchMultiPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        keys: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        self.inner.FetchMultiPostings(ctx, user_id, block_id, keys)
    }

    fn StoreSeriesForRef(&self, user_id: &str, block_id: Ulid, id: SeriesRef, value: Vec<u8>, ttl: Duration) {
        self.inner.StoreSeriesForRef(user_id, block_id, id, value, ttl)
    }

    fn FetchMultiSeriesForRefs(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        self.series_ids_requested.fetch_add(ids.len(), Ordering::SeqCst);
        self.inner.FetchMultiSeriesForRefs(ctx, user_id, block_id, ids)
    }

    fn StoreExpandedPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    ) {
        self.inner.StoreExpandedPostings(user_id, block_id, key, strategy, value)
    }

    fn FetchExpandedPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        self.inner.FetchExpandedPostings(ctx, user_id, block_id, key, strategy)
    }

    fn StoreSeriesForPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: String,
        value: Vec<u8>,
    ) {
        self.inner.StoreSeriesForPostings(user_id, block_id, shard, postings_key, value)
    }

    fn FetchSeriesForPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: String,
    ) -> (Option<Vec<u8>>, bool) {
        self.inner.FetchSeriesForPostings(ctx, user_id, block_id, shard, postings_key)
    }

    fn StoreLabelNames(&self, user_id: &str, block_id: Ulid, matchers_key: LabelMatchersKey, value: Vec<u8>) {
        self.inner.StoreLabelNames(user_id, block_id, matchers_key, value)
    }

    fn FetchLabelNames(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.inner.FetchLabelNames(ctx, user_id, block_id, matchers_key)
    }

    fn StoreLabelValues(
        &self,
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        matchers_key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.inner.StoreLabelValues(user_id, block_id, label_name, matchers_key, value)
    }

    fn FetchLabelValues(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.inner.FetchLabelValues(ctx, user_id, block_id, label_name, matchers_key)
    }
}

type SeriesKey = (Vec<(String, String)>, Vec<(i64, i64, Vec<(i64, String)>)>);

fn series_keys(series: Vec<SeriesOut>) -> Vec<SeriesKey> {
    let mut keys: Vec<SeriesKey> = series
        .into_iter()
        .map(|s| {
            let chunks = s
                .chunks
                .iter()
                .map(|c| (c.min_time, c.max_time, digest(&c.samples)))
                .collect();
            (s.labels, chunks)
        })
        .collect();
    keys.sort_by(|a, b| a.0.cmp(&b.0));
    keys
}

fn stage_objects(block: &StagedBlock) -> (ShipperBlockMeta, Vec<u8>, HashMap<String, Vec<u8>>) {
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
    meta.thanos.labels = BTreeMap::new();
    (meta, index, objects)
}

fn new_block(
    meta: ShipperBlockMeta,
    index: Vec<u8>,
    bucket: Arc<dyn BucketReader>,
    cache: Arc<dyn IndexCache>,
) -> Arc<BucketBlock> {
    Arc::new(BucketBlock::new(
        TENANT.to_string(),
        meta,
        bucket,
        "unused".to_string(),
        cache,
        Arc::new(IndexBytesHeaderReader::new(index).unwrap()),
        mimir_storegateway::partitioner::new_gap_based_partitioners(512 * 1024, 512 * 1024, 512 * 1024, None),
    ))
}

fn counter_total(registry: &prometheus::Registry, name: &str) -> f64 {
    registry
        .gather()
        .into_iter()
        .filter(|f| f.get_name() == name)
        .flat_map(|f| f.get_metric().to_vec())
        .map(|m| m.get_counter().get_value())
        .sum()
}

fn sharded_request(shard: usize, count: usize) -> SeriesRequest {
    let mut req = series_request("metric", 0, 400, false, 0);
    req.matchers.push(eq_matcher(
        mimir_storage::sharding::SHARD_LABEL,
        &format!("{}_of_{count}", shard + 1),
    ));
    req
}

#[test]
fn sharded_series_16_shards_hits_hash_cache_and_drops_before_fetch_multi() {
    const SERIES: usize = 160;
    const SHARDS: usize = 16;
    let dir = tempfile::tempdir().unwrap();
    let specs = (0..SERIES)
        .map(|i| SeriesSpec {
            labels: labels_of("metric", i),
            samples: float_samples(0..400, 10, i as f64),
        })
        .collect();
    let staged = stage_block(dir.path(), 0, 400, specs, 20, 0);
    let (meta, index, objects) = stage_objects(&staged);
    let bucket: Arc<dyn BucketReader> = Arc::new(ObjectBucketReader::new(objects));
    let counting = Arc::new(CountingCache {
        inner: InMemoryIndexCache::new_with_config(
            InMemoryIndexCacheConfig {
                max_cache_size_bytes: 64 * 1024 * 1024,
                max_item_size_bytes: 16 * 1024 * 1024,
            },
            None,
        )
        .unwrap(),
        series_ids_requested: AtomicUsize::new(0),
    });
    let cache: Arc<dyn IndexCache> = counting.clone();

    let registry = prometheus::Registry::new();
    let metrics = Arc::new(BucketStoreMetrics::new(Some(&registry)));
    let store = BucketStore::new(TENANT, bucket.clone(), "unused", metrics, Default::default());
    store.block_set.add(new_block(meta, index, bucket, cache)).unwrap();

    let unsharded = series_keys(decode_series(
        &store.series(&series_request("metric", 0, 400, false, 0)).unwrap(),
    ));
    assert_eq!(SERIES, unsharded.len());

    let mut requested_per_pass: Vec<Vec<usize>> = Vec::new();
    for _pass in 0..2 {
        let mut per_shard = Vec::new();
        let mut pass_union: Vec<SeriesKey> = Vec::new();
        for shard in 0..SHARDS {
            let before = counting.series_ids_requested.load(Ordering::SeqCst);
            let responses = store.series(&sharded_request(shard, SHARDS)).unwrap();
            per_shard.push(counting.series_ids_requested.load(Ordering::SeqCst) - before);
            pass_union.extend(series_keys(decode_series(&responses)));
        }
        pass_union.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(unsharded, pass_union, "the 16 shards must reproduce the unsharded result exactly");
        requested_per_pass.push(per_shard);
    }

    let first_pass = &requested_per_pass[0];
    assert!(first_pass[0] > 0);
    let rest: usize = first_pass[1..].iter().sum();
    assert!(
        (rest as f64) / ((SHARDS - 1) as f64) <= 0.2 * first_pass[0] as f64,
        "shards 1..15 requested {rest} series refs in total against {} for shard 0: {first_pass:?}",
        first_pass[0]
    );
    let second_pass_total: usize = requested_per_pass[1].iter().sum();
    assert!(
        (second_pass_total as f64) <= 0.2 * (SHARDS as f64) * first_pass[0] as f64,
        "the second pass must also drop postings before the fetch: {:?}",
        requested_per_pass[1]
    );

    let requests = counter_total(&registry, "cortex_bucket_store_series_hash_cache_requests_total");
    let hits = counter_total(&registry, "cortex_bucket_store_series_hash_cache_hits_total");
    assert!(requests > 0.0);
    assert!(hits / requests > 0.90, "hash cache hit ratio {hits}/{requests}");
}

struct ConcurrencyReader {
    inner: ObjectBucketReader,
    delay: Duration,
    reads: AtomicUsize,
    active: Mutex<(HashMap<String, usize>, HashMap<String, usize>)>,
    peak_index_blocks: AtomicUsize,
    peak_chunk_blocks: AtomicUsize,
    first_read: AtomicBool,
}

impl ConcurrencyReader {
    fn new(objects: HashMap<String, Vec<u8>>, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner: ObjectBucketReader::new(objects),
            delay,
            reads: AtomicUsize::new(0),
            active: Mutex::new((HashMap::new(), HashMap::new())),
            peak_index_blocks: AtomicUsize::new(0),
            peak_chunk_blocks: AtomicUsize::new(0),
            first_read: AtomicBool::new(false),
        })
    }
}

impl BucketReader for ConcurrencyReader {
    fn read_range(&self, name: &str, offset: u64, length: u64) -> std::io::Result<Vec<u8>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.first_read.store(true, Ordering::SeqCst);
        let block = name.split('/').next().unwrap_or_default().to_string();
        let is_chunk = name.contains("/chunks/");
        {
            let mut active = self.active.lock().unwrap();
            let (map, peak) = if is_chunk {
                (&mut active.1, &self.peak_chunk_blocks)
            } else {
                (&mut active.0, &self.peak_index_blocks)
            };
            *map.entry(block.clone()).or_insert(0) += 1;
            peak.fetch_max(map.len(), Ordering::SeqCst);
        }
        std::thread::sleep(self.delay);
        let result = self.inner.read_range(name, offset, length);
        {
            let mut active = self.active.lock().unwrap();
            let map = if is_chunk { &mut active.1 } else { &mut active.0 };
            if let Some(count) = map.get_mut(&block) {
                *count -= 1;
                if *count == 0 {
                    map.remove(&block);
                }
            }
        }
        result
    }

    fn object_size(&self, name: &str) -> std::io::Result<Option<u64>> {
        self.inner.object_size(name)
    }
}

const BLOCKS: usize = 8;
const BLOCK_SPAN: i64 = 400;
const SERIES_PER_BLOCK: usize = 40;

fn multiblock_store(delay: Duration) -> (tempfile::TempDir, BucketStore, Arc<ConcurrencyReader>, Vec<Arc<BucketBlock>>) {
    let dir = tempfile::tempdir().unwrap();
    let mut objects = HashMap::new();
    let mut staged = Vec::new();
    for b in 0..BLOCKS as i64 {
        let specs = (0..SERIES_PER_BLOCK)
            .map(|i| SeriesSpec {
                labels: labels_of("metric", i),
                samples: float_samples(b * BLOCK_SPAN..(b + 1) * BLOCK_SPAN, 10, i as f64),
            })
            .collect();
        let block = stage_block(dir.path(), b * BLOCK_SPAN, (b + 1) * BLOCK_SPAN, specs, 20, 0);
        let (meta, index, objs) = stage_objects(&block);
        objects.extend(objs);
        staged.push((meta, index));
    }
    let reader = ConcurrencyReader::new(objects, delay);
    let bucket: Arc<dyn BucketReader> = reader.clone();
    let store = BucketStore::new(
        TENANT,
        bucket.clone(),
        "unused",
        Arc::new(BucketStoreMetrics::new(None)),
        Default::default(),
    );
    let mut blocks = Vec::new();
    for (meta, index) in staged {
        let block = new_block(
            meta,
            index,
            bucket.clone(),
            mimir_storegateway::bucket::new_noop_index_cache(),
        );
        store.block_set.add(block.clone()).unwrap();
        blocks.push(block);
    }
    (dir, store, reader, blocks)
}

#[test]
fn parallel_multiblock_series_and_chunks_deterministic_and_concurrent() {
    let (_dir, store, reader, blocks) = multiblock_store(Duration::from_millis(30));
    let total_span = BLOCKS as i64 * BLOCK_SPAN;
    let request = series_request("metric", 0, total_span, false, 0);

    let responses = store.series(&request).unwrap();
    let series = decode_series(&responses);
    assert_eq!(SERIES_PER_BLOCK, series.len());
    for (i, s) in series.iter().enumerate() {
        assert_eq!(label_pairs("metric", i), s.labels);
        assert_eq!(
            digest(&float_samples(0..total_span, 10, i as f64)),
            digest(&s.samples()),
            "series {i} must hold the samples of every block in block order"
        );
    }
    assert!(
        reader.peak_index_blocks.load(Ordering::SeqCst) > 1,
        "series and postings were fetched one block at a time"
    );
    assert!(
        reader.peak_chunk_blocks.load(Ordering::SeqCst) > 1,
        "chunks were loaded one block at a time"
    );

    let again = decode_series(&store.series(&request).unwrap());
    assert_eq!(series_keys(series), series_keys(again));
    for block in &blocks {
        assert_eq!(0, block.pending_readers.load(Ordering::SeqCst));
    }
}

#[test]
fn parallel_multiblock_cancellation_aborts_promptly_without_pin_leaks() {
    let (_dir, store, reader, blocks) = multiblock_store(Duration::ZERO);
    let total_span = BLOCKS as i64 * BLOCK_SPAN;
    let request = series_request("metric", 0, total_span, false, 0);
    store.series(&request).unwrap();
    let full_reads = reader.reads.swap(0, Ordering::SeqCst);
    assert!(full_reads >= BLOCKS);

    let (_dir, store, reader, blocks_slow) = multiblock_store(Duration::from_millis(100));
    let started = Instant::now();
    let result = store.series_with_sink_cancelable(&request, &mut |_| Ok(()), &|| {
        reader.first_read.load(Ordering::SeqCst)
    });
    let elapsed = started.elapsed();
    let err = result.expect_err("a canceled query must fail");
    assert!(err.contains(ERR_CONTEXT_CANCELED), "unexpected error: {err}");
    assert!(
        elapsed < Duration::from_secs(2),
        "cancellation took {elapsed:?}"
    );
    assert!(
        reader.reads.load(Ordering::SeqCst) < full_reads,
        "a canceled query must not keep reading: {} reads against {full_reads}",
        reader.reads.load(Ordering::SeqCst)
    );
    for block in blocks.iter().chain(blocks_slow.iter()) {
        assert_eq!(0, block.pending_readers.load(Ordering::SeqCst), "canceled query leaked a block pin");
    }
    for block in &blocks_slow {
        block.close_and_wait().unwrap();
    }
}
