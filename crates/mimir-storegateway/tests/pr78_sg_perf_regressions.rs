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
use mimir_tsdb::labels::Labels;
use ulid::Ulid;

#[test]
fn hashcache_four_generation_gc_eviction_and_bounds() {
    let per_generation = 10u64;
    let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_generation);
    assert_eq!(per_generation, cache.max_entries_per_generation());
    assert_eq!(1, SeriesHashCache::new(1).max_entries_per_generation());

    let first = cache.get_block_cache(TENANT, "a");
    for id in 0..per_generation {
        first.store(id, id * 7);
    }
    for round in 1..NUM_GENERATIONS as u64 {
        let current = cache.get_block_cache(TENANT, "a");
        assert_eq!(
            Some(21),
            current.fetch(3),
            "entries must survive {round} rotations"
        );
        for id in round * 100..round * 100 + per_generation {
            current.store(id, id + 1);
        }
    }
    let current = cache.get_block_cache(TENANT, "a");
    assert_eq!(None, current.fetch(3), "the oldest generation must be evicted");
    assert_eq!(Some(101), current.fetch(100));
    assert_eq!(Some(301), current.fetch(300));
    assert_eq!(Some(21), first.fetch(3), "an already handed out reference keeps its generations");

    let dup = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_generation);
    let block = dup.get_block_cache(TENANT, "dup");
    for _ in 0..100 {
        block.store(5, 55);
    }
    for _ in 0..(NUM_GENERATIONS * 2) {
        assert_eq!(Some(55), dup.get_block_cache(TENANT, "dup").fetch(5), "duplicate stores must not rotate generations");
    }

    let isolated = SeriesHashCache::new(1024 * 1024);
    let x = isolated.get_block_cache(TENANT, "x");
    let y = isolated.get_block_cache(TENANT, "y");
    x.store(1, 111);
    y.store(1, 222);
    assert_eq!(Some(111), x.fetch(1));
    assert_eq!(Some(222), y.fetch(1));
    assert_eq!(None, x.fetch(2));
    let shared = Arc::new(isolated);
    let provider = shared.get_block_cache_provider(TENANT, "x");
    assert_eq!(Some(111), provider.series_hash_cache().fetch(1));

    let bounded = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 100);
    let total = 10_000u64;
    for id in 0..total {
        bounded.get_block_cache(TENANT, "b").store(id, id);
    }
    let latest = bounded.get_block_cache(TENANT, "b");
    let live = (0..total).filter(|id| latest.fetch(*id).is_some()).count();
    assert!(live <= NUM_GENERATIONS * 100, "{live} entries exceed the configured bound");
    assert!(live >= 100);
    assert!(latest.fetch(total - 1).is_some());
    assert!(latest.fetch(0).is_none());

    let stress = SeriesHashCache::new(16 * 1024 * 1024);
    std::thread::scope(|scope| {
        for worker in 0..8u64 {
            let stress = &stress;
            scope.spawn(move || {
                let block = stress.get_block_cache(TENANT, "stress");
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
    let block = stress.get_block_cache(TENANT, "stress");
    for worker in 0..3u64 {
        for id in 0..5_000u64 {
            let id = id * 8 + worker;
            assert_eq!(Some(id.wrapping_mul(31)), block.fetch(id));
        }
    }
}

#[test]
fn hashcache_zero_budget_disables_caching() {
    let cache = SeriesHashCache::new(0);
    assert_eq!(0, cache.max_entries_per_generation());
    let block = cache.get_block_cache(TENANT, "disabled");
    for id in 0..100u64 {
        block.store(id, id + 1);
    }
    for id in 0..100u64 {
        assert_eq!(None, block.fetch(id));
        assert_eq!(None, cache.get_block_cache(TENANT, "disabled").fetch(id));
    }
    assert_eq!(0, cache.tracked_block_count());
}

#[test]
fn hashcache_held_handle_respects_the_admission_cap() {
    let per_generation = 10u64;
    let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_generation);
    let held = cache.get_block_cache(TENANT, "held");
    for id in 0..1_000u64 {
        held.store(id, id + 1);
    }
    let retained = (0..1_000u64).filter(|id| held.fetch(*id).is_some()).count();
    assert_eq!(per_generation as usize, retained);
    held.store(0, 99);
    assert_eq!(Some(99), held.fetch(0), "an admitted key can still be updated when the generation is full");
}

#[test]
fn hashcache_held_handle_does_not_write_to_an_evicted_generation() {
    let per_generation = 4u64;
    let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_generation);
    let held = cache.get_block_cache(TENANT, "held");
    held.store(1, 10);
    let filler = cache.get_block_cache(TENANT, "filler");
    for id in 0..per_generation - 1 {
        filler.store(id, 1);
    }
    assert_eq!(Some(10), held.fetch(1));

    for round in 1..=NUM_GENERATIONS as u64 {
        let filler = cache.get_block_cache(TENANT, "filler");
        for id in 0..per_generation {
            filler.store(round * 100 + id, 1);
        }
    }

    held.store(1, 99);
    held.store(2, 20);
    assert_eq!(Some(10), held.fetch(1), "an evicted generation must not be written through a held handle");
    assert_eq!(None, held.fetch(2));
    assert_eq!(None, cache.get_block_cache(TENANT, "held").fetch(1));
}

#[test]
fn hashcache_empty_blocks_allocate_no_entries() {
    let cache = SeriesHashCache::new(1024 * 1024);
    for block in 0..100 {
        let handle = cache.get_block_cache(TENANT, &format!("empty-{block}"));
        assert_eq!(None, handle.fetch(0));
    }
    assert_eq!(0, cache.tracked_block_count());

    cache.get_block_cache(TENANT, "used").store(1, 2);
    assert_eq!(1, cache.tracked_block_count());
}

#[test]
fn hashcache_keys_entries_by_tenant_and_block() {
    let cache = SeriesHashCache::new(1024 * 1024);
    cache.get_block_cache("tenant-a", "block").store(7, 111);
    let b = cache.get_block_cache("tenant-b", "block");
    assert_eq!(None, b.fetch(7));
    b.store(7, 222);
    assert_eq!(Some(111), cache.get_block_cache("tenant-a", "block").fetch(7));
    assert_eq!(Some(222), cache.get_block_cache("tenant-b", "block").fetch(7));
}

#[test]
fn hashcache_synchronized_contenders_rotate_a_full_generation_once() {
    const WORKERS: u64 = 8;
    let per_generation = 64u64;
    let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_generation);
    let marker = 7u64;
    let mut filler = 1_000u64;

    for round in 0..NUM_GENERATIONS as u64 {
        let handle = cache.get_block_cache(TENANT, "race");
        if round == 0 {
            handle.store(marker, 4_242);
        }
        for _ in 0..2 * per_generation {
            handle.store(filler, filler);
            filler += 1;
        }

        let barrier = std::sync::Barrier::new(WORKERS as usize);
        std::thread::scope(|scope| {
            for worker in 0..WORKERS {
                let (cache, barrier) = (&cache, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    let block = cache.get_block_cache(TENANT, "race");
                    let own = 1_000_000 + round * 100 + worker;
                    block.store(own, own ^ 0xabcd);
                    assert_eq!(Some(own ^ 0xabcd), block.fetch(own), "worker {worker} lost its own admitted key in round {round}");
                    if round + 1 < NUM_GENERATIONS as u64 {
                        assert_eq!(Some(4_242), block.fetch(marker), "round {round} rotated more than once");
                    }
                });
            }
        });

        let fresh = cache.get_block_cache(TENANT, "race");
        let expected = (round + 1 < NUM_GENERATIONS as u64).then_some(4_242);
        assert_eq!(expected, fresh.fetch(marker), "marker age is wrong after round {round}");
    }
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
    new_tenant_block(TENANT, meta, index, bucket, cache)
}

fn new_tenant_block(
    tenant: &str,
    meta: ShipperBlockMeta,
    index: Vec<u8>,
    bucket: Arc<dyn BucketReader>,
    cache: Arc<dyn IndexCache>,
) -> Arc<BucketBlock> {
    Arc::new(BucketBlock::new(
        tenant.to_string(),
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

fn tenant_labels(prefix: &str, i: usize) -> Labels {
    Labels::from_pairs([("__name__", "metric"), ("i", format!("{prefix}{i:02}").as_str())])
}

#[test]
fn sharded_series_never_reuse_another_tenants_hashes_for_the_same_block_ulid() {
    const SERIES: usize = 64;
    const SHARDS: usize = 4;
    let dir = tempfile::tempdir().unwrap();
    let stage = |prefix: &str| {
        let path = dir.path().join(prefix);
        std::fs::create_dir_all(&path).unwrap();
        let specs = (0..SERIES)
            .map(|i| SeriesSpec {
                labels: tenant_labels(prefix, i),
                samples: float_samples(0..400, 10, i as f64),
            })
            .collect();
        stage_block(&path, 0, 400, specs, 20, 0)
    };
    let block_a = stage("a");
    let block_b = stage("b");
    let (meta_a, index_a, objects_a) = stage_objects(&block_a);
    let (mut meta_b, index_b, objects_b) = stage_objects(&block_b);
    meta_b.ulid = block_a.id;
    let (from, to) = (block_b.id.to_string(), block_a.id.to_string());
    let objects_b: HashMap<String, Vec<u8>> = objects_b
        .into_iter()
        .map(|(name, data)| (name.replacen(&from, &to, 1), data))
        .collect();

    let shared = Arc::new(SeriesHashCache::new(64 * 1024 * 1024));
    let open = |tenant: &str, meta, index, objects| {
        let bucket: Arc<dyn BucketReader> = Arc::new(ObjectBucketReader::new(objects));
        let mut store = BucketStore::new(
            tenant,
            bucket.clone(),
            "unused",
            Arc::new(BucketStoreMetrics::new(None)),
            Default::default(),
        );
        store.series_hash_cache = Arc::clone(&shared);
        let block = new_tenant_block(
            tenant,
            meta,
            index,
            bucket,
            mimir_storegateway::bucket::new_noop_index_cache(),
        );
        store.block_set.add(block).unwrap();
        store
    };
    let tenant_a = open("tenant-a", meta_a, index_a, objects_a);
    let tenant_b = open("tenant-b", meta_b, index_b, objects_b);

    let sharded_union = |store: &BucketStore| {
        let mut union: Vec<SeriesKey> = Vec::new();
        for shard in 0..SHARDS {
            let responses = store.series(&sharded_request(shard, SHARDS)).unwrap();
            union.extend(series_keys(decode_series(&responses)));
        }
        union.sort_by(|a, b| a.0.cmp(&b.0));
        union
    };
    let unsharded = |store: &BucketStore| {
        series_keys(decode_series(
            &store.series(&series_request("metric", 0, 400, false, 0)).unwrap(),
        ))
    };

    let expected_a = unsharded(&tenant_a);
    let expected_b = unsharded(&tenant_b);
    assert_eq!(SERIES, expected_a.len());
    assert_eq!(SERIES, expected_b.len());
    assert!(expected_a.iter().all(|s| s.0[1].1.starts_with('a')));
    assert!(expected_b.iter().all(|s| s.0[1].1.starts_with('b')));

    let assert_per_shard = |store: &BucketStore, expected: &[SeriesKey], tenant: &str| {
        let mut seen: Vec<SeriesKey> = Vec::new();
        for shard in 0..SHARDS {
            let responses = store.series(&sharded_request(shard, SHARDS)).unwrap();
            let returned = series_keys(decode_series(&responses));
            for series in &returned {
                let labels = Labels::from_pairs(series.0.iter().map(|(n, v)| (n.as_str(), v.as_str())));
                assert_eq!(
                    shard as u64,
                    labels.stable_hash() % SHARDS as u64,
                    "{tenant} returned {:?} on shard {shard}, which does not own it",
                    series.0
                );
            }
            let owned: Vec<&SeriesKey> = expected
                .iter()
                .filter(|series| {
                    let labels = Labels::from_pairs(series.0.iter().map(|(n, v)| (n.as_str(), v.as_str())));
                    labels.stable_hash() % SHARDS as u64 == shard as u64
                })
                .collect();
            assert_eq!(owned.len(), returned.len(), "{tenant} shard {shard} returned the wrong number of series");
            for series in owned {
                assert!(returned.contains(series), "{tenant} shard {shard} is missing {:?}", series.0);
            }
            seen.extend(returned);
        }
        seen.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(expected, seen.as_slice(), "{tenant} lost or duplicated series across shards");
    };

    for _ in 0..2 {
        assert_eq!(expected_a, sharded_union(&tenant_a), "tenant-a lost or mis-sharded series");
        assert_eq!(expected_b, sharded_union(&tenant_b), "tenant-b lost or mis-sharded series");
        assert_per_shard(&tenant_a, &expected_a, "tenant-a");
        assert_per_shard(&tenant_b, &expected_b, "tenant-b");
    }
}
