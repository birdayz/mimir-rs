#![allow(clippy::type_complexity)]
//! Regression tests for the store-gateway wedge: closing blocks under running queries,
//! uncoalesced index reads, a cold index cache, an empty series-bytes metric and queries that
//! outlive their client.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use common::*;
use futures::stream::BoxStream;
use futures::StreamExt;
use mimir_storage::shipper::{BlockMeta as ShipperBlockMeta, SourceType};
use mimir_storage::tsdb_blocks::indexcache::remote::{MockRemoteCache, RemoteIndexCache};
use mimir_storage::tsdb_blocks::indexcache::{
    canonical_label_matchers_key, InMemoryIndexCache, InMemoryIndexCacheConfig, IndexCache, Label,
    ALL_CACHE_TYPES,
};
use mimir_storage::BucketClient;
use mimir_storegateway::bucket::{BucketBlock, BucketReader, BucketStore, ObjectBucketReader};
use mimir_storegateway::bucket_index_postings::{
    PostingsSelectionStrategy, WorstCaseFetchedDataStrategy,
};
use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;
use mimir_storegateway::bucket_store_metrics::BucketStoreMetrics;
use mimir_storegateway::bucket_stores::BucketStores;
use mimir_storegateway::postings_codec;
use mimir_storegateway::stats::SafeQueryStats;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOpts,
    PutOptions, PutPayload, PutResult,
};

fn series_specs(count: usize) -> Vec<SeriesSpec> {
    (0..count)
        .map(|i| SeriesSpec {
            labels: labels_of("metric", i),
            samples: float_samples(0..400, 10, i as f64),
        })
        .collect()
}

fn strategy() -> Arc<dyn PostingsSelectionStrategy> {
    Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    })
}

/// Object store that delays every ranged read once armed and tracks the reads in flight.
#[derive(Debug)]
struct DelayStore {
    inner: InMemory,
    delay_ms: AtomicU64,
    ranged_gets: AtomicUsize,
}

impl DelayStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: InMemory::new(),
            delay_ms: AtomicU64::new(0),
            ranged_gets: AtomicUsize::new(0),
        })
    }
}

impl std::fmt::Display for DelayStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DelayStore")
    }
}

#[async_trait]
impl ObjectStore for DelayStore {
    async fn put_opts(&self, l: &ObjPath, p: PutPayload, o: PutOptions) -> object_store::Result<PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(&self, l: &ObjPath, o: PutMultipartOpts) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &ObjPath, o: GetOptions) -> object_store::Result<GetResult> {
        let delay = self.delay_ms.load(Ordering::SeqCst);
        if o.range.is_some() && !o.head && delay > 0 {
            self.ranged_gets.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(delay)).await;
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

fn delayed_stores(
    series: usize,
    registry: Option<&prometheus::Registry>,
    max_concurrent: i64,
) -> (BucketStores, Arc<DelayStore>, tempfile::TempDir, tempfile::TempDir, StagedBlock) {
    let delay_store = DelayStore::new();
    let bucket = BucketClient::from_object_store(delay_store.clone(), "test", "INMEMORY");
    let stage = tempfile::tempdir().unwrap();
    let block = stage_block(stage.path(), 0, 400, series_specs(series), 20, 0);
    upload_blocks(&bucket, &[(TENANT, &[&block])]);
    let sync = tempfile::tempdir().unwrap();
    let mut cfg = mimir_config::BucketStoreConfig::default();
    cfg.index_header.lazy_loading_enabled = true;
    cfg.max_concurrent = max_concurrent;
    let stores = match registry {
        Some(r) => BucketStores::with_registry(bucket, Some(r)),
        None => BucketStores::new(bucket),
    }
    .try_with_bucket_store_config(cfg)
    .unwrap()
    .with_sync_dir(sync.path().to_string_lossy().into_owned());
    stores.initial_sync().unwrap();
    // Load the lazy index-header without touching the cache entries the tests rely on.
    let warm = stores
        .series(TENANT, &series_request("warmup-no-such-metric", 0, 400, false, 0))
        .unwrap();
    assert!(decode_series(&warm).is_empty());
    (stores, delay_store, stage, sync, block)
}

#[test]
fn concurrent_series_and_block_unload_never_hits_lazy_reader_closed() {
    let (stores, delay_store, _stage, _sync, block) = delayed_stores(100, None, 100);
    let store = stores.get_store(TENANT).unwrap();
    delay_store.delay_ms.store(40, Ordering::SeqCst);

    let queries = 6;
    let handles: Vec<_> = (0..queries)
        .map(|_| {
            let store = store.clone();
            std::thread::spawn(move || store.series(&series_request("metric", 0, 400, false, 0)))
        })
        .collect();

    let deadline = Instant::now() + Duration::from_secs(10);
    while delay_store.ranged_gets.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "no query reached the bucket");
        std::thread::sleep(Duration::from_millis(2));
    }
    let removed = Instant::now();
    store.remove_block(block.id).unwrap();
    let remove_took = removed.elapsed();

    let mut answered = 0;
    for handle in handles {
        let responses = handle.join().unwrap().unwrap_or_else(|err| {
            panic!("a query running while its block was unloaded failed: {err}")
        });
        let series = decode_series(&responses);
        if !series.is_empty() {
            assert_eq!(100, series.len());
            answered += 1;
        }
    }
    assert!(answered >= 1, "at least one query must have been pinned before the removal");
    assert!(
        remove_took >= Duration::from_millis(40),
        "remove_block must wait for the running queries, returned after {remove_took:?}"
    );
    assert_eq!(0, store.block_set.len());
    stores.close_all().unwrap();
}

fn gate_in_flight(registry: &prometheus::Registry) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.get_name() == "cortex_bucket_stores_gate_queries_in_flight")
        .flat_map(|family| family.get_metric().iter())
        .filter(|m| m.get_label().iter().any(|l| l.get_name() == "gate" && l.get_value() == "query"))
        .map(|m| m.get_gauge().get_value())
        .sum()
}

#[test]
fn series_stream_cancels_promptly_on_client_drop_and_releases_query_gate() {
    let registry = prometheus::Registry::new();
    let (stores, delay_store, _stage, _sync, _block) = delayed_stores(50, Some(&registry), 1);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    delay_store.delay_ms.store(200, Ordering::SeqCst);

    let (exit_after_drop, in_flight_while_running) = rt.block_on(async {
        let mut stream = stores.series_stream(TENANT, series_request("metric", 0, 400, false, 0));
        let first = stream.next().await.expect("hints frame").expect("hints frame is ok");
        assert!(matches!(
            first.result,
            Some(mimir_proto::storepb::series_response::Result::ResponseHints(_))
        ));
        let in_flight = gate_in_flight(&registry);
        drop(stream);
        let dropped = Instant::now();
        while gate_in_flight(&registry) > 0.0 {
            assert!(dropped.elapsed() < Duration::from_secs(5), "the query gate was never released");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        (dropped.elapsed(), in_flight)
    });
    assert_eq!(1.0, in_flight_while_running, "the query must hold the gate while it runs");
    assert!(
        exit_after_drop < Duration::from_millis(500),
        "the query kept running {exit_after_drop:?} after its client went away"
    );

    // The gate has a single slot: the next query only succeeds if the first one released it.
    delay_store.delay_ms.store(0, Ordering::SeqCst);
    let responses = stores.series(TENANT, &series_request("metric", 0, 400, false, 0)).unwrap();
    assert_eq!(50, decode_series(&responses).len());
    stores.close_all().unwrap();
}

#[test]
fn series_stream_with_stalled_client_stops_on_close_all_and_drains_to_unavailable() {
    let (stores, _delay_store, _stage, _sync, _block) = delayed_stores(50, None, 1);
    let stores = Arc::new(stores);
    let stream = stores.series_stream(TENANT, series_request("metric", 0, 400, false, 1));
    // The client never reads: the producer fills the response buffer and blocks sending.
    std::thread::sleep(Duration::from_millis(500));

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let closer = Arc::clone(&stores);
    let started = Instant::now();
    std::thread::spawn(move || {
        let _ = done_tx.send(closer.close_all());
    });
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("close_all must not wait for a client that stopped reading")
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "close_all took {:?}",
        started.elapsed()
    );

    let items: Vec<_> = futures::executor::block_on(stream.collect::<Vec<_>>());
    assert!(items.len() >= 2, "buffered responses are delivered before the terminal error");
    let last = items.last().unwrap().as_ref().expect_err("a canceled stream must not end cleanly");
    assert_eq!(tonic::Code::Unavailable, last.code());
}

/// A bucket reader that counts range reads per object kind and can delay them.
struct CountingReader {
    inner: ObjectBucketReader,
    index_reads: AtomicUsize,
    chunk_reads: AtomicUsize,
    delay_ms: AtomicU64,
}

impl CountingReader {
    fn new(objects: HashMap<String, Vec<u8>>) -> Arc<Self> {
        Arc::new(Self {
            inner: ObjectBucketReader::new(objects),
            index_reads: AtomicUsize::new(0),
            chunk_reads: AtomicUsize::new(0),
            delay_ms: AtomicU64::new(0),
        })
    }

    fn reads(&self) -> (usize, usize) {
        (
            self.index_reads.load(Ordering::SeqCst),
            self.chunk_reads.load(Ordering::SeqCst),
        )
    }

    fn reset(&self) {
        self.index_reads.store(0, Ordering::SeqCst);
        self.chunk_reads.store(0, Ordering::SeqCst);
    }
}

impl BucketReader for CountingReader {
    fn read_range(&self, name: &str, offset: u64, length: u64) -> std::io::Result<Vec<u8>> {
        if name.ends_with("/index") {
            self.index_reads.fetch_add(1, Ordering::SeqCst);
        } else if name.contains("/chunks/") {
            self.chunk_reads.fetch_add(1, Ordering::SeqCst);
        }
        let delay = self.delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            std::thread::sleep(Duration::from_millis(delay));
        }
        self.inner.read_range(name, offset, length)
    }

    fn object_size(&self, name: &str) -> std::io::Result<Option<u64>> {
        self.inner.object_size(name)
    }
}

fn stage_objects(blocks: &[&StagedBlock]) -> (HashMap<String, Vec<u8>>, Vec<(ShipperBlockMeta, Vec<u8>)>) {
    let mut objects = HashMap::new();
    let mut staged = Vec::new();
    for block in blocks {
        let index = std::fs::read(block.dir.join("index")).unwrap();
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
        staged.push((meta, index));
    }
    (objects, staged)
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

fn family_samples(
    registry: &prometheus::Registry,
    name: &str,
    data_type: &str,
    stage: Option<&str>,
) -> (f64, u64) {
    let mut sum = 0.0;
    let mut count = 0;
    for family in registry.gather().iter().filter(|f| f.get_name() == name) {
        for m in family.get_metric() {
            let label = |n: &str| m.get_label().iter().find(|l| l.get_name() == n).map(|l| l.get_value());
            if label("data_type") != Some(data_type) {
                continue;
            }
            if let Some(stage) = stage {
                if label("stage") != Some(stage) {
                    continue;
                }
            }
            sum += m.get_summary().get_sample_sum();
            count += m.get_summary().get_sample_count();
        }
    }
    (sum, count)
}

#[test]
fn preload_series_coalesces_ranges_populates_index_cache_and_observes_series_bytes() {
    let stage = tempfile::tempdir().unwrap();
    let block = stage_block(stage.path(), 0, 400, series_specs(200), 20, 0);
    let (objects, staged) = stage_objects(&[&block]);
    let reader = CountingReader::new(objects);
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(BucketStoreMetrics::new(Some(&registry)));
    let cache = Arc::new(RemoteIndexCache::new(Arc::new(MockRemoteCache::new()), None).unwrap());
    let store = BucketStore::new(TENANT, reader.clone(), "unused", metrics, Default::default());
    for (meta, index) in staged {
        let bucket: Arc<dyn BucketReader> = reader.clone();
        store
            .block_set
            .add(Arc::new(new_block(meta, index, bucket, cache.clone())))
            .unwrap();
    }

    let req = series_request("metric", 0, 400, false, 0);
    let cold = decode_series(&store.series(&req).unwrap());
    assert_eq!(200, cold.len());
    assert!(cold.iter().all(|s| s.chunks.len() == 2));
    let (index_reads, chunk_reads) = reader.reads();
    assert!(
        (1..=5).contains(&index_reads),
        "cold query must coalesce index reads, made {index_reads}"
    );
    assert!(
        (1..=5).contains(&chunk_reads),
        "cold query must coalesce chunk reads, made {chunk_reads}"
    );

    let (series_bytes, _) = family_samples(&registry, "cortex_bucket_store_series_data_size_fetched_bytes", "series", None);
    assert!(series_bytes > 0.0, "series-bytes must be observed, got {series_bytes}");
    let (fetched, _) = family_samples(&registry, "cortex_bucket_store_series_data_fetched", "series", Some(""));
    assert_eq!(200.0, fetched, "every series is fetched from the bucket exactly once");

    let totals = |cache: &RemoteIndexCache| {
        ALL_CACHE_TYPES.iter().fold((0.0, 0.0), |(req, hit), typ| {
            (req + cache.requests(typ), hit + cache.hits(typ))
        })
    };
    let (requests_before, hits_before) = totals(&cache);
    reader.reset();
    let warm = decode_series(&store.series(&req).unwrap());
    assert_eq!(200, warm.len());
    assert_eq!((0, chunk_reads), reader.reads(), "a warm query reads no index bytes");
    let (requests_after, hits_after) = totals(&cache);
    let requests = requests_after - requests_before;
    let hit_rate = (hits_after - hits_before) / requests;
    assert!(requests > 0.0 && hit_rate >= 0.95, "warm index cache hit rate {hit_rate}");
}

#[test]
fn postings_cache_uses_snappy_codec_and_deduplicates_concurrent_expanded_postings() {
    let stage = tempfile::tempdir().unwrap();
    let staged_block = stage_block(stage.path(), 0, 400, series_specs(50), 20, 0);
    let (objects, staged) = stage_objects(&[&staged_block]);
    let (meta, index) = staged.into_iter().next().unwrap();
    let matchers = vec![LabelMatcher::new(MatchType::Equal, "__name__", "metric").unwrap()];
    let make_block = |cache: Arc<dyn IndexCache>| {
        let reader = CountingReader::new(objects.clone());
        let bucket: Arc<dyn BucketReader> = reader.clone();
        (new_block(meta.clone(), index.clone(), bucket, cache), reader)
    };

    // Baseline: what a single expansion costs.
    let (baseline_block, baseline_reader) = make_block(mimir_storegateway::bucket::new_noop_index_cache());
    let stats = SafeQueryStats::new();
    let (expected_refs, _) = baseline_block
        .index_reader(strategy())
        .expanded_postings_promise(&matchers, &stats)
        .unwrap();
    assert_eq!(50, expected_refs.len());
    let single = baseline_reader.reads().0;
    assert!(single > 0);

    let cache = InMemoryIndexCache::new_with_config(
        InMemoryIndexCacheConfig {
            max_cache_size_bytes: 64 * 1024 * 1024,
            max_item_size_bytes: 16 * 1024 * 1024,
        },
        None,
    )
    .unwrap();
    let (block, reader) = make_block(cache.clone());
    reader.delay_ms.store(80, Ordering::SeqCst);
    let threads = 8;
    let barrier = Barrier::new(threads);
    let results: Vec<Vec<u64>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(|| {
                    let index = block.index_reader(strategy());
                    barrier.wait();
                    let stats = SafeQueryStats::new();
                    index.expanded_postings_promise(&matchers, &stats).unwrap().0
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert!(results.iter().all(|r| *r == expected_refs));
    assert_eq!(
        single,
        reader.reads().0,
        "concurrent callers must share one expansion instead of running {threads}"
    );

    // Postings and expanded postings are cached with the upstream snappy codec.
    let label = Label::new("__name__", "metric");
    let mut cached = cache.FetchMultiPostings(&(), TENANT, block.meta.ulid, std::slice::from_ref(&label));
    let (bytes, hit) = cached.next();
    let bytes = bytes.filter(|_| hit).expect("postings must be cached");
    assert!(postings_codec::is_diff_varint_snappy_with_matchers_encoded_postings(&bytes));
    let (mut postings, key, pending) = postings_codec::diff_varint_snappy_matchers_decode(&bytes).unwrap();
    assert_eq!("__name__=metric", key);
    assert!(pending.is_empty());
    let raw = postings_codec::expand_postings(&mut postings).unwrap();
    assert_eq!(50, raw.len());
    assert!(raw.iter().map(|r| r * 16).eq(expected_refs.iter().copied()));

    let key = canonical_label_matchers_key(&[mimir_storage::tsdb_blocks::indexcache::LabelMatcher::new(
        mimir_storage::tsdb_blocks::indexcache::MatchType::Equal,
        "__name__",
        "metric",
    )]);
    let (data, hit) = cache.FetchExpandedPostings(&(), TENANT, block.meta.ulid, key.clone(), strategy().name());
    let data = data.filter(|_| hit).expect("expanded postings must be cached");
    assert!(postings_codec::is_diff_varint_snappy_with_matchers_encoded_postings(&data));
    let (mut postings, cached_key, _) = postings_codec::diff_varint_snappy_matchers_decode(&data).unwrap();
    assert_eq!(key, cached_key);
    assert_eq!(expected_refs, postings_codec::expand_postings(&mut postings).unwrap());

    // A later query is served from the cache without touching the bucket.
    reader.reset();
    let stats = SafeQueryStats::new();
    let (refs, _) = block.index_reader(strategy()).expanded_postings_promise(&matchers, &stats).unwrap();
    assert_eq!(expected_refs, refs);
    assert_eq!((0, 0), reader.reads());
}

#[test]
fn block_pins_delay_close_and_readers_never_leak_pending_counts() {
    let stage = tempfile::tempdir().unwrap();
    let staged_block = stage_block(stage.path(), 0, 400, series_specs(10), 20, 0);
    let (objects, staged) = stage_objects(&[&staged_block]);
    let (meta, index) = staged.into_iter().next().unwrap();
    let reader: Arc<dyn BucketReader> = CountingReader::new(objects);
    let block = Arc::new(new_block(
        meta,
        index,
        reader,
        mimir_storegateway::bucket::new_noop_index_cache(),
    ));

    let pin = block.try_pin().expect("an open block can be pinned");
    let closed = Arc::new(AtomicBool::new(false));
    let closer = {
        let (block, closed) = (block.clone(), closed.clone());
        std::thread::spawn(move || {
            block.close_and_wait().unwrap();
            closed.store(true, Ordering::SeqCst);
        })
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while !block.closed.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "close_and_wait never marked the block closed");
        std::thread::sleep(Duration::from_millis(2));
    }
    std::thread::sleep(Duration::from_millis(100));
    assert!(!closed.load(Ordering::SeqCst), "close_and_wait returned while a query held a pin");
    assert!(block.try_pin().is_none(), "a closing block must refuse new pins");
    drop(pin);
    closer.join().unwrap();
    assert!(closed.load(Ordering::SeqCst));
    assert_eq!(0, block.pending_readers.load(Ordering::SeqCst));

    let fresh = {
        let stage = tempfile::tempdir().unwrap();
        let staged_block = stage_block(stage.path(), 0, 400, series_specs(10), 20, 0);
        let (objects, staged) = stage_objects(&[&staged_block]);
        let (meta, index) = staged.into_iter().next().unwrap();
        let reader: Arc<dyn BucketReader> = CountingReader::new(objects);
        Arc::new(new_block(meta, index, reader, mimir_storegateway::bucket::new_noop_index_cache()))
    };
    {
        let _chunks = fresh.chunk_reader();
        assert_eq!(1, fresh.pending_readers.load(Ordering::SeqCst));
    }
    assert_eq!(0, fresh.pending_readers.load(Ordering::SeqCst), "a dropped chunk reader must release its count");

    let first = fresh.index_reader(strategy());
    let second = fresh.index_reader(strategy());
    first.close();
    drop(first);
    assert_eq!(1, fresh.pending_readers.load(Ordering::SeqCst), "close followed by drop must release once");
    drop(second);
    assert_eq!(0, fresh.pending_readers.load(Ordering::SeqCst));
}
