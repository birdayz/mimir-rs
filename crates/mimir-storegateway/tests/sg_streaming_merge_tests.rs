#![allow(clippy::type_complexity)]
//! Streaming k-way merge, chunk-length clamping and limiter behaviour of the store-gateway
//! `Series` path.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use common::*;
use mimir_proto::storepb::SeriesRequest;
use mimir_storage::shipper::{BlockMeta as ShipperBlockMeta, SourceType};
use mimir_storegateway::bucket::{BucketBlock, BucketReader, BucketStore, ObjectBucketReader};
use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;
use mimir_storegateway::bucket_store_metrics::BucketStoreMetrics;
use mimir_storegateway::limiter::{ChunksLimiter, Limiter, SeriesLimiter};
use mimir_storegateway::series_refs::{chunk_ref, clamp_last_chunk_length, seriesChunkRef};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::compact::DecodedSample;
use mimir_tsdb::labels::Labels;

type SeriesKey = (Vec<(String, String)>, Vec<(i64, i64, Vec<(i64, String)>)>);

const SERIES: usize = 20;
const RANGES: [(i64, i64); 4] = [(0, 400), (200, 600), (100, 300), (500, 900)];

struct CountingReader {
    inner: ObjectBucketReader,
    chunk_bytes_requested: AtomicU64,
}

impl BucketReader for CountingReader {
    fn read_range(&self, name: &str, offset: u64, length: u64) -> std::io::Result<Vec<u8>> {
        if name.contains("/chunks/") {
            self.chunk_bytes_requested.fetch_add(length, Ordering::SeqCst);
        }
        self.inner.read_range(name, offset, length)
    }

    fn object_size(&self, name: &str) -> std::io::Result<Option<u64>> {
        self.inner.object_size(name)
    }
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

fn open_store(
    blocks: &[(i64, i64, Vec<SeriesSpec>)],
    samples_per_chunk: usize,
    gap_bytes: u64,
) -> (tempfile::TempDir, BucketStore, Arc<CountingReader>) {
    let dir = tempfile::tempdir().unwrap();
    let mut objects = HashMap::new();
    let mut staged = Vec::new();
    for (mint, maxt, specs) in blocks {
        let block = stage_block(dir.path(), *mint, *maxt, specs.clone(), samples_per_chunk, 0);
        let (meta, index, objs) = stage_objects(&block);
        objects.extend(objs);
        staged.push((meta, index));
    }
    let reader = Arc::new(CountingReader {
        inner: ObjectBucketReader::new(objects),
        chunk_bytes_requested: AtomicU64::new(0),
    });
    let bucket: Arc<dyn BucketReader> = reader.clone();
    let store = BucketStore::new(
        TENANT,
        bucket.clone(),
        "unused",
        Arc::new(BucketStoreMetrics::new(None)),
        Default::default(),
    );
    for (meta, index) in staged {
        let block = Arc::new(BucketBlock::new(
            TENANT.to_string(),
            meta,
            bucket.clone(),
            "unused".to_string(),
            mimir_storegateway::bucket::new_noop_index_cache(),
            Arc::new(IndexBytesHeaderReader::new(index).unwrap()),
            mimir_storegateway::partitioner::new_gap_based_partitioners(gap_bytes, gap_bytes, gap_bytes, None),
        ));
        store.block_set.add(block).unwrap();
    }
    (dir, store, reader)
}

fn present(series: usize, block: usize) -> bool {
    !(series + block).is_multiple_of(3)
}

fn block_samples(series: usize, block: usize) -> Vec<DecodedSample> {
    let (lo, hi) = RANGES[block];
    let phase = block as i64 * 10;
    let first = lo + (phase - lo.rem_euclid(40)).rem_euclid(40);
    float_samples(first..hi, 40, series as f64)
}

fn four_blocks() -> Vec<(i64, i64, Vec<SeriesSpec>)> {
    RANGES
        .iter()
        .enumerate()
        .map(|(b, (lo, hi))| {
            let specs = (0..SERIES)
                .filter(|i| present(*i, b))
                .map(|i| SeriesSpec {
                    labels: labels_of("metric", i),
                    samples: block_samples(i, b),
                })
                .collect();
            (*lo, *hi, specs)
        })
        .collect()
}

fn expected_digest(series: usize, mint: i64, maxt: i64) -> Vec<(i64, String)> {
    let mut all = Vec::new();
    for b in 0..RANGES.len() {
        if present(series, b) {
            all.extend(block_samples(series, b));
        }
    }
    let mut digest = digest(&all);
    digest.retain(|(t, _)| *t >= mint && *t <= maxt);
    digest.sort();
    digest
}

fn keys(series: Vec<SeriesOut>) -> Vec<SeriesKey> {
    series
        .into_iter()
        .map(|s| {
            let chunks = s
                .chunks
                .iter()
                .map(|c| (c.min_time, c.max_time, digest(&c.samples)))
                .collect();
            (s.labels, chunks)
        })
        .collect()
}

fn assert_chunks_sorted(series: &SeriesOut) {
    assert!(
        series
            .chunks
            .windows(2)
            .all(|w| (w[0].min_time, w[0].max_time) <= (w[1].min_time, w[1].max_time)),
        "chunks of {:?} are not in (min_time, max_time) order",
        series.labels
    );
}

#[test]
fn multi_block_streaming_merge_is_sorted_exact_and_independent_of_batch_size() {
    let (_dir, mut store, _reader) = open_store(&four_blocks(), 4, 512 * 1024);
    for max_batch in [1usize, 2, 7, 65_536] {
        store.max_series_per_batch = max_batch;
        for chunk_batch in [0u64, 3] {
            let request = series_request("metric", 0, 1000, false, chunk_batch);
            let series = decode_series(&store.series(&request).unwrap());
            assert_eq!(SERIES, series.len(), "batch {max_batch}/{chunk_batch}");
            for (i, s) in series.iter().enumerate() {
                assert_eq!(label_pairs("metric", i), s.labels, "batch {max_batch}/{chunk_batch}");
                assert_chunks_sorted(s);
                let mut got = digest(&s.samples());
                got.sort();
                assert_eq!(expected_digest(i, 0, 1000), got, "series {i}, batch {max_batch}/{chunk_batch}");
            }
        }

        let skip = series_request("metric", 0, 1000, true, 0);
        let series = decode_series(&store.series(&skip).unwrap());
        assert_eq!(SERIES, series.len());
        for (i, s) in series.iter().enumerate() {
            assert_eq!(label_pairs("metric", i), s.labels);
            assert!(s.chunks.is_empty());
        }
    }
}

#[test]
fn multi_block_streaming_merge_filters_series_and_chunks_by_time_range() {
    let (_dir, mut store, _reader) = open_store(&four_blocks(), 4, 512 * 1024);
    let (mint, maxt) = (300, 450);
    let expected_series: Vec<usize> = (0..SERIES)
        .filter(|i| !expected_digest(*i, mint, maxt).is_empty())
        .collect();
    assert!(!expected_series.is_empty());
    for max_batch in [1usize, 3, 65_536] {
        store.max_series_per_batch = max_batch;
        let request = series_request("metric", mint, maxt, false, 0);
        let series = decode_series(&store.series(&request).unwrap());
        assert_eq!(expected_series.len(), series.len(), "batch {max_batch}");
        for (s, i) in series.iter().zip(&expected_series) {
            assert_eq!(label_pairs("metric", *i), s.labels);
            assert_chunks_sorted(s);
            for chunk in &s.chunks {
                assert!(chunk.max_time >= mint && chunk.min_time <= maxt);
            }
            let mut got = digest(&s.samples());
            got.retain(|(t, _)| *t >= mint && *t <= maxt);
            got.sort();
            assert_eq!(expected_digest(*i, mint, maxt), got, "series {i}, batch {max_batch}");
        }
    }
}

fn sref(segment: u32, offset: u32, length: u32) -> seriesChunkRef {
    seriesChunkRef {
        segmentFile: segment,
        segFileOffset: offset,
        length,
        ..Default::default()
    }
}

fn meta(segment: u32, offset: u32) -> ChunkMeta {
    ChunkMeta {
        ref_id: chunk_ref(segment, offset),
        min_time: 0,
        max_time: 0,
        chunk: None,
    }
}

#[test]
fn clamp_last_chunk_length_matches_go() {
    let estimated = 16_000;

    let mut refs = [sref(1, 10, estimated), sref(1, 100, estimated)];
    clamp_last_chunk_length(&mut refs, &[meta(1, 150), meta(1, 400)]);
    assert_eq!(estimated, refs[0].length, "only the last chunk is clamped");
    assert_eq!(50, refs[1].length, "same segment file clamps to the distance");

    let mut refs = [sref(1, 100, estimated)];
    clamp_last_chunk_length(&mut refs, &[meta(2, 150)]);
    assert_eq!(estimated, refs[0].length, "a different segment file is left alone");

    let mut refs = [sref(1, 200, estimated)];
    clamp_last_chunk_length(&mut refs, &[meta(1, 150)]);
    assert_eq!(estimated, refs[0].length, "a non-monotonic offset must not clamp");

    let mut refs = [sref(1, 150, estimated)];
    clamp_last_chunk_length(&mut refs, &[meta(1, 150)]);
    assert_eq!(estimated, refs[0].length, "a zero distance must not clamp");

    let mut refs = [sref(1, 0, 100)];
    clamp_last_chunk_length(&mut refs, &[meta(1, 50)]);
    assert_eq!(50, refs[0].length);

    let mut refs = [sref(1, 0, 100)];
    clamp_last_chunk_length(&mut refs, &[meta(1, 50_000)]);
    assert_eq!(100, refs[0].length, "a smaller length is never raised");

    let mut refs = [sref(1, 0, estimated)];
    clamp_last_chunk_length(&mut refs, &[meta(1, 50_000)]);
    assert_eq!(estimated, refs[0].length, "a distance above the estimate keeps the estimate");

    let mut refs: [seriesChunkRef; 0] = [];
    clamp_last_chunk_length(&mut refs, &[meta(1, 50)]);
    let mut refs = [sref(1, 0, estimated)];
    clamp_last_chunk_length(&mut refs, &[]);
    assert_eq!(estimated, refs[0].length);
}

#[test]
fn single_chunk_series_clamp_chunk_lengths_and_cut_requested_chunk_bytes() {
    const SERIES_IN_BLOCK: usize = 64;
    let specs: Vec<SeriesSpec> = (0..SERIES_IN_BLOCK)
        .map(|i| SeriesSpec {
            labels: Labels::from_pairs([
                ("__name__", "metric"),
                ("g", if i % 8 == 0 { "x" } else { "y" }),
                ("i", format!("{i:03}").as_str()),
            ]),
            samples: float_samples(0..400, 10, i as f64),
        })
        .collect();
    let (_dir, store, reader) = open_store(&[(0, 400, specs)], 1000, 1);

    let mut request = series_request("metric", 0, 400, false, 0);
    request.matchers.push(eq_matcher("g", "x"));
    let series = decode_series(&store.series(&request).unwrap());
    assert_eq!(SERIES_IN_BLOCK / 8, series.len());
    for s in &series {
        assert_eq!(1, s.chunks.len(), "one chunk per series");
        let i: usize = s.labels[2].1.parse().unwrap();
        assert_eq!(0, i % 8);
        assert_eq!(digest(&float_samples(0..400, 10, i as f64)), digest(&s.samples()));
    }
    let requested = reader.chunk_bytes_requested.load(Ordering::SeqCst);
    let naive = 16_000 * series.len() as u64;
    assert!(
        requested < naive / 2,
        "requested {requested} chunk bytes, the unclamped estimate is {naive}"
    );
}

fn unlimited_series(store: &BucketStore, request: &SeriesRequest) -> Vec<SeriesOut> {
    decode_series(&store.series(request).unwrap())
}

fn set_limits(store: &mut BucketStore, series: u64, chunks: u64) {
    store.series_limiter_factory = Arc::new(move |counter: prometheus::Counter| {
        Arc::new(Limiter::new(series, counter, None)) as Arc<dyn SeriesLimiter>
    });
    store.chunks_limiter_factory = Arc::new(move |counter: prometheus::Counter| {
        Arc::new(Limiter::new(chunks, counter, None)) as Arc<dyn ChunksLimiter>
    });
}

#[test]
fn request_limit_truncates_before_the_limiters_across_batches_and_blocks() {
    let (_dir, mut store, _reader) = open_store(&four_blocks(), 4, 512 * 1024);
    let full = keys(unlimited_series(&store, &series_request("metric", 0, 1000, false, 0)));
    assert_eq!(SERIES, full.len());
    let limit = 5usize;
    let chunks_of_limited: u64 = full[..limit].iter().map(|s| s.1.len() as u64).sum();

    for max_batch in [1usize, 2, 7] {
        store.max_series_per_batch = max_batch;
        set_limits(&mut store, limit as u64, chunks_of_limited);
        for skip_chunks in [false, true] {
            let mut request = series_request("metric", 0, 1000, skip_chunks, 0);
            request.limit = limit as _;
            let series = unlimited_series(&store, &request);
            assert_eq!(limit, series.len(), "batch {max_batch}, skip {skip_chunks}");
            for (i, s) in series.iter().enumerate() {
                assert_eq!(label_pairs("metric", i), s.labels);
            }
            if !skip_chunks {
                assert_eq!(full[..limit], keys(series)[..], "batch {max_batch}");
            }
        }

        set_limits(&mut store, limit as u64 - 1, chunks_of_limited);
        let mut request = series_request("metric", 0, 1000, false, 0);
        request.limit = limit as _;
        let err = store.series(&request).expect_err("the series limit must apply to the truncated set");
        assert!(err.contains("expand series set"), "unexpected error: {err}");
    }
}

#[test]
fn limiters_are_enforced_per_merged_batch_with_and_without_chunks() {
    let (_dir, mut store, _reader) = open_store(&four_blocks(), 4, 512 * 1024);
    let full = unlimited_series(&store, &series_request("metric", 0, 1000, false, 0));
    let total_chunks: u64 = full.iter().map(|s| s.chunks.len() as u64).sum();
    assert!(total_chunks > SERIES as u64);

    for max_batch in [1usize, 2, 7, 65_536] {
        store.max_series_per_batch = max_batch;
        for skip_chunks in [false, true] {
            let request = series_request("metric", 0, 1000, skip_chunks, 0);

            set_limits(&mut store, SERIES as u64, total_chunks);
            let series = unlimited_series(&store, &request);
            assert_eq!(SERIES, series.len(), "exact limits must pass, batch {max_batch}");

            set_limits(&mut store, SERIES as u64 - 1, total_chunks);
            let err = store.series(&request).expect_err("the series limit must fail");
            assert!(err.contains("expand series set"), "unexpected error: {err}");

            set_limits(&mut store, SERIES as u64, total_chunks - 1);
            let err = store.series(&request).expect_err("the chunks limit must fail");
            assert!(err.contains("expand series set"), "unexpected error: {err}");
        }
    }
}

fn sharded_request(shard: usize, count: usize) -> SeriesRequest {
    let mut request = series_request("metric", 0, 1000, false, 0);
    request.matchers.push(eq_matcher(
        mimir_storage::sharding::SHARD_LABEL,
        &format!("{}_of_{count}", shard + 1),
    ));
    request
}

#[test]
fn sharded_multi_batch_streaming_reproduces_the_unsharded_result() {
    const SHARDS: usize = 4;
    let (_dir, mut store, _reader) = open_store(&four_blocks(), 4, 512 * 1024);
    let unsharded = keys(unlimited_series(&store, &series_request("metric", 0, 1000, false, 0)));
    assert_eq!(SERIES, unsharded.len());

    for max_batch in [1usize, 3, 65_536] {
        store.max_series_per_batch = max_batch;
        for _pass in 0..2 {
            let mut union: Vec<SeriesKey> = Vec::new();
            for shard in 0..SHARDS {
                let series = unlimited_series(&store, &sharded_request(shard, SHARDS));
                for s in &series {
                    assert_chunks_sorted(s);
                    let labels =
                        Labels::from_pairs(s.labels.iter().map(|(n, v)| (n.as_str(), v.as_str())));
                    assert_eq!(shard as u64, labels.stable_hash() % SHARDS as u64);
                }
                let shard_keys = keys(series);
                assert!(
                    shard_keys.windows(2).all(|w| w[0].0 < w[1].0),
                    "shard {shard} must stream series in label order"
                );
                union.extend(shard_keys);
            }
            union.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(unsharded, union, "batch {max_batch}");
        }
    }
}
