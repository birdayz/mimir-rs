//! W8-SG1: StructSeriesSink frames must stay byte-identical to RawSeriesSink frames after
//! the chunk phase switched to borrowed per-block arenas.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::Arc;

use bytes::Bytes;
use common::{series_request, stage_block, store_from_staged, SeriesSpec, StagedBlock, TENANT};
use mimir_proto::storepb::series_response::Result as SeriesResult;
use mimir_proto::storepb::{AggrChunk, SeriesRequest, SeriesResponse};
use mimir_storage::shipper::BlockMeta;
use mimir_storegateway::bucket::{
    BucketBlock, BucketRangeData, BucketReader, BucketStore, ObjectBucketReader,
};
use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;
use mimir_storegateway::bucket_store_metrics::BucketStoreMetrics;
use mimir_storegateway::partitioner::new_gap_based_partitioners;
use mimir_tsdb::labels::Labels;
use prost::Message as _;

struct SubrangeBucket {
    inner: ObjectBucketReader,
    subrange_size: u64,
}

impl BucketReader for SubrangeBucket {
    fn read_range(&self, name: &str, offset: u64, length: u64) -> io::Result<Vec<u8>> {
        self.inner.read_range(name, offset, length)
    }

    fn read_range_data(&self, name: &str, offset: u64, length: u64) -> io::Result<BucketRangeData> {
        if !name.contains("/chunks/") {
            return self
                .inner
                .read_range(name, offset, length)
                .map(|v| BucketRangeData::Contiguous(Bytes::from(v)));
        }
        let ss = self.subrange_size;
        let object = self
            .inner
            .objects
            .get(name)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "object not found"))?;
        let len = object.len() as u64;
        let end = offset.saturating_add(length).min(len);
        let start = offset.min(end);
        let base = (start / ss) * ss;
        let mut slices = Vec::new();
        let mut off = base;
        while off < end {
            let e = (off + ss).min(len);
            slices.push(object[off as usize..e as usize].to_vec());
            off += ss;
        }
        Ok(BucketRangeData::Subranges {
            start_offset: start,
            length: end - start,
            base_offset: base,
            subrange_size: ss,
            slices,
        })
    }

    fn object_size(&self, name: &str) -> io::Result<Option<u64>> {
        self.inner.object_size(name)
    }

    fn list(&self, prefix: &str) -> io::Result<Vec<String>> {
        self.inner.list(prefix)
    }
}

fn labels_for(block: usize, id: usize) -> Labels {
    Labels::from_pairs([
        ("__name__", "http_requests_total"),
        ("job", "kubernetes-pods"),
        (
            "instance",
            format!("10.{block}.{}.{}:9100", id / 250, id % 250).as_str(),
        ),
        ("pod", format!("app-{block}-{id:05}-abcde").as_str()),
        ("node", format!("node-{}", id % 97).as_str()),
    ])
}

fn fixture(
    block_ranges: &[(i64, i64, usize)],
    samples_per_chunk: usize,
) -> (tempfile::TempDir, Vec<StagedBlock>) {
    let dir = tempfile::tempdir().unwrap();
    let staged = block_ranges
        .iter()
        .enumerate()
        .map(|(block, &(mint, maxt, series))| {
            let specs: Vec<SeriesSpec> = (0..series)
                .map(|i| {
                    let id = i * 2 + block;
                    SeriesSpec {
                        labels: labels_for(block, id),
                        samples: common::float_samples(mint..maxt, 15_000, id as f64),
                    }
                })
                .collect();
            stage_block(dir.path(), mint, maxt, specs, samples_per_chunk, 0)
        })
        .collect();
    (dir, staged)
}

fn overlapping_fixture(
    ranges: &[(i64, i64)],
    series: usize,
) -> (tempfile::TempDir, Vec<StagedBlock>) {
    let dir = tempfile::tempdir().unwrap();
    let staged = ranges
        .iter()
        .enumerate()
        .map(|(block, &(mint, maxt))| {
            let specs: Vec<SeriesSpec> = (0..series)
                .map(|i| SeriesSpec {
                    labels: labels_for(0, i),
                    samples: common::float_samples(
                        mint..maxt,
                        15_000,
                        block as f64 + i as f64 / 1000.0,
                    ),
                })
                .collect();
            stage_block(dir.path(), mint, maxt, specs, 12, 0)
        })
        .collect();
    (dir, staged)
}

type ObjectMap = HashMap<String, Vec<u8>>;
type StagedIndexes = Vec<(BlockMeta, Vec<u8>)>;

fn staged_objects(blocks: &[StagedBlock]) -> (ObjectMap, StagedIndexes) {
    let mut objects = HashMap::new();
    let mut staged = Vec::new();
    for block in blocks {
        let index = std::fs::read(block.dir.join("index")).unwrap();
        let mut segments = Vec::new();
        for entry in std::fs::read_dir(block.dir.join("chunks")).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            objects.insert(
                format!("{}/chunks/{name}", block.id),
                std::fs::read(entry.path()).unwrap(),
            );
            segments.push(name);
        }
        segments.sort();
        objects.insert(format!("{}/index", block.id), index.clone());
        let mut meta = BlockMeta::read_from_dir(&block.dir).unwrap();
        meta.thanos.segment_files = segments;
        meta.thanos.source = mimir_storage::shipper::SourceType::Test;
        meta.thanos.labels = BTreeMap::new();
        staged.push((meta, index));
    }
    (objects, staged)
}

fn store_with_reader(
    user: &str,
    bucket: Arc<dyn BucketReader>,
    staged: &[(BlockMeta, Vec<u8>)],
) -> BucketStore {
    let store = BucketStore::new(
        user,
        bucket.clone(),
        "unused",
        Arc::new(BucketStoreMetrics::new(None)),
        Default::default(),
    );
    for (meta, index) in staged {
        let block = BucketBlock::new(
            user.to_string(),
            meta.clone(),
            bucket.clone(),
            "unused".to_string(),
            mimir_storegateway::bucket::new_noop_index_cache(),
            Arc::new(IndexBytesHeaderReader::new(index.clone()).unwrap()),
            new_gap_based_partitioners(16_000, 1, 1, None),
        );
        store.block_set.add(Arc::new(block)).unwrap();
    }
    store
}

fn frames_struct(store: &BucketStore, req: &SeriesRequest) -> Vec<Vec<u8>> {
    store
        .series(req)
        .expect("struct series")
        .iter()
        .map(|response| response.encode_to_vec())
        .collect()
}

fn frames_raw(store: &BucketStore, req: &SeriesRequest) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    store
        .series_with_raw_sink_cancelable(
            req,
            &mut |frame| {
                frames.push(frame.to_vec());
                Ok(())
            },
            &|| false,
        )
        .expect("raw series");
    frames
}

fn chunks_from_frames(frames: &[Vec<u8>]) -> Vec<AggrChunk> {
    let mut chunks = Vec::new();
    for frame in frames {
        let response = SeriesResponse::decode(&frame[..]).unwrap();
        if let Some(SeriesResult::StreamingChunks(batch)) = response.result {
            for series in batch.series {
                chunks.extend(series.chunks);
            }
        }
    }
    chunks
}

fn chunk_series_from_frames(frames: &[Vec<u8>]) -> usize {
    let mut count = 0;
    for frame in frames {
        let response = SeriesResponse::decode(&frame[..]).unwrap();
        if let Some(SeriesResult::StreamingChunks(batch)) = response.result {
            count += batch.series.len();
        }
    }
    count
}

fn assert_frames_identical(
    struct_store: &BucketStore,
    raw_store: &BucketStore,
    req: &SeriesRequest,
) {
    let struct_frames = frames_struct(struct_store, req);
    let raw_frames = frames_raw(raw_store, req);
    if struct_frames != raw_frames {
        assert_eq!(struct_frames.len(), raw_frames.len(), "frame count");
        for (i, (a, b)) in struct_frames.iter().zip(&raw_frames).enumerate() {
            if a != b {
                let da = SeriesResponse::decode(&a[..]).unwrap();
                let db = SeriesResponse::decode(&b[..]).unwrap();
                panic!("frame {i} differs: struct={da:?} raw={db:?}");
            }
        }
    }
    assert!(struct_frames.len() >= 3);
}

fn fresh_store(staged: &[StagedBlock]) -> BucketStore {
    let refs: Vec<&StagedBlock> = staged.iter().collect();
    store_from_staged(TENANT, &refs)
}

fn fresh_stores(staged: &[StagedBlock]) -> (BucketStore, BucketStore) {
    (fresh_store(staged), fresh_store(staged))
}

#[test]
fn chunk_phase_frames_struct_vs_raw_identical() {
    let (_dir, staged) = overlapping_fixture(
        &[(0, 500_000), (400_000, 900_000), (800_000, 1_200_000)],
        40,
    );
    assert_eq!(staged.len(), 3);

    let base = series_request("http_requests_total", 0, 1_200_000, false, 0);
    for batch_size in [1, 3, 256] {
        let req = SeriesRequest {
            streaming_chunks_batch_size: batch_size,
            ..base.clone()
        };
        let (struct_store, raw_store) = fresh_stores(&staged);
        assert_frames_identical(&struct_store, &raw_store, &req);
    }
    let small = SeriesRequest {
        streaming_chunks_batch_size: 3,
        ..base.clone()
    };
    let (mut struct_store, mut raw_store) = fresh_stores(&staged);
    struct_store.streaming_chunks_batch_max_bytes = 4096;
    raw_store.streaming_chunks_batch_max_bytes = 4096;
    assert_frames_identical(&struct_store, &raw_store, &small);

    let mut shard_req = SeriesRequest {
        streaming_chunks_batch_size: 3,
        ..base.clone()
    };
    shard_req.matchers.push(common::eq_matcher(
        mimir_storage::sharding::SHARD_LABEL,
        "1_of_4",
    ));
    let (mut struct_store, mut raw_store) = fresh_stores(&staged);
    struct_store.streaming_chunks_batch_max_bytes = 4096;
    raw_store.streaming_chunks_batch_max_bytes = 4096;
    assert_frames_identical(&struct_store, &raw_store, &shard_req);

    let skipped = SeriesRequest {
        skip_chunks: true,
        ..base
    };
    let (struct_store, raw_store) = fresh_stores(&staged);
    assert_frames_identical(&struct_store, &raw_store, &skipped);
}

#[test]
fn chunk_phase_frames_struct_vs_raw_identical_overlapping_blocks() {
    let (_dir, staged) = overlapping_fixture(
        &[(0, 500_000), (400_000, 900_000), (800_000, 1_200_000)],
        40,
    );
    assert_eq!(staged.len(), 3);
    for batch_size in [1, 3, 256] {
        let req = SeriesRequest {
            streaming_chunks_batch_size: batch_size,
            ..series_request("http_requests_total", 0, 1_200_000, false, 0)
        };
        let (struct_store, raw_store) = fresh_stores(&staged);
        assert_frames_identical(&struct_store, &raw_store, &req);
    }
    let req = series_request("http_requests_total", 0, 1_200_000, false, 3);
    let (struct_store, raw_store) = fresh_stores(&staged);
    let struct_chunks = chunks_from_frames(&frames_struct(&struct_store, &req));
    let raw_chunks = chunks_from_frames(&frames_raw(&raw_store, &req));
    assert_eq!(struct_chunks, raw_chunks);
    assert!(struct_chunks.len() > 40 * 3);
}

#[test]
fn chunk_phase_frames_struct_vs_raw_identical_across_chunk_batches() {
    let (_dir, staged) = overlapping_fixture(
        &[(0, 500_000), (400_000, 900_000), (800_000, 1_200_000)],
        40,
    );
    let req = SeriesRequest {
        streaming_chunks_batch_size: 5,
        ..series_request("http_requests_total", 0, 1_200_000, false, 0)
    };
    let (mut struct_store, mut raw_store) = fresh_stores(&staged);
    struct_store.max_series_per_batch = 7;
    raw_store.max_series_per_batch = 7;
    assert_frames_identical(&struct_store, &raw_store, &req);
    let chunks = chunks_from_frames(&frames_raw(&raw_store, &req));
    assert!(chunks.len() > 40 * 3);
}

#[test]
fn chunk_phase_frames_struct_vs_raw_identical_with_subranges() {
    let (_dir, staged) = fixture(&[(0, 1_000_000, 60)], 12);
    let (objects, metas) = staged_objects(&staged);
    let bucket: Arc<dyn BucketReader> = Arc::new(SubrangeBucket {
        inner: ObjectBucketReader::new(objects),
        subrange_size: 128,
    });
    let struct_store = store_with_reader(TENANT, bucket.clone(), &metas);
    let raw_store = store_with_reader(TENANT, bucket, &metas);
    let req = series_request("http_requests_total", 0, 1_000_000, false, 3);
    assert_frames_identical(&struct_store, &raw_store, &req);
}

#[test]
fn chunk_phase_sent_chunk_size_matches_prost_encoded_len() {
    let (_dir, staged) = fixture(&[(0, 1_000_000, 60)], 12);
    let store = store_from_staged(TENANT, &staged.iter().collect::<Vec<_>>());
    let req = series_request("http_requests_total", 0, 1_000_000, false, 3);
    let metrics = store.metrics.clone();
    let raw = frames_raw(&store, &req);

    let chunks = chunks_from_frames(&raw);
    let expected_sum: u64 = chunks.iter().map(|chunk| chunk.encoded_len() as u64).sum();
    let metric = &metrics.chunk_size_bytes;
    let families = prometheus::core::Collector::collect(metric);
    let m = &families[0].get_metric()[0];
    assert_eq!(
        m.get_histogram().get_sample_count(),
        chunk_series_from_frames(&raw) as u64
    );
    assert_eq!(m.get_histogram().get_sample_sum() as u64, expected_sum);
}
