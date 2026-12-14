//! Chunk-backed block fixtures shared by the store-gateway integration tests.
#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mimir_proto::storepb::series_response::Result as SeriesResult;
use mimir_proto::storepb::{chunk::Encoding as ProtoEncoding, label_matcher, LabelMatcher, SeriesRequest, SeriesResponse};
use mimir_storage::shipper::{BlockMeta as ShipperBlockMeta, SourceType};
use mimir_storage::tsdb_blocks::bucketindex::{write_index, Updater};
use mimir_storage::BucketClient;
use mimir_storegateway::bucket::{BucketBlock, BucketStore, ObjectBucketReader};
use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;
use mimir_tsdb::block::BlockMetaCompaction;
use mimir_tsdb::chunkenc::{
    CounterResetHint, Encoding, EncodedChunk, FloatHistogram, Histogram, HistogramSpan,
};
use mimir_tsdb::compact::{
    decode_chunk_samples, encode_samples_into_chunks, write_block_from_series, CompactionSeries,
    DecodedSample, SampleValue,
};
use mimir_tsdb::labels::Labels;
use ulid::Ulid;

pub const TENANT: &str = "user-1";

#[derive(Clone)]
pub struct SeriesSpec {
    pub labels: Labels,
    pub samples: Vec<DecodedSample>,
}

pub fn labels_of(name: &str, i: usize) -> Labels {
    Labels::from_pairs([("__name__", name), ("i", format!("{i:03}").as_str())])
}

pub fn float_samples(range: std::ops::Range<i64>, step: i64, offset: f64) -> Vec<DecodedSample> {
    range
        .step_by(step as usize)
        .map(|t| DecodedSample { st: 0, t, value: SampleValue::Float(t as f64 + offset) })
        .collect()
}

pub fn histogram_samples(range: std::ops::Range<i64>, step: i64) -> Vec<DecodedSample> {
    range
        .step_by(step as usize)
        .enumerate()
        .map(|(n, t)| {
            let i = n as i64;
            let h = Histogram {
                count: 12 + (i as u64) * 9,
                zero_count: 2 + (i as u64),
                zero_threshold: 0.001,
                sum: 18.4 * (i + 1) as f64,
                schema: 1,
                counter_reset_hint: if n == 0 {
                    CounterResetHint::UnknownCounterReset
                } else {
                    CounterResetHint::NotCounterReset
                },
                positive_spans: vec![
                    HistogramSpan { offset: 0, length: 2 },
                    HistogramSpan { offset: 1, length: 2 },
                ],
                positive_buckets: vec![i + 1, 1, -1, 0],
                negative_spans: vec![
                    HistogramSpan { offset: 0, length: 2 },
                    HistogramSpan { offset: 1, length: 2 },
                ],
                negative_buckets: vec![i + 1, 1, -1, 0],
                ..Default::default()
            };
            DecodedSample { st: 0, t, value: SampleValue::Histogram(Box::new(h)) }
        })
        .collect()
}

pub fn float_histogram_samples(range: std::ops::Range<i64>, step: i64) -> Vec<DecodedSample> {
    range
        .step_by(step as usize)
        .enumerate()
        .map(|(n, t)| {
            let i = n as i64;
            let fh = FloatHistogram {
                count: 12.0 + (i * 9) as f64,
                zero_count: 2.0 + i as f64,
                zero_threshold: 0.001,
                sum: 18.4 * (i + 1) as f64,
                schema: 1,
                counter_reset_hint: if n == 0 {
                    CounterResetHint::UnknownCounterReset
                } else {
                    CounterResetHint::NotCounterReset
                },
                positive_spans: vec![
                    HistogramSpan { offset: 0, length: 2 },
                    HistogramSpan { offset: 1, length: 2 },
                ],
                positive_buckets: vec![(i + 1) as f64, (i + 2) as f64, (i + 1) as f64, (i + 1) as f64],
                negative_spans: vec![
                    HistogramSpan { offset: 0, length: 2 },
                    HistogramSpan { offset: 1, length: 2 },
                ],
                negative_buckets: vec![(i + 1) as f64, (i + 2) as f64, (i + 1) as f64, (i + 1) as f64],
                ..Default::default()
            };
            DecodedSample { st: 0, t, value: SampleValue::FloatHistogram(Box::new(fh)) }
        })
        .collect()
}

/// A TSDB block written to disk below a caller-owned staging directory.
pub struct StagedBlock {
    pub id: Ulid,
    pub dir: PathBuf,
    pub mint: i64,
    pub maxt: i64,
}

/// Writes one block holding `series` (chunks of `samples_per_chunk` samples, segment files
/// capped at `segment_size` bytes, 0 for the default).
pub fn stage_block(
    stage: &Path,
    mint: i64,
    maxt: i64,
    mut series: Vec<SeriesSpec>,
    samples_per_chunk: usize,
    segment_size: usize,
) -> StagedBlock {
    series.sort_by(|a, b| a.labels.cmp(&b.labels));
    let series = series
        .into_iter()
        .map(|s| CompactionSeries {
            labels: s.labels,
            chunks: encode_samples_into_chunks(&s.samples, samples_per_chunk).unwrap(),
            tombstones: Vec::new(),
        })
        .collect();
    let meta = write_block_from_series(
        stage,
        mint,
        maxt,
        series,
        BlockMetaCompaction { level: 1, ..Default::default() },
        false,
        segment_size,
    )
    .unwrap()
    .unwrap();
    StagedBlock { id: meta.ulid, dir: stage.join(meta.ulid.to_string()), mint, maxt }
}

pub fn run<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(f)
}

/// Uploads the blocks of every tenant to `bucket` and publishes each tenant's bucket index.
pub fn upload_blocks(bucket: &BucketClient, tenants: &[(&str, &[&StagedBlock])]) {
    run(async {
        for (tenant, blocks) in tenants {
            let user_bucket = bucket.for_user(tenant);
            for block in *blocks {
                let mut shipped = ShipperBlockMeta::read_from_dir(&block.dir).unwrap();
                shipped.compaction.sources = vec![block.id];
                shipped.thanos.source = SourceType::Receive;
                mimir_storage::shipper::upload_block(&user_bucket, &block.dir, Some(shipped))
                    .await
                    .unwrap();
            }
            let (idx, partials) =
                Updater::new(&user_bucket, "", 1, 1).update_index(None).await.unwrap();
            assert!(partials.is_empty());
            assert!(idx.blocks.len() >= blocks.len());
            write_index(&user_bucket, "", &idx).await.unwrap();
        }
    });
}

pub fn bucket_with_tenants(tenants: &[(&str, &[&StagedBlock])]) -> BucketClient {
    let bucket = BucketClient::new_in_memory("test");
    upload_blocks(&bucket, tenants);
    bucket
}

/// A bucket store whose blocks are served straight from memory, without any sync.
pub fn store_from_staged(user: &str, blocks: &[&StagedBlock]) -> BucketStore {
    store_from_staged_with_cache(user, blocks, mimir_storegateway::bucket::new_noop_index_cache())
}

pub fn store_from_staged_with_cache(
    user: &str,
    blocks: &[&StagedBlock],
    index_cache: Arc<dyn mimir_storage::tsdb_blocks::indexcache::IndexCache>,
) -> BucketStore {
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
        meta.thanos.labels = BTreeMap::new();
        staged.push((meta, index));
    }
    let bucket = Arc::new(ObjectBucketReader::new(objects));
    let store = BucketStore::new(
        user,
        bucket.clone(),
        "unused",
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
        Default::default(),
    );
    for (meta, index) in staged {
        let block = BucketBlock::new(
            user.to_string(),
            meta,
            bucket.clone(),
            "unused".to_string(),
            index_cache.clone(),
            Arc::new(IndexBytesHeaderReader::new(index).unwrap()),
            mimir_storegateway::partitioner::new_gap_based_partitioners(1, 1, 1, None),
        );
        store.block_set.add(Arc::new(block)).unwrap();
    }
    store
}

pub fn eq_matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher {
        r#type: label_matcher::Type::LabelMatcher_EQ as i32,
        name: name.to_string(),
        value: value.to_string(),
    }
}

pub fn series_request(name: &str, mint: i64, maxt: i64, skip_chunks: bool, batch: u64) -> SeriesRequest {
    SeriesRequest {
        min_time: mint,
        max_time: maxt,
        matchers: vec![eq_matcher("__name__", name)],
        skip_chunks,
        streaming_chunks_batch_size: batch,
        ..Default::default()
    }
}

#[derive(Debug, Clone)]
pub struct ChunkOut {
    pub encoding: Encoding,
    pub min_time: i64,
    pub max_time: i64,
    pub samples: Vec<DecodedSample>,
}

#[derive(Debug, Clone)]
pub struct SeriesOut {
    pub labels: Vec<(String, String)>,
    pub chunks: Vec<ChunkOut>,
}

impl SeriesOut {
    pub fn samples(&self) -> Vec<DecodedSample> {
        self.chunks.iter().flat_map(|c| c.samples.clone()).collect()
    }
}

/// Reassembles the streamed Series frames in the exact order the store sent them. Nothing is
/// sorted or deduplicated, so a series returned twice shows up twice.
pub fn decode_series(responses: &[SeriesResponse]) -> Vec<SeriesOut> {
    let mut out: Vec<SeriesOut> = Vec::new();
    let mut end_seen = false;
    for response in responses {
        match response.result.as_ref().expect("empty Series frame") {
            SeriesResult::StreamingSeries(batch) => {
                assert!(!end_seen, "series frame after the end-of-series marker");
                out.extend(batch.series.iter().map(|s| SeriesOut {
                    labels: s.labels.iter().map(|l| (l.name.clone(), l.value.clone())).collect(),
                    chunks: Vec::new(),
                }));
                end_seen = batch.is_end_of_series_stream;
            }
            SeriesResult::StreamingChunks(batch) => {
                assert!(end_seen, "chunks frame before the end-of-series marker");
                for entry in &batch.series {
                    let series = out
                        .get_mut(entry.series_index as usize)
                        .unwrap_or_else(|| panic!("chunks for unknown series index {}", entry.series_index));
                    for chunk in &entry.chunks {
                        let encoding = match ProtoEncoding::try_from(chunk.raw.r#type).unwrap() {
                            ProtoEncoding::Chunk_XOR => Encoding::Xor,
                            ProtoEncoding::Chunk_Histogram => Encoding::Histogram,
                            ProtoEncoding::Chunk_FloatHistogram => Encoding::FloatHistogram,
                            other => panic!("unexpected chunk encoding {other:?}"),
                        };
                        let encoded = EncodedChunk::from_bytes(encoding, chunk.raw.data.to_vec()).unwrap();
                        series.chunks.push(ChunkOut {
                            encoding,
                            min_time: chunk.min_time,
                            max_time: chunk.max_time,
                            samples: decode_chunk_samples(&encoded).unwrap(),
                        });
                    }
                }
            }
            _ => {}
        }
    }
    out
}

pub fn queried_blocks(responses: &[SeriesResponse]) -> Vec<String> {
    responses
        .iter()
        .filter_map(|r| match &r.result {
            Some(SeriesResult::ResponseHints(h)) => {
                Some(h.queried_blocks.iter().map(|b| b.id.clone()).collect::<Vec<_>>())
            }
            _ => None,
        })
        .flatten()
        .collect()
}

pub fn label_pairs(name: &str, i: usize) -> Vec<(String, String)> {
    vec![
        ("__name__".to_string(), name.to_string()),
        ("i".to_string(), format!("{i:03}")),
    ]
}

/// Timestamps plus a value digest per sample; compares histograms by count and sum so the
/// counter-reset hint, which the chunk does not store for every sample, is not part of it.
pub fn digest(samples: &[DecodedSample]) -> Vec<(i64, String)> {
    samples
        .iter()
        .map(|s| {
            let v = match &s.value {
                SampleValue::Float(v) => format!("f:{v}"),
                SampleValue::Histogram(h) => format!("h:{}:{}", h.count, h.sum),
                SampleValue::FloatHistogram(h) => format!("fh:{}:{}", h.count, h.sum),
            };
            (s.t, v)
        })
        .collect()
}
