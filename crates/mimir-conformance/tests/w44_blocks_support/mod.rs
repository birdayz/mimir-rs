//! Shared test helpers for the W44 blocks conformance suite.

use std::collections::HashMap;
use std::sync::Arc;

use mimir_storage::shipper::{BlockMeta, ThanosMeta};
use mimir_storegateway::bucket::{
    new_noop_index_cache, BucketBlock, BucketStore, ObjectBucketReader,
};
use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;
use mimir_storegateway::partitioner::new_gap_based_partitioners;
use prometheus::Registry;
use ulid::Ulid;

pub fn id(n: u64) -> Ulid {
    Ulid::from_parts(n, u128::from(n))
}

pub fn meta(id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta::default(),
    }
}

pub fn counter(reg: &Registry, name: &str) -> f64 {
    reg.gather()
        .into_iter()
        .find(|mf| mf.get_name() == name)
        .map(|mf| {
            mf.get_metric()
                .iter()
                .map(|m| m.get_counter().get_value())
                .sum()
        })
        .unwrap_or(0.0)
}

pub fn histogram_count(reg: &Registry, name: &str) -> u64 {
    reg.gather()
        .into_iter()
        .find(|mf| mf.get_name() == name)
        .map(|mf| {
            mf.get_metric()
                .iter()
                .map(|m| m.get_histogram().get_sample_count())
                .sum()
        })
        .unwrap_or(0)
}

pub fn summary_count_and_sum(
    reg: &Registry,
    name: &str,
    data_type: &str,
    stage: &str,
) -> (u64, f64) {
    let mut count = 0;
    let mut sum = 0.0;
    for mf in reg.gather() {
        if mf.get_name() != name {
            continue;
        }
        for metric in mf.get_metric() {
            let labels = metric.get_label();
            let has = |key: &str, value: &str| {
                labels
                    .iter()
                    .any(|label| label.get_name() == key && label.get_value() == value)
            };
            if has("data_type", data_type) && has("stage", stage) {
                count += metric.get_summary().get_sample_count();
                sum += metric.get_summary().get_sample_sum();
            }
        }
    }
    (count, sum)
}

pub fn family_labels(reg: &Registry, name: &str) -> HashMap<String, String> {
    reg.gather()
        .into_iter()
        .find(|mf| mf.get_name() == name)
        .and_then(|mf| mf.get_metric().first().cloned())
        .map(|metric| {
            metric
                .get_label()
                .iter()
                .map(|label| (label.get_name().to_string(), label.get_value().to_string()))
                .collect()
        })
        .unwrap_or_default()
}

pub fn w44_matcher(name: &str, value: &str) -> mimir_proto::storepb::LabelMatcher {
    mimir_proto::storepb::LabelMatcher {
        r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_EQ as i32,
        name: name.to_string(),
        value: value.to_string(),
    }
}

pub type FakeMemcached = Arc<std::sync::Mutex<HashMap<String, Vec<u8>>>>;

pub async fn spawn_fake_memcached() -> (String, FakeMemcached) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let values = FakeMemcached::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server_values = Arc::clone(&values);
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            let values = Arc::clone(&server_values);
            tokio::spawn(async move {
                let (rd, mut wr) = sock.into_split();
                let mut rd = BufReader::new(rd);
                let mut line = String::new();
                loop {
                    line.clear();
                    if rd.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut out = String::new();
                    {
                        let values = values.lock().unwrap();
                        for key in line.trim_end().split(' ').skip(1) {
                            if let Some(value) = values.get(key) {
                                out.push_str(&format!("VALUE {key} 0 {}\r\n", value.len()));
                                out.push_str(&String::from_utf8_lossy(value));
                                out.push_str("\r\n");
                            }
                        }
                    }
                    out.push_str("END\r\n");
                    if wr.write_all(out.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (addr, values)
}

pub struct StagedBlock {
    pub shipper: BlockMeta,
    pub block_dir: std::path::PathBuf,
    pub index: Vec<u8>,
}

/// One series with __name__=metric plus many other series: LabelValues(
/// label="job", matcher __name__="metric") then has to choose between 100
/// per-value posting lists and one series, so it takes the series path.
pub fn stage_w44_block(stage: &std::path::Path) -> StagedBlock {
    use mimir_tsdb::block::BlockMetaCompaction;
    use mimir_tsdb::chunkenc::{EncodedChunk, XorChunk};
    use mimir_tsdb::chunks_block::ChunkMeta;
    use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
    use mimir_tsdb::labels::Labels;
    let series = (0..100)
        .map(|n| {
            let mut chunk = XorChunk::new();
            {
                let mut app = chunk.appender().unwrap();
                app.append(0, 10, 1.0).unwrap();
                app.append(0, 20, 2.0).unwrap();
            }
            CompactionSeries {
                labels: if n == 0 {
                    Labels::from_pairs([("__name__", "metric"), ("job", "api")])
                } else {
                    let metric = format!("metric{n}");
                    let job = format!("api{n}");
                    Labels::from_pairs([("__name__", metric.as_str()), ("job", job.as_str())])
                },
                chunks: vec![ChunkMeta {
                    ref_id: 0,
                    min_time: 10,
                    max_time: 20,
                    chunk: Some(EncodedChunk::Xor(chunk)),
                }],
                tombstones: Vec::new(),
            }
        })
        .collect();
    let meta = write_block_from_series(
        stage,
        0,
        100,
        series,
        BlockMetaCompaction {
            level: 1,
            ..Default::default()
        },
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let block_dir = stage.join(meta.ulid.to_string());
    let index = std::fs::read(block_dir.join("index")).unwrap();
    let shipper = mimir_compactor::split_merge_grouper::tsdb_block_meta_to_shipper(&meta);
    StagedBlock {
        shipper,
        block_dir,
        index,
    }
}

pub fn bucket_store_with_staged_block(
    staged: &StagedBlock,
    registry: &Registry,
) -> (Arc<BucketStore>, BlockMeta) {
    let mut objects = HashMap::new();
    objects.insert(
        format!("{}/index", staged.shipper.ulid),
        staged.index.clone(),
    );
    for entry in std::fs::read_dir(staged.block_dir.join("chunks")).unwrap() {
        let entry = entry.unwrap();
        objects.insert(
            format!(
                "{}/chunks/{}",
                staged.shipper.ulid,
                entry.file_name().to_string_lossy()
            ),
            std::fs::read(entry.path()).unwrap(),
        );
    }
    let reader = Arc::new(ObjectBucketReader::new(objects));
    let metrics =
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(Some(registry)));
    let store = Arc::new(BucketStore::new(
        "user-1",
        reader.clone(),
        "unused",
        metrics,
        Default::default(),
    ));
    let mut shipper = staged.shipper.clone();
    shipper.thanos.source = mimir_storage::shipper::SourceType::Test;
    let bucket_block = BucketBlock::new(
        "user-1".to_string(),
        shipper.clone(),
        reader,
        "unused".to_string(),
        new_noop_index_cache(),
        Arc::new(IndexBytesHeaderReader::new(staged.index.clone()).unwrap()),
        new_gap_based_partitioners(1, 1, 1, None),
    );
    store.block_set.add(Arc::new(bucket_block)).unwrap();
    (store, shipper)
}

/// Compactor stub that produces no output blocks.
pub struct EmptyCompactor;

#[async_trait::async_trait]
impl mimir_compactor::bucket_compactor::BlocksCompactor for EmptyCompactor {
    async fn compact(
        &self,
        _dest: &std::path::Path,
        _dirs: &[std::path::PathBuf],
        _open: &[Arc<mimir_tsdb::block::Block>],
    ) -> Result<Vec<Ulid>, mimir_compactor::bucket_compactor::CompactorError> {
        Ok(Vec::new())
    }

    async fn compact_with_splitting(
        &self,
        _dest: &std::path::Path,
        _dirs: &[std::path::PathBuf],
        _open: &[Arc<mimir_tsdb::block::Block>],
        _shard_count: u64,
    ) -> Result<Vec<Ulid>, mimir_compactor::bucket_compactor::CompactorError> {
        Ok(Vec::new())
    }
}

/// Compactor stub that writes an out-of-range block.
pub struct BadRangeCompactor;

#[async_trait::async_trait]
impl mimir_compactor::bucket_compactor::BlocksCompactor for BadRangeCompactor {
    async fn compact(
        &self,
        dest: &std::path::Path,
        dirs: &[std::path::PathBuf],
        _open: &[Arc<mimir_tsdb::block::Block>],
    ) -> Result<Vec<Ulid>, mimir_compactor::bucket_compactor::CompactorError> {
        let out = id(701);
        let out_dir = dest.join(out.to_string());
        std::fs::create_dir_all(&out_dir).unwrap();
        let src = &dirs[0];
        for entry in std::fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let target = out_dir.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                std::fs::create_dir_all(&target).unwrap();
                for child in std::fs::read_dir(entry.path()).unwrap() {
                    let child = child.unwrap();
                    std::fs::copy(child.path(), target.join(child.file_name())).unwrap();
                }
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
        let mut meta = meta(out, 0, 200);
        meta.stats.num_samples = 1;
        meta.thanos.source = mimir_storage::shipper::SourceType::Compactor;
        meta.write_to_dir(&out_dir).unwrap();
        Ok(vec![out])
    }

    async fn compact_with_splitting(
        &self,
        _dest: &std::path::Path,
        _dirs: &[std::path::PathBuf],
        _open: &[Arc<mimir_tsdb::block::Block>],
        _shard_count: u64,
    ) -> Result<Vec<Ulid>, mimir_compactor::bucket_compactor::CompactorError> {
        Ok(Vec::new())
    }
}
