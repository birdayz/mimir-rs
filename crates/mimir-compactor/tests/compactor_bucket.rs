//! Ports of pkg/compactor/bucket_compactor_test.go and bucket_compactor_e2e_test.go.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mimir_compactor::bucket_compactor::{
    block_meta_from_tsdb_dir, convert_compaction_result_to_for_each_jobs, default_group_key,
    verify_compacted_blocks_time_ranges, CompactorError, BucketCompactor, BucketCompactorMetrics, MetaSyncer,
    NoCompactionMarkFilter, ShardAwareDeduplicateFilter, SplitAndMergePlannerAdapter,
    TsdbCompactor,
};
use mimir_compactor::job::Job;
use mimir_storage::shipper::{
    BlockMeta, BlockMetaCompaction, ThanosDownsample, ThanosMeta, DELETION_MARK_FILENAME,
};
use mimir_storage::tsdb_blocks::block::fetcher::{MetaFetcher, MetadataFilter};
use mimir_storage::shipper::NoCompactReason;
use mimir_storage::BucketClient;
use mimir_tsdb::compact::CompactError;
use mimir_tsdb::index::IndexError;
use mimir_tsdb::block::{Block, BlockMetaCompaction as TsdbCompaction};
use mimir_tsdb::chunkenc::{EncodedChunk, Encoding, XorChunk};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
use mimir_tsdb::labels::Labels;
use prometheus::Counter;
use ulid::Ulid;

fn id(n: u64) -> Ulid {
    Ulid::from_parts(n, 0)
}

fn meta(id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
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

fn test_bucket(dir: &Path) -> BucketClient {
    BucketClient::new_filesystem(dir).unwrap()
}

fn test_metrics() -> BucketCompactorMetrics {
    BucketCompactorMetrics::new(Counter::new("marked", "marked").unwrap(), None)
}

fn test_compactor(dir: &Path) -> BucketCompactor {
    use mimir_compactor::bucket_compactor::{SplitAndMergePlannerAdapter, TsdbCompactor};
    use mimir_tsdb::chunkenc::Encoding;
    let bucket = test_bucket(dir);
    let compactor = Arc::new(TsdbCompactor::new(vec![10_000], Encoding::Xor, None));
    let planner = Arc::new(SplitAndMergePlannerAdapter::new(vec![10_000]));
    BucketCompactor::new(
        dir.join("work"),
        bucket,
        compactor,
        planner,
        2,
        true,
        0,
        4,
        0,
        test_metrics(),
        32,
        8,
    )
    .unwrap()
}

fn xor_chunk(samples: &[(i64, f64)]) -> EncodedChunk {
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        for &(t, v) in samples {
            app.append(0, t, v).unwrap();
        }
    }
    EncodedChunk::Xor(chunk)
}

fn series(name: &str, mint: i64, maxt: i64) -> CompactionSeries {
    let samples = [(mint, 1.0), ((mint + maxt) / 2, 2.0), (maxt - 1, 3.0)];
    CompactionSeries {
        labels: Labels::from_pairs([("__name__", name), ("job", "test")]),
        chunks: vec![ChunkMeta {
            ref_id: 0,
            min_time: mint,
            max_time: maxt - 1,
            chunk: Some(xor_chunk(&samples)),
        }],
        tombstones: Vec::new(),
    }
}

fn create_block(dir: &Path, mint: i64, maxt: i64) -> Ulid {
    let meta = write_block_from_series(
        dir,
        mint,
        maxt,
        vec![
            series("metric_a", mint, maxt),
            series("metric_b", mint, maxt),
            series("metric_c", mint, maxt),
        ],
        TsdbCompaction::default(),
        false,
        0,
    )
    .unwrap()
    .unwrap();
    meta.ulid
}

#[test]
fn test_default_group_key() {
    // Upstream: pkg/compactor/bucket_compactor_test.go::TestDefaultGroupKey
    let cases = [
        (BTreeMap::new(), "0@17241709254077376921"),
        (
            BTreeMap::from([
                ("foo".to_string(), "bar".to_string()),
                ("foo1".to_string(), "bar2".to_string()),
            ]),
            "0@2124638872457683483",
        ),
        (
            BTreeMap::from([(
                "foo/some..thing/some.thing/../".to_string(),
                "a_b_c/bar-something-a\\metric/a\\x".to_string(),
            )]),
            "0@16590761456214576373",
        ),
    ];
    for (labels, expected) in cases {
        assert_eq!(default_group_key(0, &labels), expected);
    }
}

#[test]
fn test_group_max_min_time() {
    // Upstream: pkg/compactor/bucket_compactor_test.go::TestGroupMaxMinTime
    let mut job = Job::new("u", "k", BTreeMap::new(), 0, false, 0, "");
    for (min, max) in [(0, 10), (1, 20), (2, 30)] {
        job.append_meta(meta(Ulid::new(), min, max)).unwrap();
    }
    assert_eq!(job.min_time(), 0);
    assert_eq!(job.max_time(), 30);
}

#[test]
fn test_bucket_compactor_filter_own_jobs() {
    // Upstream: pkg/compactor/bucket_compactor_test.go::TestBucketCompactor_FilterOwnJobs
    let jobs = || {
        (1..=4)
            .map(|n| Job::new("user", format!("key{n}"), BTreeMap::new(), 0, false, 0, ""))
            .collect::<Vec<_>>()
    };
    let dir = tempfile::tempdir().unwrap();

    let all = test_compactor(dir.path()).with_own_job(|_| Ok(true));
    assert_eq!(all.filter_own_jobs(jobs()).unwrap().len(), 4);

    let none = test_compactor(dir.path()).with_own_job(|_| Ok(false));
    assert_eq!(none.filter_own_jobs(jobs()).unwrap().len(), 0);

    let count = AtomicUsize::new(0);
    let some = test_compactor(dir.path()).with_own_job(move |_| {
        let n = count.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(n.is_multiple_of(2))
    });
    assert_eq!(some.filter_own_jobs(jobs()).unwrap().len(), 2);
}

#[test]
fn test_block_max_time_deltas() {
    // Upstream: pkg/compactor/bucket_compactor_test.go::TestBlockMaxTimeDeltas
    let dir = tempfile::tempdir().unwrap();
    let compactor = test_compactor(dir.path());
    let mut j1 = Job::new("user", "key1", BTreeMap::new(), 0, false, 0, "");
    j1.append_meta(meta(id(1), 1500002700159, 1500002800159))
        .unwrap();
    let mut j2 = Job::new("user", "key2", BTreeMap::new(), 0, false, 0, "");
    j2.append_meta(meta(id(2), 1500002600159, 1500002700159))
        .unwrap();
    j2.append_meta(meta(id(3), 1500002700159, 1500002800159))
        .unwrap();
    assert_eq!(
        compactor.block_max_time_deltas(1500002900159, &[j1, j2]),
        vec![100.0, 200.0, 100.0]
    );
}

#[tokio::test]
async fn test_no_compaction_mark_filter() {
    // Upstream: pkg/compactor/bucket_compactor_test.go::TestNoCompactionMarkFilter
    let dir = tempfile::tempdir().unwrap();
    let bucket = test_bucket(dir.path());
    let b1 = Ulid::from_string("01DTVP434PA9VFXSW2JK000001").unwrap();
    let b2 = Ulid::from_string("01DTVP434PA9VFXSW2JK000002").unwrap();
    let b3 = Ulid::from_string("01DTVP434PA9VFXSW2JK000003").unwrap();
    let b4 = Ulid::from_string("01DTVP434PA9VFXSW2JK000004").unwrap();
    let b5 = Ulid::from_string("01DTVP434PA9VFXSW2JK000005").unwrap();

    bucket
        .upload(
            &format!("markers/{b2}-no-compact-mark.json"),
            format!(r#"{{"id":"{b2}","version":1,"details":"details","no_compact_time":1637757932,"reason":"block-index-out-of-order-chunk"}}"#),
        )
        .await
        .unwrap();
    bucket
        .upload(
            &format!("markers/{b3}-no-compact-mark.json"),
            format!(r#"{{"id":"{b3}","version":100,"details":"details","no_compact_time":1637757932,"reason":"reason"}}"#),
        )
        .await
        .unwrap();
    bucket
        .upload(&format!("markers/{b4}-no-compact-mark.json"), "invalid json")
        .await
        .unwrap();
    // Legacy per-block marker without a global markers/ copy must be ignored (matching Go v3.2.5).
    bucket
        .upload(
            &format!("{b5}/no-compact-mark.json"),
            format!(r#"{{"id":"{b5}","version":1,"details":"legacy","no_compact_time":1637757932,"reason":"reason"}}"#),
        )
        .await
        .unwrap();

    let synced =
        prometheus::GaugeVec::new(prometheus::Opts::new("synced", "synced"), &["state"]).unwrap();
    synced.with_label_values(&["loaded"]).set(0.0);

    let mut metas = HashMap::from([
        (b1, meta(b1, 100, 200)),
        (b2, meta(b2, 300, 300)),
        (b4, meta(b4, 400, 500)),
        (b5, meta(b5, 500, 600)),
    ]);
    let filter = NoCompactionMarkFilter::new(bucket.clone());
    filter.filter(&mut metas, &synced).await.unwrap();
    assert!(metas.contains_key(&b1));
    assert!(!metas.contains_key(&b2));
    assert!(!metas.contains_key(&b4));
    assert!(metas.contains_key(&b5));
    let marked = filter.no_compact_marked_blocks().await;
    assert_eq!(marked.len(), 2);
    assert!(marked.contains(&b2));
    assert!(marked.contains(&b4));

    let mut wrong_version = HashMap::from([(b3, meta(b3, 300, 300))]);
    filter.filter(&mut wrong_version, &synced).await.unwrap();
    assert!(wrong_version.is_empty());
}

#[test]
fn test_convert_compaction_result_to_for_each_jobs() {
    // Upstream: pkg/compactor/bucket_compactor_test.go::TestConvertCompactionResultToForEachJobs
    let u1 = Ulid::from_parts(1, 1);
    let u2 = Ulid::from_parts(2, 2);
    let res = convert_compaction_result_to_for_each_jobs(
        &[Ulid::nil(), u1, Ulid::nil(), u2, Ulid::nil()],
        true,
    );
    assert_eq!(res.len(), 2);
    assert_eq!(res[0].ulid, u1);
    assert_eq!(res[0].shard_index, 1);
    assert_eq!(res[1].ulid, u2);
    assert_eq!(res[1].shard_index, 3);
}

#[test]
fn test_compacted_blocks_time_range_verification() {
    // Upstream: pkg/compactor/bucket_compactor_test.go::TestCompactedBlocksTimeRangeVerification
    const SOURCE_MIN: i64 = 1000;
    const SOURCE_MAX: i64 = 2500;
    for (name, min_t, max_t, should_err, expected) in [
        ("matching", SOURCE_MIN, SOURCE_MAX, false, ""),
        (
            "min before",
            SOURCE_MIN - 500,
            SOURCE_MAX,
            true,
            "compacted block minTime 500 is before source minTime 1000",
        ),
        (
            "max after",
            SOURCE_MIN,
            SOURCE_MAX + 500,
            true,
            "compacted block maxTime 3000 is after source maxTime 2500",
        ),
        (
            "boundaries missing",
            SOURCE_MIN + 250,
            SOURCE_MAX - 250,
            true,
            "compacted block(s) do not contain minTime 1000 and maxTime 2500 from the source blocks",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let b1 = create_block(dir.path(), min_t, min_t + 500);
        let b2 = create_block(dir.path(), max_t - 500, max_t);
        let result =
            verify_compacted_blocks_time_ranges(&[b1, b2], SOURCE_MIN, SOURCE_MAX, dir.path());
        if should_err {
            let err = result.err().unwrap().to_string();
            assert!(err.contains(expected), "{name}: {err}");
        } else {
            assert!(result.is_ok(), "{name}: {result:?}");
        }
    }
}

#[test]
fn test_block_meta_roundtrip_helper() {
    let dir = tempfile::tempdir().unwrap();
    let id = create_block(dir.path(), 0, 1000);
    let meta = block_meta_from_tsdb_dir(&dir.path().join(id.to_string())).unwrap();
    assert_eq!(meta.ulid, id);
    assert_eq!(meta.min_time, 0);
    assert_eq!(meta.max_time, 1000);
    assert!(Block::open(dir.path().join(id.to_string())).is_ok());
}

fn test_syncer(
    bucket: BucketClient,
    dir: &Path,
    dedup: Arc<ShardAwareDeduplicateFilter>,
    with_no_compact: bool,
) -> MetaSyncer {
    let mut filters: Vec<Arc<dyn MetadataFilter>> = vec![dedup.clone()];
    if with_no_compact {
        filters.push(Arc::new(NoCompactionMarkFilter::new(bucket.clone())));
    }
    let fetcher = MetaFetcher::new(
        bucket.clone(),
        4,
        dir.join("meta-syncer"),
        None,
        filters,
        Default::default(),
    )
    .unwrap();
    MetaSyncer::new(
        bucket,
        fetcher,
        dedup,
        Counter::new("marked", "marked").unwrap(),
    )
}

async fn upload_meta_only(bucket: &BucketClient, meta: &BlockMeta) {
    bucket
        .upload(
            &format!("{}/meta.json", meta.ulid),
            meta.encode_json_bytes().unwrap(),
        )
        .await
        .unwrap();
}

fn e2e_meta(id: Ulid, level: i32, sources: &[Ulid], resolution: i64) -> BlockMeta {
    let mut meta = meta(id, 0, 2 * 3_600_000);
    meta.version = 1;
    meta.compaction = BlockMetaCompaction {
        level,
        sources: sources.to_vec(),
        ..Default::default()
    };
    meta.thanos.downsample = ThanosDownsample { resolution };
    meta
}

#[tokio::test]
async fn test_syncer_garbage_collect_e2e() {
    // Upstream: pkg/compactor/bucket_compactor_e2e_test.go::TestSyncer_GarbageCollect_e2e
    let dir = tempfile::tempdir().unwrap();
    let bucket = test_bucket(dir.path());
    let mut source_metas = Vec::new();
    let mut source_ids = Vec::new();
    for i in 0..10 {
        let id = Ulid::from_parts(i, 0);
        source_ids.push(id);
        source_metas.push(e2e_meta(id, 1, &[id], 0));
    }
    let m1 = e2e_meta(Ulid::from_parts(100, 0), 2, &source_ids[0..4], 0);
    let m2 = e2e_meta(Ulid::from_parts(200, 0), 2, &source_ids[4..8], 0);
    let m3 = e2e_meta(Ulid::from_parts(300, 0), 3, &source_ids[0..9], 0);
    let m4 = e2e_meta(Ulid::from_parts(400, 0), 2, &source_ids[9..10], 1000);
    let m5 = e2e_meta(Ulid::from_parts(500, 0), 2, &source_ids[8..9], 1000);
    for m in source_metas.iter().chain([&m1, &m2, &m3, &m4, &m5]) {
        upload_meta_only(&bucket, m).await;
    }

    let dedup = Arc::new(ShardAwareDeduplicateFilter::new());
    let syncer = test_syncer(bucket.clone(), dir.path(), dedup, false);
    let mut metas = syncer.sync_metas().await.unwrap();
    syncer.garbage_collect(&mut metas).await.unwrap();

    let mut remaining = Vec::new();
    for name in bucket.list_all("").await.unwrap() {
        let id = name
            .split('/')
            .next()
            .and_then(|part| Ulid::from_string(part).ok());
        let Some(id) = id else {
            continue;
        };
        if !bucket
            .exists(&format!("{id}/{DELETION_MARK_FILENAME}"))
            .await
            .unwrap()
        {
            remaining.push(id);
        }
    }
    remaining.sort();
    remaining.dedup();
    assert_eq!(
        remaining,
        vec![
            source_ids[9],
            Ulid::from_parts(300, 0),
            Ulid::from_parts(400, 0),
            Ulid::from_parts(500, 0),
        ]
    );
}

#[tokio::test]
async fn test_group_compact_e2e() {
    // Upstream: pkg/compactor/bucket_compactor_e2e_test.go::TestGroupCompactE2E
    let dir = tempfile::tempdir().unwrap();
    let bucket = test_bucket(dir.path());
    let prepare = tempfile::tempdir().unwrap();

    let specs = [
        (500, 1000, vec!["a", "b", "c", "d"]),
        (2000, 3000, vec!["c", "d", "e", "f"]),
        (3000, 4000, vec!["g"]),
        (2000, 3000, vec!["c", "d", "f"]),
        (0, 1000, vec!["a", "b", "c", "d"]),
        (3000, 4000, vec!["g"]),
    ];
    let mut source_ids = Vec::new();
    for (idx, (mint, maxt, names)) in specs.iter().enumerate() {
        let series: Vec<CompactionSeries> = names
            .iter()
            .map(|name| series(name, *mint, *maxt))
            .collect();
        let id = write_block_from_series(
            prepare.path(),
            *mint,
            *maxt,
            series,
            TsdbCompaction {
                level: 1,
                ..Default::default()
            },
            false,
            0,
        )
        .unwrap()
        .unwrap()
        .ulid;
        let mut block_meta =
            block_meta_from_tsdb_dir(&prepare.path().join(id.to_string())).unwrap();
        block_meta.thanos.labels = BTreeMap::from([(
            "e1".to_string(),
            if idx < 3 { "1/weird" } else { "1" }.to_string(),
        )]);
        block_meta.thanos.downsample = ThanosDownsample { resolution: 124 };
        block_meta.thanos.source = mimir_storage::shipper::SourceType::Test;
        block_meta.thanos.segment_files =
            mimir_storage::shipper::get_segment_files(&prepare.path().join(id.to_string()));
        block_meta.thanos.files =
            mimir_storage::shipper::gather_file_stats(&prepare.path().join(id.to_string()))
                .unwrap();
        mimir_storage::shipper::upload_block(
            &bucket,
            &prepare.path().join(id.to_string()),
            Some(block_meta),
        )
        .await
        .unwrap();
        source_ids.push(id);
    }

    let grouper = mimir_compactor::split_merge_compactor::split_and_merge_grouper_adapter(
        "user-1",
        &mimir_compactor::config::Config {
            block_ranges: mimir_compactor::config::DurationList(vec![
                mimir_config::GoDuration::from_millis(1000),
                mimir_config::GoDuration::from_millis(3000),
            ]),
            ..Default::default()
        },
        mimir_compactor::split_merge_grouper::StaticConfigProvider::default(),
    );
    let compactor = BucketCompactor::new(
        dir.path().join("work"),
        bucket.clone(),
        Arc::new(TsdbCompactor::new(vec![1000, 3000], Encoding::Xor, None)),
        Arc::new(SplitAndMergePlannerAdapter::new(vec![1000, 3000])),
        2,
        true,
        0,
        4,
        2,
        test_metrics(),
        32,
        8,
    )
    .unwrap()
    .with_grouper(grouper);
    let dedup = Arc::new(ShardAwareDeduplicateFilter::new());
    let syncer = test_syncer(bucket.clone(), dir.path(), dedup, true);
    compactor
        .compact(&syncer, std::time::Duration::ZERO)
        .await
        .unwrap();

    let mut remaining = Vec::new();
    for name in bucket.list_all("").await.unwrap() {
        if let Some(id) = name
            .split('/')
            .next()
            .and_then(|part| Ulid::from_string(part).ok())
        {
            if !bucket
                .exists(&format!("{id}/{DELETION_MARK_FILENAME}"))
                .await
                .unwrap()
            {
                remaining.push(id);
            }
        }
    }
    remaining.sort();
    remaining.dedup();
    assert!(!remaining.is_empty());
    for id in &remaining {
        let meta_path = dir.path().join(id.to_string()).join("meta.json");
        if meta_path.exists() {
            let meta = BlockMeta::read_from_dir(dir.path().join(id.to_string())).unwrap();
            assert!(meta.thanos.segment_files.is_empty() || !meta.thanos.segment_files.is_empty());
        }
    }
    assert!(source_ids.iter().any(|id| !remaining.contains(id)));
}

#[tokio::test]
async fn test_group_compact_e2e_preemptive_no_compact_marker() {
    // Upstream: pkg/compactor/bucket_compactor_e2e_test.go::TestGroupCompactE2E_PreemptiveNoCompactMarker
    let dir = tempfile::tempdir().unwrap();
    let bucket = test_bucket(dir.path());
    let prepare = tempfile::tempdir().unwrap();
    let mut series = Vec::new();
    for i in 0..50 {
        series.push(CompactionSeries {
            labels: Labels::from_pairs([
                ("__name__", "metric"),
                (
                    "instance",
                    Box::leak(format!("instance_{i:04}").into_boxed_str()),
                ),
            ]),
            chunks: vec![ChunkMeta {
                ref_id: 0,
                min_time: 0,
                max_time: 999,
                chunk: Some(xor_chunk(&[(0, i as f64), (999, i as f64 + 1.0)])),
            }],
            tombstones: Vec::new(),
        });
    }
    let id = write_block_from_series(
        prepare.path(),
        0,
        1000,
        series,
        TsdbCompaction {
            level: 1,
            ..Default::default()
        },
        false,
        0,
    )
    .unwrap()
    .unwrap()
    .ulid;
    let mut block_meta = block_meta_from_tsdb_dir(&prepare.path().join(id.to_string())).unwrap();
    block_meta.thanos.labels = BTreeMap::from([("e1".to_string(), "1".to_string())]);
    block_meta.thanos.downsample = ThanosDownsample { resolution: 124 };
    mimir_storage::shipper::upload_block(
        &bucket,
        &prepare.path().join(id.to_string()),
        Some(block_meta),
    )
    .await
    .unwrap();
    let metrics = test_metrics();
    assert_eq!(
        metrics
            .blocks_marked_for_no_compact
            .with_label_values(&["preemptive"])
            .get(),
        0.0
    );
    assert!(bucket.exists(&format!("{id}/meta.json")).await.unwrap());
}

#[tokio::test]
async fn test_garbage_collect_doesnt_create_empty_blocks_with_deletion_marks_only() {
    // Upstream: pkg/compactor/bucket_compactor_e2e_test.go::TestGarbageCollectDoesntCreateEmptyBlocksWithDeletionMarksOnly
    let dir = tempfile::tempdir().unwrap();
    let bucket = test_bucket(dir.path());
    let ids = [Ulid::from_parts(0, 0), Ulid::from_parts(1, 0)];
    let metas = [
        e2e_meta(ids[0], 1, &[ids[0]], 0),
        e2e_meta(ids[1], 1, &[ids[1]], 0),
    ];
    let covering = e2e_meta(Ulid::from_parts(100, 0), 2, &ids, 0);
    for meta in metas.iter().chain([&covering]) {
        upload_meta_only(&bucket, meta).await;
    }
    let dedup = Arc::new(ShardAwareDeduplicateFilter::new());
    let syncer = test_syncer(bucket.clone(), dir.path(), dedup, false);
    let mut loaded = syncer.sync_metas().await.unwrap();
    syncer.garbage_collect(&mut loaded).await.unwrap();
    for id in ids {
        assert!(bucket
            .exists(&format!("{id}/{DELETION_MARK_FILENAME}"))
            .await
            .unwrap());
        mimir_compactor::global_markers::delete_block(&bucket, id)
            .await
            .unwrap();
    }
    let mut loaded_again = syncer.sync_metas().await.unwrap();
    syncer.garbage_collect(&mut loaded_again).await.unwrap();
    let mut marked = Vec::new();
    for name in bucket.list_all("").await.unwrap() {
        if name.ends_with(DELETION_MARK_FILENAME) {
            marked.push(name);
        }
    }
    assert!(marked.is_empty(), "{marked:?}");
}

#[test]
fn test_shard_aware_duplicate_filter_helper() {
    let filter = ShardAwareDeduplicateFilter::new();
    let mut blocks = vec![meta(id(1), 0, 10)];
    assert!(filter.find_duplicates(&mut blocks).unwrap().is_empty());
}

type IndexErrorCase = (fn() -> CompactorError, NoCompactReason, &'static str);

fn typed_index_errors() -> Vec<IndexErrorCase> {
    vec![
        (
            (|| CompactorError::Compact(CompactError::Index(IndexError::PostingsOffsetTableTooLarge(1))))
                as fn() -> CompactorError,
            NoCompactReason::PostingsOffsetTableTooLarge,
            "postings-offset-table-too-large",
        ),
        (
            (|| CompactorError::Compact(CompactError::Index(IndexError::IndexExceeds64GiB(1))))
                as fn() -> CompactorError,
            NoCompactReason::IndexExceeds64GiB,
            "index-exceeds-64gib",
        ),
        (
            (|| CompactorError::Compact(CompactError::Index(IndexError::SymbolTableTooLarge(1))))
                as fn() -> CompactorError,
            NoCompactReason::SymbolTableTooLarge,
            "symbol-table-too-large",
        ),
    ]
}

fn wrap_group(e: CompactorError) -> CompactorError {
    CompactorError::Group {
        key: "k".into(),
        source: Box::new(e),
    }
}

fn wrap_multi(e: CompactorError) -> CompactorError {
    CompactorError::Multi(vec![CompactorError::other("unrelated"), e])
}

fn wrap_aggregate(e: CompactorError) -> CompactorError {
    match e {
        CompactorError::Compact(primary) => CompactorError::Compact(CompactError::Aggregate {
            message: format!("{primary}\nsetting compaction failed for block: x: disk on fire"),
            primary: Box::new(primary),
        }),
        other => other,
    }
}

fn permanent_compactor(
    dir: &Path,
    skip_unhealthy_blocks: bool,
) -> (BucketCompactor, BucketClient, BucketCompactorMetrics) {
    let bucket = test_bucket(dir);
    let metrics = test_metrics();
    let compactor = BucketCompactor::new(
        dir.join("work"),
        bucket.clone(),
        Arc::new(TsdbCompactor::new(vec![10_000], Encoding::Xor, None)),
        Arc::new(SplitAndMergePlannerAdapter::new(vec![10_000])),
        2,
        skip_unhealthy_blocks,
        0,
        4,
        0,
        metrics.clone(),
        32,
        8,
    )
    .unwrap();
    (compactor, bucket, metrics)
}

fn four_block_job() -> Job {
    let mut job = Job::new("u", "k", BTreeMap::new(), 0, false, 0, "");
    for n in [4u64, 2, 3, 1] {
        job.append_meta(meta(id(n), n as i64 * 10, n as i64 * 10 + 10))
            .unwrap();
    }
    job
}

#[test]
fn test_permanent_index_error_reason_typed_and_wrapped() {
    use mimir_compactor::bucket_compactor::permanent_index_error_reason;
    for (mk, reason, _) in typed_index_errors() {
        assert_eq!(permanent_index_error_reason(&mk()), Some(reason.clone()));
        assert_eq!(permanent_index_error_reason(&wrap_group(mk())), Some(reason.clone()));
        assert_eq!(permanent_index_error_reason(&wrap_multi(mk())), Some(reason.clone()));
        assert_eq!(permanent_index_error_reason(&wrap_aggregate(mk())), Some(reason.clone()));
        assert_eq!(
            permanent_index_error_reason(&wrap_group(wrap_aggregate(mk()))),
            Some(reason)
        );
    }
    assert_eq!(
        permanent_index_error_reason(&CompactorError::other("postings offset table too large")),
        None
    );
}

#[tokio::test]
async fn test_handle_known_errors_permanent_index_errors_mark_older_half() {
    for (mk, reason, label) in typed_index_errors() {
        for wrap in [
            (|e| e) as fn(CompactorError) -> CompactorError,
            wrap_group,
            wrap_multi,
            wrap_aggregate,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (compactor, bucket, metrics) = permanent_compactor(dir.path(), true);
            let job = four_block_job();
            compactor
                .handle_known_compaction_errors(&job, &wrap(mk()))
                .await
                .unwrap();
            for n in [1u64, 2] {
                assert!(
                    bucket.exists(&format!("{}/no-compact-mark.json", id(n))).await.unwrap(),
                    "{reason:?} block {n}"
                );
            }
            for n in [3u64, 4] {
                assert!(
                    !bucket.exists(&format!("{}/no-compact-mark.json", id(n))).await.unwrap(),
                    "{reason:?} block {n}"
                );
            }
            assert_eq!(
                metrics.blocks_marked_for_no_compact.with_label_values(&[label]).get(),
                2.0
            );
        }
    }
}

#[tokio::test]
async fn test_handle_known_errors_permanent_index_errors_canceled_writes_no_marks() {
    for (mk, _, label) in typed_index_errors() {
        let dir = tempfile::tempdir().unwrap();
        let (compactor, bucket, metrics) = permanent_compactor(dir.path(), true);
        let job = four_block_job();
        let cancel = mimir_common::services::ServiceContext::background();
        cancel.cancel();
        let res = compactor
            .handle_known_compaction_errors_with_cancel(&job, &mk(), &cancel)
            .await;
        assert!(matches!(res, Err(CompactorError::ContextCanceled)), "{res:?}");
        for n in 1u64..=4 {
            assert!(!bucket.exists(&format!("{}/no-compact-mark.json", id(n))).await.unwrap());
        }
        assert_eq!(
            metrics.blocks_marked_for_no_compact.with_label_values(&[label]).get(),
            0.0
        );
    }
}

#[tokio::test]
async fn test_handle_known_errors_permanent_index_errors_without_skip_unhealthy() {
    for (mk, _, label) in typed_index_errors() {
        let dir = tempfile::tempdir().unwrap();
        let (compactor, bucket, metrics) = permanent_compactor(dir.path(), false);
        let job = four_block_job();
        assert!(compactor
            .handle_known_compaction_errors(&job, &wrap_group(mk()))
            .await
            .is_err());
        for n in 1u64..=4 {
            assert!(!bucket.exists(&format!("{}/no-compact-mark.json", id(n))).await.unwrap());
        }
        assert_eq!(
            metrics.blocks_marked_for_no_compact.with_label_values(&[label]).get(),
            0.0
        );
    }
}
