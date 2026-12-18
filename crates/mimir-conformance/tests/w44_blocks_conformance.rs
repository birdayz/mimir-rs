//! W44 blocks lifecycle conformance.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/blocks_cleaner.go,
//! pkg/compactor/bucket_compactor.go, pkg/compactor/executor.go,
//! pkg/compactor/split_merge_grouper.go, pkg/compactor/block_upload.go,
//! pkg/storegateway/bucket.go, pkg/storegateway/bucket_index_metadata.go and
//! pkg/storegateway/bucket_store_metrics.go.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_compactor::block_upload::{
    BlockUploadMetrics, BlockUploadState, StaticBlockUploadConfigProvider,
};
use mimir_compactor::blocks_cleaner::{
    read_block_deletion_mark, BlocksCleaner, BlocksCleanerConfig, StaticCleanerConfigProvider,
};
use mimir_compactor::bucket_compactor::{
    mark_block_for_deletion, BucketCompactor, BucketCompactorMetrics,
};
use mimir_compactor::executor::{
    create_scheduler_metadata_cache, execute_compaction_job, CompactionExecutorContext,
};
use mimir_compactor::split_merge_grouper::{SplitAndMergeGrouper, StaticConfigProvider};
use mimir_conformance::oracle::invoke_oracle;
use mimir_proto::compactorschedulerpb::{CompactionJob, JobKey, JobSpec, UpdateType};
use mimir_storage::shipper::{BlockMeta, DeletionMark, ThanosMeta, DELETION_MARK_FILENAME};
use mimir_storage::tsdb_blocks::bucketindex::{write_index, Block, Blocks, Index};
use mimir_storage::BucketClient;
use mimir_storegateway::bucket::{
    new_noop_index_cache, BucketBlock, BucketStore, ObjectBucketReader,
};
use mimir_storegateway::bucket_index_metadata::{
    BucketIndexBlockMetadataFetcher, BucketIndexBlockMetadataFetcherMetrics, BucketIndexLoader,
};
use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;
use mimir_storegateway::bucket_store_metrics::BucketStoreMetrics;
use mimir_storegateway::partitioner::new_gap_based_partitioners;
use prometheus::Registry;
use ulid::Ulid;

fn id(n: u64) -> Ulid {
    Ulid::from_parts(n, u128::from(n))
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

fn gauge(reg: &Registry, name: &str) -> Option<f64> {
    reg.gather()
        .into_iter()
        .find(|mf| mf.get_name() == name)
        .and_then(|mf| mf.get_metric().first().map(|m| m.get_gauge().get_value()))
}

fn counter(reg: &Registry, name: &str) -> f64 {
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

fn histogram_count(reg: &Registry, name: &str) -> u64 {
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

fn summary_count_and_sum(reg: &Registry, name: &str, data_type: &str) -> (u64, f64) {
    let mut count = 0;
    let mut sum = 0.0;
    for mf in reg.gather() {
        if mf.get_name() != name {
            continue;
        }
        for metric in mf.get_metric() {
            let matches = metric
                .get_label()
                .iter()
                .any(|label| label.get_name() == "data_type" && label.get_value() == data_type);
            if matches {
                count += metric.get_summary().get_sample_count();
                sum += metric.get_summary().get_sample_sum();
            }
        }
    }
    (count, sum)
}

#[derive(serde::Deserialize)]
struct GoMarker {
    accepted: bool,
    #[serde(default)]
    version: Option<i32>,
    error: Option<String>,
}

#[test]
fn read_marker_matches_go_for_all_versions() {
    for (version, accepted) in [(0, false), (1, true), (2, false), (-1, false)] {
        let request = serde_json::json!({ "block_id": id(1).to_string(), "version": version });
        let go: GoMarker = invoke_oracle("read-marker", &request).unwrap();
        assert_eq!(go.accepted, accepted, "version {version}");
        if accepted {
            assert_eq!(go.version, Some(version));
        }
        assert_eq!(go.error.is_some(), !accepted);
    }
}

#[derive(serde::Deserialize)]
struct GoDeletionMark {
    #[serde(rename = "JSON")]
    json: String,
    details: String,
    counter: i64,
}

#[test]
fn mark_for_deletion_matches_go_bytes() {
    let request = serde_json::json!({
        "block_id": id(2).to_string(),
        "details": "source of compacted block",
    });
    let go: GoDeletionMark = invoke_oracle("mark-for-deletion", &request).unwrap();
    assert_eq!(go.details, "source of compacted block");
    assert_eq!(go.counter, 1);

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let bucket = BucketClient::new_in_memory("test").for_user("user-1");
    let registry = Registry::new();
    let metrics = BucketCompactorMetrics::new(
        prometheus::Counter::with_opts(prometheus::Opts::new("marked", "marked")).unwrap(),
        Some(&registry),
    );
    runtime
        .block_on(mark_block_for_deletion(
            &bucket,
            id(2),
            "source of compacted block",
            &metrics.blocks_marked_for_deletion,
        ))
        .unwrap();
    let user_bucket = bucket.clone();
    let rust = runtime
        .block_on(user_bucket.download(&format!("{}/{DELETION_MARK_FILENAME}", id(2))))
        .unwrap();
    let rust_json = String::from_utf8(rust.to_vec()).unwrap();
    let go_bytes =
        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, go.json).unwrap();
    let go_value: serde_json::Value = serde_json::from_slice(&go_bytes).unwrap();
    let rust_value: serde_json::Value = serde_json::from_str(&rust_json).unwrap();
    let mut go_value = go_value;
    let mut rust_value = rust_value;
    go_value["deletion_time"] = serde_json::json!(0);
    rust_value["deletion_time"] = serde_json::json!(0);
    assert_eq!(rust_value, go_value);
}

#[derive(serde::Deserialize)]
struct GoSplitJob {
    key: String,
    ids: Vec<String>,
    use_splitting: bool,
    splitting_shards: u32,
}

#[test]
fn split_merge_plan_wraps_negative_split_groups_like_go() {
    for split_groups in [-1, -2, 0, 1] {
        let blocks: Vec<_> = (0..4)
            .map(|n| {
                serde_json::json!({
                    "id": id(100 + n).to_string(),
                    "min_time": n as i64 * 100,
                    "max_time": n as i64 * 100 + 100,
                    "level": 1,
                    "labels": {},
                })
            })
            .collect();
        let request = serde_json::json!({
            "split_groups": split_groups,
            "split_shards": 2,
            "ranges": [1000],
            "blocks": blocks,
        });
        let go: Vec<GoSplitJob> = invoke_oracle("split-merge-plan", &request).unwrap();
        let provider = StaticConfigProvider {
            split_and_merge_shards: HashMap::from([("user-1".to_string(), 2)]),
            ooo_split_and_merge_shards: HashMap::new(),
            split_groups: HashMap::from([("user-1".to_string(), split_groups)]),
        };
        let mut block_map = BTreeMap::new();
        for n in 0..4 {
            let mut m = meta(id(100 + n), n as i64 * 100, n as i64 * 100 + 100);
            m.compaction.level = 1;
            block_map.insert(m.ulid, m);
        }
        let grouper = SplitAndMergeGrouper::new("user-1", vec![1000], provider);
        let rust = grouper.groups(&block_map).unwrap();
        assert_eq!(rust.len(), go.len(), "split_groups {split_groups}");
        for (r, g) in rust.iter().zip(&go) {
            assert_eq!(r.key(), g.key, "split_groups {split_groups}");
            assert_eq!(r.use_splitting(), g.use_splitting);
            assert_eq!(r.splitting_shards(), g.splitting_shards);
            let ids: Vec<String> = r.ids().iter().map(ToString::to_string).collect();
            assert_eq!(ids, g.ids);
        }
    }
}

#[derive(serde::Deserialize)]
struct GoCleanPartial {
    block_exists: bool,
    mark_exists: bool,
    blocks_cleaned: f64,
    blocks_failed: f64,
}

#[test]
fn partial_block_with_non_v1_deletion_mark_is_preserved() {
    for (slot, version) in [0, 1, 2, -1].into_iter().enumerate() {
        let block_id = id(300 + slot as u64);
        let request = serde_json::json!({ "block_id": block_id.to_string(), "version": version });
        let go: GoCleanPartial = invoke_oracle("clean-partial", &request).unwrap();
        let bucket = BucketClient::new_in_memory("test");
        let user_bucket = bucket.for_user("user-1");
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime
            .block_on(user_bucket.upload(&format!("{}/index", block_id), "index"))
            .unwrap();
        let mark = DeletionMark {
            id: block_id,
            version,
            details: "source of compacted block".to_string(),
            deletion_time: 1,
        };
        let marker_bytes = serde_json::to_vec(&mark).unwrap();
        let marker_bytes = bytes::Bytes::from(marker_bytes);
        runtime
            .block_on(user_bucket.upload(
                &format!("{block_id}/{DELETION_MARK_FILENAME}"),
                marker_bytes.clone(),
            ))
            .unwrap();
        runtime
            .block_on(user_bucket.upload(
                &mimir_storage::tsdb_blocks::block::markers::deletion_mark_filepath(block_id),
                marker_bytes,
            ))
            .unwrap();
        let registry = Registry::new();
        let cleaner = BlocksCleaner::new(
            BlocksCleanerConfig::default(),
            bucket.clone(),
            Arc::new(|_| Ok(true)),
            Arc::new(StaticCleanerConfigProvider::default()),
            Some(&registry),
        );
        let mut partials = HashMap::new();
        partials.insert(
            block_id,
            mimir_storage::tsdb_blocks::bucketindex::BucketIndexError::BlockMetaNotFound,
        );
        let mut index = Index::default();
        runtime.block_on(cleaner.clean_user_partial_blocks(
            &mut partials,
            &mut index,
            None,
            &user_bucket,
            "user-1",
        ));
        let rust_block = runtime
            .block_on(user_bucket.exists(&format!("{}/index", block_id)))
            .unwrap();
        let rust_mark_path = format!("{}/{DELETION_MARK_FILENAME}", block_id);
        let rust_mark = runtime
            .block_on(user_bucket.exists(&rust_mark_path))
            .unwrap();
        let rust_global_mark = runtime
            .block_on(user_bucket.exists(
                &mimir_storage::tsdb_blocks::block::markers::deletion_mark_filepath(block_id),
            ))
            .unwrap();
        assert_eq!(rust_block, go.block_exists, "version {version}");
        assert_eq!(rust_mark, go.mark_exists, "version {version}");
        assert_eq!(rust_global_mark, go.mark_exists, "version {version}");
        assert_eq!(
            counter(&registry, "cortex_compactor_blocks_cleaned_total"),
            go.blocks_cleaned
        );
        assert_eq!(
            counter(&registry, "cortex_compactor_block_cleanup_failures_total"),
            go.blocks_failed
        );
        let parsed = runtime.block_on(read_block_deletion_mark(&user_bucket, block_id));
        assert_eq!(parsed.is_ok(), version == 1);
    }
}

#[test]
fn zero_sample_source_is_removed_and_marked_with_go_details() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_in_memory("test");
    let registry = Registry::new();
    let metrics = BucketCompactorMetrics::new(
        prometheus::Counter::with_opts(prometheus::Opts::new("marked", "marked")).unwrap(),
        Some(&registry),
    );
    let compactor = BucketCompactor::new(
        dir.path().join("work"),
        bucket.for_user("user-1"),
        Arc::new(EmptyCompactor),
        Arc::new(mimir_compactor::bucket_compactor::SplitAndMergePlannerAdapter::new(vec![1000])),
        1,
        true,
        0,
        1,
        1,
        metrics.clone(),
        32,
        1,
    )
    .unwrap();
    let mut m = meta(id(400), 0, 100);
    m.stats.num_samples = 0;
    let stage = tempfile::tempdir().unwrap();
    let mut chunk = mimir_tsdb::chunkenc::XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        app.append(0, 10, 1.0).unwrap();
        app.append(0, 20, 2.0).unwrap();
    }
    let staged = mimir_tsdb::compact::write_block_from_series(
        stage.path(),
        0,
        100,
        vec![mimir_tsdb::compact::CompactionSeries {
            labels: mimir_tsdb::labels::Labels::from_pairs([("__name__", "metric")]),
            chunks: vec![mimir_tsdb::chunks_block::ChunkMeta {
                ref_id: 0,
                min_time: 10,
                max_time: 20,
                chunk: Some(mimir_tsdb::chunkenc::EncodedChunk::Xor(chunk)),
            }],
            tombstones: Vec::new(),
        }],
        mimir_tsdb::block::BlockMetaCompaction {
            level: 1,
            ..Default::default()
        },
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let block_dir = dir.path().join("work").join(m.ulid.to_string());
    std::fs::create_dir_all(&block_dir).unwrap();
    std::fs::create_dir_all(block_dir.join("chunks")).unwrap();
    std::fs::copy(
        stage.path().join(staged.ulid.to_string()).join("index"),
        block_dir.join("index"),
    )
    .unwrap();
    std::fs::write(block_dir.join("tombstones"), b"").unwrap();
    std::fs::write(block_dir.join("meta.json"), m.encode_json_bytes().unwrap()).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime
        .block_on(mimir_compactor::bucket_compactor::upload_block_dir(
            &bucket.for_user("user-1"),
            &block_dir,
            &m,
            &mimir_common::services::ServiceContext::background(),
        ))
        .unwrap();
    let job_dir = dir.path().join("work").join("key").join(m.ulid.to_string());
    let job =
        mimir_compactor::job::Job::new("user-1", "key", BTreeMap::new(), 0, false, 0, "sharding");
    let job = {
        let mut job = job;
        job.append_meta(m.clone()).unwrap();
        job
    };
    runtime
        .block_on(compactor.run_compaction_job(&job))
        .unwrap();
    assert!(
        !job_dir.exists(),
        "Go deleteBlock removes the job-local source dir"
    );
    let user_bucket = bucket.for_user("user-1");
    let mark = runtime
        .block_on(user_bucket.download(&format!("{}/{DELETION_MARK_FILENAME}", m.ulid)))
        .unwrap();
    let mark: DeletionMark = serde_json::from_slice(&mark).unwrap();
    assert_eq!(mark.details, "source of compacted block");
}

struct EmptyCompactor;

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

#[test]
fn malformed_scheduler_block_id_is_abandoned() {
    let context = CompactionExecutorContext {
        user_bucket: Arc::new(|_| BucketClient::new_in_memory("unused")),
        compactor_for_tenant: Arc::new(|_, _, _| {
            Err(mimir_compactor::bucket_compactor::CompactorError::other(
                "unused",
            ))
        }),
        split_shards: Arc::new(|_| 0),
        max_lookback: Arc::new(|_| Duration::ZERO),
        meta_sync_concurrency: 1,
        metafile_content_ttl: Duration::ZERO,
        cache_bucket_id: String::new(),
        metadata_cache: None,
    };
    let spec = JobSpec {
        tenant: "user-1".to_string(),
        job: Some(CompactionJob {
            block_ids: vec![vec![1, 2, 3]],
            split: false,
            total_blocks_bytes: 0,
        }),
        job_type: 0,
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (status, blocks) = runtime
        .block_on(execute_compaction_job(
            &context,
            &mimir_common::services::ServiceContext::background(),
            &JobKey {
                id: "job".to_string(),
                epoch: 1,
            },
            &spec,
        ))
        .unwrap();
    assert_eq!(status, UpdateType::UPDATE_TYPE_ABANDON);
    assert!(blocks.is_empty());
}

async fn spawn_fake_memcached() -> String {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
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
                    for key in line.trim_end().split(' ').skip(1) {
                        if !key.starts_with("miss") {
                            let value = format!("v-{key}");
                            out.push_str(&format!("VALUE {key} 0 {}\r\n{value}\r\n", value.len()));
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
    addr
}

#[test]
fn metadata_cache_is_created_registered_and_stopped() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let addr = runtime.block_on(spawn_fake_memcached());
    let registry = Registry::new();
    let cache = runtime.block_on(async {
        create_scheduler_metadata_cache(
            &mimir_compactor::config::MetadataCacheConfig {
                backend: "memcached".to_string(),
                memcached: mimir_config::MemcachedClientConfig {
                    addresses: addr,
                    ..Default::default()
                },
                metafile_content_ttl: Default::default(),
            },
            Some(&registry),
        )
        .unwrap()
        .expect("cache is created when a backend is configured")
    });
    let names: Vec<String> = registry
        .gather()
        .iter()
        .map(|mf| mf.get_name().to_string())
        .collect();
    assert!(names
        .iter()
        .any(|name| name == "thanos_cache_requests_total"));
    assert!(names.iter().any(|name| name == "thanos_cache_client_info"));
    runtime.block_on(async {
        cache.stop();
    });
}

#[test]
fn block_upload_metric_names_and_histogram_buckets_match_go() {
    let registry = Registry::new();
    let metrics = BlockUploadMetrics::new(Some(&registry)).unwrap();
    metrics.blocks.with_label_values(&["user-1"]).inc();
    metrics.bytes.with_label_values(&["user-1"]).inc();
    metrics.files.with_label_values(&["user-1"]).inc();
    let names: Vec<String> = registry
        .gather()
        .iter()
        .map(|mf| mf.get_name().to_string())
        .collect();
    for expected in [
        "cortex_block_upload_api_blocks_total",
        "cortex_block_upload_api_bytes_total",
        "cortex_block_upload_api_files_total",
    ] {
        assert!(
            names.iter().any(|name| name == expected),
            "missing {expected}"
        );
    }

    let registry = Registry::new();
    let _metrics = BucketCompactorMetrics::new(
        prometheus::Counter::with_opts(prometheus::Opts::new("marked", "marked")).unwrap(),
        Some(&registry),
    );
    let metrics = _metrics;
    metrics
        .compaction_job_duration
        .with_label_values(&["merge"])
        .observe(60.0);
    metrics
        .compaction_job_blocks
        .with_label_values(&["merge"])
        .observe(4.0);
    metrics
        .block_uploads_duration
        .with_label_values(&["meta"])
        .observe(0.004);
    metrics
        .blocks_marked_for_no_compact_by_level
        .with_label_values(&["index-exceeds-64gib", "1"])
        .inc_by(0.0);
    let families = registry.gather();
    let buckets = |name: &str| -> Vec<f64> {
        let mf = families.iter().find(|mf| mf.get_name() == name).unwrap();
        let metric = mf.get_metric().first().unwrap();
        metric
            .get_histogram()
            .get_bucket()
            .iter()
            .map(|b| b.get_upper_bound())
            .collect()
    };
    assert_eq!(
        buckets("cortex_compactor_compaction_job_duration_seconds"),
        vec![60.0, 300.0, 600.0, 900.0, 1200.0, 1800.0, 2700.0, 3600.0, 5400.0]
    );
    assert_eq!(
        buckets("cortex_compactor_compaction_job_blocks"),
        vec![4.0, 8.0, 16.0, 24.0, 32.0, 40.0, 48.0, 56.0, 64.0, 96.0]
    );
    assert_eq!(
        buckets("cortex_compactor_block_max_time_delta_seconds"),
        vec![86400.0, 129600.0, 172800.0, 216000.0, 259200.0, 302400.0, 345600.0, 388800.0]
    );
    assert!(buckets("cortex_compactor_block_upload_duration_seconds")
        .starts_with(&[0.004, 0.008, 0.016]));
    let completed = families
        .iter()
        .find(|mf| mf.get_name() == "cortex_compactor_group_compaction_runs_completed_total")
        .unwrap();
    assert_eq!(
        completed.get_help(),
        "Total number of group completed compaction runs. This also includes compactor group runs that resulted with no compaction."
    );
    let no_compact = families
        .iter()
        .find(|mf| {
            mf.get_name() == "cortex_compactor_blocks_marked_for_no_compaction_by_level_total"
        })
        .unwrap();
    assert_eq!(
        no_compact.get_help(),
        "Total number of blocks that were marked for no-compaction, by reason and compaction level of the marked block."
    );
}

#[test]
fn label_names_and_values_record_index_stats() {
    let stage = tempfile::tempdir().unwrap();
    let (shipper_meta, block_dir, index) = stage_w44_block(stage.path());
    let mut objects = HashMap::new();
    objects.insert(format!("{}/index", shipper_meta.ulid), index.clone());
    for entry in std::fs::read_dir(block_dir.join("chunks")).unwrap() {
        let entry = entry.unwrap();
        objects.insert(
            format!(
                "{}/chunks/{}",
                shipper_meta.ulid,
                entry.file_name().to_string_lossy()
            ),
            std::fs::read(entry.path()).unwrap(),
        );
    }
    let reader = Arc::new(ObjectBucketReader::new(objects));
    let registry = Registry::new();
    let metrics = Arc::new(BucketStoreMetrics::new(Some(&registry)));
    let store = BucketStore::new(
        "user-1",
        reader.clone(),
        "unused",
        metrics,
        Default::default(),
    );
    let mut shipper = shipper_meta;
    shipper.thanos.source = mimir_storage::shipper::SourceType::Test;
    let bucket_block = BucketBlock::new(
        "user-1".to_string(),
        shipper,
        reader,
        "unused".to_string(),
        new_noop_index_cache(),
        Arc::new(IndexBytesHeaderReader::new(index).unwrap()),
        new_gap_based_partitioners(1, 1, 1, None),
    );
    store.block_set.add(Arc::new(bucket_block)).unwrap();
    let names = store
        .label_names(&mimir_proto::storepb::LabelNamesRequest {
            matchers: vec![w44_matcher("__name__", "metric")],
            ..Default::default()
        })
        .unwrap();
    assert!(!names.names.is_empty());
    let values = store
        .label_values(&mimir_proto::storepb::LabelValuesRequest {
            label: "__name__".to_string(),
            matchers: vec![w44_matcher("__name__", "metric")],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(values.values, vec!["metric".to_string()]);

    for metric in [
        "cortex_bucket_store_series_data_touched",
        "cortex_bucket_store_series_data_fetched",
    ] {
        for data_type in ["postings", "series"] {
            let (count, sum) = summary_count_and_sum(&registry, metric, data_type);
            assert!(
                count > 0 && sum > 0.0,
                "{metric} {data_type}: count={count} sum={sum}"
            );
        }
    }
}

fn w44_matcher(name: &str, value: &str) -> mimir_proto::storepb::LabelMatcher {
    mimir_proto::storepb::LabelMatcher {
        r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_EQ as i32,
        name: name.to_string(),
        value: value.to_string(),
    }
}

fn stage_w44_block(stage: &std::path::Path) -> (BlockMeta, std::path::PathBuf, Vec<u8>) {
    use mimir_tsdb::block::BlockMetaCompaction;
    use mimir_tsdb::chunkenc::{EncodedChunk, XorChunk};
    use mimir_tsdb::chunks_block::ChunkMeta;
    use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
    use mimir_tsdb::labels::Labels;
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        app.append(0, 10, 1.0).unwrap();
        app.append(0, 20, 2.0).unwrap();
    }
    let meta = write_block_from_series(
        stage,
        0,
        100,
        vec![CompactionSeries {
            labels: Labels::from_pairs([("__name__", "metric"), ("job", "api")]),
            chunks: vec![ChunkMeta {
                ref_id: 0,
                min_time: 10,
                max_time: 20,
                chunk: Some(EncodedChunk::Xor(chunk)),
            }],
            tombstones: Vec::new(),
        }],
        BlockMetaCompaction {
            level: 1,
            ..Default::default()
        },
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let dir = stage.join(meta.ulid.to_string());
    let index = std::fs::read(dir.join("index")).unwrap();
    let meta = mimir_compactor::split_merge_grouper::tsdb_block_meta_to_shipper(&meta);
    (meta, dir, index)
}

#[test]
fn bucket_index_discovery_latency_observes_new_blocks() {
    let bucket = BucketClient::new_in_memory("test");
    let user_bucket = bucket.for_user("user-1");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let first = id(500);
    let second = id(501);
    runtime
        .block_on(write_index(
            &user_bucket,
            "",
            &Index {
                version: 1,
                blocks: Blocks(vec![Block {
                    id: first,
                    min_time: 0,
                    max_time: 10,
                    ..Default::default()
                }]),
                block_deletion_marks: Default::default(),
                updated_at: 1,
            },
        ))
        .unwrap();
    let registry = Registry::new();
    let bucket_store_metrics = BucketStoreMetrics::new(Some(&registry));
    let metrics = Arc::new(
        BucketIndexBlockMetadataFetcherMetrics::new_with_bucket_store_metrics(
            Some(&registry),
            Some(&bucket_store_metrics),
        ),
    );
    let loader = Arc::new(BucketIndexLoader::new("user-1", bucket.clone()));
    let fetcher = BucketIndexBlockMetadataFetcher::new("user-1", loader, metrics, Vec::new());
    runtime.block_on(fetcher.fetch()).unwrap();
    assert_eq!(
        histogram_count(
            &registry,
            "cortex_bucket_store_block_discovery_latency_seconds"
        ),
        0
    );

    runtime
        .block_on(write_index(
            &user_bucket,
            "",
            &Index {
                version: 1,
                blocks: Blocks(vec![
                    Block {
                        id: first,
                        min_time: 0,
                        max_time: 10,
                        ..Default::default()
                    },
                    Block {
                        id: second,
                        min_time: 10,
                        max_time: 20,
                        ..Default::default()
                    },
                ]),
                block_deletion_marks: Default::default(),
                updated_at: 2,
            },
        ))
        .unwrap();
    runtime.block_on(fetcher.fetch()).unwrap();
    assert_eq!(
        histogram_count(
            &registry,
            "cortex_bucket_store_block_discovery_latency_seconds"
        ),
        1
    );
}

#[test]
fn no_compact_details_use_kebab_case_reason() {
    let bucket = BucketClient::new_in_memory("test");
    let registry = Registry::new();
    let metrics = BucketCompactorMetrics::new(
        prometheus::Counter::with_opts(prometheus::Opts::new("marked", "marked")).unwrap(),
        Some(&registry),
    );
    let compactor = BucketCompactor::new(
        tempfile::tempdir().unwrap().path(),
        bucket.for_user("user-1"),
        Arc::new(EmptyCompactor),
        Arc::new(mimir_compactor::bucket_compactor::SplitAndMergePlannerAdapter::new(vec![1000])),
        1,
        true,
        0,
        1,
        1,
        metrics.clone(),
        32,
        1,
    )
    .unwrap();
    let mut job =
        mimir_compactor::job::Job::new("user-1", "key", BTreeMap::new(), 0, false, 0, "sharding");
    let mut m1 = meta(id(600), 0, 100);
    m1.compaction.level = 1;
    let mut m2 = meta(id(601), 100, 200);
    m2.compaction.level = 1;
    let mut m3 = meta(id(602), 200, 300);
    m3.compaction.level = 1;
    job.append_meta(m1).unwrap();
    job.append_meta(m2).unwrap();
    job.append_meta(m3).unwrap();
    let err = mimir_compactor::bucket_compactor::CompactorError::Compact(
        mimir_tsdb::compact::CompactError::Index(mimir_tsdb::index::IndexError::IndexExceeds64GiB(
            65 * 1024 * 1024 * 1024,
        )),
    );
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime
        .block_on(compactor.handle_known_compaction_errors(&job, &err))
        .unwrap();
    let mark = runtime
        .block_on(
            bucket
                .for_user("user-1")
                .download(&format!("{}/no-compact-mark.json", id(600))),
        )
        .unwrap();
    let mark: mimir_storage::shipper::NoCompactMark = serde_json::from_slice(&mark).unwrap();
    assert!(
        mark.details.starts_with("index-exceeds-64gib:"),
        "{}",
        mark.details
    );
}

#[test]
fn time_range_verification_failure_warns_and_continues() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_in_memory("test");
    let registry = Registry::new();
    let metrics = BucketCompactorMetrics::new(
        prometheus::Counter::with_opts(prometheus::Opts::new("marked", "marked")).unwrap(),
        Some(&registry),
    );
    let compactor = BucketCompactor::new(
        dir.path().join("work"),
        bucket.for_user("user-1"),
        Arc::new(BadRangeCompactor),
        Arc::new(mimir_compactor::bucket_compactor::SplitAndMergePlannerAdapter::new(vec![1000])),
        1,
        true,
        0,
        1,
        1,
        metrics.clone(),
        32,
        1,
    )
    .unwrap();
    let mut m = meta(id(700), 0, 100);
    m.compaction.level = 1;
    m.stats.num_samples = 1;
    let stage = tempfile::tempdir().unwrap();
    let mut chunk = mimir_tsdb::chunkenc::XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        app.append(0, 10, 1.0).unwrap();
        app.append(0, 20, 2.0).unwrap();
    }
    let staged = mimir_tsdb::compact::write_block_from_series(
        stage.path(),
        0,
        100,
        vec![mimir_tsdb::compact::CompactionSeries {
            labels: mimir_tsdb::labels::Labels::from_pairs([("__name__", "metric")]),
            chunks: vec![mimir_tsdb::chunks_block::ChunkMeta {
                ref_id: 0,
                min_time: 10,
                max_time: 20,
                chunk: Some(mimir_tsdb::chunkenc::EncodedChunk::Xor(chunk)),
            }],
            tombstones: Vec::new(),
        }],
        mimir_tsdb::block::BlockMetaCompaction {
            level: 1,
            ..Default::default()
        },
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let block_dir = dir.path().join("work").join(m.ulid.to_string());
    std::fs::create_dir_all(&block_dir).unwrap();
    std::fs::create_dir_all(block_dir.join("chunks")).unwrap();
    std::fs::copy(
        stage.path().join(staged.ulid.to_string()).join("index"),
        block_dir.join("index"),
    )
    .unwrap();
    std::fs::write(block_dir.join("tombstones"), b"").unwrap();
    std::fs::write(block_dir.join("meta.json"), m.encode_json_bytes().unwrap()).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime
        .block_on(mimir_compactor::bucket_compactor::upload_block_dir(
            &bucket.for_user("user-1"),
            &block_dir,
            &m,
            &mimir_common::services::ServiceContext::background(),
        ))
        .unwrap();
    let mut job =
        mimir_compactor::job::Job::new("user-1", "key", BTreeMap::new(), 0, false, 0, "sharding");
    job.append_meta(m).unwrap();
    runtime
        .block_on(compactor.run_compaction_job(&job))
        .unwrap();
    assert_eq!(metrics.compaction_blocks_verification_failed.get(), 1.0);
    assert!(runtime
        .block_on(
            bucket
                .for_user("user-1")
                .exists(&format!("{}/{DELETION_MARK_FILENAME}", id(700)))
        )
        .unwrap());
}

struct BadRangeCompactor;

#[async_trait::async_trait]
impl mimir_compactor::bucket_compactor::BlocksCompactor for BadRangeCompactor {
    async fn compact(
        &self,
        dest: &std::path::Path,
        _dirs: &[std::path::PathBuf],
        _open: &[Arc<mimir_tsdb::block::Block>],
    ) -> Result<Vec<Ulid>, mimir_compactor::bucket_compactor::CompactorError> {
        let out = id(701);
        let out_dir = dest.join(out.to_string());
        std::fs::create_dir_all(&out_dir).unwrap();
        let src = &_dirs[0];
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

#[test]
fn heartbeat_failure_cancels_validation() {
    use mimir_compactor::block_upload::BlockUploadState;
    let dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_filesystem(dir.path()).unwrap();
    let state = Arc::new(BlockUploadState::new(
        bucket.for_user("test"),
        Arc::new(StaticBlockUploadConfigProvider::default()),
        mimir_compactor::block_upload::BlockUploadSettings::default(),
    ));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let (failed_tx, mut failed_rx) = tokio::sync::mpsc::unbounded_channel();
    let state2 = Arc::clone(&state);
    let user_bucket = state.bucket.clone();
    let validation_path = dir
        .path()
        .join("test")
        .join(id(800).to_string())
        .join("validation.json");
    std::fs::create_dir_all(&validation_path).unwrap();
    let heartbeat = runtime.spawn(async move {
        state2
            .periodic_validation_updater_with_failure(
                &user_bucket,
                id(800),
                cancel_rx,
                Duration::from_millis(1),
                Some(failed_tx),
            )
            .await;
    });
    runtime.block_on(async {
        let _ = tokio::time::timeout(Duration::from_secs(5), failed_rx.recv())
            .await
            .expect("heartbeat must fail");
        let _ = cancel_tx.send(true);
        heartbeat.await.unwrap();
    });
}

#[test]
fn block_upload_state_with_metrics_exposes_api_counters() {
    let registry = Registry::new();
    let metrics = BlockUploadMetrics::new(Some(&registry)).unwrap();
    let state = BlockUploadState::new(
        BucketClient::new_in_memory("test"),
        Arc::new(StaticBlockUploadConfigProvider::default()),
        mimir_compactor::block_upload::BlockUploadSettings::default(),
    )
    .with_metrics(metrics);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut meta = meta(id(900), 0, 100);
    meta.thanos.files = vec![mimir_storage::shipper::BlockFile {
        rel_path: "index".to_string(),
        size_bytes: 42,
    }];
    runtime
        .block_on(state.mark_block_complete(&state.bucket.clone(), "user-1", id(900), &meta))
        .unwrap();
    assert_eq!(
        counter(&registry, "cortex_block_upload_api_blocks_total"),
        1.0
    );
    assert_eq!(
        counter(&registry, "cortex_block_upload_api_bytes_total"),
        42.0
    );
    assert_eq!(
        counter(&registry, "cortex_block_upload_api_files_total"),
        1.0
    );
}

#[test]
fn storegateway_histogram_native_options_match_go() {
    let registry = Registry::new();
    let metrics = BucketStoreMetrics::new(Some(&registry));
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    metrics.block_discovery_latency.observe(now - 100.0);
    metrics.bucket_index_version_diff_seconds.observe(-1.5);
    let families = registry.gather();
    for name in [
        "cortex_bucket_store_block_discovery_latency_seconds",
        "cortex_bucket_store_bucket_index_version_diff_seconds",
    ] {
        let family = families.iter().find(|mf| mf.get_name() == name).unwrap();
        let metric = family.get_metric().first().unwrap();
        let histogram = metric.get_histogram();
        assert_eq!(histogram.get_sample_count(), 1, "{name}");
        assert!(
            histogram.get_bucket().is_empty(),
            "{name} must be native-only like Go"
        );
        let unknown = &histogram.unknown_fields.fields;
        let fields = unknown.as_ref().expect("native histogram fields");
        assert!(fields.contains_key(&5), "{name} must carry a native schema");
        assert!(
            fields.contains_key(&6),
            "{name} must carry a native zero threshold"
        );
        assert!(
            fields.contains_key(&7),
            "{name} must carry a native zero count"
        );
        assert!(
            fields.contains_key(&9) || fields.contains_key(&12),
            "{name} must carry native spans"
        );
    }
    assert_eq!(
        gauge(
            &registry,
            "cortex_bucket_store_block_discovery_latency_seconds"
        ),
        Some(0.0)
    );
    assert_eq!(
        histogram_count(
            &registry,
            "cortex_bucket_store_block_discovery_latency_seconds"
        ),
        1
    );
}

#[test]
fn no_compact_reason_values_match_go_strings() {
    for (reason, expected) in [
        (
            mimir_storage::shipper::NoCompactReason::PostingsOffsetTableTooLarge,
            "postings-offset-table-too-large",
        ),
        (
            mimir_storage::shipper::NoCompactReason::IndexExceeds64GiB,
            "index-exceeds-64gib",
        ),
        (
            mimir_storage::shipper::NoCompactReason::SymbolTableTooLarge,
            "symbol-table-too-large",
        ),
    ] {
        assert_eq!(
            serde_json::to_value(reason).unwrap(),
            serde_json::Value::String(expected.to_string())
        );
    }
}
