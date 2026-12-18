//! W44 blocks lifecycle conformance.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/blocks_cleaner.go,
//! pkg/compactor/bucket_compactor.go, pkg/compactor/executor.go,
//! pkg/compactor/split_merge_grouper.go, pkg/compactor/block_upload.go,
//! pkg/storegateway/bucket.go, pkg/storegateway/bucket_index_metadata.go and
//! pkg/storegateway/bucket_store_metrics.go.

mod w44_blocks_support;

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
use mimir_storage::shipper::{DeletionMark, DELETION_MARK_FILENAME};
use mimir_storage::tsdb_blocks::bucketindex::{write_index, Block, Blocks, Index};
use mimir_storage::BucketClient;
use mimir_storegateway::bucket_index_metadata::{
    BucketIndexBlockMetadataFetcher, BucketIndexBlockMetadataFetcherMetrics, BucketIndexLoader,
};
use mimir_storegateway::bucket_store_metrics::BucketStoreMetrics;
use prometheus::Registry;
use w44_blocks_support::{
    bucket_store_with_staged_block, counter, family_labels, histogram_count, id, meta,
    spawn_fake_memcached, stage_w44_block, summary_count_and_sum, w44_matcher, BadRangeCompactor,
    EmptyCompactor,
};

#[derive(serde::Deserialize)]
struct GoMarker {
    accepted: bool,
    #[serde(default)]
    version: Option<i32>,
    #[serde(default)]
    details: String,
    error: Option<String>,
}

#[test]
fn read_marker_matches_go_for_all_versions() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (version, accepted) in [(0, false), (1, true), (2, false), (-1, false)] {
        let block_id = id(1);
        let request = serde_json::json!({ "block_id": block_id.to_string(), "version": version });
        let go: GoMarker = invoke_oracle("read-marker", &request).unwrap();
        assert_eq!(go.accepted, accepted, "version {version}");
        if accepted {
            assert_eq!(go.version, Some(version));
        }
        assert_eq!(go.error.is_some(), !accepted);

        // Feed the exact same marker bytes to the Rust reader.
        let bucket = BucketClient::new_in_memory("test");
        let user_bucket = bucket.for_user("user-1");
        let mark = DeletionMark {
            id: block_id,
            version,
            details: "details".to_string(),
            deletion_time: 1234,
        };
        runtime
            .block_on(user_bucket.upload(
                &format!("{block_id}/{DELETION_MARK_FILENAME}"),
                serde_json::to_vec(&mark).unwrap(),
            ))
            .unwrap();
        let rust = runtime.block_on(read_block_deletion_mark(&user_bucket, block_id));
        assert_eq!(rust.is_ok(), accepted, "version {version}: {rust:?}");
        match (accepted, rust) {
            (true, Ok(Some(rust))) => {
                assert_eq!(Some(rust.version), go.version, "version {version}");
                assert_eq!(rust.details, go.details, "version {version}");
            }
            (false, Err(_)) => {}
            (accepted, rust) => panic!("version {version}: accepted={accepted} rust={rust:?}"),
        }
    }

    // The oracle's raw branch covers corrupt JSON; Rust must reject it too.
    let block_id = id(1);
    let request = serde_json::json!({ "block_id": block_id.to_string(), "raw": "{not-json" });
    let go: GoMarker = invoke_oracle("read-marker", &request).unwrap();
    assert!(!go.accepted);
    assert!(go.error.is_some());
    let bucket = BucketClient::new_in_memory("test");
    let user_bucket = bucket.for_user("user-1");
    runtime
        .block_on(user_bucket.upload(&format!("{block_id}/{DELETION_MARK_FILENAME}"), "{not-json"))
        .unwrap();
    let rust = runtime.block_on(read_block_deletion_mark(&user_bucket, block_id));
    assert!(rust.is_err(), "corrupt marker must be rejected: {rust:?}");
}

#[derive(serde::Deserialize)]
struct GoDeletionMark {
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

#[test]
fn malformed_scheduler_block_id_is_abandoned() {
    let context = CompactionExecutorContext {
        user_bucket: Arc::new(|_| BucketClient::new_in_memory("unused")),
        compactor_for_tenant: Arc::new(|_, _, _, _| {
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
            std::path::Path::new(""),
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

#[test]
fn metadata_cache_is_created_registered_and_stopped() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (addr, values) = runtime.block_on(spawn_fake_memcached());
    values
        .lock()
        .unwrap()
        .insert("present".to_string(), b"cached-value".to_vec());
    let registry = Registry::new();
    let cache = runtime
        .block_on(async {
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
        })
        .unwrap()
        .expect("cache is created when a backend is configured");
    let names: Vec<String> = registry
        .gather()
        .iter()
        .map(|mf| mf.get_name().to_string())
        .collect();
    assert!(names
        .iter()
        .any(|name| name == "thanos_cache_requests_total"));
    assert!(names.iter().any(|name| name == "thanos_cache_client_info"));
    for metric in ["thanos_cache_requests_total", "thanos_cache_client_info"] {
        let labels = family_labels(&registry, metric);
        assert_eq!(
            labels.get("component").map(String::as_str),
            Some("compactor"),
            "{metric} labels: {labels:?}"
        );
        assert_eq!(
            labels.get("name").map(String::as_str),
            Some("metadata-cache"),
            "{metric} labels: {labels:?}"
        );
    }

    // Read through the adapter: one hit, one miss.
    let hits = cache.get_multi(&["present".to_string(), "missing".to_string()]);
    assert_eq!(
        hits.get("present").map(Vec::as_slice),
        Some(b"cached-value".as_slice())
    );
    assert!(!hits.contains_key("missing"), "miss must not be returned");
    let found = cache
        .get_multi_with_error(&["present".to_string()])
        .expect("cache read must succeed");
    assert_eq!(
        found.get("present").map(Vec::as_slice),
        Some(b"cached-value".as_slice())
    );

    // Prove the executor wiring: a cache hit must supply the metadata, so the
    // job reaches compactor_for_tenant instead of abandoning on a missing meta.
    let block_id = id(50);
    let mut meta = meta(block_id, 0, 100);
    meta.stats.num_samples = 1;
    values.lock().unwrap().insert(
        mimir_storage::tsdb_blocks::bucketcache::content_key(
            "",
            &format!(
                "user-1/{block_id}/{}",
                mimir_storage::shipper::META_FILENAME
            ),
        ),
        serde_json::to_vec(&meta).unwrap(),
    );
    let context = CompactionExecutorContext {
        user_bucket: Arc::new(|_| BucketClient::new_in_memory("empty")),
        compactor_for_tenant: Arc::new(|_, _, _, _| {
            Err(mimir_compactor::bucket_compactor::CompactorError::other(
                "reached compactor",
            ))
        }),
        split_shards: Arc::new(|_| 0),
        max_lookback: Arc::new(|_| Duration::ZERO),
        meta_sync_concurrency: 1,
        metafile_content_ttl: Duration::from_secs(60),
        cache_bucket_id: String::new(),
        metadata_cache: Some(cache.clone()),
    };
    let spec = JobSpec {
        tenant: "user-1".to_string(),
        job: Some(CompactionJob {
            block_ids: vec![block_id.to_bytes().to_vec()],
            split: false,
            total_blocks_bytes: 0,
        }),
        job_type: 0,
    };
    let err = runtime
        .block_on(execute_compaction_job(
            &context,
            &mimir_common::services::ServiceContext::background(),
            std::path::Path::new(""),
            &JobKey {
                id: "job".to_string(),
                epoch: 1,
            },
            &spec,
        ))
        .unwrap_err();
    assert!(
        err.to_string().contains("reached compactor"),
        "metadata must be served from the cache, got: {err}"
    );

    // Dropping the handle inside an async context must not panic.
    runtime.block_on(async move { drop(cache) });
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
    let registry = Registry::new();
    let staged = stage_w44_block(stage.path());
    let (store, _) = bucket_store_with_staged_block(&staged, &registry);

    fn assert_delta(before: (u64, f64), after: (u64, f64), rpc: &str, metric: &str, kind: &str) {
        let (count, sum) = (after.0 - before.0, after.1 - before.1);
        assert!(
            count > 0 && sum > 0.0,
            "{rpc} {metric} {kind}: delta count={count} sum={sum} (before={before:?} after={after:?})"
        );
    }
    let stats_to_check = [
        ("cortex_bucket_store_series_data_touched", "postings", ""),
        (
            "cortex_bucket_store_series_data_touched",
            "series",
            "processed",
        ),
        ("cortex_bucket_store_series_data_fetched", "postings", ""),
        ("cortex_bucket_store_series_data_fetched", "series", ""),
    ];
    let snapshot = |metric: &str, data_type: &str, stage: &str| {
        summary_count_and_sum(&registry, metric, data_type, stage)
    };
    let before: Vec<_> = stats_to_check
        .iter()
        .map(|(metric, data_type, stage)| snapshot(metric, data_type, stage))
        .collect();
    let names = store
        .label_names(&mimir_proto::storepb::LabelNamesRequest {
            matchers: vec![w44_matcher("__name__", "metric")],
            ..Default::default()
        })
        .unwrap();
    assert!(!names.names.is_empty());
    for ((metric, data_type, stage), before) in stats_to_check.iter().zip(&before) {
        let after = snapshot(metric, data_type, stage);
        assert_delta(*before, after, "LabelNames", metric, data_type);
    }

    let before: Vec<_> = stats_to_check
        .iter()
        .map(|(metric, data_type, stage)| snapshot(metric, data_type, stage))
        .collect();
    // Matching on another label forces the series path, so this RPC records
    // series touched/fetched rather than only postings.
    let values = store
        .label_values(&mimir_proto::storepb::LabelValuesRequest {
            label: "__name__".to_string(),
            matchers: vec![w44_matcher("job", "api")],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(values.values, vec!["metric".to_string()]);
    for ((metric, data_type, stage), before) in stats_to_check.iter().zip(&before) {
        let after = snapshot(metric, data_type, stage);
        assert_delta(*before, after, "LabelValues", metric, data_type);
    }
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

#[test]
fn heartbeat_failure_cancels_validation() {
    use mimir_compactor::block_upload::BlockUploadState;

    /// Removes the stale .swap file when the validation future is dropped
    /// after the heartbeat failure, allowing the error write to land.
    struct StaleSwapGuard(std::path::PathBuf);
    impl Drop for StaleSwapGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let block_id = id(800);
    let bucket = BucketClient::new_filesystem(dir.path()).unwrap();
    let state = Arc::new(BlockUploadState::new(
        bucket.clone(),
        Arc::new(StaticBlockUploadConfigProvider::default()),
        mimir_compactor::block_upload::BlockUploadSettings {
            data_dir: dir
                .path()
                .join("validation-tmp")
                .to_string_lossy()
                .into_owned(),
            ..Default::default()
        },
    ));
    let user_bucket = bucket.for_user("test");
    let block_dir = dir.path().join("test").join(block_id.to_string());
    std::fs::create_dir_all(&block_dir).unwrap();
    let validation_path = block_dir.join(mimir_compactor::block_upload::VALIDATION_FILENAME);
    let swap_path = block_dir.join(format!(
        "{}.swap",
        mimir_compactor::block_upload::VALIDATION_FILENAME
    ));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let meta = meta(block_id, 0, 100);
    let started = std::time::Instant::now();
    let validation = async move {
        // Block filesystem uploads for this object by holding its swap file.
        // Dropping this guard (when the heartbeat failure cancels us) lets
        // the error write through.
        std::fs::write(&swap_path, b"in-flight").unwrap();
        let _guard = StaleSwapGuard(swap_path.clone());
        tokio::time::sleep(Duration::from_secs(2)).await;
        Ok(())
    };
    runtime
        .block_on(async {
            tokio::time::timeout(
                Duration::from_secs(10),
                state.validate_with_heartbeat(
                    &user_bucket,
                    "test",
                    block_id,
                    &meta,
                    Duration::from_millis(20),
                    validation,
                ),
            )
            .await
        })
        .expect("heartbeat failure must cancel validation");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "validation must be cancelled by the failed heartbeat, took {:?}",
        started.elapsed()
    );
    assert!(
        !block_dir
            .join(mimir_storage::shipper::META_FILENAME)
            .exists(),
        "a heartbeat-cancelled upload must not publish meta.json"
    );
    let validation: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&validation_path).unwrap()).unwrap();
    let error = validation
        .get("Error")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    assert!(
        error.contains("periodic update of validation file failed"),
        "validation.json must record the heartbeat failure, got: {validation}"
    );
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
        histogram_count(
            &registry,
            "cortex_bucket_store_block_discovery_latency_seconds"
        ),
        1,
        "the histogram must carry the observation"
    );
    assert_eq!(
        histogram_count(
            &registry,
            "cortex_bucket_store_bucket_index_version_diff_seconds"
        ),
        1,
        "the histogram must carry the observation"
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
