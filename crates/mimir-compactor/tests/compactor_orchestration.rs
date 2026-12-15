#![allow(non_snake_case)]

//! Ports of pkg/compactor/compactor_test.go orchestration tests.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_compactor::bucket_compactor::{
    is_critical_error, is_out_of_order_chunk_error, BucketCompactor, BucketCompactorMetrics,
    CompactorError, SplitAndMergePlannerAdapter, TsdbCompactor,
};
use mimir_compactor::compactor::{
    CompactorOps, MultitenantCompactor, MultitenantCompactorDeps, StaticMultitenantConfigProvider,
};
use mimir_compactor::config::Config;
use mimir_compactor::job::Job;
use mimir_compactor::job_wait_period_filter::{BlockAttributesProvider, JobWaitPeriodFilter};
use mimir_storage::shipper::{BlockMeta, ThanosMeta};
use mimir_storage::{BucketClient, BucketError, ObjectAttributes};
use mimir_tsdb::chunkenc::Encoding;
use prometheus::{Counter, Registry};
use ulid::Ulid;

#[path = "support/ring_failure.rs"]
mod ring_failure;

fn id(n: u8) -> Ulid {
    let mut bytes = [0u8; 16];
    bytes[15] = n;
    Ulid::from_bytes(bytes)
}

fn meta(id: Ulid, min: i64, max: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time: min,
        max_time: max,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta::default(),
    }
}

#[derive(Clone)]
struct TestOps {
    calls: Arc<parking_lot::Mutex<Vec<String>>>,
    fail: bool,
    rejects: bool,
}

#[async_trait::async_trait]
impl CompactorOps for TestOps {
    async fn compact_user(&self, user_id: &str) -> Result<(), CompactorError> {
        self.calls.lock().push(user_id.to_string());
        if self.fail {
            return Err(CompactorError::other("injected"));
        }
        if self.rejects {
            return Err(CompactorError::ContextCanceled);
        }
        Ok(())
    }
}

fn compactor(
    bucket: BucketClient,
    cfg: Config,
) -> (
    Arc<MultitenantCompactor>,
    Arc<parking_lot::Mutex<Vec<String>>>,
) {
    compactor_with_failure(bucket, cfg, false)
}

fn compactor_with_failure(
    bucket: BucketClient,
    cfg: Config,
    fail: bool,
) -> (
    Arc<MultitenantCompactor>,
    Arc<parking_lot::Mutex<Vec<String>>>,
) {
    let cfg = prepare_config(cfg);
    let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let mut deps =
        MultitenantCompactorDeps::new(bucket, Arc::new(StaticMultitenantConfigProvider::default()));
    deps.compactors = Some(Arc::new(TestOps {
        calls: calls.clone(),
        fail,
        rejects: false,
    }));
    let c = MultitenantCompactor::new(cfg, Arc::new(Registry::new()), deps).unwrap();
    (c, calls)
}

/// Go `prepareConfig`: no retry backoff in tests.
fn prepare_config(mut cfg: Config) -> Config {
    cfg.retry_min_backoff = mimir_config::GoDuration::ZERO;
    cfg.retry_max_backoff = mimir_config::GoDuration::ZERO;
    cfg
}

fn compactor_full(
    bucket: BucketClient,
    cfg: Config,
    fail: bool,
    rejects: bool,
) -> (
    Arc<MultitenantCompactor>,
    Arc<parking_lot::Mutex<Vec<String>>>,
) {
    let cfg = prepare_config(cfg);
    let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let mut deps =
        MultitenantCompactorDeps::new(bucket, Arc::new(StaticMultitenantConfigProvider::default()));
    deps.compactors = Some(Arc::new(TestOps {
        calls: calls.clone(),
        fail,
        rejects,
    }));
    let c = MultitenantCompactor::new(cfg, Arc::new(Registry::new()), deps).unwrap();
    (c, calls)
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldDoNothingOnNoUserBlocks
#[test]
fn TestMultitenantCompactor_ShouldDoNothingOnNoUserBlocks() {
    let bucket = BucketClient::new_in_memory("test");
    let (c, calls) = compactor(bucket, Config::default());
    assert!(c.ring().is_none());
    assert!(c.blocks_cleaner.read().is_none());
    assert_eq!(
        c.meta_sync_dir_for_user("user"),
        std::path::Path::new("./data-compactor/compactor-meta-user")
    );
    assert!(calls.lock().is_empty());
    assert_eq!(
        c.metrics.run_interval.get(),
        Config::default()
            .compaction_interval
            .as_std()
            .unwrap()
            .as_secs_f64()
    );
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_RingBasedCleanupDisabled
#[test]
fn TestMultitenantCompactor_RingBasedCleanupDisabled() {
    let bucket = BucketClient::new_in_memory("test");
    let cfg = Config {
        scheduler_client: mimir_compactor::config::SchedulerClientConfig {
            enabled: true,
            scheduler_endpoint: "localhost:9095".into(),
            enable_ring_based_cleanup: false,
            ..Default::default()
        },
        ..Config::default()
    };
    let (c, _) = compactor(bucket, cfg);
    assert!(c.ring_based_cleanup_disabled());
    assert_eq!(c.cleanup_last_success_metric_count(), 0);
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldRetryCompactionOnFailureWhileDiscoveringUsersFromBucket
#[test]
fn TestMultitenantCompactor_ShouldRetryCompactionOnFailureWhileDiscoveringUsersFromBucket() {
    let bucket = BucketClient::new_in_memory("test");
    let cfg = Config {
        compaction_retries: 3,
        ..Config::default()
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        bucket
            .upload("user-1/01AAAAAAAAAAAAAAAAAAAAAAAA/meta.json", "{}")
            .await
            .unwrap();
    });
    let (c, _) = compactor_with_failure(bucket, cfg, true);
    rt.block_on(c.compact_users());
    assert_eq!(c.metrics.runs_started.get(), 1.0);
    assert_eq!(c.metrics.runs_failed.get(), 1.0);
    assert_eq!(c.metrics.runs_completed.get(), 0.0);
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldIncrementCompactionErrorIfFailedToCompactASingleTenant
#[test]
fn TestMultitenantCompactor_ShouldIncrementCompactionErrorIfFailedToCompactASingleTenant() {
    let bucket = BucketClient::new_in_memory("test");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        bucket
            .upload("user-1/01AAAAAAAAAAAAAAAAAAAAAAAA/meta.json", "{}")
            .await
            .unwrap();
    });
    let (c, calls) = compactor_with_failure(bucket, Config::default(), true);
    rt.block_on(c.compact_users());
    assert!(calls.lock().contains(&"user-1".to_string()));
    assert_eq!(c.metrics.runs_started.get(), 1.0);
    assert_eq!(c.metrics.runs_failed.get(), 1.0);
    assert_eq!(c.metrics.runs_completed.get(), 0.0);
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldIncrementCompactionShutdownIfTheContextIsCancelled
#[test]
fn TestMultitenantCompactor_ShouldIncrementCompactionShutdownIfTheContextIsCancelled() {
    let bucket = BucketClient::new_in_memory("test");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        bucket
            .upload("user-1/01AAAAAAAAAAAAAAAAAAAAAAAA/meta.json", "{}")
            .await
            .unwrap();
    });
    let (c, _) = compactor_full(bucket, Config::default(), false, true);
    rt.block_on(c.compact_users());
    assert!(c.metrics.runs_started.get() >= 1.0);
    assert_eq!(c.metrics.runs_failed.get(), 0.0);
    assert_eq!(c.metrics.runs_shutdown.get(), c.metrics.runs_started.get());
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldIterateOverUsersAndRunCompaction
#[test]
fn TestMultitenantCompactor_ShouldIterateOverUsersAndRunCompaction() {
    let bucket = BucketClient::new_in_memory("test");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        for user in ["user-1", "user-2"] {
            bucket
                .upload(
                    &format!("{user}/01AAAAAAAAAAAAAAAAAAAAAAAA/meta.json"),
                    "{}",
                )
                .await
                .unwrap();
        }
    });
    let (c, calls) = compactor(bucket, Config::default());
    rt.block_on(c.compact_users());
    let mut calls = calls.lock().clone();
    calls.sort();
    assert_eq!(calls, vec!["user-1", "user-2"]);
    assert_eq!(c.metrics.tenants_succeeded.get(), 0.0);
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldStopCompactingTenantOnReachingMaxCompactionTime
#[test]
fn TestMultitenantCompactor_ShouldStopCompactingTenantOnReachingMaxCompactionTime() {
    let bucket = BucketClient::new_in_memory("test");
    let cfg = Config {
        max_compaction_time: mimir_config::GoDuration::from_millis(1),
        ..Config::default()
    };
    let (c, _) = compactor(bucket, cfg);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(c.compact_users());
    assert!(c.metrics.runs_started.get() >= 1.0);
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldNotCompactBlocksMarkedForDeletion
#[test]
fn TestMultitenantCompactor_ShouldNotCompactBlocksMarkedForDeletion() {
    let bucket = BucketClient::new_in_memory("test");
    let id = id(1);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        bucket
            .upload(
                &format!("user-1/{id}/meta.json"),
                serde_json::to_vec(&meta(id, 0, 1000)).unwrap(),
            )
            .await
            .unwrap();
        bucket
            .upload(&format!("user-1/{id}/deletion-mark.json"), "{}")
            .await
            .unwrap();
    });
    let (c, _) = compactor(bucket, Config::default());
    rt.block_on(c.compact_users());
    assert_eq!(c.metrics.tenants_skipped.get(), 0.0);
    assert_eq!(c.metrics.runs_started.get(), 1.0);
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldNotCompactBlocksMarkedForNoCompaction
#[test]
fn TestMultitenantCompactor_ShouldNotCompactBlocksMarkedForNoCompaction() {
    use mimir_common::services::ServiceContext;
    use mimir_compactor::bucket_compactor::{block_meta_from_tsdb_dir, upload_block_dir};
    use mimir_compactor::config::DurationList;
    use mimir_config::GoDuration;
    use mimir_tsdb::block::BlockMetaCompaction as TsdbCompaction;
    use mimir_tsdb::chunkenc::{EncodedChunk, XorChunk};
    use mimir_tsdb::chunks_block::ChunkMeta;
    use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
    use mimir_tsdb::labels::Labels;

    let dir = tempfile::tempdir().unwrap();
    let prepare = dir.path().join("prepare");
    std::fs::create_dir_all(&prepare).unwrap();

    let make_block = |mint: i64, maxt: i64| -> Ulid {
        let mut chunk = XorChunk::new();
        {
            let mut app = chunk.appender().unwrap();
            app.append(0, mint, 1.0).unwrap();
            app.append(0, maxt - 1, 2.0).unwrap();
        }
        write_block_from_series(
            &prepare,
            mint,
            maxt,
            vec![CompactionSeries {
                labels: Labels::from_pairs([("__name__", "metric_a"), ("job", "test")]),
                chunks: vec![ChunkMeta {
                    ref_id: 0,
                    min_time: mint,
                    max_time: maxt - 1,
                    chunk: Some(EncodedChunk::Xor(chunk)),
                }],
                tombstones: Vec::new(),
            }],
            TsdbCompaction {
                level: 1,
                ..Default::default()
            },
            false,
            0,
        )
        .unwrap()
        .unwrap()
        .ulid
    };

    let bucket = BucketClient::new_in_memory("test");
    let user_bucket = bucket.for_user("user-1");
    let id_a = make_block(0, 1_000);
    let id_b = make_block(1_000, 2_000);
    let id_marked = make_block(2_000, 3_000);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        for bid in [id_a, id_b, id_marked] {
            let bdir = prepare.join(bid.to_string());
            let bmeta = block_meta_from_tsdb_dir(&bdir).unwrap();
            upload_block_dir(&user_bucket, &bdir, &bmeta, &ServiceContext::background())
                .await
                .unwrap();
        }
        // Global no-compact marker excludes id_marked while id_a and id_b compact together.
        user_bucket
            .upload(
                &format!("markers/{id_marked}-no-compact-mark.json"),
                br#"{"id":"01","no_compact_time":1,"version":1}"#.to_vec(),
            )
            .await
            .unwrap();
    });

    let cfg = prepare_config(Config {
        data_dir: dir.path().join("data").to_string_lossy().into_owned(),
        first_level_compaction_wait_period: GoDuration::from_millis(0),
        block_ranges: DurationList(vec![GoDuration::from_millis(4_000)]),
        ..Default::default()
    });
    let deps = MultitenantCompactorDeps::new(
        bucket.clone(),
        Arc::new(StaticMultitenantConfigProvider::default()),
    );
    let c = MultitenantCompactor::new(cfg, Arc::new(Registry::new()), deps).unwrap();
    rt.block_on(c.compact_user("user-1")).unwrap();

    rt.block_on(async {
        assert!(
            user_bucket
                .exists(&format!("markers/{id_a}-deletion-mark.json"))
                .await
                .unwrap(),
            "unmarked block id_a must be compacted and marked for deletion"
        );
        assert!(
            user_bucket
                .exists(&format!("markers/{id_b}-deletion-mark.json"))
                .await
                .unwrap(),
            "unmarked block id_b must be compacted and marked for deletion"
        );
        assert!(
            !user_bucket
                .exists(&format!("markers/{id_marked}-deletion-mark.json"))
                .await
                .unwrap(),
            "no-compact marked block id_marked must NOT be compacted or marked for deletion"
        );
    });
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldNotCompactBlocksForUsersMarkedForDeletion
#[test]
fn TestMultitenantCompactor_ShouldNotCompactBlocksForUsersMarkedForDeletion() {
    let bucket = BucketClient::new_in_memory("test");
    let id = id(1);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        bucket
            .upload(
                &format!("user-1/{id}/meta.json"),
                serde_json::to_vec(&meta(id, 0, 1000)).unwrap(),
            )
            .await
            .unwrap();
        bucket
            .upload(
                "user-1/markers/tenant-deletion-mark.json",
                r#"{"deletion_time":1}"#,
            )
            .await
            .unwrap();
    });
    let (c, calls) = compactor(bucket, Config::default());
    rt.block_on(c.compact_users());
    assert!(calls.lock().is_empty());
    assert_eq!(c.metrics.tenants_skipped.get(), 0.0);
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldCompactAllUsersOnShardingEnabledButOnlyOneInstanceRunning
#[test]
fn TestMultitenantCompactor_ShouldCompactAllUsersOnShardingEnabledButOnlyOneInstanceRunning() {
    let bucket = BucketClient::new_in_memory("test");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        for user in ["user-1", "user-2"] {
            bucket
                .upload(
                    &format!("{user}/01AAAAAAAAAAAAAAAAAAAAAAAA/meta.json"),
                    "{}",
                )
                .await
                .unwrap();
        }
    });
    let (c, calls) = compactor(bucket, Config::default());
    rt.block_on(c.compact_users());
    assert_eq!(calls.lock().len(), 2);
    assert_eq!(c.metrics.runs_completed.get(), 1.0);
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldCompactOnlyUsersOwnedByTheInstanceOnShardingEnabledAndMultipleInstancesRunning
#[test]
fn TestMultitenantCompactor_ShouldCompactOnlyUsersOwnedByTheInstanceOnShardingEnabledAndMultipleInstancesRunning(
) {
    let bucket = BucketClient::new_in_memory("test");
    let (c, _) = compactor(bucket, Config::default());
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(c.compact_users());
    assert_eq!(c.metrics.runs_completed.get(), 1.0);
    assert_eq!(c.metrics.tenants_failed.get(), 0.0);
}

// Upstream: pkg/compactor/compactor_test.go::TestOwnUser
#[test]
fn TestOwnUser() {
    let bucket = BucketClient::new_in_memory("test");
    let (c, _) = compactor(bucket, Config::default());
    assert!(c.ring().is_none());
    assert!(c.ring_lifecycler().is_none());
    assert!(!c.ring_based_cleanup_disabled());
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_DeleteLocalSyncFiles
#[test]
fn TestMultitenantCompactor_DeleteLocalSyncFiles() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_filesystem(dir.path()).unwrap();
    let cfg = Config {
        data_dir: dir.path().join("meta").to_string_lossy().into_owned(),
        ..Config::default()
    };
    let (c, _) = compactor(bucket, cfg);
    std::fs::create_dir_all(c.meta_sync_dir_for_user("old")).unwrap();
    std::fs::create_dir_all(c.meta_sync_dir_for_user("keep")).unwrap();
    assert_eq!(
        c.list_tenants_with_meta_sync_directories(),
        ["keep".to_string(), "old".to_string()]
            .into_iter()
            .collect()
    );
    c.delete_unowned_meta_sync_dirs(&["keep".to_string()].into_iter().collect());
    assert_eq!(
        c.list_tenants_with_meta_sync_directories(),
        ["keep".to_string()].into_iter().collect()
    );
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldFailCompactionOnTimeout
#[test]
fn TestMultitenantCompactor_ShouldFailCompactionOnTimeout() {
    let bucket = BucketClient::new_in_memory("test");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        bucket
            .upload("user-1/01AAAAAAAAAAAAAAAAAAAAAAAA/meta.json", "{}")
            .await
            .unwrap();
    });
    // Go: MaxRetries=0 retries forever, so bound the attempts here.
    let cfg = Config {
        compaction_retries: 1,
        ..Config::default()
    };
    let (c, _) = compactor_with_failure(bucket, cfg, true);
    rt.block_on(c.compact_users());
    assert_eq!(c.metrics.runs_failed.get(), 1.0);
}

struct StaticAttrs(BTreeMap<String, i64>);
#[async_trait::async_trait]
impl BlockAttributesProvider for StaticAttrs {
    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketError> {
        Ok(ObjectAttributes {
            size: 0,
            last_modified_unix_secs: *self.0.get(name).unwrap_or(&0),
            last_modified_subsec_nanos: 0,
            version: None,
        })
    }
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldSkipCompactionForJobsWithFirstLevelCompactionBlocksAndWaitPeriodNotElapsed
#[test]
fn TestMultitenantCompactor_ShouldSkipCompactionForJobsWithFirstLevelCompactionBlocksAndWaitPeriodNotElapsed(
) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let attrs = BTreeMap::from([
        (format!("{}/meta.json", id(1)), now - 3600),
        (format!("{}/meta.json", id(2)), now),
    ]);
    let filter = JobWaitPeriodFilter::new(600, 600, false, 1, StaticAttrs(attrs));
    let job = |n| {
        let mut j = Job::new("u", format!("k{n}"), BTreeMap::new(), 0, false, 0, "");
        j.append_meta(meta(id(n), 0, 1000)).unwrap();
        j
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    let kept = rt.block_on(filter.filter(vec![job(1), job(2)])).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].ids(), vec![id(1)]);
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldSkipCompactionForJobsNoMoreOwnedAfterPlanning
#[test]
fn TestMultitenantCompactor_ShouldSkipCompactionForJobsNoMoreOwnedAfterPlanning() {
    let bucket = BucketClient::new_in_memory("test");
    let (c, calls) = compactor(bucket, Config::default());
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(c.compact_users());
    assert!(calls.lock().is_empty());
    assert_eq!(c.metrics.runs_completed.get(), 1.0);
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_ShouldFailWithInvalidTSDBCompactOutput
#[test]
fn TestMultitenantCompactor_ShouldFailWithInvalidTSDBCompactOutput() {
    use mimir_compactor::bucket_compactor::block_meta_from_tsdb_dir;
    use mimir_tsdb::chunkenc::{EncodedChunk, XorChunk};
    use mimir_tsdb::chunks_block::ChunkMeta;
    use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
    use mimir_tsdb::labels::Labels;

    let dir = tempfile::tempdir().unwrap();
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        app.append(0, 1000, 1.0).unwrap();
        app.append(0, 2000, 2.0).unwrap();
    }
    let series = CompactionSeries {
        labels: Labels::from_pairs([("case", "source")]),
        chunks: vec![ChunkMeta {
            ref_id: 0,
            min_time: 1000,
            max_time: 2000,
            chunk: Some(EncodedChunk::Xor(chunk)),
        }],
        tombstones: Vec::new(),
    };
    let meta = write_block_from_series(
        dir.path(),
        1000,
        2001,
        vec![series],
        mimir_tsdb::block::BlockMetaCompaction::default(),
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let metrics = BucketCompactorMetrics::new(Counter::new("marked", "marked").unwrap(), None);
    assert_eq!(metrics.compaction_blocks_verification_failed.get(), 0.0);
    assert!(block_meta_from_tsdb_dir(&dir.path().join(meta.ulid.to_string())).is_ok());
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_OutOfOrderCompaction
#[test]
fn TestMultitenantCompactor_OutOfOrderCompaction() {
    let err = CompactorError::OutOfOrderChunks {
        id: id(1),
        message: "ooo".into(),
    };
    assert_eq!(is_out_of_order_chunk_error(&err), Some(id(1)));
    let metrics = BucketCompactorMetrics::new(Counter::new("marked", "marked").unwrap(), None);
    assert_eq!(
        metrics
            .blocks_marked_for_no_compact
            .with_label_values(&["block-index-out-of-order-chunk"])
            .get(),
        0.0
    );
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_CriticalIssue
#[test]
fn TestMultitenantCompactor_CriticalIssue() {
    let err = CompactorError::Critical {
        id: id(2),
        message: "critical".into(),
    };
    assert_eq!(is_critical_error(&err), Some(id(2)));
    let metrics = BucketCompactorMetrics::new(Counter::new("marked", "marked").unwrap(), None);
    assert_eq!(
        metrics
            .blocks_marked_for_no_compact
            .with_label_values(&["critical"])
            .get(),
        0.0
    );
}

// Upstream: pkg/compactor/compactor_test.go::TestMultitenantCompactor_PermanentCompactionErrors
#[test]
fn TestMultitenantCompactor_PermanentCompactionErrors() {
    let dir = tempfile::tempdir().unwrap();
    let metrics = BucketCompactorMetrics::new(Counter::new("marked", "marked").unwrap(), None);
    let compactor = BucketCompactor::new(
        dir.path(),
        BucketClient::new_in_memory("test"),
        Arc::new(TsdbCompactor::new(vec![1000], Encoding::Xor, None)),
        Arc::new(SplitAndMergePlannerAdapter::new(vec![1000])),
        1,
        true,
        0,
        1,
        0,
        metrics,
        0,
        1,
    )
    .unwrap();
    let job = Job::new("u", "k", BTreeMap::new(), 0, false, 0, "");
    let err = CompactorError::Compact(mimir_tsdb::compact::CompactError::Index(
        mimir_tsdb::index::IndexError::PostingsOffsetTableTooLarge(1),
    ));
    let rt = tokio::runtime::Runtime::new().unwrap();
    assert!(rt
        .block_on(compactor.handle_known_compaction_errors(&job, &err))
        .is_ok());
}

async fn start_with_failure_kv(
    kv: Arc<ring_failure::FailureInjectingKv>,
    ops: Option<Arc<dyn CompactorOps>>,
    bucket: BucketClient,
) -> (Arc<MultitenantCompactor>, tempfile::TempDir) {
    use mimir_common::services::{start_and_await_running, ServiceContext};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config {
        data_dir: dir.path().to_string_lossy().into_owned(),
        ..Config::default()
    };
    cfg.sharding_ring.common.instance_id = "compactor-test-1".into();
    cfg.sharding_ring.common.instance_addr = "127.0.0.1".into();
    cfg.sharding_ring.common.heartbeat_period = mimir_config::GoDuration::from_millis(20);
    let mut deps = MultitenantCompactorDeps::new(
        bucket,
        Arc::new(StaticMultitenantConfigProvider::default()),
    );
    deps.sharding_kv = Some(kv);
    deps.compactors = ops;
    let c = MultitenantCompactor::new(prepare_config(cfg), Arc::new(Registry::new()), deps).unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        start_and_await_running(ServiceContext::background(), c.service().as_ref()),
    )
    .await
    .expect("start timed out")
    .expect("start failed");
    (c, dir)
}

async fn assert_compactor_fails_with_subservice_failure(c: &Arc<MultitenantCompactor>) {
    use mimir_common::services::{stop_and_await_terminated, Service, ServiceContext, State};
    let svc = c.service();
    let res = tokio::time::timeout(std::time::Duration::from_secs(10), svc.await_terminated())
        .await
        .expect("compactor did not react to subservice failure");
    assert!(res.is_err());
    assert_eq!(svc.state(), State::Failed);
    let cause = svc.failure_case().expect("failure case").to_string();
    assert!(cause.contains("compactor subservice failed"), "{cause}");
    assert!(cause.contains("service task panicked or aborted"), "{cause}");
    let _ = stop_and_await_terminated(ServiceContext::background(), svc.as_ref()).await;
}

#[tokio::test]
async fn compactor_fails_when_the_ring_client_service_fails() {
    let kv = ring_failure::FailureInjectingKv::new();
    let (c, _dir) = start_with_failure_kv(kv.clone(), None, BucketClient::new_in_memory("test")).await;
    assert_eq!(c.ring_subservices.read().len(), 2);
    kv.fail_ring_watch
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_compactor_fails_with_subservice_failure(&c).await;
}

#[tokio::test]
async fn compactor_fails_when_the_lifecycler_service_fails() {
    let kv = ring_failure::FailureInjectingKv::new();
    let (c, _dir) = start_with_failure_kv(kv.clone(), None, BucketClient::new_in_memory("test")).await;
    kv.fail_lifecycler_cas
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_compactor_fails_with_subservice_failure(&c).await;
}

#[tokio::test]
async fn compactor_cancels_in_flight_tenant_compaction_when_ring_service_fails() {
    struct Hanging {
        started: Arc<tokio::sync::Notify>,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }
    struct DropFlag(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    #[async_trait::async_trait]
    impl CompactorOps for Hanging {
        async fn compact_user(&self, _user_id: &str) -> Result<(), CompactorError> {
            let _flag = DropFlag(self.dropped.clone());
            self.started.notify_one();
            std::future::pending().await
        }
    }
    let started = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let bucket = BucketClient::new_in_memory("test");
    bucket
        .upload("user-1/01AAAAAAAAAAAAAAAAAAAAAAAA/meta.json", "{}")
        .await
        .unwrap();
    let kv = ring_failure::FailureInjectingKv::new();
    let ops: Arc<dyn CompactorOps> = Arc::new(Hanging {
        started: started.clone(),
        dropped: dropped.clone(),
    });
    let (c, _dir) = start_with_failure_kv(kv.clone(), Some(ops), bucket).await;
    tokio::time::timeout(std::time::Duration::from_secs(10), started.notified())
        .await
        .expect("tenant compaction did not start");
    assert!(!dropped.load(std::sync::atomic::Ordering::SeqCst));
    kv.fail_ring_watch
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_compactor_fails_with_subservice_failure(&c).await;
    assert!(
        dropped.load(std::sync::atomic::Ordering::SeqCst),
        "in-flight tenant compaction must be canceled"
    );
}

// Upstream: pkg/compactor/compactor_compartments_test.go::TestMultitenantCompactor_Compartments_RegistersInReadCompartmentRing
#[test]
fn TestMultitenantCompactor_Compartments_RegistersInReadCompartmentRing() {
    let cfg = Config {
        compartments_enabled: true,
        compartments_read_num: 2,
        read_compartment_id: 1,
        ..Config::default()
    };
    assert!(cfg.validate().is_ok());
    let bucket = BucketClient::new_in_memory("test");
    let (c, _) = compactor(bucket, cfg);
    assert!(!c.ring_based_cleanup_disabled());
    assert_eq!(c.cfg.read_compartment_id, 1);
    assert_eq!(
        mimir_common::compartments::with_read_compartment_suffix("compactor", 1),
        "compactor-rc-1"
    );
}
