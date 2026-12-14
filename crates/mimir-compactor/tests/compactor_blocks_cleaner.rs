#![allow(non_snake_case)]

//! Upstream: pkg/compactor/blocks_cleaner_test.go (20 tests)

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_compactor::blocks_cleaner::{
    compute_split_and_merge_jobs, estimate_compaction_jobs_from_bucket_index,
    list_blocks_outside_retention_period, unix_millis, unix_secs, BlocksCleaner,
    BlocksCleanerConfig, StaticCleanerConfigProvider, DEBUG_METAS,
};
use mimir_storage::shipper::{
    BlockMeta, DeletionMark, ThanosMeta, DELETION_MARK_FILENAME, META_FILENAME,
};
use mimir_storage::tsdb_blocks::block::markers::no_compact_mark_filepath;
use mimir_storage::tsdb_blocks::bucketindex::{
    read_index, Block, BlockDeletionMark, BlockDeletionMarks, Blocks, Index,
    INDEX_COMPRESSED_FILENAME,
};
use mimir_storage::{BucketClient, TenantDeletionMark, TENANT_DELETION_MARK_PATH};
use prometheus::Registry;
use ulid::Ulid;

fn id(n: u8) -> Ulid {
    let mut bytes = [0u8; 16];
    bytes[15] = n;
    Ulid::from_bytes(bytes)
}

fn temp_bucket() -> (tempfile::TempDir, BucketClient, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().to_path_buf();
    let bucket = BucketClient::new_filesystem(&path).expect("filesystem bucket");
    (dir, bucket, path)
}

async fn put(bucket: &BucketClient, name: &str, data: impl Into<bytes::Bytes>) {
    bucket.upload(name, data).await.expect("upload");
}

async fn exists(bucket: &BucketClient, name: &str) -> bool {
    bucket.exists(name).await.expect("exists")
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
        thanos: ThanosMeta {
            version: 1,
            labels: BTreeMap::new(),
            downsample: Default::default(),
            source: Default::default(),
            segment_files: Vec::new(),
            files: Vec::new(),
        },
    }
}

async fn upload_meta(bucket: &BucketClient, user: &str, id: Ulid, meta: &BlockMeta) {
    let data = serde_json::to_vec(meta).expect("meta json");
    put(
        &bucket.for_user(user),
        &format!("{id}/{META_FILENAME}"),
        data,
    )
    .await;
}

async fn create_block(
    bucket: &BucketClient,
    user: &str,
    n: u8,
    min_time: i64,
    max_time: i64,
    labels: BTreeMap<String, String>,
) -> Ulid {
    let id = id(n);
    let mut m = meta(id, min_time, max_time);
    m.thanos.labels = labels;
    upload_meta(bucket, user, id, &m).await;
    put(
        &bucket.for_user(user),
        &format!("{id}/index"),
        bytes::Bytes::from_static(b"index"),
    )
    .await;
    put(
        &bucket.for_user(user),
        &format!("{id}/chunks/000001"),
        bytes::Bytes::from_static(b"chunk"),
    )
    .await;
    id
}

async fn create_deletion_mark(
    bucket: &BucketClient,
    user: &str,
    id: Ulid,
    deletion_time: SystemTime,
) {
    let mark = DeletionMark {
        id,
        version: 1,
        details: String::new(),
        deletion_time: deletion_time
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64,
    };
    let data = serde_json::to_vec(&mark).expect("mark json");
    put(
        &bucket.for_user(user),
        &format!("{id}/{DELETION_MARK_FILENAME}"),
        data.clone(),
    )
    .await;
    put(
        &bucket.for_user(user),
        &mimir_storage::tsdb_blocks::block::markers::deletion_mark_filepath(id),
        data,
    )
    .await;
}

fn has_metric(c: &BlocksCleaner, user: &str) -> bool {
    // A removed series can be re-created by get_metric_with_label_values, so inspect
    // the metric vec's current label values through a throwaway gather.
    let reg = prometheus::Registry::new();
    if reg
        .register(Box::new(c.metrics.tenant_blocks.clone()))
        .is_err()
    {
        return false;
    }
    reg.gather().iter().any(|family| {
        family.get_name() == "cortex_bucket_blocks_count"
            && family.get_metric().iter().any(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == "user" && l.get_value() == user)
            })
    })
}

fn cleaner(bucket: BucketClient, provider: Arc<StaticCleanerConfigProvider>) -> BlocksCleaner {
    let cfg = BlocksCleanerConfig {
        delete_blocks_concurrency: 1,
        get_deletion_markers_concurrency: 1,
        update_blocks_concurrency: 1,
        cleanup_concurrency: 1,
        ..Default::default()
    };
    BlocksCleaner::new(cfg, bucket, Arc::new(|_| Ok(true)), provider, None)
}

fn cfg_provider() -> Arc<StaticCleanerConfigProvider> {
    Arc::new(StaticCleanerConfigProvider::default())
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner
#[tokio::test]
async fn TestBlocksCleaner() {
    for (concurrency, tenant_delay, user4_files_exist) in [
        (1, Duration::ZERO, false),
        (1, Duration::from_secs(7200), true),
        (2, Duration::ZERO, false),
        (10, Duration::ZERO, false),
    ] {
        let (_dir, bucket, _) = temp_bucket();
        let now = SystemTime::now();
        let delay = Duration::from_secs(12 * 3600);
        let block1 = create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
        let block2 = create_block(&bucket, "user-1", 2, 20, 30, BTreeMap::new()).await;
        let block3 = create_block(&bucket, "user-1", 3, 30, 40, BTreeMap::new()).await;
        let block6 = create_block(&bucket, "user-1", 6, 40, 50, BTreeMap::new()).await;
        let block7 = create_block(&bucket, "user-2", 7, 10, 20, BTreeMap::new()).await;
        let block8 = create_block(&bucket, "user-2", 8, 40, 50, BTreeMap::new()).await;
        create_deletion_mark(
            &bucket,
            "user-2",
            block7,
            now - delay - Duration::from_secs(3600),
        )
        .await;
        let block4 = id(4);
        let block5 = id(5);
        create_deletion_mark(
            &bucket,
            "user-1",
            block2,
            now - delay + Duration::from_secs(3600),
        )
        .await;
        create_deletion_mark(
            &bucket,
            "user-1",
            block3,
            now - delay - Duration::from_secs(3600),
        )
        .await;
        create_deletion_mark(
            &bucket,
            "user-1",
            block4,
            now - delay + Duration::from_secs(3600),
        )
        .await;
        create_deletion_mark(
            &bucket,
            "user-1",
            block5,
            now - delay - Duration::from_secs(3600),
        )
        .await;
        // Partial block without deletion mark.
        bucket
            .for_user("user-1")
            .delete(&format!("{block6}/{META_FILENAME}"))
            .await
            .expect("delete meta");
        // Add index files for partials so they are not empty directories.
        put(&bucket.for_user("user-1"), &format!("{block4}/index"), "x").await;
        put(&bucket.for_user("user-1"), &format!("{block5}/index"), "x").await;

        put(
            &bucket.for_user("user-3"),
            TENANT_DELETION_MARK_PATH,
            serde_json::to_vec(&TenantDeletionMark::now()).expect("mark"),
        )
        .await;
        create_block(&bucket, "user-3", 9, 10, 30, BTreeMap::new()).await;
        create_block(&bucket, "user-3", 10, 30, 50, BTreeMap::new()).await;

        let mut user4_mark = TenantDeletionMark::now();
        user4_mark.finished_time = unix_secs() as i64 - 60;
        put(
            &bucket.for_user("user-4"),
            TENANT_DELETION_MARK_PATH,
            serde_json::to_vec(&user4_mark).expect("mark"),
        )
        .await;
        put(
            &bucket.for_user("user-4"),
            &format!("{DEBUG_METAS}/meta.json"),
            "some random content here",
        )
        .await;

        let mut c = BlocksCleaner::new(
            BlocksCleanerConfig {
                deletion_delay: delay,
                tenant_cleanup_delay: tenant_delay,
                cleanup_concurrency: concurrency,
                delete_blocks_concurrency: 1,
                get_deletion_markers_concurrency: 1,
                update_blocks_concurrency: 1,
                estimate_compaction_jobs: true,
                compaction_block_ranges: vec![2 * 3600 * 1000, 24 * 3600 * 1000],
                ..Default::default()
            },
            bucket.clone(),
            Arc::new(|_| Ok(true)),
            cfg_provider(),
            None,
        );
        c.run_cleanup().await.expect("cleanup");

        for (path, expected) in [
            (format!("user-1/{block1}/{META_FILENAME}"), true),
            (format!("user-1/{block3}/{META_FILENAME}"), false),
            (format!("user-2/{block7}/{META_FILENAME}"), false),
            (format!("user-2/{block8}/{META_FILENAME}"), true),
            (format!("user-1/{block2}/{META_FILENAME}"), true),
            (
                format!(
                    "user-1/{}",
                    mimir_storage::tsdb_blocks::block::markers::deletion_mark_filepath(block2)
                ),
                true,
            ),
            (format!("user-1/{block4}/{DELETION_MARK_FILENAME}"), false),
            (
                format!(
                    "user-1/{}",
                    mimir_storage::tsdb_blocks::block::markers::deletion_mark_filepath(block4)
                ),
                false,
            ),
            (format!("user-1/{block5}/{DELETION_MARK_FILENAME}"), false),
            (
                format!(
                    "user-1/{}",
                    mimir_storage::tsdb_blocks::block::markers::deletion_mark_filepath(block5)
                ),
                false,
            ),
            (format!("user-1/{block6}/index"), true),
            (format!("user-3/{}/{META_FILENAME}", id(9)), false),
            (format!("user-3/{}/{META_FILENAME}", id(10)), false),
            (format!("user-3/{TENANT_DELETION_MARK_PATH}"), true),
            (
                format!("user-4/{TENANT_DELETION_MARK_PATH}"),
                user4_files_exist,
            ),
            (format!("user-4/{DEBUG_METAS}/meta.json"), user4_files_exist),
        ] {
            assert_eq!(exists(&bucket, &path).await, expected, "{path}");
        }

        let idx = read_index(&bucket, "user-1").await.expect("index");
        assert_eq!(
            sorted(idx.blocks.get_ulids()),
            sorted(vec![block1, block2]),
            "user-1 blocks"
        );
        assert_eq!(idx.block_deletion_marks.get_ulids(), vec![block2]);
        let idx = read_index(&bucket, "user-2").await.expect("index");
        assert_eq!(idx.blocks.get_ulids(), vec![block8]);
        assert!(idx.block_deletion_marks.is_empty());
        assert!(read_index(&bucket, "user-3").await.is_err());

        assert_eq!(c.metrics.runs_started.get(), 1.0);
        assert_eq!(c.metrics.runs_completed.get(), 1.0);
        assert_eq!(c.metrics.runs_failed.get(), 0.0);
        assert_eq!(c.metrics.blocks_cleaned_total.get(), 6.0);
        assert_eq!(c.metrics.blocks_failed_total.get(), 0.0);
        assert_eq!(
            c.metrics.tenant_blocks.with_label_values(&["user-1"]).get(),
            2.0
        );
        assert_eq!(
            c.metrics
                .tenant_partial_blocks
                .with_label_values(&["user-1"])
                .get(),
            2.0
        );
    }
}

fn sorted(mut v: Vec<Ulid>) -> Vec<Ulid> {
    v.sort();
    v
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldNotRegisterCompactionJobMetricsWhenEstimationDisabled
#[test]
fn TestBlocksCleaner_ShouldNotRegisterCompactionJobMetricsWhenEstimationDisabled() {
    let (_dir, bucket, _) = temp_bucket();
    let reg = Registry::new();
    let cleaner = BlocksCleaner::new(
        BlocksCleanerConfig::default(),
        bucket,
        Arc::new(|_| Ok(true)),
        cfg_provider(),
        Some(&reg),
    );
    assert!(cleaner.metrics.bucket_index_compaction_jobs.is_none());
    assert!(cleaner
        .metrics
        .bucket_index_compaction_planning_errors
        .is_none());
    let names: Vec<String> = reg
        .gather()
        .into_iter()
        .map(|f| f.get_name().to_string())
        .collect();
    assert!(!names
        .iter()
        .any(|n| n == "cortex_bucket_index_estimated_compaction_jobs"));
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldContinueOnBlockDeletionFailure
#[tokio::test]
async fn TestBlocksCleaner_ShouldContinueOnBlockDeletionFailure() {
    let (_dir, bucket, _) = temp_bucket();
    let now = SystemTime::now();
    let delay = Duration::from_secs(12 * 3600);
    let b1 = create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
    let b2 = create_block(&bucket, "user-1", 2, 20, 30, BTreeMap::new()).await;
    let b3 = create_block(&bucket, "user-1", 3, 30, 40, BTreeMap::new()).await;
    let b4 = create_block(&bucket, "user-1", 4, 40, 50, BTreeMap::new()).await;
    for b in [b2, b3, b4] {
        create_deletion_mark(
            &bucket,
            "user-1",
            b,
            now - delay - Duration::from_secs(3600),
        )
        .await;
    }
    let mut c = cleaner(bucket.clone(), cfg_provider());
    c.cfg.deletion_delay = delay;
    let failing = b3.to_string();
    c.delete_failure = Arc::new(move |name| name.ends_with(&failing));
    c.run_cleanup().await.expect("cleanup");

    assert!(exists(&bucket, &format!("user-1/{b1}/{META_FILENAME}")).await);
    assert!(!exists(&bucket, &format!("user-1/{b2}/{META_FILENAME}")).await);
    assert!(exists(&bucket, &format!("user-1/{b3}/{META_FILENAME}")).await);
    assert!(!exists(&bucket, &format!("user-1/{b4}/{META_FILENAME}")).await);
    assert_eq!(c.metrics.runs_completed.get(), 1.0);
    assert_eq!(c.metrics.blocks_cleaned_total.get(), 2.0);
    assert_eq!(c.metrics.blocks_failed_total.get(), 1.0);

    let idx = read_index(&bucket, "user-1").await.expect("index");
    assert_eq!(sorted(idx.blocks.get_ulids()), sorted(vec![b1, b3]));
    assert_eq!(idx.block_deletion_marks.get_ulids(), vec![b3]);
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldRebuildBucketIndexOnCorruptedOne
#[tokio::test]
async fn TestBlocksCleaner_ShouldRebuildBucketIndexOnCorruptedOne() {
    let (_dir, bucket, _) = temp_bucket();
    let now = SystemTime::now();
    let delay = Duration::from_secs(12 * 3600);
    let b1 = create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
    let b2 = create_block(&bucket, "user-1", 2, 20, 30, BTreeMap::new()).await;
    let b3 = create_block(&bucket, "user-1", 3, 30, 40, BTreeMap::new()).await;
    create_deletion_mark(
        &bucket,
        "user-1",
        b2,
        now - delay - Duration::from_secs(3600),
    )
    .await;
    create_deletion_mark(
        &bucket,
        "user-1",
        b3,
        now - delay + Duration::from_secs(3600),
    )
    .await;
    put(
        &bucket.for_user("user-1"),
        INDEX_COMPRESSED_FILENAME,
        "invalid!}",
    )
    .await;

    let mut c = cleaner(bucket.clone(), cfg_provider());
    c.cfg.deletion_delay = delay;
    c.run_cleanup().await.expect("cleanup");

    assert!(exists(&bucket, &format!("user-1/{b1}/{META_FILENAME}")).await);
    assert!(!exists(&bucket, &format!("user-1/{b2}/{META_FILENAME}")).await);
    assert!(exists(&bucket, &format!("user-1/{b3}/{META_FILENAME}")).await);
    assert_eq!(c.metrics.blocks_cleaned_total.get(), 1.0);
    let idx = read_index(&bucket, "user-1").await.expect("index");
    assert_eq!(sorted(idx.blocks.get_ulids()), sorted(vec![b1, b3]));
    assert_eq!(idx.block_deletion_marks.get_ulids(), vec![b3]);
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldRemoveMetricsForTenantsNotBelongingAnymoreToTheShard
#[tokio::test]
async fn TestBlocksCleaner_ShouldRemoveMetricsForTenantsNotBelongingAnymoreToTheShard() {
    let (_dir, bucket, _) = temp_bucket();
    create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
    create_block(&bucket, "user-1", 2, 20, 30, BTreeMap::new()).await;
    create_block(&bucket, "user-2", 3, 30, 40, BTreeMap::new()).await;
    let mut c = cleaner(bucket.clone(), cfg_provider());
    c.cfg.estimate_compaction_jobs = true;
    c.cfg.compaction_block_ranges = vec![2 * 3600 * 1000, 24 * 3600 * 1000];
    c.run_cleanup().await.expect("cleanup");
    assert_eq!(
        c.metrics.tenant_blocks.with_label_values(&["user-1"]).get(),
        2.0
    );
    assert_eq!(
        c.metrics.tenant_blocks.with_label_values(&["user-2"]).get(),
        1.0
    );

    // Only user-1 is owned now.
    let bucket2 = bucket.clone();
    c.users_scanner = mimir_storage::UsersScanner::new(bucket2, |u| Ok(u == "user-1"));
    create_block(&bucket, "user-1", 4, 40, 50, BTreeMap::new()).await;
    create_block(&bucket, "user-2", 5, 50, 60, BTreeMap::new()).await;
    c.run_cleanup().await.expect("cleanup");
    assert_eq!(
        c.metrics.tenant_blocks.with_label_values(&["user-1"]).get(),
        3.0
    );
    assert!(!has_metric(&c, "user-2"));
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldNotCleanupUserThatDoesntBelongToShardAnymore
#[tokio::test]
async fn TestBlocksCleaner_ShouldNotCleanupUserThatDoesntBelongToShardAnymore() {
    let (_dir, bucket, _) = temp_bucket();
    create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
    create_block(&bucket, "user-2", 2, 20, 30, BTreeMap::new()).await;
    let mut c = BlocksCleaner::new(
        BlocksCleanerConfig {
            deletion_delay: Duration::from_secs(3600),
            cleanup_concurrency: 1,
            delete_blocks_concurrency: 1,
            estimate_compaction_jobs: true,
            ..Default::default()
        },
        bucket.clone(),
        Arc::new(|_| Ok(true)),
        cfg_provider(),
        None,
    );
    c.run_cleanup().await.expect("cleanup");
    let mut users = c.last_owned_users.clone();
    users.sort();
    assert_eq!(users, vec!["user-1".to_string(), "user-2".to_string()]);
    assert_eq!(
        c.metrics.tenant_blocks.with_label_values(&["user-1"]).get(),
        1.0
    );

    c.users_scanner = mimir_storage::UsersScanner::new(bucket.clone(), |_| Ok(false));
    c.run_cleanup().await.expect("cleanup");
    assert!(!has_metric(&c, "user-1"));
    assert!(!has_metric(&c, "user-2"));

    c.run_cleanup().await.expect("cleanup");
    assert!(c.last_owned_users.is_empty());
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ListBlocksOutsideRetentionPeriod
#[tokio::test]
async fn TestBlocksCleaner_ListBlocksOutsideRetentionPeriod() {
    let (_dir, bucket, _) = temp_bucket();
    let b1 = create_block(&bucket, "user-1", 1, 5000, 6000, BTreeMap::new()).await;
    let b2 = create_block(&bucket, "user-1", 2, 6000, 7000, BTreeMap::new()).await;
    let b3 = create_block(&bucket, "user-1", 3, 7000, 8000, BTreeMap::new()).await;
    let mut idx = Index {
        version: 2,
        ..Index::default()
    };
    for (id, min, max) in [(b1, 5000, 6000), (b2, 6000, 7000), (b3, 7000, 8000)] {
        idx.blocks.0.push(Block {
            id,
            min_time: min,
            max_time: max,
            ..Default::default()
        });
    }
    let at = |secs: i64| UNIX_EPOCH + Duration::from_secs(secs as u64);
    assert!(
        list_blocks_outside_retention_period(&idx, at(10) - Duration::from_secs(3600)).is_empty()
    );
    assert!(list_blocks_outside_retention_period(&idx, at(6)).is_empty());
    assert_eq!(
        list_blocks_outside_retention_period(&idx, at(7))
            .iter()
            .map(|b| b.id)
            .collect::<Vec<_>>(),
        vec![b1]
    );
    assert_eq!(
        sorted(
            list_blocks_outside_retention_period(&idx, at(8))
                .iter()
                .map(|b| b.id)
                .collect()
        ),
        sorted(vec![b1, b2])
    );
    assert_eq!(
        sorted(
            list_blocks_outside_retention_period(&idx, at(9))
                .iter()
                .map(|b| b.id)
                .collect()
        ),
        sorted(vec![b1, b2, b3])
    );

    idx.block_deletion_marks = BlockDeletionMarks(vec![BlockDeletionMark {
        id: b1,
        deletion_time: 0,
    }]);
    assert!(list_blocks_outside_retention_period(&idx, at(7)).is_empty());
    assert_eq!(
        list_blocks_outside_retention_period(&idx, at(8))
            .iter()
            .map(|b| b.id)
            .collect::<Vec<_>>(),
        vec![b2]
    );
    idx.block_deletion_marks = BlockDeletionMarks(vec![
        BlockDeletionMark {
            id: b1,
            deletion_time: 0,
        },
        BlockDeletionMark {
            id: b2,
            deletion_time: 0,
        },
    ]);
    assert!(list_blocks_outside_retention_period(&idx, at(8)).is_empty());
    assert_eq!(
        list_blocks_outside_retention_period(&idx, at(9))
            .iter()
            .map(|b| b.id)
            .collect::<Vec<_>>(),
        vec![b3]
    );
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldRemoveBlocksOutsideRetentionPeriod
#[tokio::test]
async fn TestBlocksCleaner_ShouldRemoveBlocksOutsideRetentionPeriod() {
    let (_dir, bucket, _) = temp_bucket();
    let now_ms = unix_millis();
    let b1 = create_block(
        &bucket,
        "user-1",
        1,
        now_ms - 10 * 3600 * 1000,
        now_ms - 8 * 3600 * 1000,
        BTreeMap::new(),
    )
    .await;
    let b2 = create_block(
        &bucket,
        "user-1",
        2,
        now_ms - 8 * 3600 * 1000,
        now_ms - 6 * 3600 * 1000,
        BTreeMap::new(),
    )
    .await;
    let b3 = create_block(
        &bucket,
        "user-2",
        3,
        now_ms - 10 * 3600 * 1000,
        now_ms - 8 * 3600 * 1000,
        BTreeMap::new(),
    )
    .await;
    let b4 = create_block(
        &bucket,
        "user-2",
        4,
        now_ms - 8 * 3600 * 1000,
        now_ms - 6 * 3600 * 1000,
        BTreeMap::new(),
    )
    .await;
    let provider = Arc::new(StaticCleanerConfigProvider::default());
    let mut c = cleaner(bucket.clone(), provider.clone());
    c.cfg.deletion_delay = Duration::from_secs(3600);

    c.run_cleanup().await.expect("cleanup");
    for b in [b1, b2, b3, b4] {
        assert!(
            exists(
                &bucket,
                &format!(
                    "{}/{b}/{META_FILENAME}",
                    if b == b1 || b == b2 {
                        "user-1"
                    } else {
                        "user-2"
                    }
                )
            )
            .await
        );
    }
    assert_eq!(c.metrics.blocks_marked_for_deletion.get(), 0.0);

    provider.set_retention_period("user-1", Duration::ZERO);
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldCleanUpFilesWhenNoMoreBlocksRemain
#[tokio::test]
async fn TestBlocksCleaner_ShouldCleanUpFilesWhenNoMoreBlocksRemain() {
    let (_dir, bucket, _) = temp_bucket();
    let now = SystemTime::now();
    let delay = Duration::from_secs(12 * 3600);
    let b1 = create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
    let b2 = create_block(&bucket, "user-1", 2, 20, 30, BTreeMap::new()).await;
    create_deletion_mark(
        &bucket,
        "user-1",
        b1,
        now - delay - Duration::from_secs(3600),
    )
    .await;
    create_deletion_mark(
        &bucket,
        "user-1",
        b2,
        now - delay - Duration::from_secs(3600),
    )
    .await;
    let orphan = id(42);
    create_deletion_mark(
        &bucket,
        "user-1",
        orphan,
        now - delay + Duration::from_secs(3600),
    )
    .await;
    let orphan_mark = format!(
        "user-1/{}",
        mimir_storage::tsdb_blocks::block::markers::deletion_mark_filepath(orphan)
    );
    assert!(exists(&bucket, &orphan_mark).await);
    let debug = format!("user-1/{DEBUG_METAS}/meta.json");
    put(&bucket, &debug, "random content").await;

    let mut c = cleaner(bucket.clone(), cfg_provider());
    c.cfg.deletion_delay = delay;
    c.run_cleanup().await.expect("cleanup");

    assert!(!exists(&bucket, &orphan_mark).await);
    assert!(!exists(&bucket, &debug).await);
    assert!(read_index(&bucket, "user-1").await.is_err());
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldRemovePartialBlocksOutsideDelayPeriod
#[tokio::test]
async fn TestBlocksCleaner_ShouldRemovePartialBlocksOutsideDelayPeriod() {
    let (_dir, bucket, _) = temp_bucket();
    let b1 = create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
    let b2 = create_block(&bucket, "user-1", 2, 20, 30, BTreeMap::new()).await;
    bucket
        .for_user("user-1")
        .delete(&format!("{b1}/{META_FILENAME}"))
        .await
        .expect("delete meta");
    let provider = Arc::new(StaticCleanerConfigProvider::default());
    let mut c = cleaner(bucket.clone(), provider.clone());
    c.cfg.deletion_delay = Duration::from_secs(3600);

    c.clean_user("user-1").await.expect("clean");
    assert!(!exists(&bucket, &format!("user-1/{b1}/{DELETION_MARK_FILENAME}")).await);
    assert!(exists(&bucket, &format!("user-1/{b2}/{META_FILENAME}")).await);

    provider.set_partial_block_deletion_delay("user-1", Duration::from_nanos(1), true);
    c.clean_user("user-1").await.expect("clean");
    assert!(exists(&bucket, &format!("user-1/{b1}/{DELETION_MARK_FILENAME}")).await);
    assert_eq!(c.metrics.partial_blocks_marked_for_deletion.get(), 1.0);
    assert_eq!(
        c.metrics.tenant_blocks.with_label_values(&["user-1"]).get(),
        1.0
    );
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldRemovePartiallyDeletedBlocksWithMarkerOutsideDelayPeriod
#[tokio::test]
async fn TestBlocksCleaner_ShouldRemovePartiallyDeletedBlocksWithMarkerOutsideDelayPeriod() {
    let (_dir, bucket, _) = temp_bucket();
    let now = SystemTime::now();
    let delay = Duration::from_secs(3600);
    let b1 = create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
    create_deletion_mark(&bucket, "user-1", b1, now - delay - Duration::from_secs(60)).await;
    // Simulate a partially deleted marker: remove the block-local copy only, keep global.
    let local = format!("user-1/{b1}/{DELETION_MARK_FILENAME}");
    assert!(exists(&bucket, &local).await);
    bucket.delete(&local).await.expect("delete local marker");
    assert!(!exists(&bucket, &local).await);
    assert!(
        exists(
            &bucket,
            &format!(
                "user-1/{}",
                mimir_storage::tsdb_blocks::block::markers::deletion_mark_filepath(b1)
            )
        )
        .await
    );

    let provider = Arc::new(StaticCleanerConfigProvider::default());
    provider.set_partial_block_deletion_delay("user-1", Duration::from_nanos(1), true);
    let mut c = cleaner(bucket.clone(), provider);
    c.cfg.deletion_delay = delay;
    c.clean_user("user-1").await.expect("clean");
    // Cleaner recreates the missing local marker from the global location.
    assert!(exists(&bucket, &local).await);
    assert_eq!(c.metrics.partial_blocks_marked_for_deletion.get(), 1.0);
    assert_eq!(
        c.metrics.tenant_blocks.with_label_values(&["user-1"]).get(),
        1.0
    );
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldRemovePartiallyDeletedBlocksWithGlobalMarkerPresent
#[tokio::test]
async fn TestBlocksCleaner_ShouldRemovePartiallyDeletedBlocksWithGlobalMarkerPresent() {
    let (_dir, bucket, _) = temp_bucket();
    let now = SystemTime::now();
    let delay = Duration::from_secs(3600);
    let b1 = create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
    create_deletion_mark(&bucket, "user-1", b1, now - delay - Duration::from_secs(60)).await;
    let global = format!(
        "user-1/{}",
        mimir_storage::tsdb_blocks::block::markers::deletion_mark_filepath(b1)
    );
    // Delete the block directory but leave the global marker (partial delete).
    bucket
        .for_user("user-1")
        .delete_prefix(&b1.to_string())
        .await
        .expect("delete block");
    assert!(exists(&bucket, &global).await);

    let provider = Arc::new(StaticCleanerConfigProvider::default());
    provider.set_partial_block_deletion_delay("user-1", Duration::from_nanos(1), true);
    let mut c = cleaner(bucket.clone(), provider);
    c.cfg.deletion_delay = delay;
    c.clean_user("user-1").await.expect("clean");
    assert!(!exists(&bucket, &global).await);
    assert_eq!(
        c.metrics.tenant_blocks.with_label_values(&["user-1"]).get(),
        0.0
    );
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldNotRemovePartialBlocksInsideDelayPeriod
#[tokio::test]
async fn TestBlocksCleaner_ShouldNotRemovePartialBlocksInsideDelayPeriod() {
    let (_dir, bucket, _) = temp_bucket();
    let b1 = create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
    let b2 = create_block(&bucket, "user-2", 2, 20, 30, BTreeMap::new()).await;
    bucket
        .for_user("user-1")
        .delete(&format!("{b1}/{META_FILENAME}"))
        .await
        .expect("delete meta");
    put(
        &bucket.for_user("user-2"),
        &format!("{b2}/{META_FILENAME}"),
        "corrupted",
    )
    .await;
    let provider = Arc::new(StaticCleanerConfigProvider::default());
    provider.set_partial_block_deletion_delay("user-1", Duration::from_secs(3600), true);
    provider.set_partial_block_deletion_delay("user-2", Duration::from_nanos(1), true);
    let mut c = cleaner(bucket.clone(), provider);
    c.cfg.deletion_delay = Duration::from_secs(3600);

    c.clean_user("user-1").await.expect("clean");
    assert!(!exists(&bucket, &format!("user-1/{b1}/{DELETION_MARK_FILENAME}")).await);
    assert!(exists(&bucket, &format!("user-2/{b2}/{META_FILENAME}")).await);
    c.clean_user("user-2").await.expect("clean");
    assert!(!exists(&bucket, &format!("user-2/{b2}/{DELETION_MARK_FILENAME}")).await);
    assert_eq!(c.metrics.partial_blocks_marked_for_deletion.get(), 0.0);
    assert_eq!(
        c.metrics.tenant_blocks.with_label_values(&["user-1"]).get(),
        0.0
    );
    assert_eq!(
        c.metrics.tenant_blocks.with_label_values(&["user-2"]).get(),
        0.0
    );
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_ShouldNotRemovePartialBlocksIfConfiguredDelayIsInvalid
#[tokio::test]
async fn TestBlocksCleaner_ShouldNotRemovePartialBlocksIfConfiguredDelayIsInvalid() {
    let (_dir, bucket, _) = temp_bucket();
    let b1 = create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
    bucket
        .for_user("user-1")
        .delete(&format!("{b1}/{META_FILENAME}"))
        .await
        .expect("delete meta");
    let provider = Arc::new(StaticCleanerConfigProvider::default());
    provider.set_partial_block_deletion_delay("user-1", Duration::ZERO, false);
    let mut c = cleaner(bucket.clone(), provider);
    c.cfg.deletion_delay = Duration::from_secs(3600);
    c.clean_user("user-1").await.expect("clean");
    assert!(!exists(&bucket, &format!("user-1/{b1}/{DELETION_MARK_FILENAME}")).await);
    assert_eq!(c.metrics.partial_blocks_marked_for_deletion.get(), 0.0);
}

#[tokio::test]
async fn blocks_cleaner_ignores_positive_delay_when_provider_marks_it_invalid() {
    for delay in [Duration::from_nanos(1), Duration::from_secs(3600)] {
        let (_dir, bucket, _) = temp_bucket();
        let b1 = create_block(&bucket, "user-1", 1, 10, 20, BTreeMap::new()).await;
        bucket
            .for_user("user-1")
            .delete(&format!("{b1}/{META_FILENAME}"))
            .await
            .expect("delete meta");
        let provider = Arc::new(StaticCleanerConfigProvider::default());
        provider.set_partial_block_deletion_delay("user-1", delay, false);
        let mut c = cleaner(bucket.clone(), provider);
        c.cfg.deletion_delay = Duration::from_secs(3600);
        c.clean_user("user-1").await.expect("clean");
        assert!(!exists(&bucket, &format!("user-1/{b1}/{DELETION_MARK_FILENAME}")).await);
        assert_eq!(c.metrics.partial_blocks_marked_for_deletion.get(), 0.0);
    }
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestComputeCompactionJobs
#[tokio::test]
async fn TestComputeCompactionJobs() {
    let (_dir, bucket, _) = temp_bucket();
    let user = "test";
    let two_hours = 2 * 3600 * 1000;
    let day = 24 * 3600 * 1000;
    let no_compact = id(90);
    put(
        &bucket.for_user(user),
        &no_compact_mark_filepath(no_compact),
        serde_json::to_vec(&serde_json::json!({
            "id": no_compact.to_string(),
            "version": 1,
            "no_compact_time": unix_secs(),
            "reason": "critical",
            "details": "testing"
        }))
        .expect("json"),
    )
    .await;

    let block = |n: u8, min_time: i64, max_time: i64, shard: &str, labels: &[(&str, &str)]| Block {
        id: id(n),
        min_time,
        max_time,
        compactor_shard_id: shard.to_string(),
        labels: labels
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
        ..Default::default()
    };

    let cases: Vec<(&str, Vec<Block>, usize, usize)> = vec![
        (
            "standard",
            vec![
                block(1, 0, two_hours, "", &[]),
                block(2, 0, two_hours, "", &[]),
                block(3, 0, two_hours, "", &[]),
                block(4, day, 2 * day, "1_of_3", &[]),
                block(5, day, 2 * day, "1_of_3", &[]),
                block(6, day, 2 * day, "2_of_3", &[]),
                block(7, day, 2 * day, "2_of_3", &[]),
                block(8, day, 2 * day, "3_of_3", &[]),
                Block {
                    id: no_compact,
                    ..block(9, day, 2 * day, "3_of_3", &[])
                },
            ],
            1,
            2,
        ),
        (
            "labels don't match",
            vec![
                block(10, 5 * day, 6 * day, "", &[("__out_of_order__", "true")]),
                block(11, 5 * day, 6 * day, "", &[("another_label", "-1")]),
            ],
            0,
            0,
        ),
        (
            "ignore deprecated labels",
            vec![
                block(
                    12,
                    5 * day,
                    6 * day,
                    "",
                    &[
                        ("honored_label", "12345"),
                        ("__org_id__", "tenant1"),
                        ("__ingester_id__", "ingester1"),
                    ],
                ),
                block(
                    13,
                    5 * day,
                    6 * day,
                    "",
                    &[
                        ("honored_label", "12345"),
                        ("__org_id__", "tenant2"),
                        ("__ingester_id__", "ingester2"),
                    ],
                ),
            ],
            0,
            1,
        ),
        (
            "OOO blocks are grouped separately from in-order blocks",
            vec![
                block(14, 0, two_hours, "", &[]),
                block(15, 0, two_hours, "", &[]),
                block(16, 0, two_hours, "", &[("__out_of_order__", "true")]),
                block(17, 0, two_hours, "", &[("__out_of_order__", "true")]),
            ],
            2,
            0,
        ),
    ];

    for (name, blocks, expected_splits, expected_merges) in cases {
        let idx = Index {
            blocks: Blocks(blocks),
            ..Default::default()
        };
        let provider = Arc::new(StaticCleanerConfigProvider::default());
        provider.set_split_and_merge_shards(user, 3);
        let jobs = estimate_compaction_jobs_from_bucket_index(
            &bucket.for_user(user),
            user,
            &idx,
            &[two_hours, day],
            provider.clone(),
        )
        .await
        .unwrap_or_else(|e| panic!("{name}: {e}"));
        let (split, merge) = compute_split_and_merge_jobs(&jobs);
        assert_eq!(split, expected_splits, "{name} splits");
        assert_eq!(merge, expected_merges, "{name} merges");
    }
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestComputeCompactionJobsWithOOOShards
#[tokio::test]
async fn TestComputeCompactionJobsWithOOOShards() {
    let (_dir, bucket, _) = temp_bucket();
    let user = "test";
    let two_hours = 2 * 3600 * 1000;
    for (ooo_shards, expected_ooo) in [(2, 2), (0, 8)] {
        let blocks = vec![
            Block {
                id: id(1),
                min_time: 0,
                max_time: two_hours,
                ..Default::default()
            },
            Block {
                id: id(2),
                min_time: 0,
                max_time: two_hours,
                ..Default::default()
            },
            Block {
                id: id(3),
                min_time: 0,
                max_time: two_hours,
                labels: BTreeMap::from([("__out_of_order__".to_string(), "true".to_string())]),
                ..Default::default()
            },
            Block {
                id: id(4),
                min_time: 0,
                max_time: two_hours,
                labels: BTreeMap::from([("__out_of_order__".to_string(), "true".to_string())]),
                ..Default::default()
            },
        ];
        let idx = Index {
            blocks: Blocks(blocks),
            ..Default::default()
        };
        let provider = Arc::new(StaticCleanerConfigProvider::default());
        provider.set_split_and_merge_shards(user, 8);
        provider.set_ooo_split_and_merge_shards(user, ooo_shards);
        let jobs = estimate_compaction_jobs_from_bucket_index(
            &bucket.for_user(user),
            user,
            &idx,
            &[two_hours, 24 * 3600 * 1000],
            provider.clone(),
        )
        .await
        .expect("jobs");
        let mut in_order = None;
        let mut ooo = None;
        for job in &jobs {
            if job.use_splitting() {
                if job
                    .metas()
                    .first()
                    .is_some_and(|m| m.thanos.labels.contains_key("__out_of_order__"))
                {
                    ooo = Some(job.splitting_shards());
                } else {
                    in_order = Some(job.splitting_shards());
                }
            }
        }
        assert_eq!(in_order, Some(8));
        assert_eq!(ooo, Some(expected_ooo));
    }
}
