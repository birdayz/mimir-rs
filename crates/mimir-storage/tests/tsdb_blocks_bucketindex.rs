//! Ports of upstream bucketindex tests.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/bucketindex/*_test.go
//!
//! Marker helper behavior mirrors block.BucketWithGlobalMarkers: tests write both the
//! block-local marker and the global marker.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use mimir_storage::bucket::{BucketClient, ObjectAttributes};
use mimir_storage::shipper::{BlockMeta, DeletionMark, META_FILENAME};
use mimir_storage::tsdb_blocks::bucketindex::{
    delete_index, mock_no_compact_mark, mock_storage_block_with_ext_labels,
    mock_storage_deletion_mark, read_index, write_index, Block, BlockDeletionMark,
    BlockDeletionMarks, Blocks, BucketIndexError, BucketIndexStore, Index, Loader, LoaderConfig,
    Updater, COMPACTOR_SHARD_ID_EXTERNAL_LABEL, INDEX_VERSION_1, INDEX_VERSION_2,
};
use prometheus::Registry;
use tempfile::TempDir;
use ulid::Ulid;

const USER: &str = "user-1";

fn id(n: u64) -> Ulid {
    Ulid::from_parts(n, 0)
}

fn fs_bucket() -> (BucketClient, TempDir) {
    let dir = TempDir::new().expect("tempdir");
    let bkt = BucketClient::new_filesystem(dir.path()).expect("filesystem bucket");
    (bkt, dir)
}

fn labels(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

fn metric_family_value(reg: &Registry, name: &str) -> Option<f64> {
    reg.gather()
        .iter()
        .find(|mf| mf.get_name() == name)
        .and_then(|mf| mf.get_metric().first())
        .map(|m| {
            if m.has_counter() {
                m.get_counter().get_value()
            } else if m.has_gauge() {
                m.get_gauge().get_value()
            } else {
                f64::NAN
            }
        })
}

async fn block(bkt: &BucketClient, min: i64, max: i64) -> BlockMeta {
    mock_storage_block_with_ext_labels(bkt, USER, min, max, BTreeMap::new())
        .await
        .expect("block")
}

async fn block_labels(
    bkt: &BucketClient,
    min: i64,
    max: i64,
    labels: &[(&str, &str)],
) -> BlockMeta {
    mock_storage_block_with_ext_labels(bkt, USER, min, max, self::labels(labels))
        .await
        .expect("block")
}

async fn deletion_mark(bkt: &BucketClient, meta: &BlockMeta) -> DeletionMark {
    mock_storage_deletion_mark(bkt, USER, meta)
        .await
        .expect("deletion mark")
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn assert_updated_now(updated_at: i64) {
    assert!((now_secs() - updated_at).abs() <= 2);
}

fn assert_metric(reg: &Registry, name: &str, expected: f64) {
    assert_eq!(Some(expected), metric_family_value(reg, name), "{name}");
}

fn histogram_sample_count(reg: &Registry, name: &str) -> u64 {
    reg.gather()
        .iter()
        .find(|mf| mf.get_name() == name)
        .and_then(|mf| mf.get_metric().first())
        .map(|m| m.get_histogram().get_sample_count())
        .unwrap_or(0)
}

async fn poll_until<F, Fut>(mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..300 {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not reached within timeout");
}

// Upstream: pkg/storage/tsdb/bucketindex/storage_test.go::TestReadIndex_ShouldReturnErrorIfIndexDoesNotExist
#[tokio::test]
async fn test_read_index_should_return_error_if_index_does_not_exist() {
    let (bkt, _dir) = fs_bucket();
    assert!(matches!(
        read_index(&bkt, "user-1").await,
        Err(BucketIndexError::IndexNotFound)
    ));
}

// Upstream: pkg/storage/tsdb/bucketindex/storage_test.go::TestReadIndex_ShouldReturnErrorIfIndexIsCorrupted
#[tokio::test]
async fn test_read_index_should_return_error_if_index_is_corrupted() {
    let (bkt, _dir) = fs_bucket();
    bkt.for_user(USER)
        .upload("bucket-index.json.gz", "invalid!}")
        .await
        .expect("upload");
    assert!(matches!(
        read_index(&bkt, USER).await,
        Err(BucketIndexError::IndexCorrupted(_))
    ));
}

/// Bucket double that fails a download with the configured error (for context-error tests).
struct FailingDownloadStore {
    inner: Arc<dyn BucketIndexStore>,
    err: BucketIndexError,
}

#[async_trait]
impl BucketIndexStore for FailingDownloadStore {
    async fn upload(&self, _name: &str, _data: Bytes) -> Result<(), BucketIndexError> {
        Ok(())
    }
    async fn download(&self, _name: &str) -> Result<Bytes, BucketIndexError> {
        Err(self.err.clone())
    }
    async fn delete(&self, _name: &str) -> Result<(), BucketIndexError> {
        Ok(())
    }
    async fn exists(&self, _name: &str) -> Result<bool, BucketIndexError> {
        Ok(false)
    }
    async fn iter_dir(&self, _dir: &str) -> Result<Vec<String>, BucketIndexError> {
        Ok(Vec::new())
    }
    async fn list_all(&self, _prefix: &str) -> Result<Vec<String>, BucketIndexError> {
        Ok(Vec::new())
    }
    async fn attributes(&self, _name: &str) -> Result<ObjectAttributes, BucketIndexError> {
        Ok(ObjectAttributes {
            size: 0,
            last_modified_unix_secs: 0,
        })
    }
    fn for_user(&self, _user_id: &str) -> Arc<dyn BucketIndexStore> {
        Arc::new(Self {
            inner: Arc::clone(&self.inner),
            err: self.err.clone(),
        })
    }
}

// Upstream: pkg/storage/tsdb/bucketindex/storage_test.go::TestReadIndex_ShouldNotReturnErrIndexCorruptedOnContextErrors
#[tokio::test]
async fn test_read_index_should_not_return_err_index_corrupted_on_context_errors() {
    let (bkt, _dir) = fs_bucket();
    let inner: Arc<dyn BucketIndexStore> = Arc::new(bkt);
    for err in [
        BucketIndexError::ContextCanceled,
        BucketIndexError::ContextDeadlineExceeded,
    ] {
        let store = Arc::new(FailingDownloadStore {
            inner: Arc::clone(&inner),
            err: err.clone(),
        });
        let actual = mimir_storage::tsdb_blocks::bucketindex::read_index_with_bucket(
            store as Arc<dyn BucketIndexStore>,
            USER,
        )
        .await;
        assert!(matches!(actual, Err(ref e) if e.is_context()));
        assert!(!matches!(actual, Err(ref e) if e.is_index_corrupted()));
        assert!(!matches!(actual, Err(ref e) if e.is_index_not_found()));
    }
}

// Upstream: pkg/storage/tsdb/bucketindex/storage_test.go::TestReadIndex_ShouldReturnTheParsedIndexOnSuccess
#[tokio::test]
async fn test_read_index_should_return_the_parsed_index_on_success() {
    let (bkt, _dir) = fs_bucket();
    let _block1 = block(&bkt, 10, 20).await;
    let _block2 = block(&bkt, 20, 30).await;
    let block3 = block(&bkt, 30, 40).await;
    let mark = deletion_mark(&bkt, &block3).await;

    let updater = Updater::for_bucket(&bkt, USER, 16, 16);
    let (expected, partials) = updater.update_index(None).await.expect("update");
    assert!(partials.is_empty());
    write_index(&bkt, USER, &expected).await.expect("write");

    let actual = read_index(&bkt, USER).await.expect("read");
    assert_eq!(expected, actual);
    assert_eq!(3, actual.blocks.len());
    assert_eq!(vec![mark.id], actual.block_deletion_marks.get_ulids());
}

// Upstream: pkg/storage/tsdb/bucketindex/storage_test.go::TestDeleteIndex_ShouldNotReturnErrorIfIndexDoesNotExist
#[tokio::test]
async fn test_delete_index_should_not_return_error_if_index_does_not_exist() {
    let (bkt, _dir) = fs_bucket();
    delete_index(&bkt, "user-1").await.expect("delete missing");
}

fn loader_config() -> LoaderConfig {
    LoaderConfig {
        check_interval: Duration::from_secs(60),
        update_on_stale_interval: Duration::from_secs(15 * 60),
        update_on_error_interval: Duration::from_secs(60),
        idle_timeout: Duration::from_secs(3600),
    }
}

fn loader_cfg(stale_ms: u64, error_ms: u64, idle_secs: u64) -> LoaderConfig {
    LoaderConfig {
        check_interval: Duration::from_millis(20),
        update_on_stale_interval: Duration::from_millis(stale_ms),
        update_on_error_interval: Duration::from_millis(error_ms),
        idle_timeout: Duration::from_secs(idle_secs),
    }
}

async fn write_test_index(bkt: &BucketClient, user: &str, blocks: Vec<Block>, updated_at: i64) {
    let idx = Index {
        version: INDEX_VERSION_1,
        blocks: Blocks(blocks),
        block_deletion_marks: BlockDeletionMarks::default(),
        updated_at,
    };
    write_index(bkt, user, &idx).await.expect("write index");
}

fn test_index_block(n: u64) -> Block {
    Block {
        id: id(n),
        min_time: (n as i64 - 1) * 10,
        max_time: n as i64 * 10,
        ..Default::default()
    }
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_GetIndex_ShouldLazyLoadBucketIndex
#[tokio::test]
async fn test_loader_get_index_should_lazy_load_bucket_index() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    let idx = Index {
        version: INDEX_VERSION_1,
        blocks: Blocks(vec![test_index_block(1)]),
        block_deletion_marks: BlockDeletionMarks::default(),
        updated_at: 1000,
    };
    write_index(&bkt, "user-1", &idx).await.expect("write");

    let loader = Loader::new(loader_config(), &bkt, Some(&reg)).expect("loader");
    loader.start();

    assert_metric(&reg, "cortex_bucket_index_loads_total", 0.0);
    assert_metric(&reg, "cortex_bucket_index_load_failures_total", 0.0);
    assert_metric(&reg, "cortex_bucket_index_loaded", 0.0);

    for _ in 0..10 {
        assert_eq!(idx, loader.get_index("user-1").await.expect("get"));
    }

    assert_metric(&reg, "cortex_bucket_index_loads_total", 1.0);
    assert_metric(&reg, "cortex_bucket_index_load_failures_total", 0.0);
    assert_metric(&reg, "cortex_bucket_index_loaded", 1.0);
    assert_eq!(
        1,
        histogram_sample_count(&reg, "cortex_bucket_index_load_duration_seconds")
    );
    loader.stop().await;
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_GetIndex_ShouldCacheError
#[tokio::test]
async fn test_loader_get_index_should_cache_error() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    bkt.for_user("user-1")
        .upload("bucket-index.json.gz", "invalid!}")
        .await
        .expect("upload");

    let loader = Loader::new(loader_config(), &bkt, Some(&reg)).expect("loader");
    loader.start();
    for _ in 0..10 {
        assert!(matches!(
            loader.get_index("user-1").await,
            Err(BucketIndexError::IndexCorrupted(_))
        ));
    }
    assert_metric(&reg, "cortex_bucket_index_loads_total", 1.0);
    assert_metric(&reg, "cortex_bucket_index_load_failures_total", 1.0);
    assert_metric(&reg, "cortex_bucket_index_loaded", 0.0);
    loader.stop().await;
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_GetIndex_ShouldCacheIndexNotFoundError
#[tokio::test]
async fn test_loader_get_index_should_cache_index_not_found_error() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    let loader = Loader::new(loader_config(), &bkt, Some(&reg)).expect("loader");
    loader.start();
    for _ in 0..10 {
        assert!(matches!(
            loader.get_index("user-1").await,
            Err(BucketIndexError::IndexNotFound)
        ));
    }
    assert_metric(&reg, "cortex_bucket_index_loads_total", 1.0);
    assert_metric(&reg, "cortex_bucket_index_load_failures_total", 0.0);
    assert_metric(&reg, "cortex_bucket_index_loaded", 0.0);
    loader.stop().await;
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_GetIndex_ShouldNotCacheContextCanceled
#[tokio::test]
async fn test_loader_get_index_should_not_cache_context_canceled() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    let inner: Arc<dyn BucketIndexStore> = Arc::new(bkt);
    let store = Arc::new(FailingDownloadStore {
        inner: Arc::clone(&inner),
        err: BucketIndexError::ContextCanceled,
    });
    let loader = Loader::new(
        loader_config(),
        store as Arc<dyn BucketIndexStore>,
        Some(&reg),
    )
    .expect("loader");
    loader.start();
    for _ in 0..10 {
        assert!(matches!(
            loader.get_index("user-1").await,
            Err(BucketIndexError::ContextCanceled)
        ));
    }
    assert_metric(&reg, "cortex_bucket_index_loads_total", 10.0);
    assert_metric(&reg, "cortex_bucket_index_load_failures_total", 10.0);
    assert_metric(&reg, "cortex_bucket_index_loaded", 0.0);
    loader.stop().await;
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_ShouldUpdateIndexInBackgroundOnPreviousLoadSuccess
#[tokio::test]
async fn test_loader_should_update_index_in_background_on_previous_load_success() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    write_test_index(&bkt, "user-1", vec![test_index_block(1)], 1).await;
    let loader = Loader::new(loader_cfg(20, 3_600_000, 3600), &bkt, Some(&reg)).expect("loader");
    loader.start();

    let first = loader.get_index("user-1").await.expect("get");
    assert_eq!(1, first.blocks.len());

    write_test_index(
        &bkt,
        "user-1",
        vec![test_index_block(1), test_index_block(2)],
        2,
    )
    .await;
    let loader_ref = &loader;
    poll_until(|| async {
        loader_ref
            .get_index("user-1")
            .await
            .map(|idx| idx.blocks.len() == 2)
            .unwrap_or(false)
    })
    .await;
    let actual = loader.get_index("user-1").await.expect("get");
    assert_eq!(2, actual.blocks.len());
    assert_metric(&reg, "cortex_bucket_index_load_failures_total", 0.0);
    assert_metric(&reg, "cortex_bucket_index_loaded", 1.0);
    loader.stop().await;
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_ShouldUpdateIndexInBackgroundOnPreviousLoadFailure
#[tokio::test]
async fn test_loader_should_update_index_in_background_on_previous_load_failure() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    bkt.for_user("user-1")
        .upload("bucket-index.json.gz", "invalid!}")
        .await
        .expect("upload");
    let loader = Loader::new(loader_cfg(3_600_000, 20, 3600), &bkt, Some(&reg)).expect("loader");
    loader.start();
    assert!(loader.get_index("user-1").await.is_err());

    write_test_index(&bkt, "user-1", vec![test_index_block(1)], 1).await;
    poll_until(|| async { loader.get_index("user-1").await.is_ok() }).await;
    let actual = loader.get_index("user-1").await.expect("get");
    assert_eq!(1, actual.blocks.len());
    assert_metric(&reg, "cortex_bucket_index_loaded", 1.0);
    loader.stop().await;
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_ShouldUpdateIndexInBackgroundOnPreviousIndexNotFound
#[tokio::test]
async fn test_loader_should_update_index_in_background_on_previous_index_not_found() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    let loader = Loader::new(loader_cfg(20, 3_600_000, 3600), &bkt, Some(&reg)).expect("loader");
    loader.start();
    assert!(matches!(
        loader.get_index("user-1").await,
        Err(BucketIndexError::IndexNotFound)
    ));

    write_test_index(&bkt, "user-1", vec![test_index_block(1)], 1).await;
    poll_until(|| async { loader.get_index("user-1").await.is_ok() }).await;
    let actual = loader.get_index("user-1").await.expect("get");
    assert_eq!(1, actual.blocks.len());
    assert_metric(&reg, "cortex_bucket_index_loaded", 1.0);
    loader.stop().await;
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_ShouldNotCacheCriticalErrorOnBackgroundUpdates
#[tokio::test]
async fn test_loader_should_not_cache_critical_error_on_background_updates() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    write_test_index(&bkt, "user-1", vec![test_index_block(1)], 1).await;
    let loader = Loader::new(loader_cfg(20, 20, 3600), &bkt, Some(&reg)).expect("loader");
    loader.start();
    let idx = loader.get_index("user-1").await.expect("get");
    assert_eq!(1, idx.blocks.len());

    bkt.for_user("user-1")
        .upload("bucket-index.json.gz", "invalid!}")
        .await
        .expect("upload");

    let reg_ref = &reg;
    poll_until(|| async {
        metric_family_value(reg_ref, "cortex_bucket_index_load_failures_total")
            .is_some_and(|v| v > 0.0)
    })
    .await;

    let actual = loader.get_index("user-1").await.expect("get");
    assert_eq!(idx, actual);
    assert_metric(&reg, "cortex_bucket_index_loaded", 1.0);
    loader.stop().await;
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_ShouldCacheIndexNotFoundOnBackgroundUpdates
#[tokio::test]
async fn test_loader_should_cache_index_not_found_on_background_updates() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    write_test_index(&bkt, "user-1", vec![test_index_block(1)], 1).await;
    let loader = Loader::new(loader_cfg(20, 3_600_000, 3600), &bkt, Some(&reg)).expect("loader");
    loader.start();
    assert!(loader.get_index("user-1").await.is_ok());
    delete_index(&bkt, "user-1").await.expect("delete");

    poll_until(|| async { metric_family_value(&reg, "cortex_bucket_index_loaded") == Some(0.0) })
        .await;
    let loads_before = loader.metrics().loads.get();
    assert!(matches!(
        loader.get_index("user-1").await,
        Err(BucketIndexError::IndexNotFound)
    ));
    assert_eq!(loads_before, loader.metrics().loads.get());
    loader.stop().await;
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_ShouldOffloadIndexIfNotFoundDuringBackgroundUpdates
#[tokio::test]
async fn test_loader_should_offload_index_if_not_found_during_background_updates() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    write_test_index(&bkt, "user-1", vec![test_index_block(1)], 1).await;
    let loader = Loader::new(loader_cfg(20, 3_600_000, 3600), &bkt, Some(&reg)).expect("loader");
    loader.start();
    assert!(loader.get_index("user-1").await.is_ok());
    delete_index(&bkt, "user-1").await.expect("delete");

    poll_until(|| async { metric_family_value(&reg, "cortex_bucket_index_loaded") == Some(0.0) })
        .await;
    assert!(matches!(
        loader.get_index("user-1").await,
        Err(BucketIndexError::IndexNotFound)
    ));
    assert_metric(&reg, "cortex_bucket_index_loaded", 0.0);
    loader.stop().await;
}

// Upstream: pkg/storage/tsdb/bucketindex/loader_test.go::TestLoader_ShouldOffloadIndexIfIdleTimeoutIsReachedDuringBackgroundUpdates
#[tokio::test]
async fn test_loader_should_offload_index_if_idle_timeout_is_reached_during_background_updates() {
    let (bkt, _dir) = fs_bucket();
    let reg = Registry::new();
    write_test_index(&bkt, "user-1", vec![test_index_block(1)], 1).await;
    let loader = Loader::new(
        LoaderConfig {
            idle_timeout: Duration::ZERO,
            ..loader_cfg(3_600_000, 3_600_000, 3600)
        },
        &bkt,
        Some(&reg),
    )
    .expect("loader");
    loader.start();
    assert!(loader.get_index("user-1").await.is_ok());
    poll_until(|| async { metric_family_value(&reg, "cortex_bucket_index_loaded") == Some(0.0) })
        .await;
    assert_metric(&reg, "cortex_bucket_index_loads_total", 1.0);

    assert!(loader.get_index("user-1").await.is_ok());
    assert_metric(&reg, "cortex_bucket_index_loads_total", 2.0);
    loader.stop().await;
}

async fn get_block_uploaded_at(bkt: &BucketClient, user_id: &str, block_id: Ulid) -> i64 {
    bkt.for_user(user_id)
        .attributes(&format!("{block_id}/{META_FILENAME}"))
        .await
        .expect("attrs")
        .last_modified_unix_secs
}

async fn assert_bucket_index_equal(
    idx: &Index,
    bkt: &BucketClient,
    user_id: &str,
    expected_blocks: &[BlockMeta],
    expected_marks: &[DeletionMark],
) {
    assert_eq!(INDEX_VERSION_2, idx.version);
    assert_updated_now(idx.updated_at);

    let mut expected_entries = Vec::new();
    for b in expected_blocks {
        expected_entries.push(Block {
            id: b.ulid,
            min_time: b.min_time,
            max_time: b.max_time,
            uploaded_at: get_block_uploaded_at(bkt, user_id, b.ulid).await,
            compactor_shard_id: b
                .thanos
                .labels
                .get(COMPACTOR_SHARD_ID_EXTERNAL_LABEL)
                .cloned()
                .unwrap_or_default(),
            source: "test".into(),
            compaction_level: 1,
            out_of_order: false,
            labels: b.thanos.labels.clone(),
            ..Default::default()
        });
    }
    let mut actual_entries = idx.blocks.0.clone();
    actual_entries.sort_by_key(|b| b.id);
    expected_entries.sort_by_key(|b| b.id);
    assert_eq!(expected_entries, actual_entries);

    let mut expected_marks_entries: Vec<BlockDeletionMark> = expected_marks
        .iter()
        .map(|m| BlockDeletionMark {
            id: m.id,
            deletion_time: m.deletion_time,
        })
        .collect();
    let mut actual_marks = idx.block_deletion_marks.0.clone();
    actual_marks.sort_by_key(|m| m.id);
    expected_marks_entries.sort_by_key(|m| m.id);
    assert_eq!(expected_marks_entries, actual_marks);
}

// Upstream: pkg/storage/tsdb/bucketindex/updater_test.go::TestUpdater_UpdateIndex
#[tokio::test]
async fn test_updater_update_index() {
    let (bkt, _dir) = fs_bucket();
    let block1 = block(&bkt, 10, 20).await;
    mock_no_compact_mark(&bkt, USER, &block1)
        .await
        .expect("no compact");
    let block2 = block_labels(
        &bkt,
        20,
        30,
        &[(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, "1_of_5")],
    )
    .await;
    let block2_mark = deletion_mark(&bkt, &block2).await;

    let updater = Updater::for_bucket(&bkt, USER, 16, 16);
    let (returned, _) = updater.update_index(None).await.expect("update");
    assert_bucket_index_equal(
        &returned,
        &bkt,
        USER,
        &[block1.clone(), block2.clone()],
        std::slice::from_ref(&block2_mark),
    )
    .await;

    let block3 = block_labels(&bkt, 30, 40, &[("aaa", "bbb")]).await;
    let block4 = block_labels(
        &bkt,
        40,
        50,
        &[(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, "2_of_5")],
    )
    .await;
    let block4_mark = deletion_mark(&bkt, &block4).await;

    let (returned, _) = updater.update_index(Some(&returned)).await.expect("update");
    assert_bucket_index_equal(
        &returned,
        &bkt,
        USER,
        &[
            block1.clone(),
            block2.clone(),
            block3.clone(),
            block4.clone(),
        ],
        &[block2_mark.clone(), block4_mark.clone()],
    )
    .await;

    // Hard delete a block and update the index. block2 has a marker, so delete both objects.
    bkt.for_user(USER)
        .delete(&format!("{}/meta.json", block2.ulid))
        .await
        .expect("delete meta");
    bkt.for_user(USER)
        .delete(&format!("{}/index", block2.ulid))
        .await
        .expect("delete index");
    bkt.for_user(USER)
        .delete(&format!("{}/deletion-mark.json", block2.ulid))
        .await
        .expect("delete marker");
    bkt.for_user(USER)
        .delete(&mimir_storage::tsdb_blocks::bucketindex::deletion_mark_filepath(block2.ulid))
        .await
        .expect("delete global marker");

    let (returned, _) = updater.update_index(Some(&returned)).await.expect("update");
    assert_bucket_index_equal(
        &returned,
        &bkt,
        USER,
        &[block1, block3, block4],
        &[block4_mark],
    )
    .await;
}

// Upstream: pkg/storage/tsdb/bucketindex/updater_test.go::TestUpdater_UpdateIndex_ShouldSkipPartialBlocks
#[tokio::test]
async fn test_updater_update_index_should_skip_partial_blocks() {
    let (bkt, _dir) = fs_bucket();
    let block1 = block_labels(&bkt, 10, 20, &[("hello", "world")]).await;
    let block2 = block_labels(
        &bkt,
        20,
        30,
        &[(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, "3_of_10")],
    )
    .await;
    let block3 = block(&bkt, 30, 40).await;
    let block2_mark = deletion_mark(&bkt, &block2).await;
    mock_no_compact_mark(&bkt, USER, &block3)
        .await
        .expect("no compact");

    bkt.for_user(USER)
        .delete(&format!("{}/{META_FILENAME}", block3.ulid))
        .await
        .expect("delete meta");

    let updater = Updater::for_bucket(&bkt, USER, 16, 16);
    let (idx, partials) = updater.update_index(None).await.expect("update");
    assert_bucket_index_equal(&idx, &bkt, USER, &[block1, block2], &[block2_mark]).await;
    assert_eq!(1, partials.len());
    assert!(partials
        .get(&block3.ulid)
        .is_some_and(BucketIndexError::is_block_meta_not_found));
}

// Upstream: pkg/storage/tsdb/bucketindex/updater_test.go::TestUpdater_UpdateIndex_ShouldSkipBlocksWithCorruptedMeta
#[tokio::test]
async fn test_updater_update_index_should_skip_blocks_with_corrupted_meta() {
    let (bkt, _dir) = fs_bucket();
    let block1 = block(&bkt, 10, 20).await;
    let block2 = block_labels(
        &bkt,
        20,
        30,
        &[(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, "55_of_64")],
    )
    .await;
    let block3 = block(&bkt, 30, 40).await;
    let block2_mark = deletion_mark(&bkt, &block2).await;

    bkt.for_user(USER)
        .upload(&format!("{}/{META_FILENAME}", block3.ulid), "invalid!}")
        .await
        .expect("upload");

    let updater = Updater::for_bucket(&bkt, USER, 16, 16);
    let (idx, partials) = updater.update_index(None).await.expect("update");
    assert_bucket_index_equal(&idx, &bkt, USER, &[block1, block2], &[block2_mark]).await;
    assert_eq!(1, partials.len());
    assert!(partials
        .get(&block3.ulid)
        .is_some_and(BucketIndexError::is_block_meta_corrupted));
}

// Upstream: pkg/storage/tsdb/bucketindex/updater_test.go::TestUpdater_UpdateIndex_ShouldSkipCorruptedDeletionMarks
#[tokio::test]
async fn test_updater_update_index_should_skip_corrupted_deletion_marks() {
    let (bkt, _dir) = fs_bucket();
    let block1 = block(&bkt, 10, 20).await;
    let block2 = block(&bkt, 20, 30).await;
    let block3 = block_labels(
        &bkt,
        30,
        40,
        &[(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, "2_of_7")],
    )
    .await;
    let block2_mark = deletion_mark(&bkt, &block2).await;

    bkt.for_user(USER)
        .upload(
            &format!("{}/deletion-mark.json", block2_mark.id),
            "invalid!}",
        )
        .await
        .expect("upload");

    let updater = Updater::for_bucket(&bkt, USER, 16, 16);
    let (idx, partials) = updater.update_index(None).await.expect("update");
    assert_bucket_index_equal(&idx, &bkt, USER, &[block1, block2, block3], &[]).await;
    assert!(partials.is_empty());
}

// Upstream: pkg/storage/tsdb/bucketindex/updater_test.go::TestUpdater_UpdateIndex_NoTenantInTheBucket
#[tokio::test]
async fn test_updater_update_index_no_tenant_in_the_bucket() {
    let (bkt, _dir) = fs_bucket();
    for old in [None, Some(Index::default())] {
        let updater = Updater::for_bucket(&bkt, USER, 16, 16);
        let (idx, partials) = updater.update_index(old.as_ref()).await.expect("update");
        assert_eq!(INDEX_VERSION_2, idx.version);
        assert_updated_now(idx.updated_at);
        assert!(idx.blocks.is_empty());
        assert!(idx.block_deletion_marks.is_empty());
        assert!(partials.is_empty());
    }
}

// Upstream: pkg/storage/tsdb/bucketindex/updater_test.go::TestUpdater_UpdateIndexFromVersion1ToVersion2
#[tokio::test]
async fn test_updater_update_index_from_version1_to_version2() {
    let (bkt, _dir) = fs_bucket();
    let block1 = block_labels(
        &bkt,
        10,
        20,
        &[(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, "1_of_4")],
    )
    .await;
    let block2 = block_labels(
        &bkt,
        20,
        30,
        &[(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, "3_of_4")],
    )
    .await;

    let updater = Updater::for_bucket(&bkt, USER, 16, 16);
    let (mut returned, _) = updater.update_index(None).await.expect("update");
    assert_bucket_index_equal(
        &returned,
        &bkt,
        USER,
        &[block1.clone(), block2.clone()],
        &[],
    )
    .await;

    for b in returned.blocks.0.iter_mut() {
        b.compactor_shard_id.clear();
        b.labels.remove(COMPACTOR_SHARD_ID_EXTERNAL_LABEL);
    }
    let (mut returned, _) = updater.update_index(Some(&returned)).await.expect("update");
    for b in &returned.blocks.0 {
        assert!(b.compactor_shard_id.is_empty());
        assert!(!b.labels.contains_key(COMPACTOR_SHARD_ID_EXTERNAL_LABEL));
    }

    returned.version = INDEX_VERSION_1;
    let (returned, _) = updater.update_index(Some(&returned)).await.expect("update");
    assert_bucket_index_equal(&returned, &bkt, USER, &[block1, block2], &[]).await;
}
