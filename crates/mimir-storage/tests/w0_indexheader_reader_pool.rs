//! Upstream tests for index-header reader pool.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/reader_pool_test.go.

#[path = "w0_indexheader_support/mod.rs"]
mod w0_indexheader_support;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_storage::bucket::BucketClient;
use mimir_storage::indexheader::lazy_binary_reader::ReaderFactory;
use mimir_storage::indexheader::reader_pool::{
    ReaderHandle, ReaderPool, ReaderPoolMetrics, ReaderPoolRequest,
};
use mimir_storage::indexheader::{
    Config, LazyBinaryReader, LazyLoadingGate, Reader, StreamBinaryReader,
    StreamBinaryReaderMetrics, BINARY_FORMAT_V1,
};
use mimir_tsdb::labels::Labels;
use w0_indexheader_support::{bucket_with_index, create_block, local_block_dir, TestBlock};

fn factory_for(block: &TestBlock, bucket: &BucketClient, config: Config) -> Arc<dyn ReaderFactory> {
    let id = block.id;
    let root = block.root.clone();
    let bucket = bucket.clone();
    Arc::new(move || {
        let bucket = bucket.clone();
        let root = root.clone();
        let config = config.clone();
        async move {
            let reader = StreamBinaryReader::new(
                id,
                Arc::new(bucket),
                root,
                config,
                3,
                Arc::new(StreamBinaryReaderMetrics::new(None)),
            )
            .await?;
            Ok(Arc::new(reader) as Arc<dyn Reader>)
        }
    })
}

async fn request_for(
    block: &TestBlock,
    bucket: &BucketClient,
    config: Config,
) -> ReaderPoolRequest {
    ReaderPoolRequest::new(
        config.clone(),
        block.id,
        factory_for(block, bucket, config),
        Some(block.root.clone()),
        Some(Arc::new(bucket.clone())),
    )
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/reader_pool_test.go::TestReaderPool_NewBinaryReader
async fn test_reader_pool_new_binary_reader() {
    let dir = tempfile::tempdir().unwrap();
    let block = create_block(
        dir.path(),
        &[
            Labels::from_pairs([("a", "1")]),
            Labels::from_pairs([("a", "2")]),
            Labels::from_pairs([("a", "3")]),
        ],
    );
    let bucket = bucket_with_index(&block).await;

    for (lazy_enabled, idle_timeout, expected_after) in [
        (false, Duration::ZERO, 0),
        (true, Duration::ZERO, 1),
        (true, Duration::from_secs(60), 1),
    ] {
        let config = Config {
            version: BINARY_FORMAT_V1,
            lazy_loading_enabled: lazy_enabled,
            lazy_loading_idle_timeout: idle_timeout,
            ..Config::default()
        };
        let metrics = Arc::new(ReaderPoolMetrics::new(None));
        let pool = ReaderPool::new(&config, LazyLoadingGate::noop(), Arc::clone(&metrics));
        let reader = pool
            .new_binary_reader(request_for(&block, &bucket, config.clone()).await)
            .await
            .unwrap();
        assert_eq!(0, metrics.lazy_reader.load_count.get());
        assert_eq!(vec!["a".to_string()], reader.label_names().await.unwrap());
        assert_eq!(expected_after, metrics.lazy_reader.load_count.get());
        reader.close().await.unwrap();
    }
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/reader_pool_test.go::TestReaderPool_ShouldCloseIdleLazyReaders
async fn test_reader_pool_should_close_idle_lazy_readers() {
    let dir = tempfile::tempdir().unwrap();
    let block = create_block(
        dir.path(),
        &[
            Labels::from_pairs([("a", "1")]),
            Labels::from_pairs([("a", "2")]),
            Labels::from_pairs([("a", "3")]),
        ],
    );
    let bucket = bucket_with_index(&block).await;
    let config = Config {
        version: BINARY_FORMAT_V1,
        lazy_loading_enabled: true,
        lazy_loading_idle_timeout: Duration::from_secs(1),
        ..Config::default()
    };
    let metrics = Arc::new(ReaderPoolMetrics::new(None));
    let pool = ReaderPool::new_reader_pool(&config, LazyLoadingGate::noop(), Arc::clone(&metrics));

    let reader = pool
        .new_binary_reader(request_for(&block, &bucket, config.clone()).await)
        .await
        .unwrap();
    assert_eq!(vec!["a".to_string()], reader.label_names().await.unwrap());
    assert_eq!(1, metrics.lazy_reader.load_count.get());
    assert_eq!(0, metrics.lazy_reader.unload_count.get());

    tokio::time::sleep(Duration::from_secs(2)).await;
    pool.unload_idle_readers().await.unwrap();

    let lazy = reader.as_lazy().unwrap();
    assert!(pool.is_tracking(lazy));
    assert_eq!(1, metrics.lazy_reader.load_count.get());
    assert_eq!(1, metrics.lazy_reader.unload_count.get());

    assert_eq!(vec!["a".to_string()], reader.label_names().await.unwrap());
    assert!(pool.is_tracking(lazy));
    assert_eq!(2, metrics.lazy_reader.load_count.get());
    assert_eq!(1, metrics.lazy_reader.unload_count.get());

    reader.close().await.unwrap();
    assert!(!pool.is_tracking(lazy));
    assert_eq!(2, metrics.lazy_reader.load_count.get());
    assert_eq!(2, metrics.lazy_reader.unload_count.get());
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/reader_pool_test.go::TestReaderPool_OnDiskVersionMetric
async fn test_reader_pool_on_disk_version_metric() {
    let dir = tempfile::tempdir().unwrap();
    let block = create_block(
        dir.path(),
        &[
            Labels::from_pairs([("a", "1")]),
            Labels::from_pairs([("a", "2")]),
            Labels::from_pairs([("a", "3")]),
        ],
    );
    let bucket = bucket_with_index(&block).await;
    let block_dir = local_block_dir(&block);

    for lazy_enabled in [false, true] {
        let config = Config {
            version: BINARY_FORMAT_V1,
            lazy_loading_enabled: lazy_enabled,
            ..Config::default()
        };
        let metrics = Arc::new(ReaderPoolMetrics::new(None));
        let pool =
            ReaderPool::new_reader_pool(&config, LazyLoadingGate::noop(), Arc::clone(&metrics));
        let reader = pool
            .new_binary_reader(request_for(&block, &bucket, config).await)
            .await
            .unwrap();
        assert_eq!(1, metrics.on_disk_version.get(1));
        reader.close().await.unwrap();
        assert_eq!(1, metrics.on_disk_version.get(1));
        pool.record_on_disk_index_header_removal(&block_dir);
        assert_eq!(0, metrics.on_disk_version.get(1));
    }
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/reader_pool_test.go::TestReaderPool_OnDiskVersionMetricIdleUnload
async fn test_reader_pool_on_disk_version_metric_idle_unload() {
    let dir = tempfile::tempdir().unwrap();
    let block = create_block(
        dir.path(),
        &[
            Labels::from_pairs([("a", "1")]),
            Labels::from_pairs([("a", "2")]),
            Labels::from_pairs([("a", "3")]),
        ],
    );
    let bucket = bucket_with_index(&block).await;
    let block_dir = local_block_dir(&block);
    let config = Config {
        version: BINARY_FORMAT_V1,
        lazy_loading_enabled: true,
        lazy_loading_idle_timeout: Duration::from_secs(1),
        ..Config::default()
    };
    let metrics = Arc::new(ReaderPoolMetrics::new(None));
    let pool = ReaderPool::new_reader_pool(&config, LazyLoadingGate::noop(), Arc::clone(&metrics));
    let reader = pool
        .new_binary_reader(request_for(&block, &bucket, config).await)
        .await
        .unwrap();
    assert_eq!(1, metrics.on_disk_version.get(1));

    assert_eq!(vec!["a".to_string()], reader.label_names().await.unwrap());
    let lazy = reader.as_lazy().unwrap();
    lazy.set_used_at_for_test(now_nanos() - 2_000_000_000);
    pool.unload_idle_readers().await.unwrap();
    assert_eq!(1, metrics.on_disk_version.get(1));

    assert_eq!(vec!["a".to_string()], reader.label_names().await.unwrap());
    assert_eq!(1, metrics.on_disk_version.get(1));
    reader.close().await.unwrap();
    assert_eq!(1, metrics.on_disk_version.get(1));

    pool.record_on_disk_index_header_removal(&block_dir);
    assert_eq!(0, metrics.on_disk_version.get(1));
}

#[test]
// Upstream: pkg/storage/indexheader/reader_pool_test.go::TestReaderPool_LoadedBlocks
fn test_reader_pool_loaded_blocks() {
    let used_at = now_nanos();
    let id = ulid::Ulid::new();
    let lazy = LazyBinaryReader::new_for_test(id, used_at);
    let config = Config {
        lazy_loading_enabled: true,
        ..Config::default()
    };
    let metrics = Arc::new(ReaderPoolMetrics::new(None));
    let pool = ReaderPool::new_reader_pool(&config, LazyLoadingGate::noop(), metrics);
    pool.track_for_test(&lazy);
    assert_eq!(vec![id], pool.loaded_blocks());
}

fn now_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

#[allow(dead_code)]
fn _assert_reader_handle(reader: ReaderHandle) -> Arc<dyn Reader> {
    reader.into_reader()
}
