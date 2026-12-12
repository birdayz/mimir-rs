//! Upstream tests for lazy index-header reader.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/lazy_binary_reader_test.go.

#[path = "w0_indexheader_support/mod.rs"]
mod w0_indexheader_support;

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use mimir_storage::bucket::BucketClient;
use mimir_storage::indexheader::index::PostingListOffset;
use mimir_storage::indexheader::lazy_binary_reader::{
    new_shared_reader, LazyBinaryReader, LazyBinaryReaderMetrics, LazyLoadingGate, ReaderFactory,
    UNLOADING_BIT,
};
use mimir_storage::indexheader::{
    ensure_index_header_on_disk, index_header_path, Config, IndexHeaderError, LabelFilter, Range,
    Reader, SymbolsReader, BINARY_FORMAT_V1,
};
use mimir_tsdb::labels::Labels;
use w0_indexheader_support::{
    bucket_with_index, create_block, header_path, local_block_dir, v1_config, v2_config, TestBlock,
};

struct TestReader {
    index_version: i32,
    on_close: Option<Arc<dyn Fn() -> Result<(), IndexHeaderError> + Send + Sync>>,
    closed: AtomicBool,
}

impl TestReader {
    fn new(index_version: i32) -> Self {
        Self {
            index_version,
            on_close: None,
            closed: AtomicBool::new(false),
        }
    }

    fn with_close(
        mut self,
        f: impl Fn() -> Result<(), IndexHeaderError> + Send + Sync + 'static,
    ) -> Self {
        self.on_close = Some(Arc::new(f));
        self
    }
}

#[async_trait]
impl Reader for TestReader {
    async fn close(&self) -> Result<(), IndexHeaderError> {
        self.closed.store(true, Ordering::SeqCst);
        match &self.on_close {
            Some(f) => f(),
            None => Ok(()),
        }
    }

    async fn index_version(&self) -> Result<i32, IndexHeaderError> {
        Ok(self.index_version)
    }

    async fn postings_offset(&self, _: &str, _: &str) -> Result<Range, IndexHeaderError> {
        Err(IndexHeaderError::NotFoundRange)
    }

    async fn lookup_symbol(&self, _: u32) -> Result<String, IndexHeaderError> {
        Err(IndexHeaderError::SymbolNotFound)
    }

    async fn symbols_reader(&self) -> Result<Arc<dyn SymbolsReader>, IndexHeaderError> {
        Err(IndexHeaderError::Other("not implemented".into()))
    }

    async fn label_values_offsets(
        &self,
        _: &str,
        _: &str,
        _: Option<Arc<dyn LabelFilter>>,
    ) -> Result<Vec<PostingListOffset>, IndexHeaderError> {
        Ok(Vec::new())
    }

    async fn label_names(&self) -> Result<Vec<String>, IndexHeaderError> {
        Ok(vec!["a".to_string()])
    }
}

fn lazy_factory(reader: Arc<dyn Reader>) -> Arc<dyn ReaderFactory> {
    Arc::new(move || {
        let reader = Arc::clone(&reader);
        Box::pin(async move { Ok(reader) })
    })
}

fn failing_factory(err: IndexHeaderError) -> Arc<dyn ReaderFactory> {
    Arc::new(move || {
        let err = err.clone();
        Box::pin(async move { Err(err) })
    })
}

async fn mock_lazy_reader() -> Arc<LazyBinaryReader> {
    let reader: Arc<dyn Reader> = Arc::new(TestReader::new(2));
    LazyBinaryReader::new_with_prepare(
        v1_config(),
        lazy_factory(reader),
        "",
        ulid::Ulid::new(),
        Arc::new(LazyBinaryReaderMetrics::new(None)),
        None,
        LazyLoadingGate::noop(),
        None,
    )
    .await
    .unwrap()
}

async fn lazy_with_real_block(block: &TestBlock, bucket: &BucketClient) -> Arc<LazyBinaryReader> {
    let id = block.id;
    let dir = block.root.clone();
    let factory_bucket = bucket.clone();
    let factory = move || {
        let dir = dir.clone();
        let bucket = factory_bucket.clone();
        async move {
            let reader = mimir_storage::indexheader::StreamBinaryReader::new(
                id,
                Arc::new(bucket),
                dir.parent().unwrap(),
                v1_config(),
                3,
                Arc::new(mimir_storage::indexheader::StreamBinaryReaderMetrics::new(
                    None,
                )),
            )
            .await?;
            Ok(Arc::new(reader) as Arc<dyn Reader>)
        }
    };
    LazyBinaryReader::new(
        v1_config(),
        Arc::new(factory),
        Some(Arc::new(bucket.clone())),
        Some(block.root.clone()),
        block.id,
        Arc::new(LazyBinaryReaderMetrics::new(None)),
        None,
        LazyLoadingGate::noop(),
    )
    .await
    .unwrap()
}

fn now_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestNewLazyBinaryReader_ShouldFailIfUnableToBuildIndexHeader
async fn test_new_lazy_binary_reader_should_fail_if_unable_to_build_index_header() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_filesystem(dir.path().join("missing-bkt")).unwrap();
    let result = LazyBinaryReader::new(
        v1_config(),
        lazy_factory(Arc::new(TestReader::new(2))),
        Some(Arc::new(bucket)),
        Some(dir.path().to_path_buf()),
        ulid::Ulid::new(),
        Arc::new(LazyBinaryReaderMetrics::new(None)),
        None,
        LazyLoadingGate::noop(),
    )
    .await;
    assert!(result.is_err());
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestNewLazyBinaryReader_ShouldBuildIndexHeaderFromBucket
async fn test_new_lazy_binary_reader_should_build_index_header_from_bucket() {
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
    let reader = lazy_with_real_block(&block, &bucket).await;
    assert_eq!(0, reader.metrics().load_count.get());
    assert_eq!(0, reader.metrics().unload_count.get());

    assert_eq!(2, reader.index_version().await.unwrap());
    assert_eq!(1, reader.metrics().load_count.get());
    assert_eq!(0, reader.metrics().unload_count.get());
    assert_eq!(vec!["a".to_string()], reader.label_names().await.unwrap());
    assert_eq!(1, reader.metrics().load_count.get());
    reader.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestNewLazyStreamBinaryReader_UsesSparseHeaderFromObjectStore
async fn test_new_lazy_stream_binary_reader_uses_sparse_header_from_object_store() {
    let dir = tempfile::tempdir().unwrap();
    let block = create_block(
        dir.path(),
        &[
            Labels::from_pairs([("a", "1")]),
            Labels::from_pairs([("a", "2")]),
            Labels::from_pairs([("b", "3")]),
        ],
    );
    let bucket = bucket_with_index(&block).await;
    let reader = mimir_storage::indexheader::StreamBinaryReader::new(
        block.id,
        Arc::new(bucket.clone()),
        &block.root,
        v1_config(),
        32,
        Arc::new(mimir_storage::indexheader::StreamBinaryReaderMetrics::new(
            None,
        )),
    )
    .await
    .unwrap();
    reader.close().await.unwrap();

    let sparse_path =
        local_block_dir(&block).join(mimir_storage::indexheader::SPARSE_INDEX_HEADER_FILENAME);
    let original = std::fs::read(&sparse_path).unwrap();
    std::fs::remove_file(&sparse_path).unwrap();
    std::fs::remove_dir_all(local_block_dir(&block)).unwrap();
    bucket
        .upload(
            &format!(
                "{}/{}",
                block.id,
                mimir_storage::indexheader::SPARSE_INDEX_HEADER_FILENAME
            ),
            original.clone(),
        )
        .await
        .unwrap();

    let reader = LazyBinaryReader::new(
        v1_config(),
        Arc::new({
            let bucket = bucket.clone();
            let id = block.id;
            let dir = block.root.clone();
            move || {
                let bucket = bucket.clone();
                let dir = dir.clone();
                async move {
                    Ok(Arc::new(
                        mimir_storage::indexheader::StreamBinaryReader::new(
                            id,
                            Arc::new(bucket),
                            &dir,
                            v1_config(),
                            32,
                            Arc::new(mimir_storage::indexheader::StreamBinaryReaderMetrics::new(
                                None,
                            )),
                        )
                        .await?,
                    ) as Arc<dyn Reader>)
                }
            }
        }),
        Some(Arc::new(bucket.clone())),
        Some(block.root.clone()),
        block.id,
        Arc::new(LazyBinaryReaderMetrics::new(None)),
        None,
        LazyLoadingGate::noop(),
    )
    .await
    .unwrap();
    let downloaded = std::fs::read(
        local_block_dir(&block).join(mimir_storage::indexheader::SPARSE_INDEX_HEADER_FILENAME),
    )
    .unwrap();
    assert_eq!(original, downloaded);
    let names = reader.label_names().await.unwrap();
    assert_eq!(vec!["a".to_string(), "b".to_string()], names);
    reader.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestNewLazyBinaryReader_ShouldRebuildCorruptedIndexHeader
async fn test_new_lazy_binary_reader_should_rebuild_corrupted_index_header() {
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
    std::fs::create_dir_all(local_block_dir(&block)).unwrap();
    std::fs::write(header_path(&block, BINARY_FORMAT_V1), b"xxx").unwrap();
    let reader = lazy_with_real_block(&block, &bucket).await;
    assert_eq!(vec!["a".to_string()], reader.label_names().await.unwrap());
    assert_eq!(1, reader.metrics().load_count.get());
    assert_eq!(0, reader.metrics().load_failed_count.get());
    reader.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestEnsureIndexHeaderOnDisk
async fn test_ensure_index_header_on_disk() {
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

    for (write_v2, version) in [(false, 1), (true, 2)] {
        let block_dir = local_block_dir(&block);
        let _ = std::fs::remove_dir_all(&block_dir);
        std::fs::create_dir_all(&block_dir).unwrap();
        if write_v2 {
            mimir_storage::indexheader::binary_writer::write_binary(
                &bucket, block.id, &block_dir, 2,
            )
            .await
            .unwrap();
        }
        let cfg = Config {
            version,
            ..Config::default()
        };
        ensure_index_header_on_disk(block.id, Arc::new(bucket.clone()), dir.path(), &cfg)
            .await
            .unwrap();
        let headers = mimir_storage::indexheader::index_headers_on_disk(&block_dir).unwrap();
        assert_eq!(1, headers.len());
        assert_eq!(version, headers[0].version);
    }

    // A v1 header already on disk lets us build v2 without touching the bucket.
    let block_dir = local_block_dir(&block);
    let _ = std::fs::remove_dir_all(&block_dir);
    std::fs::create_dir_all(&block_dir).unwrap();
    mimir_storage::indexheader::binary_writer::write_binary(&bucket, block.id, &block_dir, 1)
        .await
        .unwrap();
    let tracked = Arc::new(BucketClient::new_in_memory("unused"));
    ensure_index_header_on_disk(block.id, tracked, dir.path(), &v2_config())
        .await
        .unwrap();
    let headers = mimir_storage::indexheader::index_headers_on_disk(&block_dir).unwrap();
    assert_eq!(
        vec![2],
        headers.iter().map(|h| h.version).collect::<Vec<_>>()
    );

    for version in [1, 2] {
        let required = index_header_path(&block_dir, version);
        std::fs::write(&required, b"xxx").unwrap();
        ensure_index_header_on_disk(
            block.id,
            Arc::new(bucket.clone()),
            dir.path(),
            &Config {
                version,
                ..Config::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(b"xxx", std::fs::read(&required).unwrap().as_slice());
    }

    let block_dir = local_block_dir(&block);
    let unknown = block_dir.join("index-header-v9");
    std::fs::write(&unknown, b"future").unwrap();
    ensure_index_header_on_disk(block.id, Arc::new(bucket.clone()), dir.path(), &v1_config())
        .await
        .unwrap();
    assert!(!unknown.exists());
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_unload_ShouldReturnErrorIfNotIdle
async fn test_lazy_binary_reader_unload_should_return_error_if_not_idle() {
    let reader = mock_lazy_reader().await;
    assert_eq!(vec!["a".to_string()], reader.label_names().await.unwrap());
    assert_eq!(1, reader.metrics().load_count.get());
    assert_eq!(0, reader.metrics().load_failed_count.get());
    assert_eq!(0, reader.metrics().unload_count.get());
    assert_eq!(0, reader.metrics().unload_failed_count.get());

    let old = now_nanos() - 60_000_000_000;
    assert_eq!(
        mimir_storage::indexheader::lazy_binary_reader::ERR_NOT_IDLE,
        reader
            .unload_if_idle_since(old)
            .await
            .unwrap_err()
            .to_string()
    );
    assert_eq!(0, reader.metrics().unload_count.get());
    assert!(reader.unload_if_idle_since(now_nanos()).await.is_ok());
    assert_eq!(1, reader.metrics().load_count.get());
    assert_eq!(0, reader.metrics().load_failed_count.get());
    assert_eq!(1, reader.metrics().unload_count.get());
    assert_eq!(0, reader.metrics().unload_failed_count.get());
    reader.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_LoadUnloadRaceCondition
async fn test_lazy_binary_reader_load_unload_race_condition() {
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
    let reader = lazy_with_real_block(&block, &bucket).await;
    let stop = Arc::new(AtomicBool::new(false));
    let unloader = {
        let reader = Arc::clone(&reader);
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                let _ = reader.unload_if_idle_since(0).await;
                tokio::task::yield_now().await;
            }
        })
    };
    let loader = {
        let reader = Arc::clone(&reader);
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                match reader.postings_offset("a", "1").await {
                    Ok(_) => {}
                    Err(IndexHeaderError::Other(msg))
                        if msg == mimir_storage::indexheader::lazy_binary_reader::ERR_UNLOADED_WHILE_LOADING => {}
                    Err(err) => panic!("unexpected error: {err}"),
                }
                tokio::task::yield_now().await;
            }
        })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    stop.store(true, Ordering::SeqCst);
    unloader.await.unwrap();
    loader.await.unwrap();
    reader.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_ShouldBlockMaxConcurrency
async fn test_lazy_binary_reader_should_block_max_concurrency() {
    const NUM_READERS: usize = 20;
    const MAX_CONCURRENCY: usize = 3;
    let in_flight = Arc::new(AtomicU32::new(0));
    let max_seen = Arc::new(AtomicU32::new(0));
    let total = Arc::new(AtomicU32::new(0));
    let gate = LazyLoadingGate::new(MAX_CONCURRENCY, Duration::ZERO);

    let mut readers = Vec::new();
    for _ in 0..NUM_READERS {
        let in_flight = Arc::clone(&in_flight);
        let max_seen = Arc::clone(&max_seen);
        let total = Arc::clone(&total);
        let factory = Arc::new(move || {
            let in_flight = Arc::clone(&in_flight);
            let max_seen = Arc::clone(&max_seen);
            let total = Arc::clone(&total);
            Box::pin(async move {
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                max_seen.fetch_max(now, Ordering::SeqCst);
                total.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                in_flight.fetch_sub(1, Ordering::SeqCst);
                Err(IndexHeaderError::Other("oh no".into()))
            })
        });
        let reader = LazyBinaryReader::new_with_prepare(
            v1_config(),
            factory,
            "",
            ulid::Ulid::new(),
            Arc::new(LazyBinaryReaderMetrics::new(None)),
            None,
            gate.clone(),
            None,
        )
        .await
        .unwrap();
        readers.push(reader);
    }

    let mut tasks = Vec::new();
    for reader in readers {
        tasks.push(tokio::spawn(async move {
            assert!(reader.index_version().await.is_err());
            reader.close().await.unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(NUM_READERS as u32, total.load(Ordering::SeqCst));
    assert!(max_seen.load(Ordering::SeqCst) <= MAX_CONCURRENCY as u32);
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_ConcurrentLoadingOfSameIndexReader
async fn test_lazy_binary_reader_concurrent_loading_of_same_index_reader() {
    let gate = LazyLoadingGate::new(1, Duration::ZERO);
    let reader = LazyBinaryReader::new_with_prepare(
        v1_config(),
        failing_factory(IndexHeaderError::Other("error".into())),
        "",
        ulid::Ulid::new(),
        Arc::new(LazyBinaryReaderMetrics::new(None)),
        None,
        gate,
        None,
    )
    .await
    .unwrap();
    let mut tasks = Vec::new();
    for _ in 0..25 {
        let reader = Arc::clone(&reader);
        tasks.push(tokio::spawn(async move {
            let _ = reader.index_version().await;
        }));
    }
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap();
    }
    reader.close().await.unwrap();
}

#[test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestSharedReader
fn test_shared_reader() {
    let reader: Arc<dyn Reader> = Arc::new(TestReader::new(2));
    let shared = new_shared_reader(reader);
    assert!(shared.try_acquire());
    shared.release();
    let drained = shared.start_unloading();
    assert!(drained.is_closed());
    assert!(!shared.try_acquire());

    let shared = new_shared_reader(Arc::new(TestReader::new(2)) as Arc<dyn Reader>);
    assert!(shared.try_acquire());
    assert!(shared.try_acquire());
    let drained = shared.start_unloading();
    assert!(!shared.try_acquire());
    shared.release();
    assert!(!drained.is_closed());
    shared.release();
    assert!(drained.is_closed());

    let shared = new_shared_reader(Arc::new(TestReader::new(2)) as Arc<dyn Reader>);
    let mut threads = Vec::new();
    for _ in 0..50 {
        let shared = Arc::clone(&shared);
        threads.push(std::thread::spawn(move || {
            while shared.try_acquire() {
                shared.release();
            }
        }));
    }
    std::thread::sleep(Duration::from_millis(10));
    let drained = shared.start_unloading();
    for thread in threads {
        thread.join().unwrap();
    }
    assert!(drained.is_closed());
    assert_ne!(0, shared.refs() & UNLOADING_BIT);
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_ShouldReloadReaderAfterFailedUnload
async fn test_lazy_binary_reader_should_reload_reader_after_failed_unload() {
    let close_calls = Arc::new(AtomicU64::new(0));
    let calls = Arc::clone(&close_calls);
    let reader = Arc::new(TestReader::new(2).with_close(move || {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(IndexHeaderError::Other("mocked close error".into()))
        } else {
            Ok(())
        }
    }));
    let lazy = LazyBinaryReader::new_with_prepare(
        v1_config(),
        lazy_factory(reader),
        "",
        ulid::Ulid::new(),
        Arc::new(LazyBinaryReaderMetrics::new(None)),
        None,
        LazyLoadingGate::noop(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(2, lazy.index_version().await.unwrap());
    assert_eq!(1, lazy.metrics().load_count.get());
    let err = lazy.unload_if_idle_since(0).await.unwrap_err();
    assert_eq!("closing binary reader: mocked close error", err.to_string());
    assert_eq!(1, lazy.metrics().unload_count.get());
    assert_eq!(1, lazy.metrics().unload_failed_count.get());
    assert_eq!(0, lazy.loaded_last_use());
    assert_eq!(2, lazy.index_version().await.unwrap());
    assert_eq!(2, lazy.metrics().load_count.get());
    lazy.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_ShouldUseLoadedReaderUntilUnloaded
async fn test_lazy_binary_reader_should_use_loaded_reader_until_unloaded() {
    let reader = mock_lazy_reader().await;
    assert!(!reader.is_loaded());
    assert_eq!(2, reader.index_version().await.unwrap());
    let loaded = reader.current().unwrap();
    assert!(reader.is_loaded());
    let used_at = reader.loaded_last_use();
    tokio::time::sleep(Duration::from_millis(2)).await;
    assert_eq!(2, reader.index_version().await.unwrap());
    assert!(Arc::ptr_eq(&loaded, &reader.current().unwrap()));
    assert!(reader.loaded_last_use() > used_at);
    assert_eq!(
        mimir_storage::indexheader::lazy_binary_reader::ERR_NOT_IDLE,
        reader
            .unload_if_idle_since(used_at)
            .await
            .unwrap_err()
            .to_string()
    );
    assert_eq!(1, reader.metrics().load_count.get());
    reader.unload_if_idle_since(0).await.unwrap();
    assert!(!reader.is_loaded());
    reader.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_ShouldNotUseLoadedReaderAfterClose
async fn test_lazy_binary_reader_should_not_use_loaded_reader_after_close() {
    let reader = mock_lazy_reader().await;
    assert_eq!(2, reader.index_version().await.unwrap());
    assert!(reader.is_loaded());
    reader.close().await.unwrap();
    assert_eq!(
        mimir_storage::indexheader::lazy_binary_reader::ERR_CLOSED,
        reader.index_version().await.unwrap_err().to_string()
    );
}

async fn cancellation_reader(
    error_on_load: Option<IndexHeaderError>,
    test_runs: usize,
) -> Arc<LazyBinaryReader> {
    let gate = LazyLoadingGate::new(1, Duration::ZERO);
    let reader = LazyBinaryReader::new_with_prepare(
        v1_config(),
        Arc::new({
            let error_on_load = error_on_load.clone();
            move || {
                let error_on_load = error_on_load.clone();
                Box::pin(async move {
                    match error_on_load {
                        Some(err) => Err(err),
                        None => Ok(Arc::new(TestReader::new(-42)) as Arc<dyn Reader>),
                    }
                })
            }
        }),
        "",
        ulid::Ulid::new(),
        Arc::new(LazyBinaryReaderMetrics::new(None)),
        None,
        gate,
        None,
    )
    .await
    .unwrap();
    let _ = test_runs;
    reader
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_CancellingContextReturnsCallButDoesntStopLazyLoading
async fn test_lazy_binary_reader_cancelling_context_returns_call_but_doesnt_stop_lazy_loading() {
    let reader = cancellation_reader(None, 0).await;
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for _ in 0..25 {
        let reader = Arc::clone(&reader);
        let cancelled = Arc::clone(&cancelled);
        tasks.push(tokio::spawn(async move {
            tokio::task::yield_now().await;
            let _ = reader
                .index_version_with_context(Some(Arc::new({
                    let cancelled = Arc::clone(&cancelled);
                    move || cancelled.load(Ordering::SeqCst)
                })))
                .await;
        }));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    cancelled.store(true, Ordering::SeqCst);
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(-42, reader.index_version().await.unwrap());
    reader.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_CancellingContextReturnsCallButDoesntStopLazyLoading_LoadingReturnsAnError
async fn test_lazy_binary_reader_cancelling_context_returns_call_but_doesnt_stop_lazy_loading_loading_returns_an_error(
) {
    let reader = cancellation_reader(Some(IndexHeaderError::Other("first error".into())), 0).await;
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for _ in 0..25 {
        let reader = Arc::clone(&reader);
        let cancelled = Arc::clone(&cancelled);
        tasks.push(tokio::spawn(async move {
            let cancelled = Arc::clone(&cancelled);
            let _ = reader
                .index_version_with_context(Some(Arc::new(move || {
                    cancelled.load(Ordering::SeqCst)
                })))
                .await;
        }));
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    cancelled.store(true, Ordering::SeqCst);
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
    }
    let err = reader.index_version().await.unwrap_err();
    assert!(err.to_string().contains("first error"));
    reader.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_CancellingContextReturnsCallButDoesntStopLazyLoading_NoZombieReaders
async fn test_lazy_binary_reader_cancelling_context_returns_call_but_doesnt_stop_lazy_loading_no_zombie_readers(
) {
    let reader = cancellation_reader(None, 100).await;
    for _ in 0..100 {
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::new();
        for _ in 0..25 {
            let reader = Arc::clone(&reader);
            let cancelled = Arc::clone(&cancelled);
            tasks.push(tokio::spawn(async move {
                let _ = reader
                    .index_version_with_context(Some(Arc::new(move || {
                        cancelled.load(Ordering::SeqCst)
                    })))
                    .await;
            }));
        }
        cancelled.store(true, Ordering::SeqCst);
        for task in tasks {
            task.await.unwrap();
        }
        reader.unload_if_idle_since(0).await.unwrap();
    }
    reader.close().await.unwrap();
}

#[tokio::test]
// Upstream: pkg/storage/indexheader/lazy_binary_reader_test.go::TestLazyBinaryReader_SymbolReaderAndUnload
async fn test_lazy_binary_reader_symbol_reader_and_unload() {
    struct SymbolReader {
        closed: Arc<AtomicBool>,
    }
    #[async_trait]
    impl SymbolsReader for SymbolReader {
        fn read(&self, _: u32) -> Result<String, IndexHeaderError> {
            Ok(String::new())
        }
        fn close(&self) -> Result<(), IndexHeaderError> {
            self.closed.store(true, Ordering::SeqCst);
            Ok(())
        }
    }
    struct SymbolHolder {
        closed: Arc<AtomicBool>,
    }
    #[async_trait]
    impl Reader for SymbolHolder {
        async fn close(&self) -> Result<(), IndexHeaderError> {
            Ok(())
        }
        async fn index_version(&self) -> Result<i32, IndexHeaderError> {
            Ok(2)
        }
        async fn postings_offset(&self, _: &str, _: &str) -> Result<Range, IndexHeaderError> {
            Ok(Range::default())
        }
        async fn lookup_symbol(&self, _: u32) -> Result<String, IndexHeaderError> {
            Ok(String::new())
        }
        async fn symbols_reader(&self) -> Result<Arc<dyn SymbolsReader>, IndexHeaderError> {
            Ok(Arc::new(SymbolReader {
                closed: Arc::clone(&self.closed),
            }))
        }
        async fn label_values_offsets(
            &self,
            _: &str,
            _: &str,
            _: Option<Arc<dyn LabelFilter>>,
        ) -> Result<Vec<PostingListOffset>, IndexHeaderError> {
            Ok(Vec::new())
        }
        async fn label_names(&self) -> Result<Vec<String>, IndexHeaderError> {
            Ok(Vec::new())
        }
    }

    let closed = Arc::new(AtomicBool::new(false));
    let holder = Arc::new(SymbolHolder {
        closed: Arc::clone(&closed),
    });
    let reader = LazyBinaryReader::new_with_prepare(
        v1_config(),
        lazy_factory(holder),
        "",
        ulid::Ulid::new(),
        Arc::new(LazyBinaryReaderMetrics::new(None)),
        None,
        LazyLoadingGate::noop(),
        None,
    )
    .await
    .unwrap();
    let symbols = reader.symbols_reader().await.unwrap();
    let closer = {
        let symbols = Arc::clone(&symbols);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let _ = symbols.close();
            let _ = symbols.close();
            let _ = symbols.close();
        })
    };
    reader.unload_if_idle_since(0).await.unwrap();
    assert!(closed.load(Ordering::SeqCst));
    closer.await.unwrap();
    reader.close().await.unwrap();
}
