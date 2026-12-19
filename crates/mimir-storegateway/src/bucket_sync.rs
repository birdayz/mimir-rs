//! Block synchronization against the bucket index. Ported from
//! bucket.go (syncBlocks/addBlock) and bucket_stores.go (per-tenant wiring).

use std::sync::Arc;

use ulid::Ulid;

use mimir_storage::indexheader::encoding::BucketRead;
use mimir_storage::indexheader::{Reader, ReaderPool};
use mimir_storage::tsdb_blocks::bucketcache::caching_bucket::CachingBucket;
use mimir_storage::{BlockMeta, BucketClient};

use crate::bucket::{block_on_bucket, BucketBlock, BucketBlockStats, BucketStore};
use crate::partitioner;

fn go_duration(duration: std::time::Duration) -> String {
    mimir_config::format_go_duration(duration.as_nanos().min(i64::MAX as u128) as i64)
}

/// Owns a freshly opened index-header reader until the block that should own it has been
/// added to the block set. If loading fails (or the future is cancelled), the reader is
/// closed so the reader pool drops its strong reference to the lazy reader.
///
/// Go: the `defer` with `runutil.CloseWithErrCapture(&err, indexHeaderReader, "index-header")`
/// in `addBlock` (bucket.go:488-492).
struct PendingIndexHeaderReader {
    reader: Arc<dyn Reader>,
    armed: bool,
}

impl PendingIndexHeaderReader {
    fn new(reader: Arc<dyn Reader>) -> Self {
        Self {
            reader,
            armed: true,
        }
    }

    fn reader(&self) -> Arc<dyn Reader> {
        Arc::clone(&self.reader)
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn close(&self) -> Result<(), String> {
        let reader = Arc::clone(&self.reader);
        block_on_bucket(async move { reader.close().await })
            .map_err(|err| format!("close index-header reader: {err}"))
    }

    fn close_with_error(&mut self, err: String) -> String {
        if !self.armed {
            return err;
        }
        self.armed = false;
        match self.close() {
            Ok(()) => err,
            Err(close_err) => format!("{err}; {close_err}"),
        }
    }
}

impl Drop for PendingIndexHeaderReader {
    fn drop(&mut self) {
        if self.armed {
            if let Err(err) = self.close() {
                tracing::warn!(%err, "failed to close index-header reader of a block that failed to load");
            }
        }
    }
}

fn collect_block_file_stats(dir: &str) -> Result<BucketBlockStats, String> {
    let mut files = Vec::new();
    for header in mimir_storage::indexheader::index_headers_on_disk(dir)
        .map_err(|e| format!("list index-headers in {dir}: {e}"))?
    {
        let name = header
            .path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        files.push((name, header.info.len() as i64));
    }
    let sparse =
        std::path::Path::new(dir).join(mimir_storage::indexheader::SPARSE_INDEX_HEADER_FILENAME);
    if let Ok(info) = std::fs::metadata(&sparse) {
        files.push((
            mimir_storage::indexheader::SPARSE_INDEX_HEADER_FILENAME.to_string(),
            info.len() as i64,
        ));
    }
    if files.is_empty() {
        return Err(format!("no index-header present in {dir}"));
    }
    Ok(BucketBlockStats { files })
}

fn chunk_objects(
    meta: &BlockMeta,
    bucket: &BucketClient,
    caching_bucket: Option<&CachingBucket>,
) -> Result<Vec<String>, String> {
    if !meta.thanos.segment_files.is_empty() {
        return Ok(meta
            .thanos
            .segment_files
            .iter()
            .map(|s| format!("{}/chunks/{s}", meta.ulid))
            .collect());
    }
    let prefix = format!("{}/chunks", meta.ulid);
    if let Some(caching) = caching_bucket.cloned() {
        return block_on_bucket(async move { caching.iter_dir(&prefix).await });
    }
    let bucket = bucket.clone();
    block_on_bucket(async move { bucket.iter_dir(&prefix).await })
}

impl BucketStore {
    fn block_bucket(&self, bucket: &BucketClient) -> Arc<dyn BucketRead> {
        match &self.caching_bucket {
            Some(caching) => Arc::new(caching.clone()),
            None => Arc::new(bucket.clone()),
        }
    }

    /// Go addBlock: on failure the block's local directory is removed (and its on-disk
    /// index-header removal recorded) so a broken load leaves nothing behind.
    fn load_block(
        &self,
        meta: &BlockMeta,
        bucket: &BucketClient,
        reader_pool: &Arc<ReaderPool>,
    ) -> Result<(), String> {
        let result = self.load_block_inner(meta, bucket, reader_pool);
        if result.is_err() {
            let dir = format!("{}/{}", self.dir.trim_end_matches('/'), meta.ulid);
            reader_pool.record_on_disk_index_header_removal(&dir);
            let _ = std::fs::remove_dir_all(&dir);
        }
        result
    }

    fn load_block_inner(
        &self,
        meta: &BlockMeta,
        bucket: &BucketClient,
        reader_pool: &Arc<ReaderPool>,
    ) -> Result<(), String> {
        let block_dir = format!("{}/{}", self.dir.trim_end_matches('/'), meta.ulid);
        std::fs::create_dir_all(&block_dir).map_err(|e| e.to_string())?;
        let index_header_cfg = self.index_header_cfg.clone();
        let block_id = meta.ulid;
        let sample_factor = self.posting_offsets_in_mem_sampling.max(1);
        let reader_pool = Arc::clone(reader_pool);
        #[cfg(test)]
        let bkt: Arc<dyn BucketRead> = match &self.index_bucket_override {
            Some(bkt) => Arc::clone(bkt),
            None => self.block_bucket(bucket),
        };
        #[cfg(not(test))]
        let bkt: Arc<dyn BucketRead> = self.block_bucket(bucket);
        let dir = std::path::PathBuf::from(&self.dir);
        let mut reader = PendingIndexHeaderReader::new(
            block_on_bucket(async move {
                reader_pool
                    .new_block_reader(index_header_cfg, block_id, bkt, dir, sample_factor)
                    .await
            })
            .map_err(|e| format!("create index header reader: {e}"))?
            .into_reader(),
        );

        let chunk_objects = match chunk_objects(meta, bucket, self.caching_bucket.as_ref()) {
            Ok(chunk_objects) => chunk_objects,
            Err(err) => {
                return Err(reader.close_with_error(format!("list chunk files: {err}")));
            }
        };
        let mut block = BucketBlock::new(
            self.user_id.clone(),
            meta.clone(),
            self.bkt.clone(),
            format!("{}/{}", self.dir.trim_end_matches('/'), meta.ulid),
            Arc::clone(&self.index_cache),
            reader.reader(),
            partitioner::new_gap_based_partitioners(
                self.partition_gaps.0,
                self.partition_gaps.1,
                self.partition_gaps.2,
                None,
            ),
        );
        if let Some(shared) = &self.shared_partitioners {
            block.partitioners = Arc::clone(shared);
        }
        block.chunk_objects = chunk_objects;
        block.block_stats = collect_block_file_stats(&block.dir).unwrap_or_default();
        match self.block_set.add(Arc::new(block)) {
            Ok(()) => {
                reader.disarm();
                Ok(())
            }
            Err(err) => Err(reader.close_with_error(err)),
        }
    }

    fn remove_block_and_close(&self, id: Ulid) -> Result<(), String> {
        let Some(block) = self.block_set.remove(id) else {
            return Ok(());
        };
        self.metrics.block_drops.inc();
        let close_result = block.close_and_wait();
        self.series_hash_cache
            .evict_block(&block.user_id, &block.meta.ulid.to_string());
        if let Err(err) = &close_result {
            tracing::warn!(block = %id, %err, "closing the index-header reader failed");
        }
        if let Some(pool) = &self.index_reader_pool {
            pool.record_on_disk_index_header_removal(&block.dir);
        }
        let remove_result = std::fs::remove_dir_all(&block.dir).map_err(|e| e.to_string());
        let result = match (close_result, remove_result) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(err), Ok(())) => Err(format!("close block: {err}")),
            (Ok(()), Err(err)) => Err(format!("delete block: {err}")),
            (Err(close_err), Err(remove_err)) => Err(format!(
                "close block: {close_err}; delete block: {remove_err}"
            )),
        };
        if result.is_err() {
            self.metrics.block_drop_failures.inc();
        }
        result
    }

    pub fn sync_blocks(&self) -> Result<(), String> {
        self.sync_blocks_once()?;
        self.start_snapshotter();
        Ok(())
    }

    fn sync_blocks_once(&self) -> Result<(), String> {
        let Some(fetcher) = &self.metadata_fetcher else {
            return Ok(());
        };
        let fetcher = Arc::clone(fetcher);
        let (metas, _) = block_on_bucket(async move { fetcher.fetch().await })?;
        if metas.is_empty() {
            self.drop_outdated_blocks(&metas);
            return Ok(());
        }
        if !self.dir.is_empty() {
            std::fs::create_dir_all(&self.dir).map_err(|e| e.to_string())?;
        }
        self.sync_metas(&metas)
    }

    fn sync_metas(&self, metas: &std::collections::HashMap<Ulid, BlockMeta>) -> Result<(), String> {
        let (Some(bucket), Some(reader_pool)) =
            (self.bucket_client.as_ref(), self.index_reader_pool.as_ref())
        else {
            return Ok(());
        };

        let pending: Vec<&BlockMeta> = metas
            .values()
            .filter(|meta| !self.block_set.contains(meta.ulid))
            .collect();
        let workers = self.block_sync_concurrency.max(1).min(pending.len().max(1));
        let next = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| loop {
                    let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(meta) = pending.get(i) else {
                        break;
                    };
                    if self
                        .sync_shutdown
                        .load(std::sync::atomic::Ordering::Acquire)
                    {
                        break;
                    }
                    self.add_block_logged(meta, bucket, reader_pool);
                });
            }
        });

        self.drop_outdated_blocks(metas);
        Ok(())
    }

    fn drop_outdated_blocks(&self, metas: &std::collections::HashMap<Ulid, BlockMeta>) {
        for id in self.block_set.open_blocks_ulids() {
            if metas.contains_key(&id) {
                continue;
            }
            let result = self.remove_block_and_close(id);
            #[cfg(test)]
            if let Some(hook) = &self.sync_test_hook {
                hook(crate::bucket::SyncTestEvent::DropFinished(id));
            }
            if let Err(err) = result {
                tracing::warn!(block = %id, %err, "drop of outdated block failed");
            }
            tracing::info!(block = %id, "dropped outdated block");
        }
    }

    fn add_block_logged(
        &self,
        meta: &BlockMeta,
        bucket: &BucketClient,
        reader_pool: &Arc<ReaderPool>,
    ) {
        let start = std::time::Instant::now();
        let id = meta.ulid.to_string();
        tracing::debug!(id = %id, "loading new block");
        self.metrics.block_loads.inc();
        if let Err(err) = self.load_block(meta, bucket, reader_pool) {
            self.metrics.block_load_failures.inc();
            let elapsed = go_duration(start.elapsed());
            tracing::error!(elapsed = %elapsed, id = %id, %err, "loading block failed");
            return;
        }
        let elapsed = go_duration(start.elapsed());
        tracing::info!(
            elapsed = %elapsed,
            id = %id,
            compaction_level = meta.compaction.level,
            num_series = meta.stats.num_series,
            ooo = meta.is_out_of_order(),
            from = meta.min_time,
            to = meta.max_time,
            "loaded new block"
        );
        #[cfg(test)]
        if let Some(hook) = &self.sync_test_hook {
            hook(crate::bucket::SyncTestEvent::LoadFinished);
        }
    }

    /// Go BucketStore.InitialSync: read the pre-restart lazy-loaded snapshot, sync, eagerly
    /// load the index-headers that were loaded before the restart, then delete local block
    /// directories no longer owned.
    pub fn initial_sync(&self) -> Result<(), String> {
        let previously_loaded = if self.dir.is_empty() {
            Default::default()
        } else {
            mimir_storage::indexheader::restore_loaded_blocks(&self.dir).unwrap_or_else(|err| {
                tracing::warn!(dir = %self.dir, %err, "loading the list of index-headers from snapshot file failed; not eagerly loading index-headers for tenant");
                Default::default()
            })
        };
        self.sync_blocks()
            .map_err(|err| format!("sync block: {err}"))?;
        if self.index_header_cfg.lazy_loading_enabled {
            self.eager_load_blocks(&previously_loaded);
        }
        self.clean_up_unowned_blocks()
    }

    fn eager_load_blocks(&self, blocks: &std::collections::HashSet<Ulid>) {
        self.block_set.for_each(|b| {
            if !blocks.contains(&b.meta.ulid) {
                return;
            }
            let reader = Arc::clone(&b.index_header_reader);
            if let Err(err) = block_on_bucket(async move { reader.index_version().await }) {
                tracing::warn!(block = %b.meta.ulid, %err, "eager loading of index-header failed");
            }
        });
    }

    /// Go cleanUpUnownedBlocks.
    pub fn clean_up_unowned_blocks(&self) -> Result<(), String> {
        if self.dir.is_empty() {
            return Ok(());
        }
        let entries = std::fs::read_dir(&self.dir).map_err(|e| format!("read dir: {e}"))?;
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let Ok(id) = Ulid::from_string(&name) else {
                continue;
            };
            if self.block_set.contains(id) {
                continue;
            }
            if let Err(err) = std::fs::remove_dir_all(entry.path()) {
                tracing::warn!(%err, "failed to remove block which is not needed");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::ObjectBucketReader;
    use crate::bucket_store_metrics::BucketStoreMetrics;
    use mimir_storage::indexheader::{
        Config, LazyLoadingGate, ReaderPoolMetrics, INDEX_HEADER_FILENAME,
    };
    use mimir_storage::ThanosMeta;

    fn test_meta(block_id: Ulid, segment_files: Vec<String>) -> BlockMeta {
        BlockMeta {
            ulid: block_id,
            min_time: 0,
            max_time: 1,
            stats: Default::default(),
            compaction: Default::default(),
            version: 1,
            out_of_order: false,
            thanos: ThanosMeta {
                segment_files,
                ..Default::default()
            },
        }
    }

    fn test_store(dir: &std::path::Path) -> BucketStore {
        let store = BucketStore::new(
            "user-1",
            Arc::new(ObjectBucketReader::new(Default::default())),
            dir.to_string_lossy(),
            Arc::new(BucketStoreMetrics::new(None)),
            Default::default(),
        );
        assert!(store.index_header_cfg.lazy_loading_enabled);
        assert!(store.index_header_cfg.lazy_loading_idle_timeout > std::time::Duration::ZERO);
        store
    }

    fn test_pool(config: &Config) -> Arc<ReaderPool> {
        ReaderPool::new_reader_pool(
            config,
            LazyLoadingGate::noop(),
            Arc::new(ReaderPoolMetrics::new(None)),
        )
    }

    /// The lazy reader only builds the on-disk index-header when it is missing, so a
    /// placeholder file keeps these tests independent of a real bucket index.
    fn prepare_block_dir(dir: &std::path::Path, block_id: Ulid) {
        let block_dir = dir.join(block_id.to_string());
        std::fs::create_dir_all(&block_dir).unwrap();
        std::fs::write(block_dir.join(INDEX_HEADER_FILENAME), b"placeholder").unwrap();
    }

    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use mimir_storage::{BucketError, ObjectAttributes};
    use mimir_tsdb::index::IndexWriter;
    use mimir_tsdb::labels::Labels;

    fn test_index_bytes() -> Vec<u8> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index");
        let mut writer = IndexWriter::new(&path).unwrap();
        let labels = Labels::from_pairs([("__name__", "metric")]);
        for symbol in ["__name__", "metric"] {
            writer.add_symbol(symbol).unwrap();
        }
        writer
            .add_series(
                0,
                &labels,
                &[mimir_tsdb::chunks_block::ChunkMeta {
                    ref_id: 0,
                    min_time: 0,
                    max_time: 1,
                    chunk: None,
                }],
            )
            .unwrap();
        writer.close().unwrap();
        std::fs::read(path).unwrap()
    }

    fn upload_test_block(bucket: &BucketClient, id: Ulid, index: &[u8]) {
        let bucket = bucket.clone();
        let object = format!("{id}/index");
        let index = Bytes::copy_from_slice(index);
        let chunks = Bytes::from_static(b"chunk");
        block_on_bucket(async move {
            bucket.upload(&object, index).await?;
            bucket.upload(&format!("{id}/chunks/000001"), chunks).await
        })
        .unwrap();
    }

    fn sync_store(
        dir: &std::path::Path,
        bucket: BucketClient,
        concurrency: usize,
    ) -> (BucketStore, Arc<ReaderPool>) {
        let mut store = test_store(dir);
        let config = Config {
            lazy_loading_enabled: true,
            lazy_loading_idle_timeout: Duration::from_secs(60),
            ..Config::default()
        };
        let pool = test_pool(&config);
        store.index_header_cfg = config;
        store.bucket_client = Some(bucket);
        store.index_reader_pool = Some(Arc::clone(&pool));
        store.block_sync_concurrency = concurrency;
        (store, pool)
    }

    struct BarrierGate {
        barrier: Arc<std::sync::Barrier>,
        parties: usize,
        arrivals: AtomicUsize,
        remaining_waits: AtomicUsize,
        seen: Mutex<HashSet<String>>,
        in_flight: AtomicUsize,
        peak: AtomicUsize,
        abort: AtomicBool,
    }

    impl BarrierGate {
        fn new(parties: usize, wait_budget: usize) -> Self {
            Self {
                barrier: Arc::new(std::sync::Barrier::new(parties)),
                parties,
                arrivals: AtomicUsize::new(0),
                remaining_waits: AtomicUsize::new(wait_budget),
                seen: Mutex::new(HashSet::new()),
                in_flight: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                abort: AtomicBool::new(false),
            }
        }

        fn take_wait_slot(&self, key: &str) -> bool {
            let mut seen = self.seen.lock().unwrap();
            if !seen.insert(key.to_string()) {
                return false;
            }
            let mut remaining = self.remaining_waits.load(Ordering::SeqCst);
            loop {
                if remaining == 0 {
                    return false;
                }
                match self.remaining_waits.compare_exchange_weak(
                    remaining,
                    remaining - 1,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => return true,
                    Err(actual) => remaining = actual,
                }
            }
        }

        fn enter_read(&self) {
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(now, Ordering::SeqCst);
        }

        fn leave_read(&self) {
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
        }

        fn abort(&self) {
            self.abort.store(true, Ordering::SeqCst);
        }

        fn release_waiters(&self) {
            let arrivals = self.arrivals.load(Ordering::SeqCst).min(self.parties);
            for _ in arrivals..self.parties {
                let barrier = Arc::clone(&self.barrier);
                std::thread::spawn(move || barrier.wait());
            }
        }
    }

    #[derive(Clone)]
    struct BarrierBucket {
        inner: BucketClient,
        gate: Arc<BarrierGate>,
    }

    #[async_trait]
    impl BucketRead for BarrierBucket {
        async fn get_range(
            &self,
            name: &str,
            offset: u64,
            length: u64,
        ) -> Result<Bytes, BucketError> {
            let wait = name.ends_with("/index") && self.gate.take_wait_slot(name);
            if wait {
                self.gate.arrivals.fetch_add(1, Ordering::SeqCst);
                self.gate.enter_read();
                if !self.gate.abort.load(Ordering::SeqCst) {
                    let barrier = Arc::clone(&self.gate.barrier);
                    let _ = tokio::task::spawn_blocking(move || barrier.wait()).await;
                }
            }
            let result = self.inner.get_range(name, offset, length).await;
            if wait {
                self.gate.leave_read();
            }
            result
        }

        async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketError> {
            self.inner.attributes(name).await
        }

        async fn get(&self, name: &str) -> Result<Bytes, BucketError> {
            self.inner.download(name).await
        }

        fn with_expected_not_found(&self) -> Arc<dyn BucketRead> {
            Arc::new(self.clone())
        }
    }

    fn run_sync_with_timeout(
        store: &BucketStore,
        metas: &HashMap<Ulid, BlockMeta>,
        gate: Option<&Arc<BarrierGate>>,
        timeout: Duration,
    ) -> bool {
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let _ = store.sync_metas(metas);
                let _ = done_tx.send(());
            });
            if done_rx.recv_timeout(timeout).is_ok() {
                return true;
            }
            if let Some(gate) = gate {
                gate.abort();
                gate.release_waiters();
            }
            let _ = done_rx.recv_timeout(Duration::from_secs(5));
            false
        })
    }

    #[test]
    fn sync_metas_loads_up_to_block_sync_concurrency_in_parallel() {
        let sync_dir = tempfile::tempdir().unwrap();
        let bucket = BucketClient::new_in_memory("test").for_user("user-1");
        let index = test_index_bytes();
        let mut metas = HashMap::new();
        for _ in 0..8 {
            let id = Ulid::new();
            upload_test_block(&bucket, id, &index);
            metas.insert(id, test_meta(id, vec!["000001".to_string()]));
        }

        let gate = Arc::new(BarrierGate::new(4, 4));
        let (mut store, _pool) = sync_store(sync_dir.path(), bucket, 4);
        store.index_bucket_override = Some(Arc::new(BarrierBucket {
            inner: store.bucket_client.clone().unwrap(),
            gate: Arc::clone(&gate),
        }));

        assert!(run_sync_with_timeout(
            &store,
            &metas,
            Some(&gate),
            Duration::from_secs(5)
        ));
        assert_eq!(8, store.block_set.len());
        assert_eq!(8.0, store.metrics.block_loads.get());
        assert_eq!(0.0, store.metrics.block_load_failures.get());
        assert_eq!(4, gate.peak.load(Ordering::SeqCst));
    }

    #[test]
    fn sync_metas_with_one_worker_serializes_and_barrier_times_out() {
        let sync_dir = tempfile::tempdir().unwrap();
        let bucket = BucketClient::new_in_memory("test").for_user("user-1");
        let index = test_index_bytes();
        let mut metas = HashMap::new();
        for _ in 0..8 {
            let id = Ulid::new();
            upload_test_block(&bucket, id, &index);
            metas.insert(id, test_meta(id, vec!["000001".to_string()]));
        }

        let gate = Arc::new(BarrierGate::new(2, 1));
        let (mut store, _pool) = sync_store(sync_dir.path(), bucket, 1);
        store.index_bucket_override = Some(Arc::new(BarrierBucket {
            inner: store.bucket_client.clone().unwrap(),
            gate: Arc::clone(&gate),
        }));

        assert!(!run_sync_with_timeout(
            &store,
            &metas,
            Some(&gate),
            Duration::from_secs(5)
        ));
        assert_eq!(8, store.block_set.len());
        assert_eq!(8.0, store.metrics.block_loads.get());
        assert_eq!(1, gate.peak.load(Ordering::SeqCst));
    }

    #[test]
    fn sync_metas_failed_load_does_not_stop_others() {
        let sync_dir = tempfile::tempdir().unwrap();
        let bucket = BucketClient::new_in_memory("test").for_user("user-1");
        let index = test_index_bytes();
        let missing = Ulid::new();
        let mut metas = HashMap::new();
        for i in 0..6 {
            let id = if i == 2 { missing } else { Ulid::new() };
            if id != missing {
                upload_test_block(&bucket, id, &index);
            }
            metas.insert(id, test_meta(id, vec!["000001".to_string()]));
        }
        let (store, _pool) = sync_store(sync_dir.path(), bucket, 3);

        store.sync_metas(&metas).unwrap();

        assert_eq!(5, store.block_set.len());
        assert_eq!(6.0, store.metrics.block_loads.get());
        assert_eq!(1.0, store.metrics.block_load_failures.get());
        assert!(!sync_dir.path().join(missing.to_string()).exists());
    }

    #[test]
    fn sync_metas_drops_after_all_loads() {
        let sync_dir = tempfile::tempdir().unwrap();
        let bucket = BucketClient::new_in_memory("test").for_user("user-1");
        let index = test_index_bytes();
        let old_keep = Ulid::new();
        let old_drop = Ulid::new();
        let new_a = Ulid::new();
        let new_b = Ulid::new();
        let mut initial = HashMap::new();
        let mut next = HashMap::new();
        for id in [old_keep, old_drop] {
            upload_test_block(&bucket, id, &index);
            initial.insert(id, test_meta(id, vec!["000001".to_string()]));
        }
        for id in [old_keep, new_a, new_b] {
            if id != old_keep {
                upload_test_block(&bucket, id, &index);
            }
            next.insert(id, test_meta(id, vec!["000001".to_string()]));
        }
        let (mut store, _pool) = sync_store(sync_dir.path(), bucket, 3);
        store.sync_metas(&initial).unwrap();

        let events = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&events);
        store.sync_test_hook = Some(Arc::new(move |event| {
            recorded.lock().unwrap().push(event);
        }));
        store.sync_metas(&next).unwrap();

        let events = events.lock().unwrap();
        let first_drop = events
            .iter()
            .position(|event| matches!(event, crate::bucket::SyncTestEvent::DropFinished(_)))
            .expect("the outdated block must be dropped");
        assert_eq!(2, first_drop, "all loads must finish before the first drop");
        assert!(events[..first_drop]
            .iter()
            .all(|event| matches!(event, crate::bucket::SyncTestEvent::LoadFinished)));
        assert!(matches!(
            events[first_drop],
            crate::bucket::SyncTestEvent::DropFinished(id) if id == old_drop
        ));
    }

    #[test]
    fn remove_block_and_close_counts_failed_directory_removal() {
        let sync_dir = tempfile::tempdir().unwrap();
        let bucket = BucketClient::new_in_memory("test").for_user("user-1");
        let index = test_index_bytes();
        let block_id = Ulid::new();
        upload_test_block(&bucket, block_id, &index);
        let mut metas = HashMap::new();
        metas.insert(block_id, test_meta(block_id, vec!["000001".to_string()]));
        let (store, _pool) = sync_store(sync_dir.path(), bucket, 1);
        store.sync_metas(&metas).unwrap();
        assert_eq!(0.0, store.metrics.block_drop_failures.get());

        // Replacing the block directory with a regular file makes remove_dir_all fail.
        let block_dir = sync_dir.path().join(block_id.to_string());
        std::fs::remove_dir_all(&block_dir).unwrap();
        std::fs::write(&block_dir, b"not a directory").unwrap();

        let err = store
            .remove_block_and_close(block_id)
            .expect_err("removing a file as a directory must fail");
        assert!(err.contains("delete block"), "{err}");
        assert_eq!(1.0, store.metrics.block_drops.get());
        assert_eq!(1.0, store.metrics.block_drop_failures.get());
    }

    #[test]
    fn failed_chunk_listing_closes_lazy_index_header_reader() {
        let sync_dir = tempfile::tempdir().unwrap();
        let block_id = Ulid::new();
        let meta = test_meta(block_id, Vec::new());
        prepare_block_dir(sync_dir.path(), block_id);

        // An invalid object-store prefix makes the chunk listing fail after the lazy
        // index-header reader has been opened.
        let bucket = BucketClient::new_in_memory("test")
            .for_user("user-1")
            .with_prefix("..");
        let config = Config::default();
        let pool = test_pool(&config);
        let store = test_store(sync_dir.path());

        for attempt in 0..3 {
            let err = store
                .load_block_inner(&meta, &bucket, &pool)
                .expect_err("chunk listing must fail");
            assert!(err.contains("list chunk files"), "{err}");
            assert!(
                pool.tracked_readers().is_empty(),
                "attempt {attempt}: failed load left a lazy reader in the pool"
            );
            assert!(
                pool.loaded_blocks().is_empty(),
                "attempt {attempt}: failed load left a ghost block in the lazy snapshot"
            );
        }
    }

    #[test]
    fn failed_duplicate_add_closes_lazy_index_header_reader() {
        let sync_dir = tempfile::tempdir().unwrap();
        let block_id = Ulid::new();
        let meta = test_meta(block_id, vec!["000001".to_string()]);
        prepare_block_dir(sync_dir.path(), block_id);

        let bucket = BucketClient::new_in_memory("test").for_user("user-1");
        let config = Config::default();
        let pool = test_pool(&config);
        let store = test_store(sync_dir.path());

        store.load_block_inner(&meta, &bucket, &pool).unwrap();
        assert_eq!(1, pool.tracked_readers().len());

        for attempt in 0..3 {
            let err = store
                .load_block_inner(&meta, &bucket, &pool)
                .expect_err("duplicate block add must fail");
            assert!(err.contains("already exists"), "{err}");
            assert_eq!(
                1,
                pool.tracked_readers().len(),
                "attempt {attempt}: failed duplicate add leaked its lazy reader"
            );
            assert_eq!(1, store.block_set.len());
        }
    }
}
