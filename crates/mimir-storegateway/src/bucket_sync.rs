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
        let bkt: Arc<dyn BucketRead> = match &self.caching_bucket {
            Some(caching) => Arc::new(caching.clone()),
            None => Arc::new(bucket.clone()),
        };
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
        if let Err(err) = close_result {
            tracing::warn!(block = %id, %err, "closing the index-header reader failed");
        }
        if let Some(pool) = &self.index_reader_pool {
            pool.record_on_disk_index_header_removal(&block.dir);
        }
        std::fs::remove_dir_all(&block.dir).map_err(|e| e.to_string())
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
            for id in self.block_set.open_blocks_ulids() {
                let _ = self.remove_block_and_close(id);
            }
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

        for meta in metas.values() {
            if self.block_set.contains(meta.ulid) {
                continue;
            }
            self.metrics.block_loads.inc();
            if let Err(err) = self.load_block(meta, bucket, reader_pool) {
                self.metrics.block_load_failures.inc();
                tracing::warn!(block = %meta.ulid, %err, "loading block failed");
            }
        }

        for id in self.block_set.open_blocks_ulids() {
            if metas.contains_key(&id) {
                continue;
            }
            if let Err(err) = self.remove_block_and_close(id) {
                self.metrics.block_drop_failures.inc();
                tracing::warn!(block = %id, %err, "drop of outdated block failed");
            }
        }
        Ok(())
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
