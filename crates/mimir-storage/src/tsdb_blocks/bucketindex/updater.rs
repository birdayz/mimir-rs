//! Bucket index updater.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/bucketindex/updater.go
//!
//! The global marker path helpers (block.DeletionMarkFilepath,
//! block.ListBlockDeletionMarks) are implemented locally because the task scope does not
//! include touching the sibling block module.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;
use ulid::Ulid;

use crate::bucket::BucketClient;
use crate::shipper::{
    is_block_dir, BlockMeta, DeletionMark, DELETION_MARK_FILENAME, DELETION_MARK_VERSION_1,
    META_FILENAME, NO_COMPACT_MARK_FILENAME, TSDB_VERSION_1,
};

use super::index::{
    block_deletion_mark_from_thanos_marker, block_from_thanos_meta, Block, BlockDeletionMark,
    BlockDeletionMarks, Blocks, Index, INDEX_VERSION_2,
};
use super::{now_unix_secs, BucketIndexError, BucketIndexStore, IntoBucketIndexStore};

pub const MARKERS_PATHNAME: &str = "markers";

/// block.DeletionMarkFilepath: markers/<block>-deletion-mark.json
pub fn deletion_mark_filepath(block_id: Ulid) -> String {
    format!("{MARKERS_PATHNAME}/{block_id}-{DELETION_MARK_FILENAME}")
}

/// block.NoCompactMarkFilepath: markers/<block>-no-compact-mark.json
pub fn no_compact_mark_filepath(block_id: Ulid) -> String {
    format!("{MARKERS_PATHNAME}/{block_id}-{NO_COMPACT_MARK_FILENAME}")
}

fn is_mark_filename(name: &str, mark_filename: &str) -> (Ulid, bool) {
    let Some((first, second)) = name.split_once('-') else {
        return (Ulid::nil(), false);
    };
    if second != mark_filename {
        return (Ulid::nil(), false);
    }
    match Ulid::from_string(go_base(first)) {
        Ok(id) => (id, true),
        Err(_) => (Ulid::nil(), false),
    }
}

/// block.IsDeletionMarkFilename.
pub fn is_deletion_mark_filename(name: &str) -> (Ulid, bool) {
    is_mark_filename(name, DELETION_MARK_FILENAME)
}

/// block.IsNoCompactMarkFilename.
pub fn is_no_compact_mark_filename(name: &str) -> (Ulid, bool) {
    is_mark_filename(name, NO_COMPACT_MARK_FILENAME)
}

/// block.ListBlockDeletionMarks looks for block deletion marks in the global markers location.
pub async fn list_block_deletion_marks(
    bkt: &dyn BucketIndexStore,
) -> Result<HashSet<Ulid>, BucketIndexError> {
    let mut discovered = HashSet::new();
    for name in bkt.iter_dir(&format!("{MARKERS_PATHNAME}/")).await? {
        let (id, ok) = is_deletion_mark_filename(go_base(&name));
        if ok {
            discovered.insert(id);
        }
    }
    Ok(discovered)
}

fn go_base(p: &str) -> &str {
    if p.is_empty() {
        return ".";
    }
    let trimmed = p.trim_end_matches('/');
    if trimmed.is_empty() {
        return "/";
    }
    match trimmed.rfind('/') {
        Some(i) => &trimmed[i + 1..],
        None => trimmed,
    }
}

/// Updater generates an updated in-memory bucket index.
#[derive(Clone)]
pub struct Updater {
    bkt: Arc<dyn BucketIndexStore>,
    get_deletion_markers_concurrency: usize,
    update_blocks_concurrency: usize,
}

impl Updater {
    pub fn new(
        bkt: impl IntoBucketIndexStore,
        user_id: &str,
        get_deletion_markers_concurrency: usize,
        update_blocks_concurrency: usize,
    ) -> Self {
        Self {
            bkt: bkt.into_bucket_index_store().for_user(user_id),
            get_deletion_markers_concurrency: get_deletion_markers_concurrency.max(1),
            update_blocks_concurrency: update_blocks_concurrency.max(1),
        }
    }

    pub fn for_bucket(
        bkt: &BucketClient,
        user_id: &str,
        get_deletion_markers_concurrency: usize,
        update_blocks_concurrency: usize,
    ) -> Self {
        Self::new(
            bkt,
            user_id,
            get_deletion_markers_concurrency,
            update_blocks_concurrency,
        )
    }

    /// UpdateIndex generates the bucket index and returns it, without storing it to storage.
    /// If the old index is not passed in input, then the bucket index will be generated from scratch.
    pub async fn update_index(
        &self,
        old: Option<&Index>,
    ) -> Result<(Index, HashMap<Ulid, BucketIndexError>), BucketIndexError> {
        let mut old_blocks: Vec<Block> = Vec::new();
        let mut old_block_deletion_marks: Vec<BlockDeletionMark> = Vec::new();

        // Use the old index if provided, and it is using the latest version format.
        if let Some(old) = old {
            if old.version == INDEX_VERSION_2 {
                old_blocks = old.blocks.0.clone();
                old_block_deletion_marks = old.block_deletion_marks.0.clone();
            }
        }

        // It's important to list and update deletion marks *before* we list the blocks in the
        // bucket in order to avoid a race condition in case there are 2 processes updating the
        // bucket index at the same time.
        let (block_deletion_marks, upd_partials) = self
            .update_block_deletion_marks(&old_block_deletion_marks)
            .await?;
        let (blocks, mut partials) = self.update_blocks(old_blocks).await?;

        // Merge blocks with inconsistent deletion marks and partial blocks related to
        // inaccessible meta.json, giving priority to errors from missing or corrupted meta.json.
        for (id, err) in upd_partials {
            partials.entry(id).or_insert(err);
        }

        Ok((
            Index {
                version: INDEX_VERSION_2,
                blocks: Blocks(blocks),
                block_deletion_marks: BlockDeletionMarks(block_deletion_marks),
                updated_at: now_unix_secs(),
            },
            partials,
        ))
    }

    async fn update_blocks(
        &self,
        old: Vec<Block>,
    ) -> Result<(Vec<Block>, HashMap<Ulid, BucketIndexError>), BucketIndexError> {
        let mut discovered: HashSet<Ulid> = HashSet::new();
        for name in self
            .bkt
            .iter_dir("")
            .await
            .map_err(|err| BucketIndexError::Other(format!("list blocks: {err}")))?
        {
            if let (id, true) = is_block_dir(go_base(&name)) {
                discovered.insert(id);
            }
        }

        // Since blocks are immutable, all blocks already existing in the index can just be copied.
        let mut blocks = Vec::new();
        for b in &old {
            if discovered.remove(&b.id) {
                blocks.push(b.clone());
            }
        }

        let discovered: Vec<Ulid> = discovered.into_iter().collect();
        let partials: Arc<Mutex<HashMap<Ulid, BucketIndexError>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let mut updated_blocks = Vec::new();
        for chunk in discovered.chunks(self.update_blocks_concurrency) {
            let mut handles = Vec::new();
            for id in chunk.iter().copied() {
                let bkt = Arc::clone(&self.bkt);
                let partials = Arc::clone(&partials);
                handles.push(tokio::spawn(async move {
                    match update_block_index_entry(bkt.as_ref(), id).await {
                        Ok(b) => Ok(Some(b)),
                        Err(err) if err.is_block_meta_not_found() => {
                            partials.lock().await.insert(id, err);
                            Ok(None)
                        }
                        Err(err) if err.is_block_meta_corrupted() => {
                            partials.lock().await.insert(id, err);
                            Ok(None)
                        }
                        Err(err) => Err(err),
                    }
                }));
            }
            for handle in handles {
                match handle.await {
                    Ok(Ok(Some(b))) => updated_blocks.push(b),
                    Ok(Ok(None)) => {}
                    Ok(Err(err)) => return Err(err),
                    Err(err) => {
                        return Err(BucketIndexError::Other(format!(
                            "update block task failed: {err}"
                        )))
                    }
                }
            }
        }

        blocks.extend(updated_blocks);
        let partials = Arc::try_unwrap(partials)
            .map_err(|_| BucketIndexError::Other("failed to collect partials".to_string()))?
            .into_inner();
        Ok((blocks, partials))
    }

    async fn update_block_deletion_marks(
        &self,
        old: &[BlockDeletionMark],
    ) -> Result<(Vec<BlockDeletionMark>, HashMap<Ulid, BucketIndexError>), BucketIndexError> {
        let mut out = Vec::with_capacity(old.len());
        let mut partials: HashMap<Ulid, BucketIndexError> = HashMap::new();

        // Find all markers in the storage.
        let mut discovered = list_block_deletion_marks(self.bkt.as_ref()).await?;

        // Since deletion marks are immutable, all markers already existing in the index can just be copied.
        for m in old {
            if discovered.remove(&m.id) {
                out.push(m.clone());
            }
        }

        let discovered: Vec<Ulid> = discovered.into_iter().collect();
        for chunk in discovered.chunks(self.get_deletion_markers_concurrency) {
            let mut handles = Vec::new();
            for id in chunk.iter().copied() {
                let bkt = Arc::clone(&self.bkt);
                handles.push(tokio::spawn(async move {
                    match update_block_deletion_mark_index_entry(bkt.as_ref(), id).await {
                        Ok(mark) => Ok(MarkUpdate::Mark(mark)),
                        Err(err) if err.is_block_deletion_mark_not_found() => {
                            // This could happen if the block is permanently deleted between the
                            // "list objects" and now.
                            if is_dir_empty(bkt.as_ref(), id).await {
                                let _ = bkt.delete(&deletion_mark_filepath(id)).await;
                                return Ok(MarkUpdate::Skip);
                            }
                            Ok(MarkUpdate::Partial(id))
                        }
                        Err(err) if err.is_block_deletion_mark_corrupted() => Ok(MarkUpdate::Skip),
                        Err(err) => Err(err),
                    }
                }));
            }
            for handle in handles {
                match handle.await {
                    Ok(Ok(MarkUpdate::Mark(mark))) => out.push(mark),
                    Ok(Ok(MarkUpdate::Partial(id))) => {
                        partials.insert(id, BucketIndexError::BlockDeletionMarkNotFound);
                    }
                    Ok(Ok(MarkUpdate::Skip)) => {}
                    Ok(Err(err)) => return Err(err),
                    Err(err) => {
                        return Err(BucketIndexError::Other(format!(
                            "update deletion mark task failed: {err}"
                        )))
                    }
                }
            }
        }

        Ok((out, partials))
    }
}

/// Ported from Updater.updateBlockIndexEntry.
async fn update_block_index_entry(
    bkt: &dyn BucketIndexStore,
    id: Ulid,
) -> Result<Block, BucketIndexError> {
    let meta_file = format!("{id}/{META_FILENAME}");

    let data = match tokio::time::timeout(Duration::from_secs(60), bkt.download(&meta_file)).await {
        Err(_) => return Err(BucketIndexError::ContextDeadlineExceeded),
        Ok(Ok(data)) => data,
        Ok(Err(err)) if bkt.is_not_found(&err) => return Err(BucketIndexError::BlockMetaNotFound),
        Ok(Err(err)) => {
            return Err(BucketIndexError::Other(format!(
                "get block meta file: {meta_file}: {err}"
            )))
        }
    };

    let meta: BlockMeta = serde_json::from_slice(&data).map_err(|err| {
        BucketIndexError::BlockMetaCorrupted(format!(
            "unmarshal block meta file {meta_file}: {err}"
        ))
    })?;

    if meta.version != TSDB_VERSION_1 {
        return Err(BucketIndexError::Other(format!(
            "unexpected block meta version: {meta_file} version: {}",
            meta.version
        )));
    }

    let mut block = block_from_thanos_meta(&meta);
    let attrs =
        match tokio::time::timeout(Duration::from_secs(60), bkt.attributes(&meta_file)).await {
            Err(_) => return Err(BucketIndexError::ContextDeadlineExceeded),
            Ok(result) => result.map_err(|err| {
                BucketIndexError::Other(format!("read meta file attributes: {meta_file}: {err}"))
            })?,
        };
    block.uploaded_at = attrs.last_modified_unix_secs;
    Ok(block)
}

enum MarkUpdate {
    Mark(BlockDeletionMark),
    Partial(Ulid),
    Skip,
}

/// Ported from Updater.updateBlockDeletionMarkIndexEntry.
async fn update_block_deletion_mark_index_entry(
    bkt: &dyn BucketIndexStore,
    id: Ulid,
) -> Result<BlockDeletionMark, BucketIndexError> {
    let marker_file = format!("{id}/{DELETION_MARK_FILENAME}");
    let data = match bkt.download(&marker_file).await {
        Ok(data) => data,
        Err(err) if bkt.is_not_found(&err) => {
            return Err(BucketIndexError::BlockDeletionMarkNotFound)
        }
        Err(err) => {
            return Err(BucketIndexError::Other(format!(
                "get file: {marker_file}: {err}"
            )))
        }
    };

    let mark: DeletionMark = serde_json::from_slice(&data).map_err(|err| {
        BucketIndexError::BlockDeletionMarkCorrupted(format!(
            "unmarshal marker JSON file: {marker_file}; err: {err}"
        ))
    })?;

    if mark.version != DELETION_MARK_VERSION_1 {
        return Err(BucketIndexError::Other(format!(
            "unexpected deletion-mark file version {}, expected {}",
            mark.version, DELETION_MARK_VERSION_1
        )));
    }

    Ok(block_deletion_mark_from_thanos_marker(&mark))
}

async fn is_dir_empty(bkt: &dyn BucketIndexStore, id: Ulid) -> bool {
    // Go ignores the error here; the callback only flips the flag when an entry is listed.
    bkt.iter_dir(&format!("{id}/"))
        .await
        .map(|entries| entries.is_empty())
        .unwrap_or(true)
}
