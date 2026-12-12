//! Tenant bucket index: format, storage, background loader, updater and marker helpers.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/tsdb/bucketindex/index.go
//! - github.com/grafana/mimir/pkg/storage/tsdb/bucketindex/storage.go
//! - github.com/grafana/mimir/pkg/storage/tsdb/bucketindex/loader.go
//! - github.com/grafana/mimir/pkg/storage/tsdb/bucketindex/updater.go

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use serde::Deserialize;
use thiserror::Error;
use ulid::Ulid;

use crate::bucket::{BucketClient, BucketError, ObjectAttributes};
use crate::shipper::{
    BlockMeta, BlockMetaCompaction, BlockStats, DeletionMark, SourceType, ThanosMeta,
    DELETION_MARK_FILENAME, META_FILENAME, TSDB_VERSION_1,
};

pub mod index;
pub mod loader;
pub mod storage;
pub mod updater;

pub use index::{
    block_deletion_mark_from_thanos_marker, block_from_thanos_meta, detect_block_segments_format,
    detect_block_segments_format_1_based_6_digits, Block, BlockDeletionMark, BlockDeletionMarks,
    Blocks, Index, Metadata, COMPACTOR_SHARD_ID_EXTERNAL_LABEL, INDEX_COMPRESSED_FILENAME,
    INDEX_FILENAME, INDEX_VERSION_1, INDEX_VERSION_2, SEGMENTS_FORMAT_1_BASED_6_DIGITS,
    SEGMENTS_FORMAT_UNKNOWN,
};
pub use loader::{
    Loader, LoaderConfig, LoaderMetrics, LOADED_METRIC, LOADS_METRIC, LOAD_DURATION_METRIC,
    LOAD_FAILURES_METRIC,
};
pub use storage::{
    delete_index, delete_index_with_bucket, read_index, read_index_with_bucket, write_index,
    write_index_with_bucket,
};
pub use updater::{
    deletion_mark_filepath, is_deletion_mark_filename, is_no_compact_mark_filename,
    list_block_deletion_marks, no_compact_mark_filepath, Updater, MARKERS_PATHNAME,
};

/// Error returned by bucket index operations. Variants mirror the sentinel errors in
/// pkg/storage/tsdb/bucketindex so callers can match them without string comparisons.
#[derive(Debug, Clone, Error)]
pub enum BucketIndexError {
    #[error("bucket index not found")]
    IndexNotFound,
    #[error("bucket index corrupted: {0}")]
    IndexCorrupted(String),
    #[error("meta.json not found")]
    BlockMetaNotFound,
    #[error("meta.json corrupted: {0}")]
    BlockMetaCorrupted(String),
    #[error("block deletion mark not found")]
    BlockDeletionMarkNotFound,
    #[error("block deletion mark corrupted: {0}")]
    BlockDeletionMarkCorrupted(String),
    #[error("context canceled")]
    ContextCanceled,
    #[error("context deadline exceeded")]
    ContextDeadlineExceeded,
    #[error("unexpected block meta version: {0}")]
    UnexpectedBlockMetaVersion(i32),
    #[error("read bucket index: {0}")]
    Read(String),
    #[error("marshal bucket index: {0}")]
    Marshal(String),
    #[error("gzip bucket index: {0}")]
    Gzip(String),
    #[error("upload bucket index: {0}")]
    Upload(String),
    #[error("delete bucket index: {0}")]
    Delete(String),
    #[error("list blocks: {0}")]
    ListBlocks(String),
    #[error("read meta file attributes: {0}")]
    Attributes(String),
    #[error("unexpected block meta version: {path} version: {version}")]
    UnexpectedMetaVersion { path: String, version: i32 },
    #[error("bucket error: {0}")]
    Bucket(Arc<BucketError>),
    #[error("io error: {0}")]
    Io(Arc<std::io::Error>),
    #[error("json error: {0}")]
    Json(String),
    #[error("metrics error: {0}")]
    Metrics(String),
    #[error("{0}")]
    Other(String),
}

impl BucketIndexError {
    pub fn is_index_not_found(&self) -> bool {
        matches!(self, Self::IndexNotFound)
    }

    pub fn is_index_corrupted(&self) -> bool {
        matches!(self, Self::IndexCorrupted(_))
    }

    pub fn is_block_meta_not_found(&self) -> bool {
        matches!(self, Self::BlockMetaNotFound)
    }

    pub fn is_block_meta_corrupted(&self) -> bool {
        matches!(self, Self::BlockMetaCorrupted(_))
    }

    pub fn is_meta_not_found(&self) -> bool {
        self.is_block_meta_not_found()
    }

    pub fn is_meta_corrupted(&self) -> bool {
        self.is_block_meta_corrupted()
    }

    pub fn is_block_deletion_mark_not_found(&self) -> bool {
        matches!(self, Self::BlockDeletionMarkNotFound)
    }

    pub fn is_block_deletion_mark_corrupted(&self) -> bool {
        matches!(self, Self::BlockDeletionMarkCorrupted(_))
    }

    pub fn is_deletion_mark_not_found(&self) -> bool {
        self.is_block_deletion_mark_not_found()
    }

    pub fn is_deletion_mark_corrupted(&self) -> bool {
        self.is_block_deletion_mark_corrupted()
    }

    pub fn is_context_canceled(&self) -> bool {
        matches!(self, Self::ContextCanceled)
    }

    pub fn is_context_deadline_exceeded(&self) -> bool {
        matches!(self, Self::ContextDeadlineExceeded)
    }

    pub fn is_context(&self) -> bool {
        self.is_context_canceled() || self.is_context_deadline_exceeded()
    }

    pub fn is_not_found(&self) -> bool {
        match self {
            Self::IndexNotFound | Self::BlockMetaNotFound | Self::BlockDeletionMarkNotFound => true,
            Self::Bucket(err) => err.is_not_found(),
            _ => false,
        }
    }
}

impl From<BucketError> for BucketIndexError {
    fn from(value: BucketError) -> Self {
        Self::Bucket(Arc::new(value))
    }
}

impl From<std::io::Error> for BucketIndexError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(Arc::new(value))
    }
}

/// Minimal object-storage surface used by the bucket index. It exists so tests can inject
/// failures and model per-user scoping without a real object store.
#[async_trait]
pub trait BucketIndexStore: Send + Sync {
    async fn upload(&self, name: &str, data: Bytes) -> Result<(), BucketIndexError>;
    async fn download(&self, name: &str) -> Result<Bytes, BucketIndexError>;
    async fn delete(&self, name: &str) -> Result<(), BucketIndexError>;
    async fn exists(&self, name: &str) -> Result<bool, BucketIndexError>;
    async fn iter_dir(&self, dir: &str) -> Result<Vec<String>, BucketIndexError>;
    async fn list_all(&self, prefix: &str) -> Result<Vec<String>, BucketIndexError>;
    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketIndexError>;

    /// Returns the tenant-scoped view of this store.
    fn for_user(&self, user_id: &str) -> Arc<dyn BucketIndexStore>;

    fn is_not_found(&self, err: &BucketIndexError) -> bool {
        err.is_not_found()
    }
}

#[async_trait]
impl BucketIndexStore for BucketClient {
    async fn upload(&self, name: &str, data: Bytes) -> Result<(), BucketIndexError> {
        BucketClient::upload(self, name, data)
            .await
            .map_err(BucketIndexError::from)
    }

    async fn download(&self, name: &str) -> Result<Bytes, BucketIndexError> {
        BucketClient::download(self, name)
            .await
            .map_err(BucketIndexError::from)
    }

    async fn delete(&self, name: &str) -> Result<(), BucketIndexError> {
        BucketClient::delete(self, name)
            .await
            .map_err(BucketIndexError::from)
    }

    async fn exists(&self, name: &str) -> Result<bool, BucketIndexError> {
        BucketClient::exists(self, name)
            .await
            .map_err(BucketIndexError::from)
    }

    async fn iter_dir(&self, dir: &str) -> Result<Vec<String>, BucketIndexError> {
        BucketClient::iter_dir(self, dir)
            .await
            .map_err(BucketIndexError::from)
    }

    async fn list_all(&self, prefix: &str) -> Result<Vec<String>, BucketIndexError> {
        BucketClient::list_all(self, prefix)
            .await
            .map_err(BucketIndexError::from)
    }

    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketIndexError> {
        BucketClient::attributes(self, name)
            .await
            .map_err(BucketIndexError::from)
    }

    fn for_user(&self, user_id: &str) -> Arc<dyn BucketIndexStore> {
        Arc::new(BucketClient::for_user(self, user_id))
    }
}

#[async_trait]
impl<T: BucketIndexStore + ?Sized> BucketIndexStore for Arc<T> {
    async fn upload(&self, name: &str, data: Bytes) -> Result<(), BucketIndexError> {
        (**self).upload(name, data).await
    }

    async fn download(&self, name: &str) -> Result<Bytes, BucketIndexError> {
        (**self).download(name).await
    }

    async fn delete(&self, name: &str) -> Result<(), BucketIndexError> {
        (**self).delete(name).await
    }

    async fn exists(&self, name: &str) -> Result<bool, BucketIndexError> {
        (**self).exists(name).await
    }

    async fn iter_dir(&self, dir: &str) -> Result<Vec<String>, BucketIndexError> {
        (**self).iter_dir(dir).await
    }

    async fn list_all(&self, prefix: &str) -> Result<Vec<String>, BucketIndexError> {
        (**self).list_all(prefix).await
    }

    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketIndexError> {
        (**self).attributes(name).await
    }

    fn for_user(&self, user_id: &str) -> Arc<dyn BucketIndexStore> {
        (**self).for_user(user_id)
    }
}

/// Convenience conversion into a shared bucket-index store.
pub trait IntoBucketIndexStore {
    fn into_bucket_index_store(self) -> Arc<dyn BucketIndexStore>;
}

impl IntoBucketIndexStore for Arc<dyn BucketIndexStore> {
    fn into_bucket_index_store(self) -> Arc<dyn BucketIndexStore> {
        self
    }
}

impl IntoBucketIndexStore for Arc<BucketClient> {
    fn into_bucket_index_store(self) -> Arc<dyn BucketIndexStore> {
        self
    }
}

impl IntoBucketIndexStore for BucketClient {
    fn into_bucket_index_store(self) -> Arc<dyn BucketIndexStore> {
        Arc::new(self)
    }
}

impl IntoBucketIndexStore for &BucketClient {
    fn into_bucket_index_store(self) -> Arc<dyn BucketIndexStore> {
        Arc::new(self.clone())
    }
}

pub(crate) fn now_unix_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub(crate) fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

pub(crate) mod ulid_serde {
    use serde::{Deserialize, Deserializer, Serializer};
    use ulid::Ulid;

    pub fn serialize<S: Serializer>(id: &Ulid, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&id.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Ulid, D::Error> {
        let value = String::deserialize(deserializer)?;
        Ulid::from_string(&value).map_err(serde::de::Error::custom)
    }
}

/// Test helper ported from block.MockStorageBlockWithExtLabels.
pub async fn mock_storage_block_with_ext_labels(
    bucket: &BucketClient,
    user_id: &str,
    min_time: i64,
    max_time: i64,
    labels: BTreeMap<String, String>,
) -> Result<BlockMeta, BucketIndexError> {
    let id = Ulid::from_parts(max_time.max(0) as u64, rand::random());
    let meta = BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: BlockStats::default(),
        compaction: BlockMetaCompaction {
            level: 1,
            sources: vec![id],
            ..Default::default()
        },
        version: TSDB_VERSION_1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            labels,
            source: SourceType::Test,
            ..Default::default()
        },
    };
    let content =
        serde_json::to_vec(&meta).map_err(|err| BucketIndexError::Json(err.to_string()))?;
    let user_bucket = bucket.for_user(user_id);
    user_bucket
        .upload(&format!("{id}/{META_FILENAME}"), content)
        .await?;
    user_bucket
        .upload(&format!("{id}/index"), Vec::new())
        .await?;
    Ok(meta)
}

/// Test helper ported from block.MockStorageDeletionMark: writes both the block-local marker
/// and the global marker (what block.BucketWithGlobalMarkers does in Go).
pub async fn mock_storage_deletion_mark(
    bucket: &BucketClient,
    user_id: &str,
    meta: &BlockMeta,
) -> Result<DeletionMark, BucketIndexError> {
    let mark = DeletionMark {
        id: meta.ulid,
        version: crate::shipper::DELETION_MARK_VERSION_1,
        details: String::new(),
        deletion_time: now_unix_secs() - 60,
    };
    let content =
        serde_json::to_vec(&mark).map_err(|err| BucketIndexError::Json(err.to_string()))?;
    let user_bucket = bucket.for_user(user_id);
    user_bucket
        .upload(
            &format!("{}/{DELETION_MARK_FILENAME}", meta.ulid),
            content.clone(),
        )
        .await?;
    user_bucket
        .upload(&deletion_mark_filepath(meta.ulid), content)
        .await?;
    Ok(mark)
}

/// Test helper ported from block.MockNoCompactMark.
pub async fn mock_no_compact_mark(
    bucket: &BucketClient,
    user_id: &str,
    meta: &BlockMeta,
) -> Result<(), BucketIndexError> {
    let mark = crate::shipper::NoCompactMark {
        id: meta.ulid,
        version: crate::shipper::NO_COMPACT_MARK_VERSION_1,
        details: "details".to_string(),
        no_compact_time: now_unix_secs(),
        reason: crate::shipper::NoCompactReason::Manual,
    };
    let content =
        serde_json::to_vec(&mark).map_err(|err| BucketIndexError::Json(err.to_string()))?;
    bucket
        .for_user(user_id)
        .upload(&format!("{}/no-compact-mark.json", meta.ulid), content)
        .await?;
    Ok(())
}

impl PartialEq for BucketIndexError {
    fn eq(&self, other: &Self) -> bool {
        use BucketIndexError::*;
        match (self, other) {
            (IndexNotFound, IndexNotFound)
            | (BlockMetaNotFound, BlockMetaNotFound)
            | (BlockDeletionMarkNotFound, BlockDeletionMarkNotFound)
            | (ContextCanceled, ContextCanceled)
            | (ContextDeadlineExceeded, ContextDeadlineExceeded) => true,
            (IndexCorrupted(a), IndexCorrupted(b))
            | (BlockMetaCorrupted(a), BlockMetaCorrupted(b))
            | (BlockDeletionMarkCorrupted(a), BlockDeletionMarkCorrupted(b))
            | (Read(a), Read(b))
            | (Marshal(a), Marshal(b))
            | (Gzip(a), Gzip(b))
            | (Upload(a), Upload(b))
            | (Delete(a), Delete(b))
            | (ListBlocks(a), ListBlocks(b))
            | (Attributes(a), Attributes(b))
            | (Json(a), Json(b))
            | (Metrics(a), Metrics(b))
            | (Other(a), Other(b)) => a == b,
            (UnexpectedBlockMetaVersion(a), UnexpectedBlockMetaVersion(b)) => a == b,
            (
                UnexpectedMetaVersion {
                    path: pa,
                    version: va,
                },
                UnexpectedMetaVersion {
                    path: pb,
                    version: vb,
                },
            ) => pa == pb && va == vb,
            (Bucket(a), Bucket(b)) => a.to_string() == b.to_string(),
            (Io(a), Io(b)) => a.kind() == b.kind() && a.to_string() == b.to_string(),
            _ => false,
        }
    }
}

impl Eq for BucketIndexError {}
