//! Bucket index persistence.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/bucketindex/storage.go

use std::io::{Read, Write};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use flate2::read::GzDecoder;
use flate2::Compression;

use super::index::{Index, INDEX_COMPRESSED_FILENAME, INDEX_FILENAME};
use super::{BucketIndexError, BucketIndexStore, IntoBucketIndexStore};

/// Reads, parses and returns a bucket index from the bucket.
///
/// Mirrors ReadIndex, which applies a one-minute timeout around the storage read.
pub async fn read_index(
    bkt: impl IntoBucketIndexStore,
    user_id: &str,
) -> Result<Index, BucketIndexError> {
    read_index_with_bucket(bkt.into_bucket_index_store(), user_id).await
}

/// Bucket-injectable variant of read_index.
pub async fn read_index_with_bucket(
    bkt: Arc<dyn BucketIndexStore>,
    user_id: &str,
) -> Result<Index, BucketIndexError> {
    let user_bkt = bkt.for_user(user_id);

    // ReadIndex has a hard-coded one-minute timeout to protect against unbounded reads.
    let data = match tokio::time::timeout(
        Duration::from_secs(60),
        user_bkt.download(INDEX_COMPRESSED_FILENAME),
    )
    .await
    {
        Err(_) => return Err(BucketIndexError::ContextDeadlineExceeded),
        Ok(Ok(data)) => data,
        Ok(Err(err)) if user_bkt.is_not_found(&err) => return Err(BucketIndexError::IndexNotFound),
        Ok(Err(err)) => {
            return Err(match err {
                BucketIndexError::ContextCanceled | BucketIndexError::ContextDeadlineExceeded => {
                    err
                }
                other => BucketIndexError::Other(format!("read bucket index: {other}")),
            });
        }
    };

    let mut decoder = GzDecoder::new(&data[..]);
    let mut json = Vec::new();
    if let Err(err) = decoder.read_to_end(&mut json) {
        return Err(wrap_corrupted_error(err));
    }

    serde_json::from_slice::<Index>(&json)
        .map_err(|err| wrap_corrupted_error_message(err.to_string()))
}

fn wrap_corrupted_error(err: std::io::Error) -> BucketIndexError {
    if matches!(
        err.kind(),
        std::io::ErrorKind::Interrupted | std::io::ErrorKind::TimedOut
    ) {
        return BucketIndexError::ContextCanceled;
    }
    wrap_corrupted_error_message(err.to_string())
}

fn wrap_corrupted_error_message(message: String) -> BucketIndexError {
    BucketIndexError::IndexCorrupted(message)
}

/// Uploads the provided index to the storage.
pub async fn write_index(
    bkt: impl IntoBucketIndexStore,
    user_id: &str,
    idx: &Index,
) -> Result<(), BucketIndexError> {
    write_index_with_bucket(bkt.into_bucket_index_store(), user_id, idx).await
}

/// Bucket-injectable variant of write_index.
pub async fn write_index_with_bucket(
    bkt: Arc<dyn BucketIndexStore>,
    user_id: &str,
    idx: &Index,
) -> Result<(), BucketIndexError> {
    let user_bkt = bkt.for_user(user_id);

    let content = serde_json::to_vec(idx)
        .map_err(|err| BucketIndexError::Json(format!("marshal bucket index: {err}")))?;

    let mut encoder = flate2::GzBuilder::new()
        .filename(INDEX_FILENAME)
        .write(Vec::new(), Compression::default());
    encoder
        .write_all(&content)
        .map_err(|err| BucketIndexError::Other(format!("gzip bucket index: {err}")))?;
    let gz = encoder
        .finish()
        .map_err(|err| BucketIndexError::Other(format!("close gzip bucket index: {err}")))?;

    user_bkt
        .upload(INDEX_COMPRESSED_FILENAME, Bytes::from(gz))
        .await
        .map_err(|err| BucketIndexError::Other(format!("upload bucket index: {err}")))
}

/// Deletes the bucket index from the storage. No error is returned if the index does not exist.
pub async fn delete_index(
    bkt: impl IntoBucketIndexStore,
    user_id: &str,
) -> Result<(), BucketIndexError> {
    delete_index_with_bucket(bkt.into_bucket_index_store(), user_id).await
}

/// Bucket-injectable variant of delete_index.
pub async fn delete_index_with_bucket(
    bkt: Arc<dyn BucketIndexStore>,
    user_id: &str,
) -> Result<(), BucketIndexError> {
    let user_bkt = bkt.for_user(user_id);
    match user_bkt.delete(INDEX_COMPRESSED_FILENAME).await {
        Ok(()) => Ok(()),
        Err(err) if user_bkt.is_not_found(&err) => Ok(()),
        Err(err) => Err(BucketIndexError::Other(format!(
            "delete bucket index: {err}"
        ))),
    }
}
