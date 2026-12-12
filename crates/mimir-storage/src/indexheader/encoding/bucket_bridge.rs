//! Synchronous bridge to the asynchronous BucketClient API.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/bucket_reader.go
//! (which calls the blocking Thanos objstore API directly).

use std::future::Future;

use async_trait::async_trait;
use bytes::Bytes;

use crate::bucket::{BucketClient, BucketError, ObjectAttributes};
use crate::indexheader::encoding::error::{EncodingError, Result};

/// Object-storage read operations required by the index-header readers.
#[async_trait]
pub trait BucketRead: Send + Sync {
    async fn get_range(
        &self,
        name: &str,
        offset: u64,
        length: u64,
    ) -> std::result::Result<Bytes, BucketError>;

    async fn attributes(&self, name: &str) -> std::result::Result<ObjectAttributes, BucketError>;

    /// Downloads an entire object (Thanos Get).
    async fn get(&self, name: &str) -> std::result::Result<Bytes, BucketError>;

    /// Returns a view that treats NotFound as an expected error.
    fn with_expected_not_found(&self) -> std::sync::Arc<dyn BucketRead>;
}

#[async_trait]
impl BucketRead for BucketClient {
    async fn get_range(
        &self,
        name: &str,
        offset: u64,
        length: u64,
    ) -> std::result::Result<Bytes, BucketError> {
        BucketClient::get_range(self, name, offset, length).await
    }

    async fn attributes(&self, name: &str) -> std::result::Result<ObjectAttributes, BucketError> {
        BucketClient::attributes(self, name).await
    }

    async fn get(&self, name: &str) -> std::result::Result<Bytes, BucketError> {
        self.download(name).await
    }

    fn with_expected_not_found(&self) -> std::sync::Arc<dyn BucketRead> {
        std::sync::Arc::new(BucketClient::with_expected_not_found(self))
    }
}

#[async_trait]
impl BucketRead for std::sync::Arc<BucketClient> {
    async fn get_range(
        &self,
        name: &str,
        offset: u64,
        length: u64,
    ) -> std::result::Result<Bytes, BucketError> {
        BucketClient::get_range(self.as_ref(), name, offset, length).await
    }

    async fn attributes(&self, name: &str) -> std::result::Result<ObjectAttributes, BucketError> {
        BucketClient::attributes(self.as_ref(), name).await
    }

    async fn get(&self, name: &str) -> std::result::Result<Bytes, BucketError> {
        BucketClient::download(self.as_ref(), name).await
    }

    fn with_expected_not_found(&self) -> std::sync::Arc<dyn BucketRead> {
        std::sync::Arc::new(BucketClient::with_expected_not_found(self.as_ref()))
    }
}

/// Converts a bucket implementation into the shared trait object used by readers.
pub trait IntoBucketRead {
    fn into_bucket_read(self) -> std::sync::Arc<dyn BucketRead>;
}

impl IntoBucketRead for BucketClient {
    fn into_bucket_read(self) -> std::sync::Arc<dyn BucketRead> {
        std::sync::Arc::new(self)
    }
}

impl IntoBucketRead for std::sync::Arc<BucketClient> {
    fn into_bucket_read(self) -> std::sync::Arc<dyn BucketRead> {
        self
    }
}

impl IntoBucketRead for std::sync::Arc<dyn BucketRead> {
    fn into_bucket_read(self) -> std::sync::Arc<dyn BucketRead> {
        self
    }
}

pub(crate) fn block_on_bucket<T, F>(future: F) -> Result<T>
where
    T: Send + 'static,
    F: Future<Output = std::result::Result<T, BucketError>> + Send + 'static,
{
    let map = |r: std::result::Result<T, BucketError>| r.map_err(EncodingError::from);
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            map(tokio::task::block_in_place(|| handle.block_on(future)))
        }
        Ok(_) => {
            let join = std::thread::Builder::new()
                .name("indexheader-bucket-io".to_string())
                .spawn(move || -> std::result::Result<T, BucketError> {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(BucketError::Io)?;
                    runtime.block_on(future)
                })
                .map_err(EncodingError::Io)?;
            match join.join() {
                Ok(result) => map(result),
                Err(_) => Err(EncodingError::message("bucket I/O helper thread panicked")),
            }
        }
        Err(_) => {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(EncodingError::Io)?;
            map(runtime.block_on(future))
        }
    }
}
