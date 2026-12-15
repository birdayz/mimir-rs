//! Synchronous bridge to the asynchronous BucketClient API.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/bucket_reader.go
//! (which calls the blocking Thanos objstore API directly).

use std::future::Future;
use std::sync::OnceLock;

use async_trait::async_trait;
use bytes::Bytes;

use crate::bucket::{BucketClient, BucketError, ObjectAttributes};
use crate::indexheader::encoding::error::{EncodingError, Result};
use crate::tsdb_blocks::bucketcache::caching_bucket::CachingBucket;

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

#[async_trait]
impl BucketRead for CachingBucket {
    async fn get_range(
        &self,
        name: &str,
        offset: u64,
        length: u64,
    ) -> std::result::Result<Bytes, BucketError> {
        if offset > i64::MAX as u64 || length > i64::MAX as u64 {
            return self.clone_client().get_range(name, offset, length).await;
        }
        CachingBucket::get_range(self, name, offset as i64, length as i64).await
    }

    async fn attributes(&self, name: &str) -> std::result::Result<ObjectAttributes, BucketError> {
        CachingBucket::attributes(self, name).await
    }

    async fn get(&self, name: &str) -> std::result::Result<Bytes, BucketError> {
        CachingBucket::get(self, name).await
    }

    fn with_expected_not_found(&self) -> std::sync::Arc<dyn BucketRead> {
        std::sync::Arc::new(CachingBucket::with_expected_not_found(self))
    }
}

#[async_trait]
impl BucketRead for std::sync::Arc<CachingBucket> {
    async fn get_range(
        &self,
        name: &str,
        offset: u64,
        length: u64,
    ) -> std::result::Result<Bytes, BucketError> {
        BucketRead::get_range(self.as_ref(), name, offset, length).await
    }

    async fn attributes(&self, name: &str) -> std::result::Result<ObjectAttributes, BucketError> {
        BucketRead::attributes(self.as_ref(), name).await
    }

    async fn get(&self, name: &str) -> std::result::Result<Bytes, BucketError> {
        BucketRead::get(self.as_ref(), name).await
    }

    fn with_expected_not_found(&self) -> std::sync::Arc<dyn BucketRead> {
        BucketRead::with_expected_not_found(self.as_ref())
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

impl IntoBucketRead for CachingBucket {
    fn into_bucket_read(self) -> std::sync::Arc<dyn BucketRead> {
        std::sync::Arc::new(self)
    }
}

impl IntoBucketRead for std::sync::Arc<CachingBucket> {
    fn into_bucket_read(self) -> std::sync::Arc<dyn BucketRead> {
        self
    }
}

impl IntoBucketRead for std::sync::Arc<dyn BucketRead> {
    fn into_bucket_read(self) -> std::sync::Arc<dyn BucketRead> {
        self
    }
}

type BucketJob = Box<dyn FnOnce(&tokio::runtime::Runtime) + Send + 'static>;

fn bucket_worker() -> Result<&'static std::sync::mpsc::Sender<BucketJob>> {
    static WORKER: OnceLock<std::result::Result<std::sync::mpsc::Sender<BucketJob>, String>> =
        OnceLock::new();
    match WORKER.get_or_init(|| {
        let (tx, rx) = std::sync::mpsc::channel::<BucketJob>();
        std::thread::Builder::new()
            .name("indexheader-bucket-io".to_string())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build();
                match runtime {
                    Ok(runtime) => {
                        while let Ok(job) = rx.recv() {
                            job(&runtime);
                        }
                    }
                    Err(err) => eprintln!("failed to create bucket I/O runtime: {err}"),
                }
            })
            .map_err(|err| err.to_string())?;
        Ok(tx)
    }) {
        Ok(tx) => Ok(tx),
        Err(err) => Err(EncodingError::message(format!(
            "failed to start bucket I/O worker: {err}"
        ))),
    }
}

fn shared_runtime() -> Result<&'static tokio::runtime::Runtime> {
    static RUNTIME: OnceLock<std::result::Result<tokio::runtime::Runtime, String>> =
        OnceLock::new();
    match RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| err.to_string())
    }) {
        Ok(runtime) => Ok(runtime),
        Err(err) => Err(EncodingError::message(format!(
            "failed to create shared bucket I/O runtime: {err}"
        ))),
    }
}

tokio::task_local! {
    pub(crate) static SCAN_CANCEL: tokio::sync::watch::Receiver<()>;
}

pub(crate) fn block_on_bucket<T, F>(future: F) -> Result<T>
where
    T: Send + 'static,
    F: Future<Output = std::result::Result<T, BucketError>> + Send + 'static,
{
    let cancellation = SCAN_CANCEL.try_with(Clone::clone).ok();
    let future = async move {
        match cancellation {
            Some(mut rx) => tokio::select! {
                biased;
                _ = rx.changed() => Err(BucketError::Io(std::io::Error::from(std::io::ErrorKind::Interrupted))),
                result = future => result,
            },
            None => future.await,
        }
    };
    let map = |r: std::result::Result<T, BucketError>| r.map_err(EncodingError::from);
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            map(tokio::task::block_in_place(|| handle.block_on(future)))
        }
        Ok(_) => {
            let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
            bucket_worker()?
                .send(Box::new(move |runtime| {
                    let _ = result_tx.send(runtime.block_on(future));
                }))
                .map_err(|_| EncodingError::message("bucket I/O worker stopped"))?;
            match result_rx.recv() {
                Ok(result) => map(result),
                Err(_) => Err(EncodingError::message("bucket I/O worker dropped result")),
            }
        }
        Err(_) => map(shared_runtime()?.block_on(future)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct OkBucket;

    #[async_trait]
    impl BucketRead for OkBucket {
        async fn get_range(
            &self,
            _name: &str,
            _offset: u64,
            _length: u64,
        ) -> std::result::Result<Bytes, BucketError> {
            Ok(Bytes::from_static(b"ok"))
        }

        async fn attributes(
            &self,
            _name: &str,
        ) -> std::result::Result<ObjectAttributes, BucketError> {
            Err(BucketError::NotFound("unused".into()))
        }

        async fn get(&self, _name: &str) -> std::result::Result<Bytes, BucketError> {
            Ok(Bytes::from_static(b"ok"))
        }

        fn with_expected_not_found(&self) -> std::sync::Arc<dyn BucketRead> {
            std::sync::Arc::new(OkBucket)
        }
    }

    #[test]
    fn current_thread_runtime_uses_worker_without_per_call_thread() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            for _ in 0..100 {
                let bucket = OkBucket;
                let value = block_on_bucket(async move { bucket.get_range("obj", 0, 2).await })
                    .expect("bucket read");
                assert_eq!(value, Bytes::from_static(b"ok"));
            }
        });
    }

    #[test]
    fn dyn_bucket_read_routes_attributes_content_subrange_and_expected_not_found_through_caching_bucket() {
        use std::sync::Arc;
        use std::time::Duration;
        use crate::tsdb_blocks::bucketcache::{
            CacheHandle, CachingBucket, CachingBucketConfig, MockRemoteCache,
        };
        use crate::BucketClient;

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let raw = BucketClient::new_in_memory("test-bkt");
            let user_raw = raw.for_user("tenant-a");
            let payload = b"0123456789abcdef".to_vec();
            user_raw
                .upload("01AAAAAAAAAAAAAAAAAAAAAAAA/index", payload.clone())
                .await
                .unwrap();

            let mock = MockRemoteCache::new();
            let cache: CacheHandle = Arc::new(mock.clone());
            let mut cfg = CachingBucketConfig::new();
            cfg.cache_attributes("attrs", cache.clone(), |_| true, Duration::from_secs(300));
            cfg.cache_get(
                "content",
                cache.clone(),
                |_| true,
                1024,
                Duration::from_secs(300),
                Duration::from_secs(300),
                Duration::from_secs(60),
            );
            cfg.cache_get_range(
                "subrange",
                cache.clone(),
                |_| true,
                4,
                cache,
                Duration::from_secs(300),
                Duration::from_secs(300),
                16,
            );
            let reg = prometheus::Registry::new();
            let caching = CachingBucket::new("store-gateway", "test-bkt", raw, cfg, &reg)
                .unwrap()
                .for_user("tenant-a");

            let reader: Arc<dyn BucketRead> = Arc::new(caching);
            let path = "01AAAAAAAAAAAAAAAAAAAAAAAA/index";

            // Cold + warm calls for attributes, get, get_range, and through with_expected_not_found().
            let a1 = reader.attributes(path).await.unwrap();
            let a2 = reader.with_expected_not_found().attributes(path).await.unwrap();
            assert_eq!(a1.size, payload.len() as u64);
            assert_eq!(a2.size, payload.len() as u64);

            let g1 = reader.get(path).await.unwrap();
            let g2 = reader.with_expected_not_found().get(path).await.unwrap();
            assert_eq!(g1.as_ref(), payload.as_slice());
            assert_eq!(g2.as_ref(), payload.as_slice());

            let r1 = reader.get_range(path, 4, 4).await.unwrap();
            let r2 = reader.with_expected_not_found().get_range(path, 4, 4).await.unwrap();
            assert_eq!(r1.as_ref(), b"4567");
            assert_eq!(r2.as_ref(), b"4567");

            let mut hits = std::collections::HashMap::<(String, String), f64>::new();
            for mf in reg.gather() {
                if mf.get_name() == "thanos_store_bucket_cache_operation_hits_total" {
                    for m in mf.get_metric() {
                        let mut cfg_lbl = String::new();
                        let mut op_lbl = String::new();
                        for lp in m.get_label() {
                            if lp.get_name() == "config" {
                                cfg_lbl = lp.get_value().to_string();
                            } else if lp.get_name() == "operation" {
                                op_lbl = lp.get_value().to_string();
                            }
                        }
                        *hits.entry((cfg_lbl, op_lbl)).or_default() += m.get_counter().get_value();
                    }
                }
            }
            assert!(
                hits.get(&("attrs".to_string(), "attributes".to_string())).copied().unwrap_or(0.0) >= 1.0,
                "expected attributes cache hit, got {hits:?}"
            );
            assert!(
                hits.get(&("content".to_string(), "get".to_string())).copied().unwrap_or(0.0) >= 1.0,
                "expected content get cache hit, got {hits:?}"
            );
            assert!(
                hits.get(&("subrange".to_string(), "get_range".to_string())).copied().unwrap_or(0.0) >= 1.0,
                "expected subrange get_range cache hit, got {hits:?}"
            );
        });
    }
}
