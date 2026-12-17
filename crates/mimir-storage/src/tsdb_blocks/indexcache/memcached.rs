//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/indexcache/cache.go (newMemcachedIndexCache).

use std::collections::HashMap;
use std::future::Future;
use std::sync::{mpsc, Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use mimir_cache::{Cache, CacheContext, CacheError, MemcachedClient, MemcachedClientConfig};
use prometheus::Registry;
use tokio::runtime::{Builder, Runtime};

use super::cache::{IndexCache, IndexCacheError};
use super::remote::{RemoteCache, RemoteCacheError, RemoteIndexCache};
use super::tracing::new_tracing_index_cache_with_enabled;
use crate::ingest::labeled_registry::register_labeled_child;

// IndexCache has a synchronous API. Its DNS refresh, async writes and socket
// reactor must keep running even when a fetch blocks the caller's only thread.
fn io_runtime() -> Result<&'static Runtime, IndexCacheError> {
    static IO: OnceLock<Result<Runtime, std::io::Error>> = OnceLock::new();
    IO.get_or_init(|| {
        Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("index-cache-io")
            .enable_all()
            .build()
    })
    .as_ref()
    .map_err(|e| IndexCacheError::new(e.to_string()))
}

pub(super) fn new_cache(
    config: MemcachedClientConfig,
    registry: Option<&Registry>,
) -> Result<Arc<dyn IndexCache>, IndexCacheError> {
    let client_error =
        |e: CacheError| IndexCacheError::new(format!("create index cache memcached client: {e}"));
    config.validate().map_err(client_error)?;
    if config.max_async_buffer_size == 0
        || config.max_async_buffer_size > tokio::sync::Semaphore::MAX_PERMITS
    {
        return Err(IndexCacheError::new(
            "create index cache memcached client: invalid async queue capacity",
        ));
    }
    let io = io_runtime()?;
    let child = registry
        .map(|_| Registry::new_custom(Some("thanos".into()), None))
        .transpose()
        .map_err(|e| IndexCacheError::new(e.to_string()))?;
    let client_registry = child.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    io.spawn_blocking(move || {
        let result = MemcachedClient::new_with_config_and_registry(
            None,
            "index-cache",
            config,
            client_registry,
        );
        let _ = tx.send(result);
    });
    let client = Arc::new(
        rx.recv()
            .map_err(|e| IndexCacheError::new(e.to_string()))?
            .map_err(client_error)?,
    );
    {
        let _guard = io.enter();
        client.start_resolve_addrs_loop();
    }
    let remote = Arc::new(MemcachedBackend { client, io });
    if let (Some(parent), Some(child)) = (registry, child) {
        register_labeled_child(parent, child, &[])
            .map_err(|e| IndexCacheError::new(e.to_string()))?;
    }
    let cache =
        Arc::new(RemoteIndexCache::new(remote, registry).map_err(|e| {
            IndexCacheError::new(format!("create memcached-based index cache: {e}"))
        })?);
    Ok(new_tracing_index_cache_with_enabled(
        cache,
        Arc::new(|line| tracing::debug!("{line}")),
        Arc::new(|| tracing::enabled!(tracing::Level::DEBUG)),
    ))
}

struct MemcachedBackend {
    client: Arc<MemcachedClient>,
    io: &'static Runtime,
}

impl MemcachedBackend {
    async fn on_io<T, F>(
        &self,
        operation: impl FnOnce(Arc<MemcachedClient>) -> F,
    ) -> Result<T, RemoteCacheError>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        self.io
            .spawn(operation(self.client.clone()))
            .await
            .map_err(|err| RemoteCacheError::new(err.to_string()))
    }
}

impl Drop for MemcachedBackend {
    fn drop(&mut self) {
        let _guard = self.io.enter();
        self.client.stop_client();
    }
}

fn remote_error(error: CacheError) -> RemoteCacheError {
    RemoteCacheError::new(error.to_string())
}

#[async_trait]
impl RemoteCache for MemcachedBackend {
    async fn get_multi(&self, keys: &[String]) -> HashMap<String, Vec<u8>> {
        let keys = keys.to_owned();
        self.on_io(move |client| async move {
            client
                .get_multi(&CacheContext::background(), &keys, &[])
                .await
        })
        .await
        .unwrap_or_default()
    }

    async fn get_multi_owned_pairs(&self, keys: Vec<String>) -> Vec<(String, Vec<u8>)> {
        self.on_io(move |client| async move {
            client
                .get_multi_value_pairs(&CacheContext::background(), &keys, &[])
                .await
                .0
        })
        .await
        .unwrap_or_default()
    }

    async fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.client.set_async(key, value, ttl);
    }

    async fn set(
        &self,
        key: String,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), RemoteCacheError> {
        self.on_io(move |client| async move {
            client
                .set(&CacheContext::background(), &key, value, ttl)
                .await
        })
        .await?
        .map_err(remote_error)
    }

    async fn add(
        &self,
        key: String,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), RemoteCacheError> {
        self.on_io(move |client| async move {
            client
                .add(&CacheContext::background(), &key, value, ttl)
                .await
        })
        .await?
        .map_err(remote_error)
    }

    async fn delete(&self, key: String) -> Result<(), RemoteCacheError> {
        self.on_io(
            move |client| async move { client.delete(&CacheContext::background(), &key).await },
        )
        .await?
        .map_err(remote_error)
    }

    fn name(&self) -> String {
        self.client.name()
    }
}
