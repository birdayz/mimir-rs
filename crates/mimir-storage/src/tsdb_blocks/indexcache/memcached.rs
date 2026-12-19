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

/// Production predicate for memcached index-cache debug logging.
///
/// This must probe an event (not tracing's Kind::HINT): the global
/// mimir_common::logging::TracingLogBridge only registers event callsites and
/// rejects hints, so a hint probe would silently disable every fetch log.
#[inline]
pub(super) fn memcached_debug_tracing_enabled() -> bool {
    tracing::event_enabled!(tracing::Level::DEBUG)
}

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

/// Wrap a cache with the production memcached debug-tracing gate.
///
/// The enabled predicate must probe an event (not tracing's Kind::HINT): the
/// global mimir_common::logging::TracingLogBridge only registers event
/// callsites and rejects hints, so a hint probe would silently disable every
/// fetch log.
pub fn wrap_memcached_tracing_cache(cache: Arc<dyn IndexCache>) -> Arc<dyn IndexCache> {
    new_tracing_index_cache_with_enabled(
        cache,
        Arc::new(|line| tracing::debug!("{line}")),
        Arc::new(memcached_debug_tracing_enabled),
    )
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
    Ok(wrap_memcached_tracing_cache(cache))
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

    async fn get_multi_raw(
        &self,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
    ) -> mimir_cache::memcache::RawMultiValues {
        let key_bytes = key_bytes.to_vec();
        let key_spans = key_spans.to_vec();
        self.on_io(move |client| async move {
            client
                .get_multi_raw_values(&CacheContext::background(), &key_bytes, &key_spans, &[])
                .await
                .0
        })
        .await
        .unwrap_or_default()
    }

    async fn get_multi_prefixed_ids(
        &self,
        prefix: &str,
        ids: &[u64],
    ) -> mimir_cache::memcache::PrefixedIdValues {
        let prefix = prefix.to_owned();
        let ids = ids.to_vec();
        self.on_io(move |client| async move {
            client
                .get_multi_prefixed_id_values(&CacheContext::background(), &prefix, &ids, &[])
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

#[cfg(test)]
mod tests {
    use std::io::Write;

    use mimir_common::logging::{LogFormat, LogLevel, LogSink, TracingLogBridge};
    use ulid::Ulid;

    use super::{memcached_debug_tracing_enabled, wrap_memcached_tracing_cache};
    use crate::tsdb_blocks::indexcache::{
        InMemoryIndexCache, InMemoryIndexCacheConfig, IndexCache,
    };

    struct SharedBuf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn test_cache() -> std::sync::Arc<dyn IndexCache> {
        InMemoryIndexCache::new_with_config(InMemoryIndexCacheConfig::default(), None).unwrap()
    }

    fn fetch_traced_series(cache: &std::sync::Arc<dyn IndexCache>) {
        let block = Ulid::from_parts(1, 0);
        cache.StoreSeriesForRef("u", block, 7, vec![2], std::time::Duration::from_secs(60));
        let (hits, misses) = cache.FetchMultiSeriesForRefs(&(), "u", block, &[7]);
        assert_eq!(Some(&vec![2]), hits.get(&7));
        assert!(misses.is_empty());
    }

    #[test]
    fn debug_tracing_predicate_follows_the_production_bridge_level() {
        let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = std::sync::Arc::new(LogSink::new(
            LogFormat::Logfmt,
            LogLevel::Debug,
            Box::new(SharedBuf(std::sync::Arc::clone(&buf))),
        ));
        let debug_enabled = tracing::subscriber::with_default(
            TracingLogBridge::new(std::sync::Arc::clone(&sink)),
            memcached_debug_tracing_enabled,
        );
        assert!(debug_enabled);
        tracing::subscriber::with_default(
            TracingLogBridge::new(std::sync::Arc::clone(&sink)),
            || {
                if memcached_debug_tracing_enabled() {
                    tracing::debug!("index cache debug probe");
                }
            },
        );
        let line = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
        assert!(line.contains("level=debug"), "{line}");
        assert!(line.contains("msg=\"index cache debug probe\""), "{line}");

        let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = std::sync::Arc::new(LogSink::new(
            LogFormat::Logfmt,
            LogLevel::Info,
            Box::new(SharedBuf(std::sync::Arc::clone(&buf))),
        ));
        let info_enabled = tracing::subscriber::with_default(
            TracingLogBridge::new(std::sync::Arc::clone(&sink)),
            memcached_debug_tracing_enabled,
        );
        assert!(!info_enabled);
        tracing::subscriber::with_default(
            TracingLogBridge::new(std::sync::Arc::clone(&sink)),
            || {
                if memcached_debug_tracing_enabled() {
                    tracing::debug!("must be suppressed");
                }
            },
        );
        assert!(buf.lock().unwrap().is_empty());
    }

    #[test]
    fn tracing_wrapper_logs_fetches_at_debug_and_stays_silent_at_info() {
        let debug_buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let debug_sink = std::sync::Arc::new(LogSink::new(
            LogFormat::Logfmt,
            LogLevel::Debug,
            Box::new(SharedBuf(std::sync::Arc::clone(&debug_buf))),
        ));
        tracing::subscriber::with_default(TracingLogBridge::new(debug_sink), || {
            let cache = wrap_memcached_tracing_cache(test_cache());
            fetch_traced_series(&cache);
        });
        let line = String::from_utf8(debug_buf.lock().unwrap().clone()).unwrap();
        assert!(line.contains("level=debug"), "{line}");
        assert!(
            line.contains("IndexCache.FetchMultiSeriesForRefs"),
            "{line}"
        );
        assert!(line.contains("cache hits=1"), "{line}");

        let info_buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let info_sink = std::sync::Arc::new(LogSink::new(
            LogFormat::Logfmt,
            LogLevel::Info,
            Box::new(SharedBuf(std::sync::Arc::clone(&info_buf))),
        ));
        tracing::subscriber::with_default(TracingLogBridge::new(info_sink), || {
            let cache = wrap_memcached_tracing_cache(test_cache());
            fetch_traced_series(&cache);
        });
        assert!(info_buf.lock().unwrap().is_empty());
    }
}
