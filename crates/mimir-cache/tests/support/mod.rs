//! Shared fixtures for the ported dskit cache tests.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use mimir_cache::cache::CacheContext;
use mimir_cache::memcache::{Item, MemcacheError, MemcacheOption, NetAddr, ServerSelector};
use mimir_cache::memcached_client::{
    MemcachedClient, MemcachedClientBackend, MemcachedClientConfig, UpdatableServerSelector,
};
use parking_lot::Mutex;

pub fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|s| s.to_string()).collect()
}

pub fn bytes_map(values: &[(&str, &str)]) -> HashMap<String, Vec<u8>> {
    values
        .iter()
        .map(|(k, v)| (k.to_string(), v.as_bytes().to_vec()))
        .collect()
}

/// Equivalent of Go `mockMemcachedClientBackend`.
#[derive(Default)]
pub struct MockBackend {
    pub allocations: Mutex<usize>,
    pub values: Mutex<HashMap<String, Item>>,
    pub cas_id: Mutex<u64>,
}

impl MockBackend {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn store(&self, item: &Item) {
        let mut cas_id = self.cas_id.lock();
        *cas_id += 1;
        let mut stored = item.clone();
        stored.cas_id = *cas_id;
        self.values.lock().insert(stored.key.clone(), stored);
    }
}

#[async_trait]
impl MemcachedClientBackend for MockBackend {
    async fn get_multi(
        &self,
        _ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Arc<Item>>, MemcacheError> {
        let mut options = mimir_cache::memcache::MemcacheOptions::empty();
        for opt in opts {
            opt.apply(&mut options);
        }
        if options.explicit_allocator {
            *self.allocations.lock() += 1;
        }
        let values = self.values.lock();
        let mut out = HashMap::new();
        for key in keys {
            if let Some(item) = values.get(key) {
                out.insert(key.clone(), Arc::new(item.clone()));
            }
        }
        Ok(out)
    }

    async fn set(&self, item: &Item) -> Result<(), MemcacheError> {
        self.store(item);
        Ok(())
    }

    async fn add(&self, item: &Item) -> Result<(), MemcacheError> {
        if self.values.lock().contains_key(&item.key) {
            return Err(MemcacheError::NotStored);
        }
        self.store(item);
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), MemcacheError> {
        self.values.lock().remove(key);
        Ok(())
    }

    async fn touch(&self, key: &str, seconds: i32) -> Result<(), MemcacheError> {
        if let Some(item) = self.values.lock().get_mut(key) {
            item.expiration = seconds;
        }
        Ok(())
    }

    async fn decrement(&self, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        let mut values = self.values.lock();
        let item = values.get_mut(key).ok_or(MemcacheError::CacheMiss)?;
        let mut value: u64 = String::from_utf8_lossy(&item.value).parse().unwrap_or(0);
        value = value.saturating_sub(delta);
        item.value = value.to_string().into_bytes();
        Ok(value)
    }

    async fn increment(&self, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        let mut values = self.values.lock();
        let item = values.get_mut(key).ok_or(MemcacheError::CacheMiss)?;
        let mut value: u64 = String::from_utf8_lossy(&item.value).parse().unwrap_or(0);
        value += delta;
        item.value = value.to_string().into_bytes();
        Ok(value)
    }

    async fn close(&self) {}

    async fn compare_and_swap(&self, item: &Item) -> Result<(), MemcacheError> {
        let values = self.values.lock();
        let current = values.get(&item.key).ok_or(MemcacheError::CacheMiss)?;
        if current.cas_id != item.cas_id {
            return Err(MemcacheError::CASConflict);
        }
        drop(values);
        self.store(item);
        Ok(())
    }

    async fn flush_all(&self) -> Result<(), MemcacheError> {
        self.values.lock().clear();
        Ok(())
    }
}

/// Erroring backend used by the `GetMultiWithError` tests.
pub struct ErroringBackend {
    pub inner: Arc<MockBackend>,
    pub err: MemcacheError,
}

#[async_trait]
impl MemcachedClientBackend for ErroringBackend {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Arc<Item>>, MemcacheError> {
        let _ = self.inner.get_multi(ctx, keys, opts).await?;
        Err(self.err.clone())
    }

    async fn set(&self, item: &Item) -> Result<(), MemcacheError> {
        self.inner.set(item).await
    }

    async fn add(&self, item: &Item) -> Result<(), MemcacheError> {
        self.inner.add(item).await
    }

    async fn delete(&self, key: &str) -> Result<(), MemcacheError> {
        self.inner.delete(key).await
    }

    async fn decrement(&self, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        self.inner.decrement(key, delta).await
    }

    async fn increment(&self, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        self.inner.increment(key, delta).await
    }

    async fn touch(&self, key: &str, seconds: i32) -> Result<(), MemcacheError> {
        self.inner.touch(key, seconds).await
    }

    async fn close(&self) {}

    async fn compare_and_swap(&self, item: &Item) -> Result<(), MemcacheError> {
        self.inner.compare_and_swap(item).await
    }

    async fn flush_all(&self) -> Result<(), MemcacheError> {
        self.inner.flush_all().await
    }
}

/// Backend failing on specific call numbers, matching the Go
/// `selectiveErrorMockMemcachedClientBackend`.
pub struct SelectiveErrorBackend {
    pub inner: Arc<MockBackend>,
    pub fail_on_calls: HashMap<usize, MemcacheError>,
    pub call_count: Mutex<usize>,
}

#[async_trait]
impl MemcachedClientBackend for SelectiveErrorBackend {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Arc<Item>>, MemcacheError> {
        let call = {
            let mut count = self.call_count.lock();
            *count += 1;
            *count
        };
        if let Some(err) = self.fail_on_calls.get(&call) {
            return Err(err.clone());
        }
        self.inner.get_multi(ctx, keys, opts).await
    }

    async fn set(&self, item: &Item) -> Result<(), MemcacheError> {
        self.inner.set(item).await
    }

    async fn add(&self, item: &Item) -> Result<(), MemcacheError> {
        self.inner.add(item).await
    }

    async fn delete(&self, key: &str) -> Result<(), MemcacheError> {
        self.inner.delete(key).await
    }

    async fn decrement(&self, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        self.inner.decrement(key, delta).await
    }

    async fn increment(&self, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        self.inner.increment(key, delta).await
    }

    async fn touch(&self, key: &str, seconds: i32) -> Result<(), MemcacheError> {
        self.inner.touch(key, seconds).await
    }

    async fn close(&self) {}

    async fn compare_and_swap(&self, item: &Item) -> Result<(), MemcacheError> {
        self.inner.compare_and_swap(item).await
    }

    async fn flush_all(&self) -> Result<(), MemcacheError> {
        self.inner.flush_all().await
    }
}

#[derive(Debug, Clone)]
pub struct MockServer {
    pub addr: String,
}

impl NetAddr for MockServer {
    fn network(&self) -> &str {
        "tcp"
    }

    fn as_string(&self) -> String {
        self.addr.clone()
    }
}

/// Equivalent of the Go `mockServerSelector` (crc32-based).
pub struct MockServerSelector {
    pub servers: Vec<MockServer>,
}

impl ServerSelector for MockServerSelector {
    fn pick_server(&self, key: &str) -> Result<Arc<dyn NetAddr>, MemcacheError> {
        let checksum = crc32fast::hash(key.as_bytes());
        let index = (checksum as usize) % self.servers.len();
        Ok(Arc::new(self.servers[index].clone()))
    }

    fn each(
        &self,
        f: &mut dyn FnMut(Arc<dyn NetAddr>) -> Result<(), MemcacheError>,
    ) -> Result<(), MemcacheError> {
        for server in &self.servers {
            f(Arc::new(server.clone()))?;
        }
        Ok(())
    }
}

impl UpdatableServerSelector for MockServerSelector {
    fn set_servers(&self, _servers: &[String]) -> Result<(), MemcacheError> {
        Ok(())
    }
}

pub fn mock_selector() -> Arc<MockServerSelector> {
    Arc::new(MockServerSelector {
        servers: vec![
            MockServer {
                addr: "127.0.0.1:11211".to_string(),
            },
            MockServer {
                addr: "127.0.0.2:11211".to_string(),
            },
        ],
    })
}

pub fn test_config() -> MemcachedClientConfig {
    MemcachedClientConfig {
        addresses: "localhost".to_string(),
        max_async_concurrency: 1,
        max_async_buffer_size: 10,
        ..MemcachedClientConfig::default()
    }
}

pub fn setup_default_memcached_client() -> (MemcachedClient, Arc<MockBackend>) {
    let backend = MockBackend::new();
    let client = MemcachedClient::new_client(
        None,
        backend.clone(),
        mock_selector(),
        test_config(),
        None,
        "test",
        None,
    )
    .unwrap();
    (client, backend)
}

pub struct NopAllocator;

impl mimir_cache::Allocator for NopAllocator {
    fn get(&self, _sz: usize) -> Vec<u8> {
        Vec::new()
    }

    fn put(&self, _b: Vec<u8>) {}
}

/// Equivalent of `mimir_config::MemcachedClientConfig` defaults for the
/// `BackendConfig` test.
pub fn memcached_client_config_default_values(cfg: &mut mimir_config::MemcachedClientConfig) {
    *cfg = mimir_config::MemcachedClientConfig::default();
    cfg.addresses_lookup_period = mimir_config::GoDuration::from_secs(30);
    cfg.addresses_lookup_pool_size = 0;
    cfg.timeout = mimir_config::GoDuration::from_millis(200);
    cfg.connect_timeout = mimir_config::GoDuration::from_millis(200);
    cfg.min_idle_connections_headroom_percentage = -1.0;
    cfg.max_idle_connections = 100;
    cfg.max_async_concurrency = 50;
    cfg.max_async_buffer_size = 25000;
    cfg.max_get_multi_concurrency = 100;
    cfg.max_get_multi_batch_size = 100;
    cfg.max_item_size = 1024 * 1024;
    cfg.free_list_shards = 1;
}

pub fn memcached_client_config_to_runtime(
    cfg: &mimir_config::MemcachedClientConfig,
) -> MemcachedClientConfig {
    MemcachedClientConfig::from_mimir_config(cfg)
}

pub fn strings_vec(values: &[&str]) -> Vec<String> {
    values.iter().map(|s| s.to_string()).collect()
}

pub fn ctx() -> CacheContext {
    CacheContext::background()
}
