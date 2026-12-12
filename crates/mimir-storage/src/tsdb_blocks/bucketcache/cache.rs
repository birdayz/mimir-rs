//! Remote cache abstraction and test mock.
//!
//! Ported from github.com/grafana/dskit/cache/cache.go and cache/mock.go,
//! used by github.com/grafana/mimir/pkg/storage/tsdb/bucketcache.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use thiserror::Error;

pub const BACKEND_MEMCACHED: &str = "memcached";

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CacheError {
    #[error("item not stored")]
    ErrNotStored,
    #[error("cache miss")]
    ErrCacheMiss,
    #[error("invalid TTL")]
    ErrInvalidTTL,
    #[error("compare-and-swap conflict")]
    ErrCASConflict,
    #[error("item too large")]
    ErrItemTooLarge,
    #[error("{0}")]
    Other(String),
}

pub type CacheResult<T> = Result<T, CacheError>;

/// Mirrors dskit/cache.Cache. TTLs use std::time::Duration (Go time.Duration).
#[async_trait]
pub trait RemoteCache: Send + Sync {
    fn get_multi(&self, keys: &[String]) -> HashMap<String, Vec<u8>>;
    fn get_multi_with_error(&self, keys: &[String]) -> CacheResult<HashMap<String, Vec<u8>>>;
    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration);
    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration);
    async fn set(&self, key: String, value: Vec<u8>, ttl: Duration) -> CacheResult<()>;
    async fn add(&self, key: String, value: Vec<u8>, ttl: Duration) -> CacheResult<()>;
    async fn delete(&self, key: String) -> CacheResult<()>;
    fn stop(&self);
    fn name(&self) -> &str;
}

pub type CacheHandle = Arc<dyn RemoteCache>;

#[derive(Clone, Debug)]
pub struct MockCacheItem {
    pub data: Vec<u8>,
    pub expires_at: Instant,
}

#[derive(Debug)]
struct MockState {
    items: HashMap<String, MockCacheItem>,
    now: Instant,
}

/// In-memory clone-shared mock matching dskit/cache.MockCache, including
/// controllable time (advance) and unconditional flush.
#[derive(Clone, Debug)]
pub struct MockRemoteCache {
    state: Arc<Mutex<MockState>>,
}

impl Default for MockRemoteCache {
    fn default() -> Self {
        Self::new()
    }
}

impl MockRemoteCache {
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(MockState {
                items: HashMap::new(),
                now: Instant::now(),
            })),
        }
    }

    pub fn flush(&self) {
        self.state.lock().items.clear();
    }

    pub fn advance(&self, duration: Duration) {
        let mut state = self.state.lock();
        state.now += duration;
    }

    pub fn get_items(&self) -> HashMap<String, MockCacheItem> {
        self.state.lock().items.clone()
    }

    pub fn len(&self) -> usize {
        self.state.lock().items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.state.lock().items.is_empty()
    }

    fn get_multi_inner(&self, keys: &[String]) -> HashMap<String, Vec<u8>> {
        let state = self.state.lock();
        let mut found = HashMap::new();
        for key in keys {
            if let Some(item) = state.items.get(key) {
                if state.now < item.expires_at {
                    found.insert(key.clone(), item.data.clone());
                }
            }
        }
        found
    }

    fn set_inner(&self, key: String, value: Vec<u8>, ttl: Duration) {
        let mut state = self.state.lock();
        let expires_at = state.now + ttl;
        state.items.insert(
            key,
            MockCacheItem {
                data: value,
                expires_at,
            },
        );
    }
}

#[async_trait]
impl RemoteCache for MockRemoteCache {
    fn get_multi(&self, keys: &[String]) -> HashMap<String, Vec<u8>> {
        self.get_multi_inner(keys)
    }

    fn get_multi_with_error(&self, keys: &[String]) -> CacheResult<HashMap<String, Vec<u8>>> {
        Ok(self.get_multi_inner(keys))
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.set_inner(key, value, ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        let mut state = self.state.lock();
        let expires_at = state.now + ttl;
        for (key, value) in data {
            state.items.insert(
                key,
                MockCacheItem {
                    data: value,
                    expires_at,
                },
            );
        }
    }

    async fn set(&self, key: String, value: Vec<u8>, ttl: Duration) -> CacheResult<()> {
        self.set_inner(key, value, ttl);
        Ok(())
    }

    async fn add(&self, key: String, value: Vec<u8>, ttl: Duration) -> CacheResult<()> {
        let mut state = self.state.lock();
        if let Some(item) = state.items.get(&key) {
            if state.now < item.expires_at {
                return Err(CacheError::ErrNotStored);
            }
        }
        let expires_at = state.now + ttl;
        state.items.insert(
            key,
            MockCacheItem {
                data: value,
                expires_at,
            },
        );
        Ok(())
    }

    async fn delete(&self, key: String) -> CacheResult<()> {
        self.state.lock().items.remove(&key);
        Ok(())
    }

    fn stop(&self) {}

    fn name(&self) -> &str {
        "mock"
    }
}

pub fn new_mock_cache() -> CacheHandle {
    Arc::new(MockRemoteCache::new())
}

#[allow(dead_code)]
fn assert_debug<T: Debug>() {}
