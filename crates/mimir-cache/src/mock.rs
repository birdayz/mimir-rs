//! Mock cache implementations.
//!
//! Ported from github.com/grafana/dskit/cache/mock.go.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;

use crate::cache::{Cache, CacheContext, CacheError, Option};
use crate::lru::Item;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockItem {
    pub data: Vec<u8>,
    pub expires_at: Instant,
}

struct MockState {
    cache: HashMap<String, MockItem>,
    now: Instant,
}

/// Go MockCache. Uses an internal clock advanced with Advance.
pub struct MockCache {
    state: Mutex<MockState>,
}

impl Default for MockCache {
    fn default() -> Self {
        Self::new()
    }
}

impl MockCache {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(MockState {
                cache: HashMap::new(),
                now: Instant::now(),
            }),
        }
    }

    pub fn get_items(&self) -> HashMap<String, MockItem> {
        self.state.lock().cache.clone()
    }

    pub fn flush(&self) {
        self.state.lock().cache.clear();
    }

    pub fn advance(&self, d: Duration) {
        self.state.lock().now += d;
    }
}

#[async_trait]
impl Cache for MockCache {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> HashMap<String, Vec<u8>> {
        self.get_multi_with_error(ctx, keys, opts).await.0
    }

    async fn get_multi_with_error(
        &self,
        _ctx: &CacheContext,
        keys: &[String],
        _opts: &[Option],
    ) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>) {
        let state = self.state.lock();
        let mut found = HashMap::with_capacity(keys.len());
        for key in keys {
            if let Some(item) = state.cache.get(key) {
                if state.now < item.expires_at {
                    found.insert(key.clone(), item.data.clone());
                }
            }
        }
        (found, None)
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        let mut state = self.state.lock();
        let expires_at = state.now + ttl;
        state.cache.insert(
            key,
            MockItem {
                data: value,
                expires_at,
            },
        );
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        let mut state = self.state.lock();
        let expires_at = state.now + ttl;
        for (key, value) in data {
            state.cache.insert(
                key,
                MockItem {
                    data: value,
                    expires_at,
                },
            );
        }
    }

    async fn set(
        &self,
        _ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.set_async(key.to_string(), value, ttl);
        Ok(())
    }

    async fn add(
        &self,
        _ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        let mut state = self.state.lock();
        if let Some(item) = state.cache.get(key) {
            if item.expires_at > state.now {
                return Err(CacheError::NotStored);
            }
        }
        let expires_at = state.now + ttl;
        state.cache.insert(
            key.to_string(),
            MockItem {
                data: value,
                expires_at,
            },
        );
        Ok(())
    }

    async fn delete(&self, _ctx: &CacheContext, key: &str) -> Result<(), CacheError> {
        self.state.lock().cache.remove(key);
        Ok(())
    }

    fn stop(&self) {}

    fn name(&self) -> String {
        "mock".to_string()
    }
}

/// Go InstrumentedMockCache.
pub struct InstrumentedMockCache {
    cache: Arc<MockCache>,
    store_count: AtomicI32,
    fetch_count: AtomicI32,
    delete_count: AtomicI32,
}

impl Default for InstrumentedMockCache {
    fn default() -> Self {
        Self::new()
    }
}

impl InstrumentedMockCache {
    pub fn new() -> Self {
        Self {
            cache: Arc::new(MockCache::new()),
            store_count: AtomicI32::new(0),
            fetch_count: AtomicI32::new(0),
            delete_count: AtomicI32::new(0),
        }
    }

    pub fn count_store_calls(&self) -> i32 {
        self.store_count.load(Ordering::SeqCst)
    }

    pub fn count_fetch_calls(&self) -> i32 {
        self.fetch_count.load(Ordering::SeqCst)
    }

    pub fn count_delete_calls(&self) -> i32 {
        self.delete_count.load(Ordering::SeqCst)
    }

    pub fn get_items(&self) -> HashMap<String, MockItem> {
        self.cache.get_items()
    }

    pub fn flush(&self) {
        self.cache.flush();
    }

    pub fn advance(&self, d: Duration) {
        self.cache.advance(d);
    }
}

#[async_trait]
impl Cache for InstrumentedMockCache {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> HashMap<String, Vec<u8>> {
        self.fetch_count.fetch_add(1, Ordering::SeqCst);
        self.cache.get_multi(ctx, keys, opts).await
    }

    async fn get_multi_with_error(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>) {
        self.fetch_count.fetch_add(1, Ordering::SeqCst);
        self.cache.get_multi_with_error(ctx, keys, opts).await
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.store_count.fetch_add(1, Ordering::SeqCst);
        self.cache.set_async(key, value, ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        self.store_count.fetch_add(1, Ordering::SeqCst);
        self.cache.set_multi_async(data, ttl);
    }

    async fn set(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.store_count.fetch_add(1, Ordering::SeqCst);
        self.cache.set(ctx, key, value, ttl).await
    }

    async fn add(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.store_count.fetch_add(1, Ordering::SeqCst);
        self.cache.add(ctx, key, value, ttl).await
    }

    async fn delete(&self, ctx: &CacheContext, key: &str) -> Result<(), CacheError> {
        self.delete_count.fetch_add(1, Ordering::SeqCst);
        self.cache.delete(ctx, key).await
    }

    fn stop(&self) {
        self.cache.stop();
    }

    fn name(&self) -> String {
        self.cache.name()
    }
}

/// Go ErroringMockCache.
pub struct ErroringMockCache {
    inner: MockCache,
    pub get_multi_err: CacheError,
}

impl ErroringMockCache {
    pub fn new(err: CacheError) -> Self {
        Self {
            inner: MockCache::new(),
            get_multi_err: err,
        }
    }

    pub fn mock(&self) -> &MockCache {
        &self.inner
    }

    pub fn mock_arc(self: &Arc<Self>) -> Arc<MockCache> {
        Arc::new(MockCache::new())
    }
}

#[async_trait]
impl Cache for ErroringMockCache {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> HashMap<String, Vec<u8>> {
        self.get_multi_with_error(ctx, keys, opts).await.0
    }

    async fn get_multi_with_error(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>) {
        let result = self.inner.get_multi_with_error(ctx, keys, opts).await.0;
        (result, Some(self.get_multi_err.clone()))
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.inner.set_async(key, value, ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        self.inner.set_multi_async(data, ttl);
    }

    async fn set(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.inner.set(ctx, key, value, ttl).await
    }

    async fn add(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.inner.add(ctx, key, value, ttl).await
    }

    async fn delete(&self, ctx: &CacheContext, key: &str) -> Result<(), CacheError> {
        self.inner.delete(ctx, key).await
    }

    fn stop(&self) {
        self.inner.stop();
    }

    fn name(&self) -> String {
        self.inner.name()
    }
}

/// Go SlowMockCache.
pub struct SlowMockCache {
    inner: MockCache,
    get_latency: Duration,
}

impl SlowMockCache {
    pub fn new(get_latency: Duration) -> Self {
        Self {
            inner: MockCache::new(),
            get_latency,
        }
    }

    pub fn mock(&self) -> &MockCache {
        &self.inner
    }
}

#[async_trait]
impl Cache for SlowMockCache {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> HashMap<String, Vec<u8>> {
        self.get_multi_with_error(ctx, keys, opts).await.0
    }

    async fn get_multi_with_error(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>) {
        tokio::time::sleep(self.get_latency).await;
        self.inner.get_multi_with_error(ctx, keys, opts).await
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.inner.set_async(key, value, ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        self.inner.set_multi_async(data, ttl);
    }

    async fn set(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.inner.set(ctx, key, value, ttl).await
    }

    async fn add(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.inner.add(ctx, key, value, ttl).await
    }

    async fn delete(&self, ctx: &CacheContext, key: &str) -> Result<(), CacheError> {
        self.inner.delete(ctx, key).await
    }

    fn stop(&self) {
        self.inner.stop();
    }

    fn name(&self) -> String {
        self.inner.name()
    }
}

/// Convenience alias matching the Go `Item` name in the cache package.
pub type CacheItem = Item;
