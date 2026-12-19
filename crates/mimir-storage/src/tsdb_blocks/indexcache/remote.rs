//! Memcached-backed remote index cache.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/indexcache/remote.go
//! (Thanos pkg/store/cache/memcached.go).
//!
//! Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/store/cache/memcached.go
//! Provenance-includes-license: Apache-2.0
//! Provenance-includes-copyright: The Thanos Authors.
#![allow(non_snake_case, non_camel_case_types, non_upper_case_globals)]

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use prometheus::{CounterVec, Opts, Registry};
use ulid::Ulid;

use super::blake2b;
use super::cache::{
    shard_key, BlockIdArg, BytesResult, IndexCache, IndexCacheError, Label, LabelMatchersKey,
    MapIterator, PostingsKey, SeriesForRefArena, SeriesRef, ShardSelector, ALL_CACHE_TYPES,
    CACHE_TYPE_EXPANDED_POSTINGS, CACHE_TYPE_LABEL_NAMES, CACHE_TYPE_LABEL_VALUES,
    CACHE_TYPE_POSTINGS, CACHE_TYPE_SERIES_FOR_POSTINGS, CACHE_TYPE_SERIES_FOR_REF, DEFAULT_TTL,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteCacheError {
    message: String,
}

impl RemoteCacheError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for RemoteCacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RemoteCacheError {}

impl From<RemoteCacheError> for String {
    fn from(value: RemoteCacheError) -> Self {
        value.message
    }
}

/// Remote cache backend interface, matching the dskit cache.Cache methods used
/// by the upstream index cache. `get_multi` returns an empty map on error;
/// implementations may additionally expose the error through their own API.
#[async_trait]
pub trait RemoteCache: Send + Sync {
    async fn get_multi(&self, keys: &[String]) -> HashMap<String, Vec<u8>>;

    /// Owned-key variant that avoids cloning keys when the caller already owns them.
    async fn get_multi_owned_pairs(&self, keys: Vec<String>) -> Vec<(String, Vec<u8>)> {
        self.get_multi(&keys).await.into_iter().collect()
    }

    /// Flat, allocation-free-key variant used by the SeriesForRef hot path.
    /// `key_bytes` holds all keys concatenated; `key_spans[i]` addresses key
    /// `i` as `(offset, len)`. The default keeps every other backend working
    /// through the existing owned-key method.
    async fn get_multi_raw(
        &self,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
    ) -> mimir_cache::memcache::RawMultiValues {
        let mut keys = Vec::with_capacity(key_spans.len());
        for &(off, len) in key_spans {
            let start = off as usize;
            let end = start + len as usize;
            let Some(bytes) = key_bytes.get(start..end) else {
                return mimir_cache::memcache::RawMultiValues::default();
            };
            let Ok(key) = std::str::from_utf8(bytes) else {
                return mimir_cache::memcache::RawMultiValues::default();
            };
            keys.push(key.to_string());
        }
        let pairs = self.get_multi_owned_pairs(keys).await;
        let mut raw = mimir_cache::memcache::RawMultiValues::default();
        for (key, value) in pairs {
            raw.push(key.as_bytes(), &value);
        }
        raw
    }

    /// Flat prefixed-id variant for keys `prefix + decimal(id)`. The default
    /// rebuilds the exact old key arena so every backend keeps its behavior.
    async fn get_multi_prefixed_ids(
        &self,
        prefix: &str,
        ids: &[SeriesRef],
    ) -> mimir_cache::memcache::PrefixedIdValues {
        let (key_bytes, key_spans) = series_for_ref_keys(prefix, ids);
        mimir_cache::memcache::PrefixedIdValues::Raw(
            self.get_multi_raw(&key_bytes, &key_spans).await,
        )
    }

    async fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration);
    async fn set(&self, key: String, value: Vec<u8>, ttl: Duration)
        -> Result<(), RemoteCacheError>;
    async fn add(&self, key: String, value: Vec<u8>, ttl: Duration)
        -> Result<(), RemoteCacheError>;
    async fn delete(&self, key: String) -> Result<(), RemoteCacheError>;
    fn name(&self) -> String;
}

pub type RemoteIndexCacheBackend = dyn RemoteCache;
pub type RemoteCacheBackend = dyn RemoteCache;

#[derive(Clone, Debug, PartialEq, Eq)]
struct TimedValue {
    value: Vec<u8>,
    expires_at: Option<std::time::Instant>,
}

#[derive(Debug)]
struct MockState {
    cache: HashMap<String, TimedValue>,
    fail_get_multi: bool,
    get_multi_error: Option<String>,
    fail_writes: bool,
    stop_called: bool,
}

/// Test backend mirroring the upstream mockedRemoteCacheClient. Expired values
/// are treated as misses.
#[derive(Clone, Debug)]
pub struct MockRemoteCache {
    state: Arc<RwLock<MockState>>,
    name: String,
}

impl Default for MockRemoteCache {
    fn default() -> Self {
        Self::new()
    }
}

impl MockRemoteCache {
    pub fn new() -> Self {
        Self {
            state: Arc::new(RwLock::new(MockState {
                cache: HashMap::new(),
                fail_get_multi: false,
                get_multi_error: None,
                fail_writes: false,
                stop_called: false,
            })),
            name: "mock".to_string(),
        }
    }

    pub fn with_error(error: impl Into<String>) -> Self {
        let cache = Self::new();
        cache.set_get_multi_error(Some(error.into()));
        cache
    }

    pub fn set_fail_get_multi(&self, fail: bool) {
        self.state.write().expect("mock cache lock").fail_get_multi = fail;
    }

    pub fn set_get_multi_error(&self, error: Option<String>) {
        let mut state = self.state.write().expect("mock cache lock");
        state.fail_get_multi = error.is_some();
        state.get_multi_error = error;
    }

    pub fn set_fail_writes(&self, fail: bool) {
        self.state.write().expect("mock cache lock").fail_writes = fail;
    }

    pub fn set_name(&mut self, name: impl Into<String>) {
        self.name = name.into();
    }

    pub fn insert(&self, key: impl Into<String>, value: impl Into<Vec<u8>>) {
        self.state.write().expect("mock cache lock").cache.insert(
            key.into(),
            TimedValue {
                value: value.into(),
                expires_at: None,
            },
        );
    }

    pub fn get_sync(&self, key: &str) -> Option<Vec<u8>> {
        let mut state = self.state.write().expect("mock cache lock");
        let entry = state.cache.get(key)?;
        let expired = entry
            .expires_at
            .is_some_and(|expires_at| expires_at <= std::time::Instant::now());
        if expired {
            state.cache.remove(key);
            return None;
        }
        state.cache.get(key).map(|entry| entry.value.clone())
    }

    pub fn len(&self) -> usize {
        self.state.read().expect("mock cache lock").cache.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self
            .state
            .read()
            .expect("mock cache lock")
            .cache
            .keys()
            .cloned()
            .collect();
        keys.sort();
        keys
    }

    pub fn clear(&self) {
        self.state.write().expect("mock cache lock").cache.clear();
    }

    pub fn stop(&self) {
        self.state.write().expect("mock cache lock").stop_called = true;
    }

    pub fn stop_called(&self) -> bool {
        self.state.read().expect("mock cache lock").stop_called
    }
}

#[async_trait]
impl RemoteCache for MockRemoteCache {
    async fn get_multi(&self, keys: &[String]) -> HashMap<String, Vec<u8>> {
        let mut state = self.state.write().expect("mock cache lock");
        if state.fail_get_multi {
            return HashMap::new();
        }
        let now = std::time::Instant::now();
        let mut hits = HashMap::new();
        let mut expired = Vec::new();
        for key in keys {
            match state.cache.get(key) {
                Some(entry) if entry.expires_at.is_none_or(|deadline| deadline > now) => {
                    hits.insert(key.clone(), entry.value.clone());
                }
                Some(_) => expired.push(key.clone()),
                None => {}
            }
        }
        for key in expired {
            state.cache.remove(&key);
        }
        hits
    }

    async fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        let mut state = self.state.write().expect("mock cache lock");
        if state.fail_writes {
            return;
        }
        state.cache.insert(
            key,
            TimedValue {
                value,
                expires_at: if ttl.is_zero() {
                    None
                } else {
                    Some(std::time::Instant::now() + ttl)
                },
            },
        );
    }

    async fn set(
        &self,
        key: String,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), RemoteCacheError> {
        if self.state.read().expect("mock cache lock").fail_writes {
            return Err(RemoteCacheError::new("mocked set error"));
        }
        self.set_async(key, value, ttl).await;
        Ok(())
    }

    async fn add(
        &self,
        key: String,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), RemoteCacheError> {
        let mut state = self.state.write().expect("mock cache lock");
        if state.fail_writes {
            return Err(RemoteCacheError::new("mocked add error"));
        }
        if state.cache.contains_key(&key) {
            return Err(RemoteCacheError::new("not stored"));
        }
        state.cache.insert(
            key,
            TimedValue {
                value,
                expires_at: if ttl.is_zero() {
                    None
                } else {
                    Some(std::time::Instant::now() + ttl)
                },
            },
        );
        Ok(())
    }

    async fn delete(&self, key: String) -> Result<(), RemoteCacheError> {
        if self.state.read().expect("mock cache lock").fail_writes {
            return Err(RemoteCacheError::new("mocked delete error"));
        }
        self.state
            .write()
            .expect("mock cache lock")
            .cache
            .remove(&key);
        Ok(())
    }

    fn name(&self) -> String {
        self.name.clone()
    }
}

#[derive(Clone)]
pub struct RemoteIndexCache {
    pub remote: Arc<dyn RemoteCache>,
    pub requests: CounterVec,
    pub hits: CounterVec,
    requests_series_for_ref: prometheus::Counter,
    hits_series_for_ref: prometheus::Counter,
    requests_postings: prometheus::Counter,
    hits_postings: prometheus::Counter,
    pub logger: Option<super::tracing::CacheLogger>,
}

impl fmt::Debug for RemoteIndexCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteIndexCache")
            .field("remote", &self.remote.name())
            .finish()
    }
}

fn counter_vec(
    registry: Option<&Registry>,
    name: &str,
    help: &str,
) -> Result<CounterVec, IndexCacheError> {
    let metric = CounterVec::new(Opts::new(name, help), &["item_type"])
        .map_err(|e| IndexCacheError::new(e.to_string()))?;
    for typ in ALL_CACHE_TYPES {
        metric.with_label_values(&[typ]);
    }
    if let Some(registry) = registry {
        registry
            .register(Box::new(metric.clone()))
            .map_err(|e| IndexCacheError::new(e.to_string()))?;
    }
    Ok(metric)
}

impl RemoteIndexCache {
    pub fn new_with_registry(
        remote: Arc<dyn RemoteCache>,
        registry: Option<&Registry>,
    ) -> Result<Self, IndexCacheError> {
        let requests = counter_vec(
            registry,
            "thanos_store_index_cache_requests_total",
            "Total number of items requests to the cache.",
        )?;
        let hits = counter_vec(
            registry,
            "thanos_store_index_cache_hits_total",
            "Total number of items requests to the cache that were a hit.",
        )?;
        Ok(Self {
            remote,
            requests_series_for_ref: requests.with_label_values(&[CACHE_TYPE_SERIES_FOR_REF]),
            hits_series_for_ref: hits.with_label_values(&[CACHE_TYPE_SERIES_FOR_REF]),
            requests_postings: requests.with_label_values(&[CACHE_TYPE_POSTINGS]),
            hits_postings: hits.with_label_values(&[CACHE_TYPE_POSTINGS]),
            requests,
            hits,
            logger: None,
        })
    }

    pub fn new(
        remote: Arc<dyn RemoteCache>,
        registry: Option<&Registry>,
    ) -> Result<Self, IndexCacheError> {
        Self::new_with_registry(remote, registry)
    }

    pub fn with_logger(mut self, logger: Arc<dyn Fn(&str) + Send + Sync>) -> Self {
        self.logger = Some(logger);
        self
    }

    pub fn remote_get_sync(&self, keys: &[String]) -> HashMap<String, Vec<u8>> {
        futures::executor::block_on(self.remote.get_multi(keys))
    }

    fn get(&self, typ: &str, key: String) -> (Option<Vec<u8>>, bool) {
        self.requests.with_label_values(&[typ]).inc();
        let mut results = self.remote_get_sync(std::slice::from_ref(&key));
        let data = results.remove(&key);
        let hit = data.is_some();
        if hit {
            self.hits.with_label_values(&[typ]).inc();
        }
        (data, hit)
    }

    pub fn requests(&self, typ: &str) -> f64 {
        self.requests.with_label_values(&[typ]).get()
    }

    pub fn hits(&self, typ: &str) -> f64 {
        self.hits.with_label_values(&[typ]).get()
    }

    #[allow(non_snake_case)]
    pub fn StorePostings(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        label: &Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        let block = block_id.block_id_string();
        futures::executor::block_on(self.remote.set_async(
            postingsCacheKey(user_id, &block, label),
            value,
            ttl,
        ));
    }

    #[allow(non_snake_case)]
    pub fn FetchMultiPostings(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        labels: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        let block = block_id.block_id_string();
        let keys: Vec<String> = labels
            .iter()
            .map(|label| postingsCacheKey(user_id, &block, label))
            .collect();
        self.requests_postings.inc_by(keys.len() as f64);
        let results = self.remote_get_sync(&keys);
        self.hits_postings.inc_by(results.len() as f64);
        Box::new(MapIterator {
            M: results,
            Keys: keys,
            pos: 0,
        })
    }

    #[allow(non_snake_case)]
    pub fn StoreSeriesForRef(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        id: SeriesRef,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        let block = block_id.block_id_string();
        futures::executor::block_on(self.remote.set_async(
            seriesForRefCacheKey(user_id, &block, id),
            value,
            ttl,
        ));
    }

    #[allow(non_snake_case)]
    pub fn FetchMultiSeriesForRefs(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        let (arena, misses) = self.FetchMultiSeriesForRefsArena(_ctx, user_id, block_id, ids);
        (arena.into_map(), misses)
    }

    /// Allocation-free-key `SeriesForRef` fetch. Sorted unique ids use the
    /// prefixed-id `gets` path; every other batch keeps the raw key arena.
    #[allow(non_snake_case)]
    pub fn FetchMultiSeriesForRefsArena(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        ids: &[SeriesRef],
    ) -> (SeriesForRefArena, Vec<SeriesRef>) {
        let block = block_id.block_id_string();
        let prefix = series_for_ref_cache_key_prefix(user_id, &block);
        self.requests_series_for_ref.inc_by(ids.len() as f64);
        if !ids.windows(2).all(|pair| pair[0] < pair[1]) {
            let (key_bytes, key_spans) = series_for_ref_keys(&prefix, ids);
            let raw =
                futures::executor::block_on(self.remote.get_multi_raw(&key_bytes, &key_spans));
            return self.series_for_refs_from_raw(&prefix, ids, raw);
        }
        match futures::executor::block_on(self.remote.get_multi_prefixed_ids(&prefix, ids)) {
            mimir_cache::memcache::PrefixedIdValues::Raw(raw) => {
                self.series_for_refs_from_raw(&prefix, ids, raw)
            }
            mimir_cache::memcache::PrefixedIdValues::Ordered(values) => {
                self.series_for_refs_from_ordered(ids, values)
            }
        }
    }

    fn series_for_refs_from_raw(
        &self,
        prefix: &str,
        ids: &[SeriesRef],
        mut raw: mimir_cache::memcache::RawMultiValues,
    ) -> (SeriesForRefArena, Vec<SeriesRef>) {
        let mut arena = SeriesForRefArena::new();
        if raw.is_empty() {
            return (arena, ids.to_vec());
        }
        arena.reserve(raw.len(), raw.values.len());
        for entry in &raw.entries {
            let key = raw.key(entry);
            let Some(suffix) = key.strip_prefix(prefix.as_bytes()) else {
                continue;
            };
            let Some(id) = parse_series_ref_cache_key_id(suffix) else {
                continue;
            };
            arena.push(id, raw.value(entry));
        }
        raw.entries.clear();
        raw.keys.clear();
        raw.values.clear();
        arena.finish_last_wins();

        let sorted_ids = ids.windows(2).all(|pair| pair[0] <= pair[1]);
        let requested_sorted;
        let requested: &[SeriesRef] = if sorted_ids {
            ids
        } else {
            requested_sorted = {
                let mut sorted = ids.to_vec();
                sorted.sort_unstable();
                sorted
            };
            &requested_sorted
        };
        let mut keep = Vec::with_capacity(arena.entries.len());
        for &(id, off, len) in &arena.entries {
            if requested.binary_search(&id).is_ok() {
                keep.push((id, off, len));
            }
        }
        arena.entries = keep;

        let mut misses = Vec::with_capacity(ids.len().saturating_sub(arena.entries.len()));
        let merge_walkable = ids.windows(2).all(|pair| pair[0] < pair[1]);
        if merge_walkable {
            let mut cursor = 0usize;
            for &id in ids {
                if arena.get_sorted(id, &mut cursor).is_none() {
                    misses.push(id);
                }
            }
        } else {
            for &id in ids {
                if arena.get(id).is_none() {
                    misses.push(id);
                }
            }
        }
        self.hits_series_for_ref.inc_by(arena.entries.len() as f64);
        (arena, misses)
    }

    fn series_for_refs_from_ordered(
        &self,
        ids: &[SeriesRef],
        values: mimir_cache::memcache::IdValueArena,
    ) -> (SeriesForRefArena, Vec<SeriesRef>) {
        if values.entries.is_empty() {
            return (SeriesForRefArena::new(), ids.to_vec());
        }
        let mut arena = SeriesForRefArena {
            data: values.data,
            entries: values.entries,
        };
        if !arena.entries.windows(2).all(|pair| pair[0].0 < pair[1].0) {
            arena.entries.sort_unstable_by_key(|entry| entry.0);
        }
        debug_assert!(arena.entries.windows(2).all(|pair| pair[0].0 < pair[1].0));
        let mut misses = Vec::with_capacity(ids.len().saturating_sub(arena.entries.len()));
        let mut cursor = 0usize;
        for &id in ids {
            if arena.get_sorted(id, &mut cursor).is_none() {
                misses.push(id);
            }
        }
        self.hits_series_for_ref.inc_by(arena.entries.len() as f64);
        (arena, misses)
    }

    #[allow(non_snake_case)]
    pub fn StoreExpandedPostings(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    ) {
        let block = block_id.block_id_string();
        futures::executor::block_on(self.remote.set_async(
            expandedPostingsCacheKey(user_id, &block, &key, &strategy),
            value,
            DEFAULT_TTL,
        ));
    }

    #[allow(non_snake_case)]
    pub fn FetchExpandedPostings(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        let block = block_id.block_id_string();
        self.get(
            CACHE_TYPE_EXPANDED_POSTINGS,
            expandedPostingsCacheKey(user_id, &block, &key, &strategy),
        )
    }

    #[allow(non_snake_case)]
    pub fn StoreSeriesForPostings(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
        value: Vec<u8>,
    ) {
        let block = block_id.block_id_string();
        futures::executor::block_on(self.remote.set_async(
            seriesForPostingsCacheKey(user_id, &block, shard, &postings_key),
            value,
            DEFAULT_TTL,
        ));
    }

    #[allow(non_snake_case)]
    pub fn FetchSeriesForPostings(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        let block = block_id.block_id_string();
        self.get(
            CACHE_TYPE_SERIES_FOR_POSTINGS,
            seriesForPostingsCacheKey(user_id, &block, shard, &postings_key),
        )
    }

    #[allow(non_snake_case)]
    pub fn StoreLabelNames(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        matchers_key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        let block = block_id.block_id_string();
        futures::executor::block_on(self.remote.set_async(
            labelNamesCacheKey(user_id, &block, &matchers_key),
            value,
            DEFAULT_TTL,
        ));
    }

    #[allow(non_snake_case)]
    pub fn FetchLabelNames(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        let block = block_id.block_id_string();
        self.get(
            CACHE_TYPE_LABEL_NAMES,
            labelNamesCacheKey(user_id, &block, &matchers_key),
        )
    }

    #[allow(non_snake_case)]
    pub fn StoreLabelValues(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        label_name: String,
        matchers_key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        let block = block_id.block_id_string();
        futures::executor::block_on(self.remote.set_async(
            labelValuesCacheKey(user_id, &block, &label_name, &matchers_key),
            value,
            DEFAULT_TTL,
        ));
    }

    #[allow(non_snake_case)]
    pub fn FetchLabelValues(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        label_name: String,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        let block = block_id.block_id_string();
        self.get(
            CACHE_TYPE_LABEL_VALUES,
            labelValuesCacheKey(user_id, &block, &label_name, &matchers_key),
        )
    }

    pub fn store_postings(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        label: &Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.StorePostings(user_id, block_id, label, value, ttl)
    }
    pub fn fetch_multi_postings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        labels: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        self.FetchMultiPostings(ctx, user_id, block_id, labels)
    }
    pub fn store_series_for_ref(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        id: SeriesRef,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.StoreSeriesForRef(user_id, block_id, id, value, ttl)
    }
    pub fn fetch_multi_series_for_refs(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        self.FetchMultiSeriesForRefs(ctx, user_id, block_id, ids)
    }
    pub fn store_expanded_postings(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    ) {
        self.StoreExpandedPostings(user_id, block_id, key, strategy, value)
    }
    pub fn fetch_expanded_postings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchExpandedPostings(ctx, user_id, block_id, key, strategy)
    }
    pub fn store_series_for_postings(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
        value: Vec<u8>,
    ) {
        self.StoreSeriesForPostings(user_id, block_id, shard, postings_key, value)
    }
    pub fn fetch_series_for_postings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchSeriesForPostings(ctx, user_id, block_id, shard, postings_key)
    }
    pub fn store_label_names(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        matchers_key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.StoreLabelNames(user_id, block_id, matchers_key, value)
    }
    pub fn fetch_label_names(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchLabelNames(ctx, user_id, block_id, matchers_key)
    }
    pub fn store_label_values(
        &self,
        user_id: &str,
        block_id: impl BlockIdArg,
        label_name: String,
        matchers_key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.StoreLabelValues(user_id, block_id, label_name, matchers_key, value)
    }
    pub fn fetch_label_values(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: impl BlockIdArg,
        label_name: String,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchLabelValues(ctx, user_id, block_id, label_name, matchers_key)
    }
}

#[allow(non_snake_case)]
pub fn new_remote_index_cache(
    remote: std::sync::Arc<dyn RemoteCache>,
    registry: Option<&prometheus::Registry>,
) -> Result<RemoteIndexCache, IndexCacheError> {
    RemoteIndexCache::new_with_registry(remote, registry)
}

#[allow(non_snake_case)]
pub fn NewRemoteIndexCache(
    remote: std::sync::Arc<dyn RemoteCache>,
    registry: Option<&prometheus::Registry>,
) -> Result<RemoteIndexCache, IndexCacheError> {
    RemoteIndexCache::new_with_registry(remote, registry)
}

#[allow(non_snake_case)]
pub fn postingsCacheKey(user_id: &str, block_id: impl BlockIdArg, label: &Label) -> String {
    const PREFIX: &str = "P2:";
    let (hash, hash_len) = postingsCacheKeyLabelID(label);
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&hash[..hash_len]);
    format!("{PREFIX}{user_id}:{}:{encoded}", block_id.block_id_string())
}

#[allow(non_snake_case)]
pub fn postings_cache_key(user_id: &str, block_id: impl BlockIdArg, label: &Label) -> String {
    postingsCacheKey(user_id, block_id, label)
}

/// Returns the label bytes embedded into a postings cache key and their length.
/// Short labels are copied verbatim; longer labels are BLAKE2b-256 hashed.
#[allow(non_snake_case)]
pub fn postingsCacheKeyLabelID(label: &Label) -> ([u8; 32], usize) {
    let expected_len = label.name.len() + 1 + label.value.len();
    let mut out = [0u8; 32];
    if expected_len <= 32 {
        let mut offset = 0;
        out[offset..offset + label.name.len()].copy_from_slice(label.name.as_bytes());
        offset += label.name.len();
        out[offset] = b':';
        offset += 1;
        out[offset..offset + label.value.len()].copy_from_slice(label.value.as_bytes());
        offset += label.value.len();
        return (out, offset);
    }
    let hash = blake2b::sum256_parts(&[label.name.as_bytes(), b":", label.value.as_bytes()]);
    out.copy_from_slice(&hash);
    (out, 32)
}

#[allow(non_snake_case)]
pub fn postings_cache_key_label_id(label: &Label) -> ([u8; 32], usize) {
    postingsCacheKeyLabelID(label)
}

#[allow(non_snake_case)]
pub fn seriesForRefCacheKey(user_id: &str, block_id: impl BlockIdArg, id: SeriesRef) -> String {
    let prefix = series_for_ref_cache_key_prefix(user_id, &block_id.block_id_string());
    series_for_ref_cache_key_with_prefix(&prefix, id)
}

fn series_for_ref_keys(prefix: &str, ids: &[SeriesRef]) -> (Vec<u8>, Vec<(u32, u32)>) {
    let mut key_bytes = Vec::with_capacity(prefix.len() * ids.len() + ids.len() * 10);
    let mut key_spans = Vec::with_capacity(ids.len());
    for &id in ids {
        let start = u32::try_from(key_bytes.len()).unwrap_or(u32::MAX);
        key_bytes.extend_from_slice(prefix.as_bytes());
        let (digits, len) = format_series_ref(id);
        key_bytes.extend_from_slice(&digits[..len]);
        let key_len = u32::try_from(prefix.len() + len).unwrap_or(u32::MAX);
        key_spans.push((start, key_len));
    }
    (key_bytes, key_spans)
}

#[inline]
fn series_for_ref_cache_key_prefix(user_id: &str, block_id: &str) -> String {
    let mut prefix = String::with_capacity(2 + user_id.len() + 1 + block_id.len() + 1);
    prefix.push_str("S:");
    prefix.push_str(user_id);
    prefix.push(':');
    prefix.push_str(block_id);
    prefix.push(':');
    prefix
}

#[inline]
fn format_series_ref(id: SeriesRef) -> ([u8; 20], usize) {
    let mut buf = [0u8; 20];
    if id == 0 {
        buf[0] = b'0';
        return (buf, 1);
    }
    let mut value = id;
    let mut pos = buf.len();
    while value > 0 {
        pos -= 1;
        buf[pos] = b'0' + (value % 10) as u8;
        value /= 10;
    }
    buf.copy_within(pos.., 0);
    (buf, buf.len() - pos)
}

#[inline]
fn series_for_ref_cache_key_with_prefix(prefix: &str, id: SeriesRef) -> String {
    let (digits, len) = format_series_ref(id);
    let mut key = String::with_capacity(prefix.len() + len);
    key.push_str(prefix);
    key.push_str(std::str::from_utf8(&digits[..len]).expect("decimal digits are ASCII"));
    key
}

/// Go `strconv.ParseUint` semantics on borrowed key-suffix bytes: non-empty
/// ASCII decimal digits, no sign/underscores, and no leading zero unless the
/// value is exactly `"0"`.
#[inline]
fn parse_series_ref_cache_key_id(digits: &[u8]) -> Option<SeriesRef> {
    if digits.is_empty() {
        return None;
    }
    if digits.len() > 1 && digits[0] == b'0' {
        return None;
    }
    let mut id = 0u64;
    for &byte in digits {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        id = id.checked_mul(10)?.checked_add(u64::from(digit))?;
    }
    Some(id)
}

#[allow(non_snake_case)]
pub fn series_for_ref_cache_key(user_id: &str, block_id: impl BlockIdArg, id: SeriesRef) -> String {
    seriesForRefCacheKey(user_id, block_id, id)
}

#[allow(non_snake_case)]
pub fn expandedPostingsCacheKey(
    user_id: &str,
    block_id: impl BlockIdArg,
    matchers_key: &str,
    strategy: &str,
) -> String {
    let hash = blake2b::sum256(matchers_key.as_bytes());
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(hash);
    format!(
        "E2:{user_id}:{}:{encoded}:{strategy}",
        block_id.block_id_string()
    )
}

#[allow(non_snake_case)]
pub fn expanded_postings_cache_key(
    user_id: &str,
    block_id: impl BlockIdArg,
    matchers_key: &str,
    strategy: &str,
) -> String {
    expandedPostingsCacheKey(user_id, block_id, matchers_key, strategy)
}

#[allow(non_snake_case)]
pub fn seriesForPostingsCacheKey(
    user_id: &str,
    block_id: impl BlockIdArg,
    shard: Option<ShardSelector>,
    postings_key: &str,
) -> String {
    format!(
        "SP2:{user_id}:{}:{}:{postings_key}",
        block_id.block_id_string(),
        shard_key(shard.as_ref())
    )
}

#[allow(non_snake_case)]
pub fn series_for_postings_cache_key(
    user_id: &str,
    block_id: impl BlockIdArg,
    shard: Option<ShardSelector>,
    postings_key: &str,
) -> String {
    seriesForPostingsCacheKey(user_id, block_id, shard, postings_key)
}

#[allow(non_snake_case)]
pub fn labelNamesCacheKey(user_id: &str, block_id: impl BlockIdArg, matchers_key: &str) -> String {
    let hash = blake2b::sum256(matchers_key.as_bytes());
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(hash);
    format!("LN:{user_id}:{}:{encoded}", block_id.block_id_string())
}

#[allow(non_snake_case)]
pub fn label_names_cache_key(
    user_id: &str,
    block_id: impl BlockIdArg,
    matchers_key: &str,
) -> String {
    labelNamesCacheKey(user_id, block_id, matchers_key)
}

#[allow(non_snake_case)]
pub fn labelValuesCacheKey(
    user_id: &str,
    block_id: impl BlockIdArg,
    label_name: &str,
    matchers_key: &str,
) -> String {
    let hash = blake2b::sum256(matchers_key.as_bytes());
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(hash);
    format!(
        "LV2:{user_id}:{}:{label_name}:{encoded}",
        block_id.block_id_string()
    )
}

#[allow(non_snake_case)]
pub fn label_values_cache_key(
    user_id: &str,
    block_id: impl BlockIdArg,
    label_name: &str,
    matchers_key: &str,
) -> String {
    labelValuesCacheKey(user_id, block_id, label_name, matchers_key)
}

#[allow(non_snake_case)]
impl IndexCache for RemoteIndexCache {
    fn StorePostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        label: Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.StorePostings(user_id, block_id.to_string(), &label, value, ttl)
    }
    fn FetchMultiPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        keys: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        self.FetchMultiPostings(ctx, user_id, block_id.to_string(), keys)
    }
    fn StoreSeriesForRef(
        &self,
        user_id: &str,
        block_id: Ulid,
        id: SeriesRef,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.StoreSeriesForRef(user_id, block_id.to_string(), id, value, ttl)
    }
    fn FetchMultiSeriesForRefs(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        self.FetchMultiSeriesForRefs(ctx, user_id, block_id.to_string(), ids)
    }
    fn FetchMultiSeriesForRefsArena(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (SeriesForRefArena, Vec<SeriesRef>) {
        self.FetchMultiSeriesForRefsArena(ctx, user_id, block_id.to_string(), ids)
    }
    fn StoreExpandedPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    ) {
        self.StoreExpandedPostings(user_id, block_id.to_string(), key, strategy, value)
    }
    fn FetchExpandedPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchExpandedPostings(ctx, user_id, block_id.to_string(), key, strategy)
    }
    fn StoreSeriesForPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
        value: Vec<u8>,
    ) {
        self.StoreSeriesForPostings(user_id, block_id.to_string(), shard, postings_key, value)
    }
    fn FetchSeriesForPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchSeriesForPostings(ctx, user_id, block_id.to_string(), shard, postings_key)
    }
    fn StoreLabelNames(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.StoreLabelNames(user_id, block_id.to_string(), key, value)
    }
    fn FetchLabelNames(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchLabelNames(ctx, user_id, block_id.to_string(), key)
    }
    fn StoreLabelValues(
        &self,
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.StoreLabelValues(user_id, block_id.to_string(), label_name, key, value)
    }
    fn FetchLabelValues(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchLabelValues(ctx, user_id, block_id.to_string(), label_name, key)
    }
}
