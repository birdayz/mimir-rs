//! In-memory LRU index cache.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/indexcache/inmemory.go
//! (Thanos pkg/store/cache/inmemory.go).
//!
//! Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/store/cache/inmemory.go
//! Provenance-includes-license: Apache-2.0
//! Provenance-includes-copyright: The Thanos Authors.
#![allow(non_snake_case, non_camel_case_types, non_upper_case_globals)]

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use prometheus::{CounterVec, GaugeVec, Opts, PullingGauge, Registry};
use ulid::Ulid;

use super::cache::{
    shard_key, BytesResult, IndexCache, IndexCacheError, Label, LabelMatchersKey, MapIterator,
    PostingsKey, SeriesRef, ShardSelector, ALL_CACHE_TYPES, CACHE_TYPE_EXPANDED_POSTINGS,
    CACHE_TYPE_LABEL_NAMES, CACHE_TYPE_LABEL_VALUES, CACHE_TYPE_POSTINGS,
    CACHE_TYPE_SERIES_FOR_POSTINGS, CACHE_TYPE_SERIES_FOR_REF,
};
use super::config::InMemoryIndexCacheConfig;

pub const stringHeaderSize: u64 = 8;
pub const sliceHeaderSize: u64 = 16;
pub const ulidSize: u64 = 16;

#[allow(non_upper_case_globals)]
pub const maxInt: usize = usize::MAX;

pub fn stringSize(value: &str) -> u64 {
    stringHeaderSize + value.len() as u64
}

pub fn sliceSize(value: &[u8]) -> u64 {
    sliceHeaderSize + value.len() as u64
}

#[allow(non_snake_case)]
pub fn string_size(value: &str) -> u64 {
    stringSize(value)
}

#[allow(non_snake_case)]
pub fn slice_size(value: &[u8]) -> u64 {
    sliceSize(value)
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CacheKeyPostings {
    pub user_id: String,
    pub block: Ulid,
    pub label: Label,
}

#[allow(non_snake_case, non_camel_case_types)]
pub type cacheKeyPostings = CacheKeyPostings;

impl CacheKeyPostings {
    pub fn new(user_id: impl Into<String>, block: Ulid, label: Label) -> Self {
        Self {
            user_id: user_id.into(),
            block,
            label,
        }
    }

    pub fn typ(&self) -> &'static str {
        CACHE_TYPE_POSTINGS
    }

    pub fn size(&self) -> u64 {
        stringSize(&self.user_id)
            + ulidSize
            + stringSize(&self.label.name)
            + stringSize(&self.label.value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CacheKeySeriesForRef {
    pub user_id: String,
    pub block: Ulid,
    pub id: SeriesRef,
}

#[allow(non_snake_case, non_camel_case_types)]
pub type cacheKeySeriesForRef = CacheKeySeriesForRef;

impl CacheKeySeriesForRef {
    pub fn new(user_id: impl Into<String>, block: Ulid, id: SeriesRef) -> Self {
        Self {
            user_id: user_id.into(),
            block,
            id,
        }
    }

    pub fn typ(&self) -> &'static str {
        CACHE_TYPE_SERIES_FOR_REF
    }

    pub fn size(&self) -> u64 {
        stringSize(&self.user_id) + ulidSize + 8
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CacheKeyExpandedPostings {
    pub user_id: String,
    pub block: Ulid,
    pub matchers_key: LabelMatchersKey,
    pub postings_selection_strategy: String,
}

#[allow(non_snake_case, non_camel_case_types)]
pub type cacheKeyExpandedPostings = CacheKeyExpandedPostings;

impl CacheKeyExpandedPostings {
    pub fn new(
        user_id: impl Into<String>,
        block: Ulid,
        matchers_key: LabelMatchersKey,
        postings_selection_strategy: impl Into<String>,
    ) -> Self {
        Self {
            user_id: user_id.into(),
            block,
            matchers_key,
            postings_selection_strategy: postings_selection_strategy.into(),
        }
    }

    pub fn typ(&self) -> &'static str {
        CACHE_TYPE_EXPANDED_POSTINGS
    }

    pub fn size(&self) -> u64 {
        stringSize(&self.user_id)
            + ulidSize
            + stringSize(&self.matchers_key)
            + stringSize(&self.postings_selection_strategy)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CacheKeySeriesForPostings {
    pub user_id: String,
    pub block: Ulid,
    pub shard: String,
    pub postings_key: PostingsKey,
}

#[allow(non_snake_case, non_camel_case_types)]
pub type cacheKeySeriesForPostings = CacheKeySeriesForPostings;

impl CacheKeySeriesForPostings {
    pub fn new(
        user_id: impl Into<String>,
        block: Ulid,
        shard: impl Into<String>,
        postings_key: PostingsKey,
    ) -> Self {
        Self {
            user_id: user_id.into(),
            block,
            shard: shard.into(),
            postings_key,
        }
    }

    pub fn typ(&self) -> &'static str {
        CACHE_TYPE_SERIES_FOR_POSTINGS
    }

    pub fn size(&self) -> u64 {
        stringSize(&self.user_id)
            + ulidSize
            + stringSize(&self.shard)
            + stringSize(&self.postings_key)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CacheKeyLabelNames {
    pub user_id: String,
    pub block: Ulid,
    pub matchers_key: LabelMatchersKey,
}

#[allow(non_snake_case, non_camel_case_types)]
pub type cacheKeyLabelNames = CacheKeyLabelNames;

impl CacheKeyLabelNames {
    pub fn new(user_id: impl Into<String>, block: Ulid, matchers_key: LabelMatchersKey) -> Self {
        Self {
            user_id: user_id.into(),
            block,
            matchers_key,
        }
    }

    pub fn typ(&self) -> &'static str {
        CACHE_TYPE_LABEL_NAMES
    }

    pub fn size(&self) -> u64 {
        stringSize(&self.user_id) + ulidSize + stringSize(&self.matchers_key)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CacheKeyLabelValues {
    pub user_id: String,
    pub block: Ulid,
    pub label_name: String,
    pub matchers_key: LabelMatchersKey,
}

#[allow(non_snake_case, non_camel_case_types)]
pub type cacheKeyLabelValues = CacheKeyLabelValues;

impl CacheKeyLabelValues {
    pub fn new(
        user_id: impl Into<String>,
        block: Ulid,
        label_name: impl Into<String>,
        matchers_key: LabelMatchersKey,
    ) -> Self {
        Self {
            user_id: user_id.into(),
            block,
            label_name: label_name.into(),
            matchers_key,
        }
    }

    pub fn typ(&self) -> &'static str {
        CACHE_TYPE_LABEL_VALUES
    }

    pub fn size(&self) -> u64 {
        stringSize(&self.user_id)
            + ulidSize
            + stringSize(&self.label_name)
            + stringSize(&self.matchers_key)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum CacheKey {
    Postings(CacheKeyPostings),
    SeriesForRef(CacheKeySeriesForRef),
    ExpandedPostings(CacheKeyExpandedPostings),
    SeriesForPostings(CacheKeySeriesForPostings),
    LabelNames(CacheKeyLabelNames),
    LabelValues(CacheKeyLabelValues),
}

#[allow(non_snake_case, non_camel_case_types)]
pub type cacheKey = CacheKey;

impl CacheKey {
    pub fn typ(&self) -> &'static str {
        match self {
            Self::Postings(k) => k.typ(),
            Self::SeriesForRef(k) => k.typ(),
            Self::ExpandedPostings(k) => k.typ(),
            Self::SeriesForPostings(k) => k.typ(),
            Self::LabelNames(k) => k.typ(),
            Self::LabelValues(k) => k.typ(),
        }
    }

    pub fn size(&self) -> u64 {
        match self {
            Self::Postings(k) => k.size(),
            Self::SeriesForRef(k) => k.size(),
            Self::ExpandedPostings(k) => k.size(),
            Self::SeriesForPostings(k) => k.size(),
            Self::LabelNames(k) => k.size(),
            Self::LabelValues(k) => k.size(),
        }
    }
}

macro_rules! cache_key_from {
    ($ty:ty, $variant:ident) => {
        impl From<$ty> for CacheKey {
            fn from(value: $ty) -> Self {
                Self::$variant(value)
            }
        }
    };
}

cache_key_from!(CacheKeyPostings, Postings);
cache_key_from!(CacheKeySeriesForRef, SeriesForRef);
cache_key_from!(CacheKeyExpandedPostings, ExpandedPostings);
cache_key_from!(CacheKeySeriesForPostings, SeriesForPostings);
cache_key_from!(CacheKeyLabelNames, LabelNames);
cache_key_from!(CacheKeyLabelValues, LabelValues);

pub type EvictCallback<K, V> = Arc<dyn Fn(&K, &V) + Send + Sync + 'static>;
pub type CacheLogger = Arc<dyn Fn(&str) + Send + Sync>;

/// Deterministic LRU implementation with the same ordering and eviction
/// semantics as hashicorp/golang-lru/v2/simplelru.
pub struct LruCache<K, V> {
    pub map: HashMap<K, V>,
    pub order: VecDeque<K>,
    pub max_items: usize,
    pub on_evict: Option<EvictCallback<K, V>>,
}

impl<K: Clone + Eq + std::hash::Hash + fmt::Debug, V: fmt::Debug> fmt::Debug for LruCache<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LruCache")
            .field("len", &self.map.len())
            .field("max_items", &self.max_items)
            .finish()
    }
}

impl<K: Clone + Eq + std::hash::Hash, V> LruCache<K, V> {
    pub fn new(max_items: usize, on_evict: Option<EvictCallback<K, V>>) -> Self {
        assert!(max_items > 0, "must provide a positive size");
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            max_items,
            on_evict,
        }
    }

    pub fn with_callback(max_items: usize, on_evict: EvictCallback<K, V>) -> Self {
        Self::new(max_items, Some(on_evict))
    }

    pub fn set_max_items(&mut self, max_items: usize) {
        assert!(max_items > 0, "must provide a positive size");
        self.max_items = max_items;
        while self.order.len() > self.max_items {
            self.remove_oldest();
        }
    }

    fn move_to_front(&mut self, key: &K) {
        if let Some(pos) = self.order.iter().position(|candidate| candidate == key) {
            self.order.remove(pos);
        }
        self.order.push_front(key.clone());
    }

    pub fn get(&mut self, key: &K) -> Option<&V> {
        if !self.map.contains_key(key) {
            return None;
        }
        self.move_to_front(key);
        self.map.get(key)
    }

    pub fn peek(&self, key: &K) -> Option<&V> {
        self.map.get(key)
    }

    pub fn contains(&self, key: &K) -> bool {
        self.map.contains_key(key)
    }

    pub fn add(&mut self, key: K, value: V) -> bool {
        if let Some(existing) = self.map.get_mut(&key) {
            *existing = value;
            self.move_to_front(&key);
            return false;
        }

        self.map.insert(key.clone(), value);
        self.order.push_front(key);

        if self.order.len() > self.max_items {
            self.remove_oldest();
            return true;
        }
        false
    }

    pub fn remove(&mut self, key: &K) -> bool {
        let Some(value) = self.map.remove(key) else {
            return false;
        };
        if let Some(pos) = self.order.iter().position(|candidate| candidate == key) {
            self.order.remove(pos);
        }
        if let Some(callback) = &self.on_evict {
            callback(key, &value);
        }
        true
    }

    pub fn remove_oldest(&mut self) -> Option<(K, V)> {
        let key = self.order.pop_back()?;
        let value = self.map.remove(&key)?;
        if let Some(callback) = &self.on_evict {
            callback(&key, &value);
        }
        Some((key, value))
    }

    pub fn purge(&mut self) {
        let keys: Vec<K> = self.order.drain(..).collect();
        for key in keys {
            if let Some(value) = self.map.remove(&key) {
                if let Some(callback) = &self.on_evict {
                    callback(&key, &value);
                }
            }
        }
        self.map.clear();
        self.order.clear();
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn keys(&self) -> Vec<K> {
        self.order.iter().rev().cloned().collect()
    }

    #[allow(non_snake_case)]
    pub fn RemoveOldest(&mut self) -> Option<(K, V)> {
        self.remove_oldest()
    }

    #[allow(non_snake_case)]
    pub fn Purge(&mut self) {
        self.purge()
    }

    #[allow(non_snake_case)]
    pub fn Add(&mut self, key: K, value: V) -> bool {
        self.add(key, value)
    }

    #[allow(non_snake_case)]
    pub fn Get(&mut self, key: &K) -> Option<&V> {
        self.get(key)
    }

    #[allow(non_snake_case)]
    pub fn Len(&self) -> usize {
        self.len()
    }
}

#[derive(Clone)]
pub struct CacheMetrics {
    pub evicted: CounterVec,
    pub requests: CounterVec,
    pub hits: CounterVec,
    pub added: CounterVec,
    pub current: GaugeVec,
    pub current_size: GaugeVec,
    pub total_current_size: GaugeVec,
    pub overflow: CounterVec,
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

fn gauge_vec(
    registry: Option<&Registry>,
    name: &str,
    help: &str,
) -> Result<GaugeVec, IndexCacheError> {
    let metric = GaugeVec::new(Opts::new(name, help), &["item_type"])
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

impl CacheMetrics {
    fn new(registry: Option<&Registry>) -> Result<Self, IndexCacheError> {
        Ok(Self {
            evicted: counter_vec(
                registry,
                "thanos_store_index_cache_items_evicted_total",
                "Total number of items that were evicted from the index cache.",
            )?,
            added: counter_vec(
                registry,
                "thanos_store_index_cache_items_added_total",
                "Total number of items that were added to the index cache.",
            )?,
            requests: counter_vec(
                registry,
                "thanos_store_index_cache_requests_total",
                "Total number of requests to the cache.",
            )?,
            overflow: counter_vec(
                registry,
                "thanos_store_index_cache_items_overflowed_total",
                "Total number of items that could not be added to the cache due to being too big.",
            )?,
            hits: counter_vec(
                registry,
                "thanos_store_index_cache_hits_total",
                "Total number of requests to the cache that were a hit.",
            )?,
            current: gauge_vec(
                registry,
                "thanos_store_index_cache_items",
                "Current number of items in the index cache.",
            )?,
            current_size: gauge_vec(
                registry,
                "thanos_store_index_cache_items_size_bytes",
                "Current byte size of items in the index cache.",
            )?,
            total_current_size: gauge_vec(
                registry,
                "thanos_store_index_cache_total_size_bytes",
                "Current byte size of items (both value and key) in the index cache.",
            )?,
        })
    }
}

pub struct InMemoryIndexCache {
    pub lru: Mutex<LruCache<CacheKey, Vec<u8>>>,
    pub max_cache_size_bytes: AtomicU64,
    pub max_item_size_bytes: AtomicU64,
    pub cur_size: Arc<AtomicU64>,
    pub metrics: Arc<CacheMetrics>,
    pub logger: Option<CacheLogger>,
    pub on_evict_preserves_cur_size: Arc<AtomicBool>,

    pub evicted: CounterVec,
    pub requests: CounterVec,
    pub hits: CounterVec,
    pub added: CounterVec,
    pub current: GaugeVec,
    pub current_size: GaugeVec,
    pub total_current_size: GaugeVec,
    pub overflow: CounterVec,
    pub max_size_gauge: PullingGauge,
    pub max_item_size_gauge: PullingGauge,
}

impl fmt::Debug for InMemoryIndexCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InMemoryIndexCache")
            .field("cur_size", &self.cur_size())
            .field("max_cache_size_bytes", &self.max_cache_size_bytes())
            .field("max_item_size_bytes", &self.max_item_size_bytes())
            .finish()
    }
}

impl InMemoryIndexCache {
    pub fn new_with_config(
        config: InMemoryIndexCacheConfig,
        registry: Option<&Registry>,
    ) -> Result<Arc<Self>, IndexCacheError> {
        Self::new_with_config_and_logger(config, registry, None)
    }

    pub fn new_with_config_and_logger(
        config: InMemoryIndexCacheConfig,
        registry: Option<&Registry>,
        logger: Option<CacheLogger>,
    ) -> Result<Arc<Self>, IndexCacheError> {
        if config.max_item_size_bytes > config.max_cache_size_bytes {
            return Err(IndexCacheError::new(format!(
                "max item size ({}) cannot be bigger than overall cache size ({})",
                config.max_item_size_bytes, config.max_cache_size_bytes
            )));
        }

        let metrics = Arc::new(CacheMetrics::new(registry)?);
        let cur_size = Arc::new(AtomicU64::new(0));
        let on_evict_preserves_cur_size = Arc::new(AtomicBool::new(false));
        let max_cache_size_bytes = Arc::new(AtomicU64::new(config.max_cache_size_bytes));
        let max_item_size_bytes = Arc::new(AtomicU64::new(config.max_item_size_bytes));

        let callback = make_evict_callback(
            Arc::clone(&metrics),
            Arc::clone(&cur_size),
            Arc::clone(&on_evict_preserves_cur_size),
        );
        let lru = LruCache::with_callback(maxInt, callback);

        let max_size_gauge = PullingGauge::new(
            "thanos_store_index_cache_max_size_bytes",
            "Maximum number of bytes to be held in the index cache.",
            Box::new({
                let max_cache_size_bytes = Arc::clone(&max_cache_size_bytes);
                move || max_cache_size_bytes.load(Ordering::Relaxed) as f64
            }),
        )
        .map_err(|e| IndexCacheError::new(e.to_string()))?;
        let max_item_size_gauge = PullingGauge::new(
            "thanos_store_index_cache_max_item_size_bytes",
            "Maximum number of bytes for single entry to be held in the index cache.",
            Box::new({
                let max_item_size_bytes = Arc::clone(&max_item_size_bytes);
                move || max_item_size_bytes.load(Ordering::Relaxed) as f64
            }),
        )
        .map_err(|e| IndexCacheError::new(e.to_string()))?;
        if let Some(registry) = registry {
            registry
                .register(Box::new(max_size_gauge.clone()))
                .map_err(|e| IndexCacheError::new(e.to_string()))?;
            registry
                .register(Box::new(max_item_size_gauge.clone()))
                .map_err(|e| IndexCacheError::new(e.to_string()))?;
        }

        Ok(Arc::new(Self {
            lru: Mutex::new(lru),
            max_cache_size_bytes: AtomicU64::new(max_cache_size_bytes.load(Ordering::Relaxed)),
            max_item_size_bytes: AtomicU64::new(max_item_size_bytes.load(Ordering::Relaxed)),
            cur_size,
            metrics: Arc::clone(&metrics),
            logger,
            on_evict_preserves_cur_size,
            evicted: metrics.evicted.clone(),
            requests: metrics.requests.clone(),
            hits: metrics.hits.clone(),
            added: metrics.added.clone(),
            current: metrics.current.clone(),
            current_size: metrics.current_size.clone(),
            total_current_size: metrics.total_current_size.clone(),
            overflow: metrics.overflow.clone(),
            max_size_gauge,
            max_item_size_gauge,
        }))
    }

    #[allow(non_snake_case)]
    pub fn NewInMemoryIndexCacheWithConfig(
        config: InMemoryIndexCacheConfig,
        registry: Option<&Registry>,
    ) -> Result<Arc<Self>, IndexCacheError> {
        Self::new_with_config(config, registry)
    }

    pub fn cur_size(&self) -> u64 {
        self.cur_size.load(Ordering::Relaxed)
    }

    pub fn max_cache_size_bytes(&self) -> u64 {
        self.max_cache_size_bytes.load(Ordering::Relaxed)
    }

    pub fn max_item_size_bytes(&self) -> u64 {
        self.max_item_size_bytes.load(Ordering::Relaxed)
    }

    pub fn set_max_cache_size_bytes(&self, value: u64) {
        self.max_cache_size_bytes.store(value, Ordering::Relaxed);
    }

    pub fn set_max_item_size_bytes(&self, value: u64) {
        self.max_item_size_bytes.store(value, Ordering::Relaxed);
    }

    pub fn current(&self, typ: &str) -> f64 {
        self.current.with_label_values(&[typ]).get()
    }

    pub fn current_size(&self, typ: &str) -> f64 {
        self.current_size.with_label_values(&[typ]).get()
    }

    pub fn total_current_size(&self, typ: &str) -> f64 {
        self.total_current_size.with_label_values(&[typ]).get()
    }

    pub fn overflowed(&self, typ: &str) -> f64 {
        self.overflow.with_label_values(&[typ]).get()
    }

    pub fn evicted(&self, typ: &str) -> f64 {
        self.evicted.with_label_values(&[typ]).get()
    }

    pub fn added(&self, typ: &str) -> f64 {
        self.added.with_label_values(&[typ]).get()
    }

    pub fn requests(&self, typ: &str) -> f64 {
        self.requests.with_label_values(&[typ]).get()
    }

    pub fn hits(&self, typ: &str) -> f64 {
        self.hits.with_label_values(&[typ]).get()
    }

    pub fn on_evict(&self, key: &CacheKey, value: &[u8]) {
        on_evict_impl(
            &self.metrics,
            &self.cur_size,
            &self.on_evict_preserves_cur_size,
            key,
            value,
        );
    }

    pub fn evict_callback(&self) -> EvictCallback<CacheKey, Vec<u8>> {
        make_evict_callback(
            Arc::clone(&self.metrics),
            Arc::clone(&self.cur_size),
            Arc::clone(&self.on_evict_preserves_cur_size),
        )
    }

    pub fn set_on_evict_preserves_cur_size(&self, preserve: bool) {
        self.on_evict_preserves_cur_size
            .store(preserve, Ordering::Relaxed);
    }

    pub fn lru_set_max_items(&self, max_items: usize) {
        self.lru.lock().set_max_items(max_items);
    }

    pub fn lru_remove_oldest(&self) -> Option<(CacheKey, Vec<u8>)> {
        self.lru.lock().remove_oldest()
    }

    pub fn lru_len(&self) -> usize {
        self.lru.lock().len()
    }

    pub fn purge(&self) {
        self.lru.lock().purge();
    }

    pub fn reset(&self) {
        self.reset_locked(&mut self.lru.lock());
    }

    fn log(&self, message: &str) {
        if let Some(logger) = &self.logger {
            logger(message);
        }
    }

    fn get(&self, key: CacheKey) -> (Option<Vec<u8>>, bool) {
        let typ = key.typ();
        self.requests.with_label_values(&[typ]).inc();

        let mut lru = self.lru.lock();
        let value = lru.get(&key).cloned();
        if value.is_some() {
            self.hits.with_label_values(&[typ]).inc();
        }
        (value.clone(), value.is_some())
    }

    fn set(&self, key: CacheKey, value: Vec<u8>) {
        let typ = key.typ();
        let size = sliceSize(&value);

        let mut lru = self.lru.lock();
        if lru.get(&key).is_some() {
            return;
        }

        if !self.ensure_fits(&mut lru, size, typ) {
            drop(lru);
            self.overflow.with_label_values(&[typ]).inc();
            return;
        }

        let value = value.to_vec();
        lru.add(key.clone(), value);
        drop(lru);

        self.added.with_label_values(&[typ]).inc();
        self.current_size.with_label_values(&[typ]).add(size as f64);
        self.total_current_size
            .with_label_values(&[typ])
            .add((size + key.size()) as f64);
        self.current.with_label_values(&[typ]).inc();
        self.cur_size.fetch_add(size, Ordering::Relaxed);
    }

    fn ensure_fits(&self, lru: &mut LruCache<CacheKey, Vec<u8>>, size: u64, _typ: &str) -> bool {
        let max_item_size = self.max_item_size_bytes();
        if size > max_item_size {
            self.log("item bigger than maxItemSizeBytes. Ignoring..");
            return false;
        }

        let max_cache_size = self.max_cache_size_bytes();
        while self.cur_size().saturating_add(size) > max_cache_size {
            if lru.remove_oldest().is_none() {
                self.log("LRU has nothing more to evict, but we still cannot allocate the item. Resetting cache.");
                self.reset_locked(lru);
            }
        }
        true
    }

    fn reset_locked(&self, lru: &mut LruCache<CacheKey, Vec<u8>>) {
        lru.purge();
        self.current.reset();
        self.current_size.reset();
        self.total_current_size.reset();
        self.cur_size.store(0, Ordering::Relaxed);
    }

    #[allow(non_snake_case)]
    pub fn StorePostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        label: Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        let _ = ttl;
        self.set(
            CacheKey::Postings(CacheKeyPostings::new(user_id, block_id, label)),
            value,
        );
    }

    #[allow(non_snake_case)]
    pub fn FetchMultiPostings(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: Ulid,
        keys: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        let mut hits = HashMap::new();
        for key in keys {
            if let (Some(value), true) = self.get(CacheKey::Postings(CacheKeyPostings::new(
                user_id,
                block_id,
                key.clone(),
            ))) {
                hits.insert(key.clone(), value);
            }
        }
        Box::new(MapIterator {
            M: hits,
            Keys: keys.to_vec(),
            pos: 0,
        })
    }

    #[allow(non_snake_case)]
    pub fn StoreSeriesForRef(
        &self,
        user_id: &str,
        block_id: Ulid,
        id: SeriesRef,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        let _ = ttl;
        self.set(
            CacheKey::SeriesForRef(CacheKeySeriesForRef::new(user_id, block_id, id)),
            value,
        );
    }

    #[allow(non_snake_case)]
    pub fn FetchMultiSeriesForRefs(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        let mut hits = HashMap::new();
        let mut misses = Vec::new();
        for id in ids {
            if let (Some(value), true) = self.get(CacheKey::SeriesForRef(
                CacheKeySeriesForRef::new(user_id, block_id, *id),
            )) {
                hits.insert(*id, value);
            } else {
                misses.push(*id);
            }
        }
        (hits, misses)
    }

    #[allow(non_snake_case)]
    pub fn StoreExpandedPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    ) {
        self.set(
            CacheKey::ExpandedPostings(CacheKeyExpandedPostings::new(
                user_id, block_id, key, strategy,
            )),
            value,
        );
    }

    #[allow(non_snake_case)]
    pub fn FetchExpandedPostings(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        self.get(CacheKey::ExpandedPostings(CacheKeyExpandedPostings::new(
            user_id, block_id, key, strategy,
        )))
    }

    #[allow(non_snake_case)]
    pub fn StoreSeriesForPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
        value: Vec<u8>,
    ) {
        self.set(
            CacheKey::SeriesForPostings(CacheKeySeriesForPostings::new(
                user_id,
                block_id,
                shard_key(shard.as_ref()),
                postings_key,
            )),
            value,
        );
    }

    #[allow(non_snake_case)]
    pub fn FetchSeriesForPostings(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.get(CacheKey::SeriesForPostings(CacheKeySeriesForPostings::new(
            user_id,
            block_id,
            shard_key(shard.as_ref()),
            postings_key,
        )))
    }

    #[allow(non_snake_case)]
    pub fn StoreLabelNames(
        &self,
        user_id: &str,
        block_id: Ulid,
        matchers_key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.set(
            CacheKey::LabelNames(CacheKeyLabelNames::new(user_id, block_id, matchers_key)),
            value,
        );
    }

    #[allow(non_snake_case)]
    pub fn FetchLabelNames(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: Ulid,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.get(CacheKey::LabelNames(CacheKeyLabelNames::new(
            user_id,
            block_id,
            matchers_key,
        )))
    }

    #[allow(non_snake_case)]
    pub fn StoreLabelValues(
        &self,
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        matchers_key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.set(
            CacheKey::LabelValues(CacheKeyLabelValues::new(
                user_id,
                block_id,
                label_name,
                matchers_key,
            )),
            value,
        );
    }

    #[allow(non_snake_case)]
    pub fn FetchLabelValues(
        &self,
        _ctx: &(),
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.get(CacheKey::LabelValues(CacheKeyLabelValues::new(
            user_id,
            block_id,
            label_name,
            matchers_key,
        )))
    }

    pub fn store_postings(
        &self,
        user_id: &str,
        block_id: Ulid,
        label: Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.StorePostings(user_id, block_id, label, value, ttl)
    }

    pub fn fetch_multi_postings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        keys: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        self.FetchMultiPostings(ctx, user_id, block_id, keys)
    }

    pub fn store_series_for_ref(
        &self,
        user_id: &str,
        block_id: Ulid,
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
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        self.FetchMultiSeriesForRefs(ctx, user_id, block_id, ids)
    }

    pub fn store_expanded_postings(
        &self,
        user_id: &str,
        block_id: Ulid,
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
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchExpandedPostings(ctx, user_id, block_id, key, strategy)
    }

    pub fn store_series_for_postings(
        &self,
        user_id: &str,
        block_id: Ulid,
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
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchSeriesForPostings(ctx, user_id, block_id, shard, postings_key)
    }

    pub fn store_label_names(
        &self,
        user_id: &str,
        block_id: Ulid,
        matchers_key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.StoreLabelNames(user_id, block_id, matchers_key, value)
    }

    pub fn fetch_label_names(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchLabelNames(ctx, user_id, block_id, matchers_key)
    }

    pub fn store_label_values(
        &self,
        user_id: &str,
        block_id: Ulid,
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
        block_id: Ulid,
        label_name: String,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.FetchLabelValues(ctx, user_id, block_id, label_name, matchers_key)
    }
}

fn make_evict_callback(
    metrics: Arc<CacheMetrics>,
    cur_size: Arc<AtomicU64>,
    preserve_cur_size: Arc<AtomicBool>,
) -> EvictCallback<CacheKey, Vec<u8>> {
    Arc::new(move |key, value| {
        on_evict_impl(&metrics, &cur_size, &preserve_cur_size, key, value);
    })
}

fn on_evict_impl(
    metrics: &CacheMetrics,
    cur_size: &AtomicU64,
    preserve_cur_size: &AtomicBool,
    key: &CacheKey,
    value: &[u8],
) {
    let typ = key.typ();
    let entry_size = sliceSize(value);

    metrics.evicted.with_label_values(&[typ]).inc();
    metrics.current.with_label_values(&[typ]).dec();
    metrics
        .current_size
        .with_label_values(&[typ])
        .sub(entry_size as f64);
    metrics
        .total_current_size
        .with_label_values(&[typ])
        .sub((entry_size + key.size()) as f64);

    if !preserve_cur_size.load(Ordering::Relaxed) {
        let mut current = cur_size.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(entry_size);
            match cur_size.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
    }
}

#[allow(non_snake_case)]
impl IndexCache for InMemoryIndexCache {
    fn StorePostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        label: Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        InMemoryIndexCache::StorePostings(self, user_id, block_id, label, value, ttl)
    }

    fn FetchMultiPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        keys: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        InMemoryIndexCache::FetchMultiPostings(self, ctx, user_id, block_id, keys)
    }

    fn StoreSeriesForRef(
        &self,
        user_id: &str,
        block_id: Ulid,
        id: SeriesRef,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        InMemoryIndexCache::StoreSeriesForRef(self, user_id, block_id, id, value, ttl)
    }

    fn FetchMultiSeriesForRefs(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        InMemoryIndexCache::FetchMultiSeriesForRefs(self, ctx, user_id, block_id, ids)
    }

    fn StoreExpandedPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    ) {
        InMemoryIndexCache::StoreExpandedPostings(self, user_id, block_id, key, strategy, value)
    }

    fn FetchExpandedPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        InMemoryIndexCache::FetchExpandedPostings(self, ctx, user_id, block_id, key, strategy)
    }

    fn StoreSeriesForPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
        value: Vec<u8>,
    ) {
        InMemoryIndexCache::StoreSeriesForPostings(
            self,
            user_id,
            block_id,
            shard,
            postings_key,
            value,
        )
    }

    fn FetchSeriesForPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        InMemoryIndexCache::FetchSeriesForPostings(
            self,
            ctx,
            user_id,
            block_id,
            shard,
            postings_key,
        )
    }

    fn StoreLabelNames(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        InMemoryIndexCache::StoreLabelNames(self, user_id, block_id, key, value)
    }

    fn FetchLabelNames(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        InMemoryIndexCache::FetchLabelNames(self, ctx, user_id, block_id, key)
    }

    fn StoreLabelValues(
        &self,
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        InMemoryIndexCache::StoreLabelValues(self, user_id, block_id, label_name, key, value)
    }

    fn FetchLabelValues(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        InMemoryIndexCache::FetchLabelValues(self, ctx, user_id, block_id, label_name, key)
    }
}
