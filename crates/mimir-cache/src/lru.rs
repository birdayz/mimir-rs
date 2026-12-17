//! In-memory LRU and FIFO caches.
//!
//! Ported from github.com/grafana/dskit/cache/lru.go and the Cortex
//! `pkg/chunk/cache/fifo_cache.go` behavior used for FIFO caches.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use mimir_common::logging::Logger;
use parking_lot::Mutex;
use prometheus::{Gauge, Opts, Registry};

use crate::cache::{log_get_multi_error, Cache, CacheContext, CacheError, Option as CacheOption};

/// Go `cache.Item`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub data: Vec<u8>,
    pub expires_at: Instant,
}

pub type LruItem = Item;

struct LruNode {
    key: Arc<str>,
    item: Item,
    /// Toward the most recently used node.
    prev: Option<usize>,
    /// Toward the least recently used node.
    next: Option<usize>,
}

/// HashiCorp `simplelru.LRU` semantics: fixed size, access-order LRU,
/// `Add` returns whether an eviction occurred, `Get` refreshes
/// recency.
///
/// Recency links are indices into a slab, so hits and updates only touch a
/// handful of slots instead of shifting and reindexing the whole cache.
pub struct SimpleLru {
    size: usize,
    nodes: Vec<Option<LruNode>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
    index: HashMap<Arc<str>, usize>,
}

impl SimpleLru {
    pub fn new(size: usize) -> Result<Self, CacheError> {
        if size == 0 {
            return Err(CacheError::Other(
                "must provide a positive size".to_string(),
            ));
        }
        Ok(Self {
            size,
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
            index: HashMap::new(),
        })
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    fn unlink(&mut self, idx: usize) {
        let node = self.nodes[idx]
            .as_mut()
            .expect("linked LRU slot is occupied");
        let (prev, next) = (node.prev.take(), node.next.take());
        match prev {
            Some(prev) => {
                self.nodes[prev]
                    .as_mut()
                    .expect("linked LRU slot is occupied")
                    .next = next;
            }
            None => self.head = next,
        }
        match next {
            Some(next) => {
                self.nodes[next]
                    .as_mut()
                    .expect("linked LRU slot is occupied")
                    .prev = prev;
            }
            None => self.tail = prev,
        }
    }

    fn push_front(&mut self, idx: usize) {
        let old_head = self.head;
        {
            let node = self.nodes[idx]
                .as_mut()
                .expect("allocated LRU slot is occupied");
            node.prev = None;
            node.next = old_head;
        }
        if let Some(old_head) = old_head {
            self.nodes[old_head]
                .as_mut()
                .expect("linked LRU slot is occupied")
                .prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    fn remove_index(&mut self, idx: usize) -> LruNode {
        self.unlink(idx);
        let node = self.nodes[idx].take().expect("linked LRU slot is occupied");
        self.free.push(idx);
        node
    }

    pub fn add(&mut self, key: String, value: Item) -> bool {
        if let Some(&idx) = self.index.get(key.as_str()) {
            if let Some(node) = self.nodes[idx].as_mut() {
                node.item = value;
                self.unlink(idx);
                self.push_front(idx);
                return false;
            }
        }

        let key: Arc<str> = Arc::from(key);
        let idx = match self.free.pop() {
            Some(idx) => {
                self.nodes[idx] = Some(LruNode {
                    key: Arc::clone(&key),
                    item: value,
                    prev: None,
                    next: None,
                });
                idx
            }
            None => {
                let idx = self.nodes.len();
                self.nodes.push(Some(LruNode {
                    key: Arc::clone(&key),
                    item: value,
                    prev: None,
                    next: None,
                }));
                idx
            }
        };
        self.index.insert(key, idx);
        self.push_front(idx);

        if self.index.len() > self.size {
            if let Some(oldest) = self.tail {
                let oldest_key = self.remove_index(oldest).key;
                self.index.remove(oldest_key.as_ref());
            }
            return true;
        }
        false
    }

    pub fn get(&mut self, key: &str) -> std::option::Option<&Item> {
        let idx = *self.index.get(key)?;
        if self.head != Some(idx) {
            self.unlink(idx);
            self.push_front(idx);
        }
        self.nodes[idx].as_ref().map(|node| &node.item)
    }

    pub fn remove(&mut self, key: &str) {
        if let Some(idx) = self.index.remove(key) {
            self.remove_index(idx);
        }
    }

    pub fn purge(&mut self) {
        self.nodes.clear();
        self.free.clear();
        self.head = None;
        self.tail = None;
        self.index.clear();
    }
}

/// Go `LRUCache`.
pub struct LruCache {
    cache: Arc<dyn Cache>,
    logger: std::option::Option<Arc<dyn Logger>>,
    default_ttl: Duration,
    name: String,
    state: Mutex<LruState>,
    requests: prometheus::Counter,
    hits: prometheus::Counter,
    items: Gauge,
}

struct LruState {
    lru: SimpleLru,
}

impl LruCache {
    /// Go `WrapWithLRUCache`.
    pub fn wrap(
        cache: Arc<dyn Cache>,
        name: &str,
        registry: std::option::Option<&Registry>,
        lru_size: usize,
        default_ttl: Duration,
        logger: std::option::Option<Arc<dyn Logger>>,
    ) -> Result<Self, CacheError> {
        let lru = SimpleLru::new(lru_size)?;
        let mut labels = HashMap::new();
        labels.insert("name".to_string(), name.to_string());

        let requests = prometheus::Counter::with_opts(
            Opts::new(
                "cache_memory_requests_total",
                "Total number of requests to the in-memory cache.",
            )
            .const_labels(labels.clone()),
        )
        .map_err(|e| CacheError::Other(e.to_string()))?;
        let hits = prometheus::Counter::with_opts(
            Opts::new(
                "cache_memory_hits_total",
                "Total number of requests to the in-memory cache that were a hit.",
            )
            .const_labels(labels.clone()),
        )
        .map_err(|e| CacheError::Other(e.to_string()))?;
        let items = Gauge::with_opts(
            Opts::new(
                "cache_memory_items_count",
                "Total number of items currently in the in-memory cache.",
            )
            .const_labels(labels),
        )
        .map_err(|e| CacheError::Other(e.to_string()))?;

        if let Some(registry) = registry {
            registry
                .register(Box::new(requests.clone()))
                .map_err(|e| CacheError::Other(e.to_string()))?;
            registry
                .register(Box::new(hits.clone()))
                .map_err(|e| CacheError::Other(e.to_string()))?;
            registry
                .register(Box::new(items.clone()))
                .map_err(|e| CacheError::Other(e.to_string()))?;
        }

        Ok(Self {
            cache,
            logger,
            default_ttl,
            name: name.to_string(),
            state: Mutex::new(LruState { lru }),
            requests,
            hits,
            items,
        })
    }

    fn sync_items(&self, lru: &SimpleLru) {
        self.items.set(lru.len() as f64);
    }

    pub fn get_entry(&self, key: &str) -> std::option::Option<Item> {
        let mut state = self.state.lock();
        let item = state.lru.get(key).cloned();
        self.sync_items(&state.lru);
        item
    }

    /// Test accessor for the Go `lru.lru` field.
    pub fn contains(&self, key: &str) -> bool {
        let mut state = self.state.lock();
        state.lru.get(key).is_some()
    }

    pub fn requests(&self) -> f64 {
        self.requests.get()
    }

    pub fn hits(&self) -> f64 {
        self.hits.get()
    }

    pub fn item_count(&self) -> f64 {
        self.items.get()
    }
}

#[async_trait]
impl Cache for LruCache {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[CacheOption],
    ) -> HashMap<String, Vec<u8>> {
        let (result, err) = self.get_multi_with_error(ctx, keys, opts).await;
        if let Some(err) = err {
            log_get_multi_error(&self.logger, &err);
        }
        result
    }

    async fn get_multi_with_error(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[CacheOption],
    ) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>) {
        self.requests.inc_by(keys.len() as f64);
        let mut found = HashMap::with_capacity(keys.len());
        let mut miss = Vec::with_capacity(keys.len());
        let now = Instant::now();

        {
            let mut state = self.state.lock();
            for key in keys {
                match state.lru.get(key) {
                    None => miss.push(key.clone()),
                    Some(item) => {
                        if item.expires_at > now {
                            found.insert(key.clone(), item.data.clone());
                        } else {
                            state.lru.remove(key);
                            miss.push(key.clone());
                        }
                    }
                }
            }
            self.sync_items(&state.lru);
        }
        self.hits.inc_by(found.len() as f64);

        if miss.is_empty() {
            return (found, None);
        }

        let (result, err) = self.cache.get_multi_with_error(ctx, &miss, opts).await;
        {
            let mut state = self.state.lock();
            for (key, value) in result {
                state.lru.add(
                    key.clone(),
                    Item {
                        data: value.clone(),
                        expires_at: now + self.default_ttl,
                    },
                );
                found.insert(key, value);
            }
            self.sync_items(&state.lru);
        }
        (found, err)
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.cache.set_async(key.clone(), value.clone(), ttl);
        let mut state = self.state.lock();
        state.lru.add(
            key,
            Item {
                data: value,
                expires_at: Instant::now() + ttl,
            },
        );
        self.sync_items(&state.lru);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        self.cache.set_multi_async(data.clone(), ttl);
        let expires_at = Instant::now() + ttl;
        let mut state = self.state.lock();
        for (key, value) in data {
            state.lru.add(
                key,
                Item {
                    data: value,
                    expires_at,
                },
            );
        }
        self.sync_items(&state.lru);
    }

    async fn set(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        let err = self.cache.set(ctx, key, value.clone(), ttl).await;
        let mut state = self.state.lock();
        state.lru.add(
            key.to_string(),
            Item {
                data: value,
                expires_at: Instant::now() + ttl,
            },
        );
        self.sync_items(&state.lru);
        err
    }

    async fn add(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        let err = self.cache.add(ctx, key, value.clone(), ttl).await;
        // Add semantics: only add to the LRU when the shared cache accepted it.
        if err.is_ok() {
            let mut state = self.state.lock();
            state.lru.add(
                key.to_string(),
                Item {
                    data: value,
                    expires_at: Instant::now() + ttl,
                },
            );
            self.sync_items(&state.lru);
        }
        err
    }

    async fn delete(&self, ctx: &CacheContext, key: &str) -> Result<(), CacheError> {
        {
            let mut state = self.state.lock();
            state.lru.remove(key);
            self.sync_items(&state.lru);
        }
        self.cache.delete(ctx, key).await
    }

    fn stop(&self) {
        self.cache.stop();
    }

    fn name(&self) -> String {
        format!("in-memory-{}", self.name)
    }
}

/// Go `WrapWithLRUCache`.
#[allow(non_snake_case)]
pub fn WrapWithLruCache(
    cache: Arc<dyn Cache>,
    name: &str,
    registry: std::option::Option<&Registry>,
    lru_size: usize,
    default_ttl: Duration,
    logger: std::option::Option<Arc<dyn Logger>>,
) -> Result<LruCache, CacheError> {
    LruCache::wrap(cache, name, registry, lru_size, default_ttl, logger)
}

/// Cortex `FifoCacheConfig`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FifoCacheConfig {
    pub max_size_bytes: String,
    pub max_size_items: usize,
    pub validity: Duration,
}

impl FifoCacheConfig {
    pub fn validate(&self) -> Result<(), CacheError> {
        parse_bytes(&self.max_size_bytes).map(|_| ())
    }
}

/// `humanize.ParseBytes` subset matching the units accepted by dskit
/// flags (``, `KB`, `MB`, `GB`, `KiB`, `MiB`, `GiB`...).
pub fn parse_bytes(s: &str) -> Result<u64, CacheError> {
    if s.is_empty() {
        return Ok(0);
    }
    let s = s.trim();
    let split = s
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(s.len());
    let (number, unit) = s.split_at(split);
    let number: f64 = number
        .parse()
        .map_err(|_| CacheError::Other(format!("invalid FifoCache config: unknown unit {s:?}")))?;
    let unit = unit.trim().to_ascii_lowercase();
    let multiplier = match unit.as_str() {
        "" | "b" => 1.0,
        "kb" => 1000.0,
        "mb" => 1000.0 * 1000.0,
        "gb" => 1000.0 * 1000.0 * 1000.0,
        "tb" => 1000.0 * 1000.0 * 1000.0 * 1000.0,
        "pb" => 1000.0 * 1000.0 * 1000.0 * 1000.0 * 1000.0,
        "kib" => 1024.0,
        "mib" => 1024.0 * 1024.0,
        "gib" => 1024.0 * 1024.0 * 1024.0,
        "tib" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        "pib" => 1024.0 * 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => {
            return Err(CacheError::Other(format!(
                "invalid FifoCache config: unknown unit {unit:?}"
            )))
        }
    };
    Ok((number * multiplier) as u64)
}

#[derive(Debug, Clone)]
struct FifoEntry {
    updated: Instant,
    key: String,
    value: Vec<u8>,
    ttl: Duration,
}

/// Go `unsafe.Sizeof`-based size accounting for 64-bit platforms:
/// `cacheEntry` = 72 bytes, `list.Element` = 40 bytes, pointer = 8.
fn fifo_size_of(entry: &FifoEntry) -> u64 {
    const CACHE_ENTRY_SIZE: u64 = 72;
    const LIST_ELEMENT_SIZE: u64 = 40;
    const ELEMENT_PTR_SIZE: u64 = 8;
    CACHE_ENTRY_SIZE
        + entry.key.len() as u64
        + entry.value.capacity() as u64
        + LIST_ELEMENT_SIZE
        + ELEMENT_PTR_SIZE
}

struct FifoState {
    entries: HashMap<String, FifoEntry>,
    order: VecDeque<String>,
    curr_size_bytes: u64,
}

/// Go `FifoCache` (Cortex `pkg/chunk/cache`).
pub struct FifoCache {
    max_size_items: usize,
    max_size_bytes: u64,
    validity: Duration,
    state: Mutex<FifoState>,
    entries_added: prometheus::Counter,
    entries_added_new: prometheus::Counter,
    entries_evicted: prometheus::Counter,
    entries_current: Gauge,
    total_gets: prometheus::Counter,
    total_misses: prometheus::Counter,
    stale_gets: prometheus::Counter,
    memory_bytes: Gauge,
}

impl FifoCache {
    /// Go `NewFifoCache`: returns `None` when both limits are zero.
    pub fn new(
        name: &str,
        cfg: FifoCacheConfig,
        registry: std::option::Option<&Registry>,
        logger: std::option::Option<Arc<dyn Logger>>,
    ) -> std::option::Option<Self> {
        let max_size_bytes = parse_bytes(&cfg.max_size_bytes).unwrap_or(0);
        if max_size_bytes == 0 && cfg.max_size_items == 0 {
            if let Some(logger) = &logger {
                use mimir_common::logging::LogLevel;
                logger.log(
                    LogLevel::Warn,
                    &[
                        (
                            "msg",
                            "neither fifocache.max-size-bytes nor fifocache.max-size-items is set",
                        ),
                        ("cache", name),
                    ],
                );
            }
            return None;
        }

        let labels = HashMap::from([("cache".to_string(), name.to_string())]);
        let opts = |metric: &str, help: &str| {
            Opts::new(metric, help)
                .namespace("querier")
                .subsystem("cache")
                .const_labels(labels.clone())
        };

        let entries_added = prometheus::Counter::with_opts(opts(
            "added_total",
            "The total number of Put calls on the cache",
        ))
        .ok()?;
        let entries_added_new = prometheus::Counter::with_opts(opts(
            "added_new_total",
            "The total number of new entries added to the cache",
        ))
        .ok()?;
        let entries_evicted = prometheus::Counter::with_opts(opts(
            "evicted_total",
            "The total number of evicted entries",
        ))
        .ok()?;
        let entries_current =
            Gauge::with_opts(opts("entries", "The total number of entries")).ok()?;
        let total_gets =
            prometheus::Counter::with_opts(opts("gets_total", "The total number of Get calls"))
                .ok()?;
        let total_misses = prometheus::Counter::with_opts(opts(
            "misses_total",
            "The total number of Get calls that had no valid entry",
        ))
        .ok()?;
        let stale_gets = prometheus::Counter::with_opts(opts(
            "stale_gets_total",
            "The total number of Get calls that had an entry which expired",
        ))
        .ok()?;
        let memory_bytes =
            Gauge::with_opts(opts("memory_bytes", "The current cache size in bytes")).ok()?;

        if let Some(registry) = registry {
            for collector in [
                Box::new(entries_added.clone()) as Box<dyn prometheus::core::Collector>,
                Box::new(entries_added_new.clone()),
                Box::new(entries_evicted.clone()),
                Box::new(entries_current.clone()),
                Box::new(total_gets.clone()),
                Box::new(total_misses.clone()),
                Box::new(stale_gets.clone()),
                Box::new(memory_bytes.clone()),
            ] {
                if registry.register(collector).is_err() {
                    return None;
                }
            }
        }

        Some(Self {
            max_size_items: cfg.max_size_items,
            max_size_bytes,
            validity: cfg.validity,
            state: Mutex::new(FifoState {
                entries: HashMap::new(),
                order: VecDeque::new(),
                curr_size_bytes: 0,
            }),
            entries_added,
            entries_added_new,
            entries_evicted,
            entries_current,
            total_gets,
            total_misses,
            stale_gets,
            memory_bytes,
        })
    }

    /// Go `Fetch`.
    pub fn fetch(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        ttl: Duration,
    ) -> (Vec<String>, Vec<Vec<u8>>, Vec<String>) {
        let _ = ttl;
        let mut found = Vec::with_capacity(keys.len());
        let mut bufs = Vec::with_capacity(keys.len());
        let mut missing = Vec::with_capacity(keys.len());
        for key in keys {
            match self.get(ctx, key) {
                Some(value) => {
                    found.push(key.clone());
                    bufs.push(value);
                }
                None => missing.push(key.clone()),
            }
        }
        (found, bufs, missing)
    }

    /// Go `Store`.
    pub fn store(
        &self,
        _ctx: &CacheContext,
        keys: &[String],
        values: &[Vec<u8>],
        mut ttl: Duration,
    ) {
        if ttl.is_zero() {
            ttl = self.validity;
        }
        self.entries_added.inc();
        let mut state = self.state.lock();
        for (key, value) in keys.iter().zip(values.iter()) {
            self.put(&mut state, key, value, ttl);
        }
    }

    fn put(&self, state: &mut FifoState, key: &str, value: &[u8], ttl: Duration) {
        let was_present = state.entries.contains_key(key);
        if let Some(existing) = state.entries.remove(key) {
            state.curr_size_bytes = state
                .curr_size_bytes
                .saturating_sub(fifo_size_of(&existing));
            if let Some(pos) = state.order.iter().position(|k| k == key) {
                state.order.remove(pos);
            }
            self.entries_current.dec();
        }

        let entry = FifoEntry {
            updated: Instant::now(),
            key: key.to_string(),
            value: value.to_vec(),
            ttl,
        };
        let entry_size = fifo_size_of(&entry);

        if self.max_size_bytes > 0 && entry_size > self.max_size_bytes {
            if was_present {
                self.entries_evicted.inc();
            }
            self.memory_bytes.set(state.curr_size_bytes as f64);
            return;
        }

        while (self.max_size_bytes > 0 && state.curr_size_bytes + entry_size > self.max_size_bytes)
            || (self.max_size_items > 0 && state.entries.len() >= self.max_size_items)
        {
            let Some(oldest) = state.order.pop_back() else {
                break;
            };
            if let Some(evicted) = state.entries.remove(&oldest) {
                state.curr_size_bytes =
                    state.curr_size_bytes.saturating_sub(fifo_size_of(&evicted));
                self.entries_current.dec();
                self.entries_evicted.inc();
            }
        }

        state.curr_size_bytes += entry_size;
        state.entries.insert(entry.key.clone(), entry);
        state.order.push_front(key.to_string());
        if !was_present {
            self.entries_added_new.inc();
        }
        self.entries_current.inc();
        self.memory_bytes.set(state.curr_size_bytes as f64);
    }

    /// Go `Get`.
    pub fn get(&self, _ctx: &CacheContext, key: &str) -> std::option::Option<Vec<u8>> {
        self.total_gets.inc();
        let state = self.state.lock();
        match state.entries.get(key) {
            Some(entry) => {
                if entry.ttl.is_zero() || entry.updated.elapsed() < entry.ttl {
                    Some(entry.value.clone())
                } else {
                    self.total_misses.inc();
                    self.stale_gets.inc();
                    None
                }
            }
            None => {
                self.total_misses.inc();
                None
            }
        }
    }

    /// Go `Stop`: evicts everything and updates gauges.
    pub fn stop_fifo(&self) {
        let mut state = self.state.lock();
        let len = state.order.len() as f64;
        self.entries_evicted.inc_by(len);
        state.entries.clear();
        state.order.clear();
        state.curr_size_bytes = 0;
        self.entries_current.set(0.0);
        self.memory_bytes.set(0.0);
    }

    pub fn entries_added_value(&self) -> f64 {
        self.entries_added.get()
    }

    pub fn entries_added_new_value(&self) -> f64 {
        self.entries_added_new.get()
    }

    pub fn entries_evicted_value(&self) -> f64 {
        self.entries_evicted.get()
    }

    pub fn entries_current_value(&self) -> f64 {
        self.entries_current.get()
    }

    pub fn total_gets_value(&self) -> f64 {
        self.total_gets.get()
    }

    pub fn total_misses_value(&self) -> f64 {
        self.total_misses.get()
    }

    pub fn stale_gets_value(&self) -> f64 {
        self.stale_gets.get()
    }

    pub fn memory_bytes_value(&self) -> f64 {
        self.memory_bytes.get()
    }
}

#[async_trait]
impl Cache for FifoCache {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        _opts: &[CacheOption],
    ) -> HashMap<String, Vec<u8>> {
        let mut out = HashMap::new();
        for key in keys {
            if let Some(value) = self.get(ctx, key) {
                out.insert(key.clone(), value);
            }
        }
        out
    }

    async fn get_multi_with_error(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[CacheOption],
    ) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>) {
        (self.get_multi(ctx, keys, opts).await, None)
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.store(&CacheContext::background(), &[key], &[value], ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        let mut keys = Vec::with_capacity(data.len());
        let mut values = Vec::with_capacity(data.len());
        for (key, value) in data {
            keys.push(key);
            values.push(value);
        }
        self.store(&CacheContext::background(), &keys, &values, ttl);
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
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        if self.get(ctx, key).is_some() {
            return Err(CacheError::NotStored);
        }
        self.set_async(key.to_string(), value, ttl);
        Ok(())
    }

    async fn delete(&self, _ctx: &CacheContext, key: &str) -> Result<(), CacheError> {
        let mut state = self.state.lock();
        if let Some(entry) = state.entries.remove(key) {
            state.curr_size_bytes = state.curr_size_bytes.saturating_sub(fifo_size_of(&entry));
            if let Some(pos) = state.order.iter().position(|k| k == key) {
                state.order.remove(pos);
            }
            self.entries_current.dec();
            self.memory_bytes.set(state.curr_size_bytes as f64);
        }
        Ok(())
    }

    fn stop(&self) {
        self.stop_fifo();
    }

    fn name(&self) -> String {
        "fifo".to_string()
    }
}

#[cfg(test)]
mod simple_lru_tests {
    use super::*;

    fn item(data: &'static [u8]) -> Item {
        Item {
            data: data.to_vec(),
            expires_at: Instant::now() + Duration::from_secs(60),
        }
    }

    #[test]
    fn rejects_zero_size() {
        assert!(SimpleLru::new(0).is_err());
        let lru = SimpleLru::new(1).unwrap();
        assert!(lru.is_empty());
        assert_eq!(0, lru.len());
    }

    #[test]
    fn get_refreshes_recency_without_touching_other_entries() {
        let mut lru = SimpleLru::new(3).unwrap();
        assert!(!lru.add("a".into(), item(b"a")));
        assert!(!lru.add("b".into(), item(b"b")));
        assert!(!lru.add("c".into(), item(b"c")));
        assert_eq!(b"a", lru.get("a").unwrap().data.as_slice());
        assert!(lru.add("d".into(), item(b"d")));
        assert_eq!(3, lru.len());
        assert!(lru.get("b").is_none());
        assert!(lru.get("c").is_some());
        assert!(lru.get("d").is_some());
        assert_eq!(b"a", lru.get("a").unwrap().data.as_slice());
    }

    #[test]
    fn updating_existing_key_returns_false_and_refreshes_value() {
        let mut lru = SimpleLru::new(2).unwrap();
        assert!(!lru.add("a".into(), item(b"old")));
        assert!(!lru.add("b".into(), item(b"b")));
        assert!(!lru.add("a".into(), item(b"new")));
        assert_eq!(2, lru.len());
        assert_eq!(b"new", lru.get("a").unwrap().data.as_slice());
        assert!(lru.add("c".into(), item(b"c")));
        assert!(lru.get("a").is_some());
        assert!(lru.get("b").is_none());
    }

    #[test]
    fn remove_and_purge_preserve_lru_links() {
        let mut lru = SimpleLru::new(3).unwrap();
        for key in ["a", "b", "c"] {
            lru.add(key.into(), item(b"x"));
        }
        lru.remove("b");
        lru.remove("missing");
        assert_eq!(2, lru.len());
        lru.purge();
        assert!(lru.is_empty());
        assert!(!lru.add("d".into(), item(b"d")));
        assert_eq!(1, lru.len());
    }

    #[test]
    fn slab_slots_are_reused_after_evictions() {
        let mut lru = SimpleLru::new(2).unwrap();
        for i in 0..10_000 {
            lru.add(format!("key-{i}"), item(b"x"));
        }
        assert_eq!(2, lru.len());
        assert!(lru.nodes.len() <= 3);
        assert_eq!(2, lru.index.len());
    }

    fn assert_links_valid(lru: &SimpleLru) {
        let mut expected = Vec::new();
        let mut cursor = lru.tail;
        let mut steps = 0usize;
        let mut visited = vec![false; lru.nodes.len()];
        while let Some(idx) = cursor {
            assert!(idx < lru.nodes.len(), "prev walk left the slab");
            assert!(!visited[idx], "prev walk revisited node {idx}");
            assert!(steps < lru.nodes.len(), "prev walk exceeded nodes.len()");
            visited[idx] = true;
            steps += 1;
            let node = lru.nodes[idx].as_ref().unwrap();
            expected.push(node.key.clone());
            cursor = node.prev;
        }
        assert_eq!(expected.len(), lru.len());
        assert_eq!(expected.len(), lru.index.len());

        let mut forward = Vec::new();
        let mut cursor = lru.head;
        let mut last = None;
        while let Some(idx) = cursor {
            let node = lru.nodes[idx].as_ref().unwrap();
            assert_eq!(last, node.prev);
            assert_eq!(Some(idx), lru.index.get(&node.key).copied());
            forward.push(node.key.clone());
            last = Some(idx);
            cursor = node.next;
        }
        assert_eq!(last, lru.tail);
        forward.reverse();
        assert_eq!(expected, forward);

        let mut free = lru.free.clone();
        free.sort_unstable();
        free.dedup();
        assert_eq!(free.len(), lru.free.len(), "duplicate free slots");
        for idx in free {
            assert!(lru.nodes[idx].is_none(), "free slot {idx} is occupied");
        }
        for (idx, node) in lru.nodes.iter().enumerate() {
            if node.is_some() {
                assert!(!lru.free.contains(&idx), "occupied slot {idx} in free list");
            }
        }
    }

    #[test]
    fn randomized_operations_match_a_naive_lru_model() {
        let mut seed = 0x4d59_5df4_d0f3_3173u64;
        let mut random = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for capacity in [1, 2, 3, 7, 16] {
            let mut lru = SimpleLru::new(capacity).unwrap();
            let mut model: std::collections::VecDeque<(String, Vec<u8>)> = Default::default();
            for step in 0..20_000 {
                let key = format!("key-{}", random() % 80);
                match random() % 100 {
                    0..=49 => {
                        let data = vec![step as u8, (step >> 8) as u8];
                        let mut expected_evicted = false;
                        if let Some(pos) = model.iter().position(|(k, _)| *k == key) {
                            model.remove(pos);
                        } else if model.len() == capacity {
                            model.pop_back();
                            expected_evicted = true;
                        }
                        model.push_front((key.clone(), data.clone()));
                        let evicted = lru.add(
                            key,
                            Item {
                                data,
                                expires_at: Instant::now() + Duration::from_secs(60),
                            },
                        );
                        assert_eq!(expected_evicted, evicted, "capacity {capacity} step {step}");
                    }
                    50..=74 => {
                        let expected = model
                            .iter()
                            .position(|(k, _)| *k == key)
                            .map(|pos| model.remove(pos).unwrap().1);
                        let actual = lru.get(&key).map(|item| item.data.clone());
                        assert_eq!(expected, actual, "capacity {capacity} step {step}");
                        if let Some(data) = expected {
                            model.push_front((key, data));
                        }
                    }
                    75..=89 => {
                        if let Some(pos) = model.iter().position(|(k, _)| *k == key) {
                            model.remove(pos);
                        }
                        lru.remove(&key);
                    }
                    90..=94 => {
                        model.clear();
                        lru.purge();
                    }
                    _ => {
                        assert_eq!(model.len(), lru.len());
                        assert_eq!(model.is_empty(), lru.is_empty());
                    }
                }
                assert_links_valid(&lru);
            }
        }
    }

    #[tokio::test]
    async fn ttl_expiry_is_enforced_by_lru_cache() {
        let cache = Arc::new(crate::mock::MockCache::new());
        let lru =
            LruCache::wrap(cache, "ttl-test", None, 10, Duration::from_secs(60), None).unwrap();
        lru.set_async("expired".into(), b"x".to_vec(), Duration::ZERO);
        lru.set_async("live".into(), b"y".to_vec(), Duration::from_secs(60));
        let found = lru
            .get_multi(
                &CacheContext::background(),
                &["expired".into(), "live".into()],
                &[],
            )
            .await;
        assert_eq!(Some(&b"y".to_vec()), found.get("live"));
        assert!(!found.contains_key("expired"));
    }
}

#[cfg(test)]
mod perf_w5c_bench {
    use super::*;

    fn median_us(mut samples: Vec<f64>) -> f64 {
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        samples[samples.len() / 2]
    }

    #[test]
    fn perf_w5c_simple_lru_20k_and_get_multi() {
        if std::env::var("PERF_W5C_BENCH").is_err() {
            return;
        }
        let rounds = std::env::var("PERF_W5C_ROUNDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|&v| v > 0)
            .unwrap_or(9);
        let keys: Vec<String> = (0..20_000).map(|i| format!("series:{i:06}")).collect();
        let get_keys: Vec<Vec<String>> = (0..20)
            .map(|round| {
                (0..200)
                    .map(|j| format!("series:{:06}", (round * 997 + j * 37) % 20_000))
                    .collect()
            })
            .collect();
        let mut insert = Vec::with_capacity(rounds);
        let mut gets = Vec::with_capacity(rounds);
        for _ in 0..rounds {
            let mut lru = SimpleLru::new(20_000).unwrap();
            let start = std::time::Instant::now();
            for (i, key) in keys.iter().enumerate() {
                std::hint::black_box(lru.add(
                    key.clone(),
                    Item {
                        data: vec![(i & 0xff) as u8],
                        expires_at: Instant::now() + Duration::from_secs(60),
                    },
                ));
            }
            insert.push(start.elapsed().as_secs_f64() * 1e6);

            let start = std::time::Instant::now();
            let mut found = 0usize;
            for batch in &get_keys {
                for key in batch {
                    found += usize::from(lru.get(key).is_some());
                }
            }
            assert_eq!(4_000, found);
            gets.push(start.elapsed().as_secs_f64() * 1e6);
        }
        println!(
            "[BENCH SimpleLru] 20k_inserts_median={:.1}us 20x200_get_multi_median={:.1}us",
            median_us(insert),
            median_us(gets),
        );
    }
}
