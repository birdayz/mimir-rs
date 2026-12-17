//! In-memory LRU index cache.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/indexcache/inmemory.go
//! (Thanos pkg/store/cache/inmemory.go).
//!
//! Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/store/cache/inmemory.go
//! Provenance-includes-license: Apache-2.0
//! Provenance-includes-copyright: The Thanos Authors.
#![allow(non_snake_case, non_camel_case_types, non_upper_case_globals)]

use std::collections::HashMap;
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

#[derive(Clone, Copy, Debug)]
struct LruNode<K, V> {
    key: K,
    value: V,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Deterministic O(1) LRU implementation with the same ordering and eviction
/// semantics as hashicorp/golang-lru/v2/simplelru.
///
/// Entries live in a slab indexed by stable slot IDs. A doubly linked list
/// threaded through those slots tracks recency without shifting keys.
pub struct LruCache<K, V> {
    index: HashMap<K, usize>,
    nodes: Vec<Option<LruNode<K, V>>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
    pub max_items: usize,
    pub on_evict: Option<EvictCallback<K, V>>,
}

impl<K: Clone + Eq + std::hash::Hash + fmt::Debug, V: fmt::Debug> fmt::Debug for LruCache<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LruCache")
            .field("len", &self.index.len())
            .field("max_items", &self.max_items)
            .finish()
    }
}

impl<K: Clone + Eq + std::hash::Hash, V> LruCache<K, V> {
    pub fn new(max_items: usize, on_evict: Option<EvictCallback<K, V>>) -> Self {
        assert!(max_items > 0, "must provide a positive size");
        Self {
            index: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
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
        while self.index.len() > self.max_items {
            self.remove_oldest();
        }
    }

    fn link_front(&mut self, index: usize) {
        let old_head = self.head;
        let node = self.nodes[index]
            .as_mut()
            .expect("LRU slot must be occupied");
        node.prev = None;
        node.next = old_head;

        if let Some(old_head) = old_head {
            self.nodes[old_head]
                .as_mut()
                .expect("LRU head must be occupied")
                .prev = Some(index);
        } else {
            self.tail = Some(index);
        }
        self.head = Some(index);
    }

    fn unlink(&mut self, index: usize) {
        let node = self.nodes[index]
            .as_ref()
            .expect("LRU slot must be occupied");
        let (prev, next) = (node.prev, node.next);

        if let Some(prev) = prev {
            self.nodes[prev]
                .as_mut()
                .expect("LRU prev must be occupied")
                .next = next;
        } else {
            self.head = next;
        }

        if let Some(next) = next {
            self.nodes[next]
                .as_mut()
                .expect("LRU next must be occupied")
                .prev = prev;
        } else {
            self.tail = prev;
        }
    }

    fn move_to_front(&mut self, index: usize) {
        if self.head == Some(index) {
            return;
        }
        self.unlink(index);
        self.link_front(index);
    }

    fn detach(&mut self, index: usize) -> (K, V) {
        self.unlink(index);
        let node = self.nodes[index].take().expect("LRU slot must be occupied");
        self.free.push(index);
        (node.key, node.value)
    }

    pub fn get(&mut self, key: &K) -> Option<&V> {
        let index = *self.index.get(key)?;
        self.move_to_front(index);
        Some(
            &self.nodes[index]
                .as_ref()
                .expect("LRU slot must be occupied")
                .value,
        )
    }

    pub fn peek(&self, key: &K) -> Option<&V> {
        let index = *self.index.get(key)?;
        Some(
            &self.nodes[index]
                .as_ref()
                .expect("LRU slot must be occupied")
                .value,
        )
    }

    pub fn contains(&self, key: &K) -> bool {
        self.index.contains_key(key)
    }

    pub fn add(&mut self, key: K, value: V) -> bool {
        if let Some(&index) = self.index.get(&key) {
            let node = self.nodes[index]
                .as_mut()
                .expect("LRU slot must be occupied");
            // Eq may ignore metadata (e.g. CountedKey), so the representative key stored in
            // the node is replaced with the newly passed key, matching the old VecDeque
            // behavior. The index keeps its original key; lookups and removal rely on Eq.
            node.key = key;
            node.value = value;
            self.move_to_front(index);
            return false;
        }

        let index = match self.free.pop() {
            Some(index) => index,
            None => {
                self.nodes.push(None);
                self.nodes.len() - 1
            }
        };
        self.nodes[index] = Some(LruNode {
            key: key.clone(),
            value,
            prev: None,
            next: None,
        });
        self.index.insert(key, index);
        self.link_front(index);

        if self.index.len() > self.max_items {
            self.remove_oldest();
            return true;
        }
        false
    }

    pub fn remove(&mut self, key: &K) -> bool {
        let Some(index) = self.index.remove(key) else {
            return false;
        };
        let (stored_key, value) = self.detach(index);
        debug_assert!(stored_key == *key, "LRU key must match its index entry");
        if let Some(callback) = &self.on_evict {
            callback(key, &value);
        }
        true
    }

    pub fn remove_oldest(&mut self) -> Option<(K, V)> {
        let index = self.tail?;
        let (key, value) = self.detach(index);
        let removed = self.index.remove(&key);
        debug_assert_eq!(removed, Some(index), "LRU tail must match its index entry");
        if let Some(callback) = &self.on_evict {
            callback(&key, &value);
        }
        Some((key, value))
    }

    pub fn purge(&mut self) {
        let mut cursor = self.head;
        while let Some(index) = cursor {
            let node = self.nodes[index].take().expect("LRU slot must be occupied");
            cursor = node.next;
            if let Some(callback) = &self.on_evict {
                callback(&node.key, &node.value);
            }
        }

        let slot_count = self.nodes.len();
        self.free.clear();
        self.free.extend(0..slot_count);
        self.index.clear();
        self.head = None;
        self.tail = None;
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub fn keys(&self) -> Vec<K> {
        let mut keys = Vec::with_capacity(self.index.len());
        let mut cursor = self.tail;
        while let Some(index) = cursor {
            let node = self.nodes[index]
                .as_ref()
                .expect("LRU slot must be occupied");
            keys.push(node.key.clone());
            cursor = node.prev;
        }
        keys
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

#[cfg(test)]
mod lru_tests {
    use super::{EvictCallback, LruCache};
    use parking_lot::Mutex;
    use std::sync::Arc;

    type Events = Arc<Mutex<Vec<(&'static str, i32)>>>;

    #[derive(Clone, Debug)]
    struct CountedKey(&'static str, Arc<std::sync::atomic::AtomicUsize>);

    impl PartialEq for CountedKey {
        fn eq(&self, other: &Self) -> bool {
            self.0 == other.0
        }
    }

    impl Eq for CountedKey {}

    impl std::hash::Hash for CountedKey {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.0.hash(state);
        }
    }

    fn cache_with_events(max_items: usize) -> (LruCache<&'static str, i32>, Events) {
        let events = Events::default();
        let callback_events = Arc::clone(&events);
        let callback: EvictCallback<&'static str, i32> = Arc::new(move |key, value| {
            callback_events.lock().push((*key, *value));
        });
        (LruCache::with_callback(max_items, callback), events)
    }

    #[test]
    fn new_creates_an_empty_cache_with_requested_capacity() {
        let cache = LruCache::<&'static str, i32>::new(3, None);

        assert_eq!(cache.max_items, 3);
        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());
        assert!(cache.keys().is_empty());
    }

    #[test]
    #[should_panic(expected = "must provide a positive size")]
    fn new_with_zero_capacity_panics() {
        let _ = LruCache::<&'static str, i32>::new(0, None);
    }

    #[test]
    #[should_panic(expected = "must provide a positive size")]
    fn set_max_items_to_zero_panics() {
        let mut cache = LruCache::<&'static str, i32>::new(1, None);
        cache.set_max_items(0);
    }

    #[test]
    fn add_updates_an_existing_entry_and_refreshes_recency() {
        let (mut cache, events) = cache_with_events(3);
        assert!(!cache.add("a", 1));
        assert!(!cache.add("b", 2));
        assert!(!cache.add("c", 3));
        assert_eq!(cache.keys(), vec!["a", "b", "c"]);

        assert!(!cache.add("a", 10));

        assert_eq!(cache.len(), 3);
        assert_eq!(cache.get(&"a"), Some(&10));
        assert_eq!(cache.keys(), vec!["b", "c", "a"]);
        assert!(events.lock().is_empty());
    }

    #[test]
    fn add_replaces_the_stored_representative_key_when_eq_ignores_metadata() {
        let hashes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut cache = LruCache::new(2, None);
        let original = CountedKey("same", Arc::clone(&hashes));
        let replacement = CountedKey("same", Arc::new(std::sync::atomic::AtomicUsize::new(0)));
        assert!(!cache.add(original.clone(), 1));
        assert!(!cache.add(CountedKey("other", Arc::clone(&hashes)), 2));

        assert!(!cache.add(replacement, 10));
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.get(&original), Some(&10));
        let stored = cache.nodes[cache.head.unwrap()].as_ref().unwrap();
        assert_eq!(stored.value, 10);
        assert!(
            !Arc::ptr_eq(&hashes, &stored.key.1),
            "the newly passed key must be stored as representative"
        );
        assert_eq!(
            cache.keys(),
            vec![
                CountedKey("other", Arc::clone(&hashes)),
                CountedKey("same", Arc::clone(&hashes))
            ]
        );
        assert_eq!(cache.remove_oldest().map(|(k, _)| k.0), Some("other"));
        assert_eq!(cache.get(&original), Some(&10));
    }

    #[test]
    fn get_refreshes_recency_while_peek_and_contains_do_not() {
        let mut cache = LruCache::<&'static str, i32>::new(3, None);
        cache.add("a", 1);
        cache.add("b", 2);
        cache.add("c", 3);

        assert!(cache.contains(&"a"));
        assert_eq!(cache.keys(), vec!["a", "b", "c"]);
        assert_eq!(cache.peek(&"a"), Some(&1));
        assert_eq!(cache.keys(), vec!["a", "b", "c"]);
        assert_eq!(cache.get(&"a"), Some(&1));
        assert_eq!(cache.keys(), vec!["b", "c", "a"]);

        assert_eq!(cache.peek(&"missing"), None);
        assert_eq!(cache.get(&"missing"), None);
        assert!(!cache.contains(&"missing"));
        assert_eq!(cache.keys(), vec!["b", "c", "a"]);
    }

    #[test]
    fn eviction_removes_the_least_recently_used_entry() {
        let (mut cache, events) = cache_with_events(2);
        assert!(!cache.add("a", 1));
        assert!(!cache.add("b", 2));

        assert!(cache.add("c", 3));
        assert_eq!(cache.keys(), vec!["b", "c"]);
        assert_eq!(*events.lock(), vec![("a", 1)]);

        assert_eq!(cache.get(&"b"), Some(&2));
        assert_eq!(cache.keys(), vec!["c", "b"]);
        assert!(cache.add("d", 4));
        assert_eq!(cache.keys(), vec!["b", "d"]);
        assert_eq!(*events.lock(), vec![("a", 1), ("c", 3)]);
    }

    #[test]
    fn remove_unlinks_head_middle_and_tail_and_calls_back_once() {
        let (mut cache, events) = cache_with_events(4);
        for (key, value) in [("a", 1), ("b", 2), ("c", 3), ("d", 4)] {
            cache.add(key, value);
        }

        assert!(cache.remove(&"b"));
        assert_eq!(cache.keys(), vec!["a", "c", "d"]);
        assert!(cache.remove(&"d"));
        assert_eq!(cache.keys(), vec!["a", "c"]);
        assert!(cache.remove(&"a"));
        assert_eq!(cache.keys(), vec!["c"]);
        assert!(!cache.remove(&"missing"));
        assert!(cache.remove(&"c"));

        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());
        assert!(cache.keys().is_empty());
        assert_eq!(*events.lock(), vec![("b", 2), ("d", 4), ("a", 1), ("c", 3)]);
    }

    #[test]
    fn remove_oldest_returns_entries_and_calls_back_in_eviction_order() {
        let (mut cache, events) = cache_with_events(3);
        cache.add("a", 1);
        cache.add("b", 2);
        cache.add("c", 3);

        assert_eq!(cache.remove_oldest(), Some(("a", 1)));
        assert_eq!(cache.remove_oldest(), Some(("b", 2)));
        assert_eq!(cache.keys(), vec!["c"]);
        assert_eq!(cache.remove_oldest(), Some(("c", 3)));
        assert_eq!(cache.remove_oldest(), None);
        assert_eq!(*events.lock(), vec![("a", 1), ("b", 2), ("c", 3)]);
    }

    #[test]
    fn purge_calls_back_newest_to_oldest_and_reuses_the_cache() {
        let (mut cache, events) = cache_with_events(4);
        cache.add("a", 1);
        cache.add("b", 2);
        cache.add("c", 3);
        assert_eq!(cache.get(&"a"), Some(&1));
        assert_eq!(cache.keys(), vec!["b", "c", "a"]);

        cache.purge();

        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());
        assert!(cache.keys().is_empty());
        assert_eq!(*events.lock(), vec![("a", 1), ("c", 3), ("b", 2)]);

        events.lock().clear();
        cache.purge();
        assert!(events.lock().is_empty());

        assert!(!cache.add("x", 24));
        assert!(!cache.add("y", 25));
        assert_eq!(cache.keys(), vec!["x", "y"]);
        assert_eq!(cache.get(&"x"), Some(&24));
    }

    #[test]
    fn set_max_items_shrinks_by_evicting_oldest_and_can_grow() {
        let (mut cache, events) = cache_with_events(5);
        for (key, value) in [("a", 1), ("b", 2), ("c", 3), ("d", 4)] {
            cache.add(key, value);
        }
        assert_eq!(cache.get(&"b"), Some(&2));
        assert_eq!(cache.keys(), vec!["a", "c", "d", "b"]);

        cache.set_max_items(2);

        assert_eq!(cache.max_items, 2);
        assert_eq!(cache.keys(), vec!["d", "b"]);
        assert_eq!(*events.lock(), vec![("a", 1), ("c", 3)]);

        events.lock().clear();
        cache.set_max_items(4);
        assert_eq!(cache.keys(), vec!["d", "b"]);
        assert!(events.lock().is_empty());
    }

    #[test]
    fn get_uses_a_single_hash_lookup_on_hit_and_miss() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let hashes = Arc::new(AtomicUsize::new(0));
        let key = CountedKey("hit", Arc::clone(&hashes));
        let mut cache = LruCache::new(1, None);
        assert!(!cache.add(key.clone(), 7));

        hashes.store(0, Ordering::Relaxed);
        assert_eq!(cache.get(&key), Some(&7));
        assert_eq!(hashes.load(Ordering::Relaxed), 1);

        let missing = CountedKey("missing", Arc::clone(&hashes));
        hashes.store(0, Ordering::Relaxed);
        assert_eq!(cache.get(&missing), None);
        assert_eq!(hashes.load(Ordering::Relaxed), 1);
    }

    fn assert_links_valid<K: Clone + Eq + std::hash::Hash + std::fmt::Debug, V>(
        cache: &LruCache<K, V>,
    ) {
        let mut oldest_to_newest = Vec::new();
        let mut cursor = cache.tail;
        let mut steps = 0usize;
        let mut visited = vec![false; cache.nodes.len()];
        while let Some(index) = cursor {
            assert!(index < cache.nodes.len(), "prev walk left the slab");
            assert!(!visited[index], "prev walk revisited node {index}");
            assert!(steps < cache.nodes.len(), "prev walk exceeded nodes.len()");
            visited[index] = true;
            steps += 1;
            let node = cache.nodes[index].as_ref().unwrap();
            oldest_to_newest.push(node.key.clone());
            cursor = node.prev;
        }
        assert_eq!(oldest_to_newest.len(), cache.len());
        assert_eq!(oldest_to_newest.len(), cache.index.len());
        assert_eq!(oldest_to_newest, cache.keys());

        let mut newest_to_oldest = Vec::new();
        let mut cursor = cache.head;
        let mut last = None;
        while let Some(index) = cursor {
            let node = cache.nodes[index].as_ref().unwrap();
            assert_eq!(last, node.prev);
            assert_eq!(Some(index), cache.index.get(&node.key).copied());
            newest_to_oldest.push(node.key.clone());
            last = Some(index);
            cursor = node.next;
        }
        assert_eq!(last, cache.tail);
        newest_to_oldest.reverse();
        assert_eq!(oldest_to_newest, newest_to_oldest);

        let mut free = cache.free.clone();
        free.sort_unstable();
        free.dedup();
        assert_eq!(free.len(), cache.free.len(), "duplicate free slots");
        for index in free {
            assert!(
                cache.nodes[index].is_none(),
                "free slot {index} is occupied"
            );
        }
        for (index, node) in cache.nodes.iter().enumerate() {
            if node.is_some() {
                assert!(
                    !cache.free.contains(&index),
                    "occupied slot {index} in free list"
                );
            }
        }
    }

    #[test]
    fn randomized_operations_match_a_naive_lru_model() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut random = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let mut evicted = Vec::new();
        let mut expected_evicted = Vec::new();
        let events = Arc::new(Mutex::new(Vec::new()));
        let callback_events = Arc::clone(&events);
        let mut cache = LruCache::with_callback(
            4,
            Arc::new(move |key: &u32, value: &u32| {
                callback_events.lock().push((*key, *value));
            }),
        );
        let mut model: std::collections::VecDeque<(u32, u32)> = Default::default();

        for step in 0..50_000u32 {
            let key = random() as u32 % 128;
            match random() % 100 {
                0..=39 => {
                    let value = step;
                    let had_key = model.iter().any(|(k, _)| *k == key);
                    if let Some(pos) = model.iter().position(|(k, _)| *k == key) {
                        model.remove(pos);
                    }
                    model.push_back((key, value));
                    let mut should_evict = false;
                    while model.len() > cache.max_items {
                        let old = model.pop_front().unwrap();
                        expected_evicted.push(old);
                        should_evict = true;
                    }
                    assert_eq!(should_evict, cache.add(key, value));
                    assert!(!had_key || !should_evict, "updating a key cannot evict");
                }
                40..=64 => {
                    let expected = model
                        .iter()
                        .position(|(k, _)| *k == key)
                        .map(|pos| model.remove(pos).unwrap().1);
                    let actual = cache.get(&key).copied();
                    assert_eq!(expected, actual, "step {step}");
                    if let Some(value) = expected {
                        model.push_back((key, value));
                    }
                }
                65..=74 => {
                    let expected = model
                        .iter()
                        .position(|(k, _)| *k == key)
                        .map(|pos| model.remove(pos).unwrap());
                    let existed = cache.remove(&key);
                    assert_eq!(expected.is_some(), existed, "step {step}");
                    if let Some(old) = expected {
                        expected_evicted.push(old);
                    }
                }
                75..=84 => {
                    let expected = model.pop_front();
                    let actual = cache.remove_oldest();
                    assert_eq!(expected, actual, "step {step}");
                    if let Some(old) = expected {
                        expected_evicted.push(old);
                    }
                }
                85..=92 => {
                    let new_max = 1 + random() as usize % 8;
                    cache.set_max_items(new_max);
                    while model.len() > new_max {
                        expected_evicted.push(model.pop_front().unwrap());
                    }
                }
                93..=96 => {
                    cache.purge();
                    expected_evicted.extend(model.iter().rev().copied());
                    model.clear();
                }
                _ => {
                    assert_eq!(model.len(), cache.len());
                    assert_eq!(model.is_empty(), cache.is_empty());
                    assert_eq!(
                        model.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
                        cache.keys()
                    );
                }
            }
            assert_links_valid(&cache);
        }

        evicted.append(&mut events.lock().clone());
        evicted.sort_unstable();
        expected_evicted.sort_unstable();
        assert_eq!(expected_evicted, evicted);
    }

    #[test]
    fn slab_slots_are_reused_after_eviction_and_purge() {
        let mut cache = LruCache::<u32, u32>::new(2, None);

        for value in 0..100 {
            cache.add(value, value);
        }
        assert_eq!(cache.keys(), vec![98, 99]);
        assert_eq!(cache.nodes.len(), 3);
        assert_eq!(cache.free.len(), 1);

        assert_eq!(cache.remove_oldest(), Some((98, 98)));
        assert_eq!(cache.free.len(), 2);
        cache.add(100, 100);
        assert_eq!(cache.free.len(), 1);
        assert_eq!(cache.nodes.len(), 3);

        cache.purge();
        assert_eq!(cache.nodes.len(), 3);
        assert_eq!(cache.free.len(), 3);

        cache.add(101, 101);
        cache.add(102, 102);
        assert_eq!(cache.keys(), vec![101, 102]);
        assert_eq!(cache.nodes.len(), 3);
        assert_eq!(cache.free.len(), 1);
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
        let total_size = size + key.size();
        lru.add(key, value);
        drop(lru);

        self.added.with_label_values(&[typ]).inc();
        self.current_size.with_label_values(&[typ]).add(size as f64);
        self.total_current_size
            .with_label_values(&[typ])
            .add(total_size as f64);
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

#[cfg(test)]
mod perf_w5c_bench {
    use super::*;

    fn median_us(mut samples: Vec<f64>) -> f64 {
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        samples[samples.len() / 2]
    }

    #[test]
    fn perf_w5c_lru_20k_inserts_50k_gets() {
        if std::env::var("PERF_W5C_BENCH").is_err() {
            return;
        }
        let rounds = std::env::var("PERF_W5C_ROUNDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|&v| v > 0)
            .unwrap_or(9);
        let keys: Vec<CacheKey> = (0..20_000)
            .map(|i| {
                CacheKey::SeriesForRef(CacheKeySeriesForRef::new(
                    "tenant",
                    Ulid::from_parts(42, i as u128),
                    i as u64,
                ))
            })
            .collect();
        let mut insert = Vec::with_capacity(rounds);
        let mut gets = Vec::with_capacity(rounds);
        for _ in 0..rounds {
            let mut lru: LruCache<CacheKey, Vec<u8>> = LruCache::new(25_000, None);
            let start = std::time::Instant::now();
            for (i, key) in keys.iter().enumerate() {
                std::hint::black_box(lru.add(key.clone(), vec![(i & 0xff) as u8]));
            }
            insert.push(start.elapsed().as_secs_f64() * 1e6);

            let start = std::time::Instant::now();
            let mut found = 0usize;
            for i in 0..50_000usize {
                found += usize::from(lru.get(&keys[(i * 37) % keys.len()]).is_some());
            }
            assert_eq!(50_000, found);
            gets.push(start.elapsed().as_secs_f64() * 1e6);
        }
        println!(
            "[BENCH InMemoryIndexCache LruCache] 20k_inserts_median={:.1}us 50k_gets_median={:.1}us",
            median_us(insert),
            median_us(gets),
        );
    }
}
