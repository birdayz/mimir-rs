//! Wave 6G-1 regression tests for the allocation-free SeriesForRef index-cache path.
//!
//! Upstream: pkg/storage/tsdb/indexcache/remote.go (FetchMultiSeriesForRefs),
//! vendor/github.com/grafana/dskit/cache/memcached_client.go (getMulti / getMultiSingle).

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use ulid::Ulid;

use mimir_storage::tsdb_blocks::indexcache::remote::{
    new_remote_index_cache, RemoteCache, RemoteCacheError, RemoteIndexCache,
};
use mimir_storage::tsdb_blocks::indexcache::{
    series_for_ref_cache_key, InMemoryIndexCache, InMemoryIndexCacheConfig, IndexCache,
    SeriesForRefArena, CACHE_TYPE_SERIES_FOR_REF,
};

const HOUR: Duration = Duration::from_secs(3600);

fn block(n: u64) -> Ulid {
    Ulid::from_parts(n, 0)
}

fn key(user: &str, block: Ulid, suffix: &str) -> String {
    format!("S:{user}:{block}:{suffix}")
}

/// Scripted backend that can inspect the raw key arena. It intentionally
/// returns duplicate records in arbitrary order, including foreign keys and
/// non-UTF-8 keys, so the caller-side parser must enforce Go semantics.
struct ScriptedRemoteCache {
    raw: mimir_cache::memcache::RawMultiValues,
    raw_calls: AtomicUsize,
    key_bytes: Mutex<Vec<u8>>,
    spans: Mutex<Vec<(u32, u32)>>,
}

impl ScriptedRemoteCache {
    fn new(raw: mimir_cache::memcache::RawMultiValues) -> Self {
        Self {
            raw,
            raw_calls: AtomicUsize::new(0),
            key_bytes: Mutex::new(Vec::new()),
            spans: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl RemoteCache for ScriptedRemoteCache {
    async fn get_multi(&self, _keys: &[String]) -> HashMap<String, Vec<u8>> {
        panic!("arena path must use get_multi_raw")
    }

    async fn get_multi_raw(
        &self,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
    ) -> mimir_cache::memcache::RawMultiValues {
        self.raw_calls.fetch_add(1, Ordering::SeqCst);
        *self.key_bytes.lock().unwrap() = key_bytes.to_vec();
        *self.spans.lock().unwrap() = key_spans.to_vec();
        self.raw.clone()
    }

    async fn set_async(&self, _key: String, _value: Vec<u8>, _ttl: Duration) {}
    async fn set(
        &self,
        _key: String,
        _value: Vec<u8>,
        _ttl: Duration,
    ) -> Result<(), RemoteCacheError> {
        Ok(())
    }
    async fn add(
        &self,
        _key: String,
        _value: Vec<u8>,
        _ttl: Duration,
    ) -> Result<(), RemoteCacheError> {
        Ok(())
    }
    async fn delete(&self, _key: String) -> Result<(), RemoteCacheError> {
        Ok(())
    }
    fn name(&self) -> String {
        "scripted-raw".to_string()
    }
}

fn raw_of(entries: &[(&[u8], &[u8])]) -> mimir_cache::memcache::RawMultiValues {
    let mut raw = mimir_cache::memcache::RawMultiValues::default();
    for (key, value) in entries {
        raw.push(key, value);
    }
    raw
}

fn arena_cache(
    raw: mimir_cache::memcache::RawMultiValues,
) -> (Arc<ScriptedRemoteCache>, RemoteIndexCache) {
    let backend = Arc::new(ScriptedRemoteCache::new(raw));
    let cache = new_remote_index_cache(backend.clone(), None).unwrap();
    (backend, cache)
}

#[test]
fn arena_parses_borrowed_ids_and_rejects_invalid_keys() {
    let user = "tenant1";
    let block = block(9);
    let good = key(user, block, "42");
    let raw = raw_of(&[
        (good.as_bytes(), b"value"),
        (key(user, block, "042").as_bytes(), b"leading zero"),
        (key(user, block, "+42").as_bytes(), b"plus"),
        (
            key(user, block, "18446744073709551616").as_bytes(),
            b"overflow",
        ),
        (key("other", block, "42").as_bytes(), b"foreign"),
        (key(user, block, "7").as_bytes(), b"unrequested"),
    ]);
    let (backend, cache) = arena_cache(raw);
    let (arena, misses) = cache.FetchMultiSeriesForRefsArena(&(), user, block, &[42]);
    assert_eq!(arena.len(), 1);
    assert_eq!(arena.get(42), Some(b"value".as_slice()));
    assert!(misses.is_empty());
    assert_eq!(backend.raw_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cache.requests(CACHE_TYPE_SERIES_FOR_REF), 1.0);
    assert_eq!(cache.hits(CACHE_TYPE_SERIES_FOR_REF), 1.0);
}

#[test]
fn arena_duplicate_requested_ids_and_response_keys_keep_last_value_and_order() {
    let user = "tenant1";
    let block = block(3);
    let k1 = key(user, block, "1");
    let raw = raw_of(&[
        (k1.as_bytes(), b"old"),
        (key(user, block, "2").as_bytes(), b"two"),
        (k1.as_bytes(), b"new"),
    ]);
    let (backend, cache) = arena_cache(raw);
    let ids = [3, 1, 2, 1, 3, 1];
    let (arena, misses) = cache.FetchMultiSeriesForRefsArena(&(), user, block, &ids);
    assert_eq!(arena.len(), 2);
    assert_eq!(arena.get(1), Some(b"new".as_slice()));
    assert_eq!(arena.get(2), Some(b"two".as_slice()));
    assert_eq!(misses, vec![3, 3]);
    assert_eq!(cache.requests(CACHE_TYPE_SERIES_FOR_REF), 6.0);
    assert_eq!(cache.hits(CACHE_TYPE_SERIES_FOR_REF), 2.0);
    let spans = backend.spans.lock().unwrap().clone();
    assert_eq!(spans.len(), ids.len());
    let expected = series_for_ref_cache_key(user, block, 1);
    let bytes = backend.key_bytes.lock().unwrap().clone();
    let (off, len) = spans[1];
    assert_eq!(
        &bytes[off as usize..(off + len) as usize],
        expected.as_bytes()
    );
}

#[test]
fn arena_non_utf8_response_key_is_ignored_without_failing_the_batch() {
    let user = "tenant1";
    let block = block(4);
    let valid = key(user, block, "5");
    let raw = raw_of(&[
        (b"\xff\xfe", b"raw"),
        (valid.as_bytes(), b"good"),
        (b"S:tenant1:00000000000000000000000004:\xc3", b"bad suffix"),
    ]);
    let (_, cache) = arena_cache(raw);
    let (arena, misses) = cache.FetchMultiSeriesForRefsArena(&(), user, block, &[5]);
    assert_eq!(arena.len(), 1);
    assert_eq!(arena.get(5), Some(b"good".as_slice()));
    assert!(misses.is_empty());
}

#[test]
fn arena_sorted_lookup_and_unsorted_fallback_agree_with_hashmap() {
    let mut arena = SeriesForRefArena::new();
    for (id, value) in [(5u64, vec![5]), (1, vec![1]), (9, vec![9]), (5, vec![55])] {
        arena.push(id, &value);
    }
    arena.finish_last_wins();
    assert_eq!(
        arena.entries.iter().map(|e| e.0).collect::<Vec<_>>(),
        vec![1, 5, 9]
    );
    assert_eq!(arena.get(5), Some([55].as_slice()));

    let mut cursor = 0;
    for id in [1, 5, 9] {
        assert_eq!(arena.get_sorted(id, &mut cursor), arena.get(id));
    }

    let map = arena.clone().into_map();
    assert_eq!(map[&5], vec![55]);
    let rebuilt = SeriesForRefArena::from_map(map);
    assert_eq!(arena, rebuilt);
}

#[test]
fn in_memory_and_default_arena_fallbacks_preserve_behavior() {
    let cache =
        InMemoryIndexCache::new_with_config(InMemoryIndexCacheConfig::default(), None).unwrap();
    let user = "tenant1";
    let block = block(2);
    cache.StoreSeriesForRef(user, block, 7, vec![1], HOUR);
    let (arena, misses) = cache.FetchMultiSeriesForRefsArena(&(), user, block, &[7, 8, 7]);
    assert_eq!(arena.get(7), Some([1].as_slice()));
    assert_eq!(misses, vec![8]);
}

#[test]
fn empty_result_returns_empty_arena_and_all_ids() {
    let (_, cache) = arena_cache(mimir_cache::memcache::RawMultiValues::default());
    let (arena, misses) = cache.FetchMultiSeriesForRefsArena(&(), "u", block(1), &[1, 2, 1]);
    assert!(arena.is_empty());
    assert_eq!(misses, vec![1, 2, 1]);
    assert_eq!(cache.hits(CACHE_TYPE_SERIES_FOR_REF), 0.0);
}
