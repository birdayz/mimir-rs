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

// ---------------------------------------------------------------------------
// W8-SG2: ordered prefixed-id path and raw fallback parity.

use mimir_cache::memcache::{IdValueArena, PrefixedIdValues, RawMultiValues};
use mimir_storage::tsdb_blocks::indexcache::cache::new_index_cache_from_config;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::thread;

fn ordered_cache(
    prefixed: PrefixedIdValues,
    raw: RawMultiValues,
) -> (Arc<OrderedOrRawCache>, RemoteIndexCache) {
    let backend = Arc::new(OrderedOrRawCache {
        prefixed,
        raw,
        prefixed_calls: AtomicUsize::new(0),
        raw_calls: AtomicUsize::new(0),
    });
    let cache = new_remote_index_cache(backend.clone(), None).unwrap();
    (backend, cache)
}

struct OrderedOrRawCache {
    prefixed: PrefixedIdValues,
    raw: RawMultiValues,
    prefixed_calls: AtomicUsize,
    raw_calls: AtomicUsize,
}

#[async_trait]
impl RemoteCache for OrderedOrRawCache {
    async fn get_multi(&self, _keys: &[String]) -> HashMap<String, Vec<u8>> {
        panic!("arena path must not use owned keys")
    }

    async fn get_multi_raw(&self, _key_bytes: &[u8], _key_spans: &[(u32, u32)]) -> RawMultiValues {
        self.raw_calls.fetch_add(1, Ordering::SeqCst);
        self.raw.clone()
    }

    async fn get_multi_prefixed_ids(&self, _prefix: &str, _ids: &[u64]) -> PrefixedIdValues {
        self.prefixed_calls.fetch_add(1, Ordering::SeqCst);
        self.prefixed.clone()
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
        "ordered-or-raw".to_string()
    }
}

fn arena_from_ordered(entries: &[(u64, &[u8])]) -> IdValueArena {
    let mut arena = IdValueArena::default();
    for (id, value) in entries {
        assert!(arena.push(*id, value));
    }
    arena
}

fn raw_from_arena(prefix: &str, arena: &IdValueArena) -> RawMultiValues {
    arena.to_raw(prefix.as_bytes())
}

fn hits_map(arena: &SeriesForRefArena) -> HashMap<u64, Vec<u8>> {
    arena
        .entries
        .iter()
        .map(|&(id, off, len)| {
            (
                id,
                arena.data[off as usize..off as usize + len as usize].to_vec(),
            )
        })
        .collect()
}

fn assert_ordered_matches_raw(
    user: &str,
    block: Ulid,
    ids: &[u64],
    ordered: IdValueArena,
    raw: RawMultiValues,
) {
    let (backend, cache) = ordered_cache(PrefixedIdValues::Ordered(ordered), raw.clone());
    let (arena, misses) = cache.FetchMultiSeriesForRefsArena(&(), user, block, ids);
    let (raw_backend, raw_cache) = ordered_cache(PrefixedIdValues::Raw(raw.clone()), raw);
    let (raw_arena, raw_misses) = raw_cache.FetchMultiSeriesForRefsArena(&(), user, block, ids);
    assert_eq!(backend.prefixed_calls.load(Ordering::SeqCst), 1);
    assert_eq!(backend.raw_calls.load(Ordering::SeqCst), 0);
    assert_eq!(raw_backend.prefixed_calls.load(Ordering::SeqCst), 1);
    assert_eq!(raw_backend.raw_calls.load(Ordering::SeqCst), 0);
    assert_eq!(arena, raw_arena, "ids={ids:?}");
    assert_eq!(misses, raw_misses, "ids={ids:?}");
    assert_eq!(
        cache.requests(CACHE_TYPE_SERIES_FOR_REF),
        raw_cache.requests(CACHE_TYPE_SERIES_FOR_REF)
    );
    assert_eq!(
        cache.hits(CACHE_TYPE_SERIES_FOR_REF),
        raw_cache.hits(CACHE_TYPE_SERIES_FOR_REF)
    );
    assert_eq!(
        cache.hits(CACHE_TYPE_SERIES_FOR_REF),
        arena.entries.len() as f64
    );
}

#[test]
fn ordered_and_raw_backends_yield_identical_arena() {
    let user = "tenant1";
    let block = block(11);
    let prefix = format!("S:{user}:{block}:");
    for (ids, hit_ids) in [
        (vec![1, 2, 3, 4], vec![1, 2, 3, 4]),
        (vec![1, 2, 3], vec![]),
        (vec![42], vec![42]),
        (
            (0..100).collect::<Vec<_>>(),
            (0..100).filter(|id| id % 100 >= 21).collect::<Vec<_>>(),
        ),
        // Multi-server-style: each server returns a sorted run, and the
        // concatenation is not globally sorted. ids are distinct.
        (vec![1, 2, 3, 4, 5, 6], vec![4, 5, 1, 2, 6, 3]),
    ] {
        let entries: Vec<(u64, Vec<u8>)> = hit_ids
            .iter()
            .map(|&id| (id, format!("value-{id}").into_bytes()))
            .collect();
        let ordered = arena_from_ordered(
            &entries
                .iter()
                .map(|(id, value)| (*id, value.as_slice()))
                .collect::<Vec<_>>(),
        );
        let raw = raw_from_arena(&prefix, &ordered);
        assert_ordered_matches_raw(user, block, &ids, ordered, raw);
    }
}

struct PanicPrefixedCache {
    raw: RawMultiValues,
    raw_calls: AtomicUsize,
    key_bytes: Mutex<Vec<u8>>,
    spans: Mutex<Vec<(u32, u32)>>,
}

#[async_trait]
impl RemoteCache for PanicPrefixedCache {
    async fn get_multi(&self, _keys: &[String]) -> HashMap<String, Vec<u8>> {
        panic!("arena path must not use owned keys")
    }

    async fn get_multi_raw(&self, key_bytes: &[u8], key_spans: &[(u32, u32)]) -> RawMultiValues {
        self.raw_calls.fetch_add(1, Ordering::SeqCst);
        *self.key_bytes.lock().unwrap() = key_bytes.to_vec();
        *self.spans.lock().unwrap() = key_spans.to_vec();
        self.raw.clone()
    }

    async fn get_multi_prefixed_ids(&self, _prefix: &str, _ids: &[u64]) -> PrefixedIdValues {
        panic!("unsorted or duplicate ids must use the raw path")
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
        "panic-prefixed".to_string()
    }
}

#[test]
fn unsorted_or_duplicate_ids_never_call_prefixed_path() {
    let user = "tenant1";
    let block = block(12);
    let raw = raw_of(&[
        (key(user, block, "1").as_bytes(), b"one"),
        (key(user, block, "2").as_bytes(), b"two"),
        (key(user, block, "3").as_bytes(), b"three"),
        (key(user, block, "5").as_bytes(), b"five"),
        (key(user, block, "7").as_bytes(), b"seven"),
    ]);
    for ids in [vec![3, 1, 2], vec![5, 5, 7]] {
        let backend = Arc::new(PanicPrefixedCache {
            raw: raw.clone(),
            raw_calls: AtomicUsize::new(0),
            key_bytes: Mutex::new(Vec::new()),
            spans: Mutex::new(Vec::new()),
        });
        let cache = new_remote_index_cache(backend.clone(), None).unwrap();
        let (arena, misses) = cache.FetchMultiSeriesForRefsArena(&(), user, block, &ids);
        assert_eq!(backend.raw_calls.load(Ordering::SeqCst), 1);
        let mut expected = SeriesForRefArena::new();
        for id in [1u64, 2, 3, 5, 7] {
            if ids.contains(&id) {
                let value = match id {
                    1 => b"one".as_slice(),
                    2 => b"two".as_slice(),
                    3 => b"three".as_slice(),
                    5 => b"five".as_slice(),
                    7 => b"seven".as_slice(),
                    _ => unreachable!(),
                };
                expected.push(id, value);
            }
        }
        expected.finish_last_wins();
        assert_eq!(arena, expected);
        let mut expected_misses = Vec::new();
        for &id in &ids {
            if arena.get(id).is_none() {
                expected_misses.push(id);
            }
        }
        assert_eq!(misses, expected_misses);
        let spans = backend.spans.lock().unwrap();
        assert_eq!(spans.len(), ids.len());
    }
}

#[test]
fn memcached_factory_ordered_result_matches_stored_map() {
    let stored: HashMap<String, Vec<u8>> = (0..20u64)
        .map(|id| {
            (
                format!("S:tenant1:{}:{id}", block(13)),
                format!("v{id}").into_bytes(),
            )
        })
        .collect();
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = server.local_addr().unwrap().to_string();
    let server_values = stored.clone();
    let serve = thread::spawn(move || {
        let (socket, _) = server.accept().unwrap();
        let mut reader = BufReader::new(socket);
        let mut line = String::new();
        loop {
            line.clear();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            let keys: Vec<&str> = line.trim_end().split(' ').skip(1).collect();
            let mut out = Vec::new();
            for key in keys {
                if let Some(value) = server_values.get(key) {
                    out.extend_from_slice(format!("VALUE {key} 0 {}\r\n", value.len()).as_bytes());
                    out.extend_from_slice(value);
                    out.extend_from_slice(b"\r\n");
                }
            }
            out.extend_from_slice(b"END\r\n");
            if reader.get_mut().write_all(&out).is_err() {
                return;
            }
            let _ = reader.get_mut().flush();
        }
    });

    let cache = new_index_cache_from_config(
        &mimir_config::IndexCacheConfig {
            backend: "memcached".to_string(),
            memcached: mimir_config::MemcachedClientConfig {
                addresses: address,
                timeout: mimir_config::GoDuration::from_secs(5),
                connect_timeout: mimir_config::GoDuration::from_secs(5),
                max_get_multi_batch_size: 100,
                ..Default::default()
            },
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let user = "tenant1";
    let block = block(13);
    let ids: Vec<u64> = (0..20).filter(|id| id % 5 != 0).collect();
    let (arena, misses) = cache.FetchMultiSeriesForRefsArena(&(), user, block, &ids);
    assert!(misses.is_empty());
    assert_eq!(hits_map(&arena).len(), ids.len());
    for id in &ids {
        let key = format!("S:{user}:{block}:{id}");
        assert_eq!(arena.get(*id), Some(stored[&key].as_slice()));
    }

    let unsorted = [5u64, 1, 5, 3];
    let (unsorted_arena, unsorted_misses) =
        cache.FetchMultiSeriesForRefsArena(&(), user, block, &unsorted);
    let mut expected = HashMap::new();
    let mut expected_misses = Vec::new();
    for id in unsorted {
        let key = format!("S:{user}:{block}:{id}");
        match stored.get(&key) {
            Some(value) => {
                expected.insert(id, value.clone());
            }
            None => expected_misses.push(id),
        }
    }
    let expected_arena = SeriesForRefArena::from_map(expected);
    assert_eq!(hits_map(&unsorted_arena), hits_map(&expected_arena));
    assert_eq!(unsorted_misses, expected_misses);
    drop(serve);
}
