//! Regression tests for memcached index-cache response parsing and the
//! tracing fast path.
//!
//! Upstream: pkg/storage/tsdb/indexcache/remote.go
//! Upstream: pkg/storage/tsdb/indexcache/tracing.go

use std::collections::HashMap;
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use mimir_common::logging::{LogFormat, LogLevel, LogSink, TracingLogBridge};
use ulid::Ulid;

use mimir_storage::tsdb_blocks::indexcache::remote::{
    new_remote_index_cache, RemoteCache, RemoteCacheError, RemoteIndexCache,
};
use mimir_storage::tsdb_blocks::indexcache::{
    new_tracing_index_cache_with_enabled, shard_key, sumBytes, BytesResult, IndexCache, Label,
    LabelMatchersKey, PostingsKey, ShardSelector, CACHE_TYPE_SERIES_FOR_REF,
};

const HOUR: Duration = Duration::from_secs(3600);

fn block(n: u64) -> Ulid {
    Ulid::from_parts(n, 0)
}

fn series_key_literal(user: &str, block: Ulid, suffix: &str) -> String {
    format!("S:{user}:{block}:{suffix}")
}

/// Scripted backend: the pair path returns a fixed reply independent of the
/// requested keys, while the borrowed map path is forbidden.
struct ScriptedRemoteCache {
    pairs: Vec<(String, Vec<u8>)>,
    pair_calls: AtomicUsize,
}

impl ScriptedRemoteCache {
    fn new(pairs: Vec<(String, Vec<u8>)>) -> Self {
        Self {
            pairs,
            pair_calls: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl RemoteCache for ScriptedRemoteCache {
    async fn get_multi(&self, _keys: &[String]) -> HashMap<String, Vec<u8>> {
        panic!("FetchMultiSeriesForRefs must use get_multi_owned_pairs")
    }

    async fn get_multi_owned_pairs(&self, _keys: Vec<String>) -> Vec<(String, Vec<u8>)> {
        self.pair_calls.fetch_add(1, Ordering::SeqCst);
        self.pairs.clone()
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
        "scripted".to_string()
    }
}

fn series_cache(pairs: Vec<(String, Vec<u8>)>) -> (Arc<ScriptedRemoteCache>, RemoteIndexCache) {
    let backend = Arc::new(ScriptedRemoteCache::new(pairs));
    let cache = new_remote_index_cache(backend.clone(), None).unwrap();
    (backend, cache)
}

#[test]
fn unexpected_and_duplicate_reply_records_keep_only_the_last_requested_value() {
    let user = "tenant1";
    let block = block(7);
    let requested_1 = series_key_literal(user, block, "1");
    let pairs = vec![
        (series_key_literal(user, block, "1extra"), vec![9]),
        (series_key_literal(user, block, "02"), vec![8]),
        (
            series_key_literal(user, block, "18446744073709551616"),
            vec![7],
        ),
        (series_key_literal("other", block, "1"), vec![6]),
        (series_key_literal(user, block, "999"), vec![5]),
        (requested_1.clone(), vec![1]),
        (requested_1, vec![2]),
    ];
    let (backend, cache) = series_cache(pairs);

    let (hits, misses) = cache.FetchMultiSeriesForRefs(&(), user, block, &[1, 2]);
    assert_eq!(HashMap::from([(1, vec![2])]), hits);
    assert_eq!(vec![2], misses);
    assert_eq!(backend.pair_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cache.requests(CACHE_TYPE_SERIES_FOR_REF), 2.0);
    assert_eq!(cache.hits(CACHE_TYPE_SERIES_FOR_REF), 1.0);
}

#[test]
fn duplicate_and_descending_misses_keep_input_order_and_count_distinct_hits() {
    let user = "tenant1";
    let block = block(3);
    let (_, cache) = series_cache(vec![(series_key_literal(user, block, "1"), vec![1])]);

    let (hits, misses) = cache.FetchMultiSeriesForRefs(&(), user, block, &[3, 1, 2, 1, 3, 1]);
    assert_eq!(HashMap::from([(1, vec![1])]), hits);
    assert_eq!(vec![3, 2, 3], misses);
    assert_eq!(cache.requests(CACHE_TYPE_SERIES_FOR_REF), 6.0);
    assert_eq!(cache.hits(CACHE_TYPE_SERIES_FOR_REF), 1.0);
}

#[test]
fn series_for_ref_wire_key_matches_independent_decimal_bytes_and_round_trips() {
    let user = "tenant1";
    let block = block(11);
    let cases: &[(u64, &str)] = &[
        (0, "0"),
        (10, "10"),
        (12345, "12345"),
        (u64::MAX, "18446744073709551615"),
    ];
    for &(id, decimal) in cases {
        let expected = format!("S:{user}:{block}:{decimal}");
        let wire =
            mimir_storage::tsdb_blocks::indexcache::series_for_ref_cache_key(user, block, id);
        assert_eq!(wire.as_bytes(), expected.as_bytes(), "id {id}");

        let (_, cache) = series_cache(vec![(expected.clone(), vec![7])]);
        let (hits, misses) =
            cache.FetchMultiSeriesForRefs(&(), user, block, std::slice::from_ref(&id));
        assert_eq!(HashMap::from([(id, vec![7])]), hits, "id {id}");
        assert!(misses.is_empty(), "id {id}");
    }
}

struct CountingBytesResult {
    values: Vec<Vec<u8>>,
    pos: usize,
    remaining_calls: Arc<AtomicUsize>,
    size_calls: Arc<AtomicUsize>,
}

impl BytesResult for CountingBytesResult {
    fn next(&mut self) -> (Option<Vec<u8>>, bool) {
        let Some(value) = self.values.get(self.pos).cloned() else {
            return (None, false);
        };
        self.pos += 1;
        (Some(value), true)
    }

    fn remaining(&self) -> usize {
        self.remaining_calls.fetch_add(1, Ordering::SeqCst);
        self.values.len() - self.pos
    }

    fn size(&self) -> usize {
        self.size_calls.fetch_add(1, Ordering::SeqCst);
        self.values.iter().map(Vec::len).sum()
    }
}

struct SpyPostingsCache {
    inner: Arc<dyn IndexCache>,
    remaining_calls: Arc<AtomicUsize>,
    size_calls: Arc<AtomicUsize>,
}

impl IndexCache for SpyPostingsCache {
    fn StorePostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        label: Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.inner
            .StorePostings(user_id, block_id, label, value, ttl);
    }

    fn FetchMultiPostings(
        &self,
        _ctx: &(),
        _user_id: &str,
        _block_id: Ulid,
        _keys: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        Box::new(CountingBytesResult {
            values: vec![vec![1], vec![2, 3]],
            pos: 0,
            remaining_calls: Arc::clone(&self.remaining_calls),
            size_calls: Arc::clone(&self.size_calls),
        })
    }

    fn StoreSeriesForRef(
        &self,
        user_id: &str,
        block_id: Ulid,
        id: u64,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.inner
            .StoreSeriesForRef(user_id, block_id, id, value, ttl);
    }

    fn FetchMultiSeriesForRefs(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[u64],
    ) -> (HashMap<u64, Vec<u8>>, Vec<u64>) {
        self.inner
            .FetchMultiSeriesForRefs(ctx, user_id, block_id, ids)
    }

    fn StoreExpandedPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    ) {
        self.inner
            .StoreExpandedPostings(user_id, block_id, key, strategy, value);
    }

    fn FetchExpandedPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        self.inner
            .FetchExpandedPostings(ctx, user_id, block_id, key, strategy)
    }

    fn StoreSeriesForPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
        value: Vec<u8>,
    ) {
        self.inner
            .StoreSeriesForPostings(user_id, block_id, shard, postings_key, value);
    }

    fn FetchSeriesForPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.inner
            .FetchSeriesForPostings(ctx, user_id, block_id, shard, postings_key)
    }

    fn StoreLabelNames(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.inner.StoreLabelNames(user_id, block_id, key, value);
    }

    fn FetchLabelNames(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.inner.FetchLabelNames(ctx, user_id, block_id, key)
    }

    fn StoreLabelValues(
        &self,
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.inner
            .StoreLabelValues(user_id, block_id, label_name, key, value);
    }

    fn FetchLabelValues(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        self.inner
            .FetchLabelValues(ctx, user_id, block_id, label_name, key)
    }
}

fn drain(result: &mut Box<dyn BytesResult + Send>) -> Vec<Vec<u8>> {
    let mut values = Vec::new();
    while let (Some(value), true) = result.next() {
        values.push(value);
    }
    values
}

#[test]
fn disabled_tracing_skips_all_bytes_result_metadata_reads() {
    let remaining_calls = Arc::new(AtomicUsize::new(0));
    let size_calls = Arc::new(AtomicUsize::new(0));
    let inner: Arc<dyn IndexCache> = Arc::new(SpyPostingsCache {
        inner: Arc::new(
            mimir_storage::tsdb_blocks::indexcache::InMemoryIndexCache::new_with_config(
                Default::default(),
                None,
            )
            .unwrap(),
        ),
        remaining_calls: Arc::clone(&remaining_calls),
        size_calls: Arc::clone(&size_calls),
    });
    let checks = Arc::new(AtomicUsize::new(0));
    let logs = Arc::new(Mutex::new(Vec::<String>::new()));

    let disabled_checks = Arc::clone(&checks);
    let disabled_logs = Arc::clone(&logs);
    let disabled = new_tracing_index_cache_with_enabled(
        Arc::clone(&inner),
        Arc::new(move |line| disabled_logs.lock().unwrap().push(line.to_string())),
        Arc::new(move || {
            disabled_checks.fetch_add(1, Ordering::SeqCst);
            false
        }),
    );
    let keys = [Label::new("__name__", "a"), Label::new("__name__", "b")];
    let disabled_values = drain(&mut disabled.FetchMultiPostings(&(), "u", block(1), &keys));
    assert_eq!(disabled_values, vec![vec![1], vec![2, 3]]);
    assert_eq!(checks.load(Ordering::SeqCst), 1);
    assert_eq!(remaining_calls.load(Ordering::SeqCst), 0);
    assert_eq!(size_calls.load(Ordering::SeqCst), 0);
    assert!(logs.lock().unwrap().is_empty());

    let enabled_logs = Arc::clone(&logs);
    let enabled = new_tracing_index_cache_with_enabled(
        inner,
        Arc::new(move |line| enabled_logs.lock().unwrap().push(line.to_string())),
        Arc::new(|| true),
    );
    let enabled_values = drain(&mut enabled.FetchMultiPostings(&(), "u", block(1), &keys));
    assert_eq!(enabled_values, disabled_values);
    assert_eq!(remaining_calls.load(Ordering::SeqCst), 2);
    assert_eq!(size_calls.load(Ordering::SeqCst), 1);
    assert_eq!(logs.lock().unwrap().len(), 1);
}

struct SharedBuf(Arc<Mutex<Vec<u8>>>);

impl Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn tracing_bridge(level: LogLevel) -> (Arc<LogSink>, Arc<Mutex<Vec<u8>>>) {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::new(LogSink::new(
        LogFormat::Logfmt,
        level,
        Box::new(SharedBuf(Arc::clone(&buf))),
    ));
    (sink, buf)
}

#[test]
fn gated_tracing_emits_through_the_real_bridge_only_at_debug() {
    let inner: Arc<dyn IndexCache> = Arc::new(
        mimir_storage::tsdb_blocks::indexcache::InMemoryIndexCache::new_with_config(
            Default::default(),
            None,
        )
        .unwrap(),
    );
    let make_cache = || {
        new_tracing_index_cache_with_enabled(
            Arc::clone(&inner),
            Arc::new(
                |line: &str| tracing::debug!(target: "mimir_storage::tsdb_blocks::indexcache::tracing", "{line}"),
            ),
            Arc::new(|| {
                tracing::event_enabled!(
                    target: "mimir_storage::tsdb_blocks::indexcache::tracing",
                    tracing::Level::DEBUG
                )
            }),
        )
    };

    let (debug_sink, debug_buf) = tracing_bridge(LogLevel::Debug);
    tracing::subscriber::with_default(TracingLogBridge::new(debug_sink), || {
        let cache = make_cache();
        cache.StoreSeriesForRef("u", block(1), 7, vec![2], HOUR);
        let (hits, misses) = cache.FetchMultiSeriesForRefs(&(), "u", block(1), &[7]);
        assert_eq!(Some(&vec![2]), hits.get(&7));
        assert!(misses.is_empty());
    });
    let debug_line = String::from_utf8(debug_buf.lock().unwrap().clone()).unwrap();
    assert!(debug_line.contains("level=debug"), "{debug_line}");
    assert!(
        debug_line.contains("IndexCache.FetchMultiSeriesForRefs"),
        "{debug_line}"
    );
    assert!(debug_line.contains("cache hits=1"), "{debug_line}");

    let (info_sink, info_buf) = tracing_bridge(LogLevel::Info);
    tracing::subscriber::with_default(TracingLogBridge::new(info_sink), || {
        let cache = make_cache();
        cache.StoreSeriesForRef("u", block(1), 7, vec![2], HOUR);
        let (hits, _) = cache.FetchMultiSeriesForRefs(&(), "u", block(1), &[7]);
        assert_eq!(Some(&vec![2]), hits.get(&7));
    });
    assert!(info_buf.lock().unwrap().is_empty());
}

#[allow(dead_code)]
fn _unused_helpers(cache: &RemoteIndexCache, shard: Option<ShardSelector>) {
    // Keep imports aligned with the upstream-style helper names used by the
    // upstream tracing test suite.
    let _ = shard_key(shard.as_ref());
    let _ = sumBytes(&HashMap::<u64, Vec<u8>>::new());
    let _ = cache.requests(CACHE_TYPE_SERIES_FOR_REF);
}
