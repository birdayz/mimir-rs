//! Tracing wrapper for an index cache.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/indexcache/tracing.go.
#![allow(non_snake_case, non_camel_case_types, non_upper_case_globals)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use ulid::Ulid;

use super::cache::{
    shard_key, sumBytes, BytesResult, IndexCache, Label, LabelMatchersKey, PostingsKey,
    SeriesForRefArena, SeriesRef, ShardSelector,
};

pub type CacheLogger = Arc<dyn Fn(&str) + Send + Sync>;
pub type CacheTracingEnabled = Arc<dyn Fn() -> bool + Send + Sync>;

pub struct TracingIndexCache {
    pub cache: Arc<dyn IndexCache>,
    pub logger: CacheLogger,
}

impl TracingIndexCache {
    pub fn new(cache: Arc<dyn IndexCache>, logger: CacheLogger) -> Self {
        Self { cache, logger }
    }

    fn log(&self, fields: &[(&str, String)]) {
        let mut line = String::new();
        for (key, value) in fields {
            if !line.is_empty() {
                line.push(' ');
            }
            line.push_str(key);
            line.push('=');
            line.push_str(value);
        }
        (self.logger)(&line);
    }

    fn elapsed_since(start: std::time::Instant) -> String {
        format!("{:?}", start.elapsed())
    }
}

#[allow(non_snake_case)]
impl IndexCache for TracingIndexCache {
    fn StorePostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        label: Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.cache
            .StorePostings(user_id, block_id, label, value, ttl)
    }

    fn FetchMultiPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        keys: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        let start = std::time::Instant::now();
        let hits = self.cache.FetchMultiPostings(ctx, user_id, block_id, keys);
        self.log(&[
            ("msg", "IndexCache.FetchMultiPostings".to_string()),
            ("block", block_id.to_string()),
            ("requested keys", keys.len().to_string()),
            ("cache hits", hits.remaining().to_string()),
            ("cache misses", (keys.len() - hits.remaining()).to_string()),
            ("time elapsed", Self::elapsed_since(start)),
            ("returned bytes", hits.size().to_string()),
            ("user_id", user_id.to_string()),
        ]);
        hits
    }

    fn StoreSeriesForRef(
        &self,
        user_id: &str,
        block_id: Ulid,
        id: SeriesRef,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.cache
            .StoreSeriesForRef(user_id, block_id, id, value, ttl)
    }

    fn FetchMultiSeriesForRefs(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        let start = std::time::Instant::now();
        let (hits, misses) = self
            .cache
            .FetchMultiSeriesForRefs(ctx, user_id, block_id, ids);
        self.log(&[
            ("msg", "IndexCache.FetchMultiSeriesForRefs".to_string()),
            ("requested series", ids.len().to_string()),
            ("block", block_id.to_string()),
            ("cache hits", hits.len().to_string()),
            ("cache misses", misses.len().to_string()),
            ("time elapsed", Self::elapsed_since(start)),
            ("returned bytes", sumBytes(&hits).to_string()),
            ("user_id", user_id.to_string()),
        ]);
        (hits, misses)
    }

    fn FetchMultiSeriesForRefsArena(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (SeriesForRefArena, Vec<SeriesRef>) {
        let start = std::time::Instant::now();
        let (hits, misses) = self
            .cache
            .FetchMultiSeriesForRefsArena(ctx, user_id, block_id, ids);
        self.log(&[
            ("msg", "IndexCache.FetchMultiSeriesForRefs".to_string()),
            ("requested series", ids.len().to_string()),
            ("block", block_id.to_string()),
            ("cache hits", hits.len().to_string()),
            ("cache misses", misses.len().to_string()),
            ("time elapsed", Self::elapsed_since(start)),
            ("returned bytes", hits.value_bytes().to_string()),
            ("user_id", user_id.to_string()),
        ]);
        (hits, misses)
    }

    fn StoreExpandedPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    ) {
        self.cache
            .StoreExpandedPostings(user_id, block_id, key, strategy, value)
    }

    fn FetchExpandedPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        let start = std::time::Instant::now();
        let (data, found) =
            self.cache
                .FetchExpandedPostings(ctx, user_id, block_id, key.clone(), strategy.clone());
        self.log(&[
            ("msg", "IndexCache.FetchExpandedPostings".to_string()),
            ("block", block_id.to_string()),
            ("requested key", key),
            ("postings selection strategy", strategy),
            ("found", found.to_string()),
            ("time elapsed", Self::elapsed_since(start)),
            (
                "returned bytes",
                data.as_ref().map_or(0, Vec::len).to_string(),
            ),
            ("user_id", user_id.to_string()),
        ]);
        (data, found)
    }

    fn StoreSeriesForPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
        value: Vec<u8>,
    ) {
        self.cache
            .StoreSeriesForPostings(user_id, block_id, shard, postings_key, value)
    }

    fn FetchSeriesForPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        let start = std::time::Instant::now();
        let (data, found) =
            self.cache
                .FetchSeriesForPostings(ctx, user_id, block_id, shard, postings_key.clone());
        self.log(&[
            ("msg", "IndexCache.FetchSeriesForPostings".to_string()),
            ("block", block_id.to_string()),
            ("shard", shard_key(shard.as_ref())),
            ("found", found.to_string()),
            ("time_elapsed", Self::elapsed_since(start)),
            (
                "returned_bytes",
                data.as_ref().map_or(0, Vec::len).to_string(),
            ),
            ("user_id", user_id.to_string()),
            ("postings_key", postings_key),
        ]);
        (data, found)
    }

    fn StoreLabelNames(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.cache.StoreLabelNames(user_id, block_id, key, value)
    }

    fn FetchLabelNames(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        let start = std::time::Instant::now();
        let (data, found) = self
            .cache
            .FetchLabelNames(ctx, user_id, block_id, key.clone());
        self.log(&[
            ("msg", "IndexCache.FetchLabelNames".to_string()),
            ("block", block_id.to_string()),
            ("requested key", key),
            ("found", found.to_string()),
            ("time elapsed", Self::elapsed_since(start)),
            (
                "returned bytes",
                data.as_ref().map_or(0, Vec::len).to_string(),
            ),
            ("user_id", user_id.to_string()),
        ]);
        (data, found)
    }

    fn StoreLabelValues(
        &self,
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        self.cache
            .StoreLabelValues(user_id, block_id, label_name, key, value)
    }

    fn FetchLabelValues(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        let start = std::time::Instant::now();
        let (data, found) =
            self.cache
                .FetchLabelValues(ctx, user_id, block_id, label_name.clone(), key.clone());
        self.log(&[
            ("msg", "IndexCache.FetchLabelValues".to_string()),
            ("block", block_id.to_string()),
            ("label name", label_name),
            ("requested key", key),
            ("found", found.to_string()),
            ("time elapsed", Self::elapsed_since(start)),
            (
                "returned bytes",
                data.as_ref().map_or(0, Vec::len).to_string(),
            ),
            ("user_id", user_id.to_string()),
        ]);
        (data, found)
    }
}

/// Tracing wrapper that bypasses every log-field computation (including
/// BytesResult::remaining, BytesResult::size, elapsed clocks and byte sums)
/// while the enabled predicate returns false.
pub struct GatedTracingIndexCache {
    inner: TracingIndexCache,
    enabled: CacheTracingEnabled,
}

impl GatedTracingIndexCache {
    #[inline]
    fn enabled(&self) -> bool {
        (self.enabled)()
    }
}

#[allow(non_snake_case)]
impl IndexCache for GatedTracingIndexCache {
    fn StorePostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        label: Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.inner
            .cache
            .StorePostings(user_id, block_id, label, value, ttl)
    }

    fn FetchMultiPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        keys: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        if !self.enabled() {
            return self
                .inner
                .cache
                .FetchMultiPostings(ctx, user_id, block_id, keys);
        }
        self.inner.FetchMultiPostings(ctx, user_id, block_id, keys)
    }

    fn StoreSeriesForRef(
        &self,
        user_id: &str,
        block_id: Ulid,
        id: SeriesRef,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        self.inner
            .cache
            .StoreSeriesForRef(user_id, block_id, id, value, ttl)
    }

    fn FetchMultiSeriesForRefs(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        if !self.enabled() {
            return self
                .inner
                .cache
                .FetchMultiSeriesForRefs(ctx, user_id, block_id, ids);
        }
        self.inner
            .FetchMultiSeriesForRefs(ctx, user_id, block_id, ids)
    }

    fn FetchMultiSeriesForRefsArena(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (SeriesForRefArena, Vec<SeriesRef>) {
        if !self.enabled() {
            return self
                .inner
                .cache
                .FetchMultiSeriesForRefsArena(ctx, user_id, block_id, ids);
        }
        self.inner
            .FetchMultiSeriesForRefsArena(ctx, user_id, block_id, ids)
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
            .cache
            .StoreExpandedPostings(user_id, block_id, key, strategy, value)
    }

    fn FetchExpandedPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        if !self.enabled() {
            return self
                .inner
                .cache
                .FetchExpandedPostings(ctx, user_id, block_id, key, strategy);
        }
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
            .cache
            .StoreSeriesForPostings(user_id, block_id, shard, postings_key, value)
    }

    fn FetchSeriesForPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        if !self.enabled() {
            return self.inner.cache.FetchSeriesForPostings(
                ctx,
                user_id,
                block_id,
                shard,
                postings_key,
            );
        }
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
        self.inner
            .cache
            .StoreLabelNames(user_id, block_id, key, value)
    }

    fn FetchLabelNames(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        if !self.enabled() {
            return self
                .inner
                .cache
                .FetchLabelNames(ctx, user_id, block_id, key);
        }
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
            .cache
            .StoreLabelValues(user_id, block_id, label_name, key, value)
    }

    fn FetchLabelValues(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        if !self.enabled() {
            return self
                .inner
                .cache
                .FetchLabelValues(ctx, user_id, block_id, label_name, key);
        }
        self.inner
            .FetchLabelValues(ctx, user_id, block_id, label_name, key)
    }
}

pub fn NewTracingIndexCache(
    cache: Arc<dyn IndexCache>,
    logger: Arc<dyn Fn(&str) + Send + Sync>,
) -> Arc<TracingIndexCache> {
    Arc::new(TracingIndexCache::new(cache, logger))
}

pub fn new_tracing_index_cache(
    cache: Arc<dyn IndexCache>,
    logger: Arc<dyn Fn(&str) + Send + Sync>,
) -> Arc<TracingIndexCache> {
    NewTracingIndexCache(cache, logger)
}

pub fn new_tracing_index_cache_with_enabled(
    cache: Arc<dyn IndexCache>,
    logger: Arc<dyn Fn(&str) + Send + Sync>,
    enabled: CacheTracingEnabled,
) -> Arc<dyn IndexCache> {
    Arc::new(GatedTracingIndexCache {
        inner: TracingIndexCache::new(cache, logger),
        enabled,
    })
}

pub fn new_noop_tracing_logger() -> Arc<dyn Fn(&str) + Send + Sync> {
    Arc::new(|_| {})
}
