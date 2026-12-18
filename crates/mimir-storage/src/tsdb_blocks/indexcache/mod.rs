//! Index cache implementations and configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/indexcache/:
//! - cache.go
//! - config.go
//! - inmemory.go
//! - remote.go
//! - tracing.go

pub mod blake2b;
pub mod cache;
pub mod config;
pub mod inmemory;
mod memcached;
pub mod remote;
pub mod tracing;

pub use cache::unsafeCastPostingsToBytes;
pub use cache::{
    block_ttl, cacheTypeExpandedPostings, cacheTypeLabelNames, cacheTypeLabelValues,
    cacheTypePostings, cacheTypeSeriesForPostings, cacheTypeSeriesForRef,
    canonical_label_matchers_key, canonical_postings_key, shard_key, sumBytes,
    unsafe_cast_postings_to_bytes, BlockMeta, BlockTTL, BytesResult, CanonicalLabelMatchersKey,
    CanonicalPostingsKey, IndexCache, IndexCacheError, Label, LabelMatcher, LabelMatchersKey,
    MapIterator, MatchType, Matcher, PostingsKey, SeriesForRefArena, SeriesRef, ShardSelector,
    ALL_CACHE_TYPES, CACHE_TYPE_EXPANDED_POSTINGS, CACHE_TYPE_LABEL_NAMES, CACHE_TYPE_LABEL_VALUES,
    CACHE_TYPE_POSTINGS, CACHE_TYPE_SERIES_FOR_POSTINGS, CACHE_TYPE_SERIES_FOR_REF, DEFAULT_TTL,
    ERR_NO_MEMCACHED_ADDRESSES, ERR_UNSUPPORTED_INDEX_CACHE_BACKEND,
};
pub use config::{
    BackendDefault, BackendInMemory, BackendMemcached, ConfigError, InMemoryIndexCacheConfig,
    IndexCacheConfig, MemcachedClientConfig, MemcachedConfig, MemcachedIndexCacheConfig,
    DEFAULT_MAX_CACHE_SIZE_BYTES, DEFAULT_MAX_ITEM_SIZE_BYTES,
};
pub use inmemory::{
    sliceHeaderSize, sliceSize as slice_size, sliceSize, stringHeaderSize,
    stringSize as string_size, stringSize, ulidSize, CacheKey, CacheKeyExpandedPostings,
    CacheKeyLabelNames, CacheKeyLabelValues, CacheKeyPostings, CacheKeySeriesForPostings,
    CacheKeySeriesForRef, EvictCallback, InMemoryIndexCache, LruCache,
};
pub use memcached::wrap_memcached_tracing_cache;
pub use remote::{
    expandedPostingsCacheKey, expanded_postings_cache_key, labelNamesCacheKey, labelValuesCacheKey,
    label_names_cache_key, label_values_cache_key, new_remote_index_cache, postingsCacheKey,
    postingsCacheKeyLabelID, postings_cache_key, postings_cache_key_label_id,
    seriesForPostingsCacheKey, seriesForRefCacheKey, series_for_postings_cache_key,
    series_for_ref_cache_key, MockRemoteCache, RemoteCache, RemoteCacheBackend, RemoteCacheError,
    RemoteIndexCache, RemoteIndexCacheBackend,
};
pub use tracing::{
    new_noop_tracing_logger, new_tracing_index_cache, new_tracing_index_cache_with_enabled,
    NewTracingIndexCache, TracingIndexCache,
};

/// Go-style constructor wrapper around `InMemoryIndexCache::new_with_config`.
pub fn new_in_memory_index_cache_with_config(
    config: InMemoryIndexCacheConfig,
    registry: Option<&prometheus::Registry>,
) -> Result<std::sync::Arc<InMemoryIndexCache>, IndexCacheError> {
    InMemoryIndexCache::new_with_config(config, registry)
}
