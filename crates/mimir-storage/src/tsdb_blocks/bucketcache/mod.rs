//! Bucket operation caching.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/bucketcache.

pub mod blake2b;
pub mod cache;
pub mod caching_bucket;
pub mod caching_bucket_config;

pub use cache::{
    new_mock_cache, CacheError, CacheHandle, CacheResult, MockCacheItem, MockRemoteCache,
    RemoteCache, BACKEND_MEMCACHED,
};
pub use caching_bucket::{
    compose_caching_key, content_key, maybe_hash_name, merge_ranges, new_cache_key_builder,
    new_caching_bucket, ByteRange, CacheKeyBuilder, CacheOptions, CachingBucket, ContentKey,
    IterOptions, INVALIDATION_LOCK_TTL, OP_ATTRIBUTES, OP_EXISTS, OP_GET, OP_GET_RANGE, OP_ITER,
    ORIGIN_BUCKET, ORIGIN_CACHE,
};
pub use caching_bucket_config::{
    validate_config, CachingBucketConfig, IterCodec, JSONIterCodec, SnappyIterCodec,
};
