//! Cache clients and in-memory caches.
//!
//! Ported from github.com/grafana/dskit/cache:
//! - cache.go
//! - memcached_client.go
//! - memcached_client_metrics.go
//! - memcached_server_selector.go
//! - jump_hash.go
//! - async_queue.go
//! - compression.go
//! - lru.go
//! - versioned.go
//! - tracing.go
//! - mock.go
//!
//! The Memcached wire protocol implementation ports
//! github.com/grafana/gomemcache/memcache (memcache.go, selector.go,
//! options.go, line_reader.go).

pub mod async_queue;
pub mod cache;
pub mod compression;
pub mod jump_hash;
pub mod lru;
pub mod memcache;
pub mod memcached_client;
pub mod memcached_client_metrics;
pub mod memcached_server_selector;
pub mod mock;
pub mod tracing;
pub mod versioned;

pub use async_queue::{err_async_queue_full, AsyncQueue};
pub use cache::{
    Allocator, BackendConfig, Cache, CacheContext, CacheError, CreateClientOptions, ErrCASConflict,
    ErrInvalidTTL, ErrItemTooLarge, ErrNotStored, Option, Options, WithAllocator,
    BACKEND_MEMCACHED,
};
pub use compression::{
    Codec, CompressionConfig, SnappyCache, SnappyCompression, COMPRESSION_NONE, COMPRESSION_S2,
    COMPRESSION_SNAPPY, COMPRESSION_ZSTD,
};
pub use jump_hash::jump_hash;
pub use lru::{FifoCache, FifoCacheConfig, Item, LruCache, LruItem, WrapWithLruCache};
pub use memcache::{MemcacheClient, MemcacheError, ServerList, ServerSelector};
pub use memcached_client::MemcachedItem;
pub use memcached_client::{
    AddressProvider, CASItem, MemcachedClient, MemcachedClientBackend, MemcachedClientConfig,
    UpdatableServerSelector,
};
pub use memcached_server_selector::MemcachedAddr;
pub use memcached_server_selector::MemcachedJumpHashSelector;
pub use mock::{ErroringMockCache, InstrumentedMockCache, MockCache, SlowMockCache};
pub use tracing::{SpanlessTracingCache, TenantResolver};
pub use versioned::Versioned;
