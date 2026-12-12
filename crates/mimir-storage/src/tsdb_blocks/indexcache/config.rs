//! Index cache configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/indexcache/config.go
//! (originally Cortex pkg/storage/tsdb/index_cache.go).
#![allow(non_snake_case, non_camel_case_types, non_upper_case_globals)]

use std::fmt;

pub const BackendInMemory: &str = "inmemory";
pub const BackendMemcached: &str = "memcached";
pub const BackendDefault: &str = BackendInMemory;

pub const DEFAULT_MAX_CACHE_SIZE_BYTES: u64 = 1024 * 1024 * 1024;
pub const DEFAULT_MAX_ITEM_SIZE_BYTES: u64 = 128 * 1024 * 1024;

pub const ERR_UNSUPPORTED_INDEX_CACHE_BACKEND: &str = "unsupported index cache backend";
pub const ERR_NO_MEMCACHED_ADDRESSES: &str = "no memcached addresses provided";

pub const supportedIndexCacheBackends: [&str; 2] = [BackendInMemory, BackendMemcached];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

impl PartialEq<&str> for ConfigError {
    fn eq(&self, other: &&str) -> bool {
        self.message == *other
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InMemoryIndexCacheConfig {
    pub max_cache_size_bytes: u64,
    pub max_item_size_bytes: u64,
}

impl Default for InMemoryIndexCacheConfig {
    fn default() -> Self {
        Self {
            max_cache_size_bytes: DEFAULT_MAX_CACHE_SIZE_BYTES,
            max_item_size_bytes: DEFAULT_MAX_ITEM_SIZE_BYTES,
        }
    }
}

impl InMemoryIndexCacheConfig {
    pub fn new(max_cache_size_bytes: u64, max_item_size_bytes: u64) -> Self {
        Self {
            max_cache_size_bytes,
            max_item_size_bytes,
        }
    }

    /// Ported from InMemoryIndexCacheConfig.Validate. Defaults the maximum
    /// item size to 128 MiB and clamps it to the total cache size.
    pub fn validate(&mut self) -> Result<(), ConfigError> {
        if self.max_item_size_bytes == 0 {
            self.max_item_size_bytes = DEFAULT_MAX_ITEM_SIZE_BYTES;
        }
        if self.max_item_size_bytes > self.max_cache_size_bytes {
            self.max_item_size_bytes = self.max_cache_size_bytes;
        }
        Ok(())
    }

    #[allow(non_snake_case)]
    pub fn Validate(&mut self) -> Result<(), ConfigError> {
        self.validate()
    }
}

/// The subset of dskit's MemcachedClientConfig needed to validate and build
/// the index cache. The actual network client is supplied through a
/// RemoteCache trait implementation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemcachedIndexCacheConfig {
    pub addresses: Vec<String>,
}

impl MemcachedIndexCacheConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.addresses.is_empty() {
            return Err(ConfigError::new(ERR_NO_MEMCACHED_ADDRESSES));
        }
        Ok(())
    }

    #[allow(non_snake_case)]
    pub fn Validate(&self) -> Result<(), ConfigError> {
        self.validate()
    }
}

pub type MemcachedClientConfig = MemcachedIndexCacheConfig;
pub type MemcachedConfig = MemcachedIndexCacheConfig;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexCacheConfig {
    pub backend: String,
    pub in_memory: InMemoryIndexCacheConfig,
    pub memcached: MemcachedIndexCacheConfig,
}

impl Default for IndexCacheConfig {
    fn default() -> Self {
        Self {
            backend: BackendDefault.to_string(),
            in_memory: InMemoryIndexCacheConfig::default(),
            memcached: MemcachedIndexCacheConfig::default(),
        }
    }
}

impl IndexCacheConfig {
    pub fn defaults() -> Self {
        Self::default()
    }

    pub fn validate(&mut self) -> Result<(), ConfigError> {
        if !supportedIndexCacheBackends.contains(&self.backend.as_str()) {
            return Err(ConfigError::new(ERR_UNSUPPORTED_INDEX_CACHE_BACKEND));
        }
        match self.backend.as_str() {
            BackendMemcached => self.memcached.validate(),
            BackendInMemory => self.in_memory.validate(),
            _ => Ok(()),
        }
    }

    #[allow(non_snake_case)]
    pub fn Validate(&mut self) -> Result<(), ConfigError> {
        self.validate()
    }

    pub fn inmemory(&self) -> &InMemoryIndexCacheConfig {
        &self.in_memory
    }

    pub fn inmemory_mut(&mut self) -> &mut InMemoryIndexCacheConfig {
        &mut self.in_memory
    }
}
