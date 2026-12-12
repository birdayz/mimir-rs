//! Metadata, index-header, and chunks cache configuration.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/tsdb/caching_config.go

use std::sync::Arc;
use std::time::Duration;

use prometheus::Registry;
use thiserror::Error;
use ulid::Ulid;

use crate::bucket::{BucketClient, BucketError};
use crate::shipper::{DELETION_MARK_FILENAME, INDEX_FILENAME, META_FILENAME};
use crate::tsdb_blocks::bucketcache::{
    validate_config, CacheError, CacheHandle, CachingBucket, CachingBucketConfig, JSONIterCodec,
    SnappyIterCodec, BACKEND_MEMCACHED,
};

/// subrangeSize is the size of each subrange that bucket objects are split into for better caching.
pub const SUBRANGE_SIZE: i64 = 16000;
pub const TENANT_DELETION_MARK_PATH: &str = "markers/tenant-deletion-mark.json";
pub const BUCKET_INDEX_FILENAME: &str = "bucket-index.json.gz";

#[derive(Clone, Debug, PartialEq)]
pub struct MemcachedClientConfig {
    pub addresses: mimir_config::StringSliceCSV,
    pub addresses_lookup_period: mimir_config::GoDuration,
    pub addresses_lookup_pool_size: i64,
    pub timeout: mimir_config::GoDuration,
    pub connect_timeout: mimir_config::GoDuration,
    pub min_idle_connections_headroom_percentage: f64,
    pub max_idle_connections: i64,
    pub max_async_concurrency: i64,
    pub max_async_buffer_size: i64,
    pub max_get_multi_concurrency: i64,
    pub max_get_multi_batch_size: i64,
    pub max_item_size: i64,
    pub free_list_shards: i64,
    pub tls_enabled: bool,
    pub tls_cert_path: String,
    pub tls_key_path: String,
    pub tls_ca_path: String,
    pub tls_server_name: String,
    pub tls_insecure_skip_verify: bool,
    pub tls_cipher_suites: String,
    pub tls_min_version: String,
}

impl MemcachedClientConfig {
    pub fn register_flags_into<T: 'static>(
        &self,
        prefix: &str,
        f: &mut mimir_config::FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        f.string_slice_csv_var(
            &format!("{prefix}addresses"),
            &self.addresses,
            "Comma-separated list of memcached addresses.",
            move |t| &get(t).addresses,
            move |t| &mut get_mut(t).addresses,
        );
        f.go_duration_var(
            &format!("{prefix}addresses-lookup-period"),
            self.addresses_lookup_period,
            "How often each address is resolved.",
            move |t| &get(t).addresses_lookup_period,
            move |t| &mut get_mut(t).addresses_lookup_period,
        );
        f.i64_var(
            &format!("{prefix}addresses-lookup-pool-size"),
            self.addresses_lookup_pool_size,
            "Number of idle connections for DNS lookups.",
            move |t| &get(t).addresses_lookup_pool_size,
            move |t| &mut get_mut(t).addresses_lookup_pool_size,
        );
        f.go_duration_var(
            &format!("{prefix}timeout"),
            self.timeout,
            "The socket read/write timeout.",
            move |t| &get(t).timeout,
            move |t| &mut get_mut(t).timeout,
        );
        f.go_duration_var(
            &format!("{prefix}connect-timeout"),
            self.connect_timeout,
            "The connection timeout.",
            move |t| &get(t).connect_timeout,
            move |t| &mut get_mut(t).connect_timeout,
        );
        f.f64_var(
            &format!("{prefix}min-idle-connections-headroom-percentage"),
            self.min_idle_connections_headroom_percentage,
            "Minimum idle connections headroom percentage.",
            move |t| &get(t).min_idle_connections_headroom_percentage,
            move |t| &mut get_mut(t).min_idle_connections_headroom_percentage,
        );
        f.i64_var(
            &format!("{prefix}max-idle-connections"),
            self.max_idle_connections,
            "Maximum number of idle connections.",
            move |t| &get(t).max_idle_connections,
            move |t| &mut get_mut(t).max_idle_connections,
        );
        f.i64_var(
            &format!("{prefix}max-async-concurrency"),
            self.max_async_concurrency,
            "Maximum number of concurrent asynchronous operations.",
            move |t| &get(t).max_async_concurrency,
            move |t| &mut get_mut(t).max_async_concurrency,
        );
        f.i64_var(
            &format!("{prefix}max-async-buffer-size"),
            self.max_async_buffer_size,
            "Maximum number of enqueued asynchronous operations.",
            move |t| &get(t).max_async_buffer_size,
            move |t| &mut get_mut(t).max_async_buffer_size,
        );
        f.i64_var(
            &format!("{prefix}max-get-multi-concurrency"),
            self.max_get_multi_concurrency,
            "Maximum number of concurrent connections running get operations.",
            move |t| &get(t).max_get_multi_concurrency,
            move |t| &mut get_mut(t).max_get_multi_concurrency,
        );
        f.i64_var(
            &format!("{prefix}max-get-multi-batch-size"),
            self.max_get_multi_batch_size,
            "Maximum number of keys a single underlying GetMulti should run.",
            move |t| &get(t).max_get_multi_batch_size,
            move |t| &mut get_mut(t).max_get_multi_batch_size,
        );
        f.i64_var(
            &format!("{prefix}max-item-size"),
            self.max_item_size,
            "Maximum size of an item stored in memcached.",
            move |t| &get(t).max_item_size,
            move |t| &mut get_mut(t).max_item_size,
        );
        f.i64_var(
            &format!("{prefix}free-list-shards"),
            self.free_list_shards,
            "Number of shards to stripe the free list.",
            move |t| &get(t).free_list_shards,
            move |t| &mut get_mut(t).free_list_shards,
        );
        f.bool_var(
            &format!("{prefix}tls-enabled"),
            self.tls_enabled,
            "Enable connecting to Memcached with TLS.",
            move |t| &get(t).tls_enabled,
            move |t| &mut get_mut(t).tls_enabled,
        );
        f.string_var(
            &format!("{prefix}tls-cert-path"),
            &self.tls_cert_path,
            "TLS client cert path.",
            move |t| &get(t).tls_cert_path,
            move |t| &mut get_mut(t).tls_cert_path,
        );
        f.string_var(
            &format!("{prefix}tls-key-path"),
            &self.tls_key_path,
            "TLS client key path.",
            move |t| &get(t).tls_key_path,
            move |t| &mut get_mut(t).tls_key_path,
        );
        f.string_var(
            &format!("{prefix}tls-ca-path"),
            &self.tls_ca_path,
            "TLS CA cert path.",
            move |t| &get(t).tls_ca_path,
            move |t| &mut get_mut(t).tls_ca_path,
        );
        f.string_var(
            &format!("{prefix}tls-server-name"),
            &self.tls_server_name,
            "TLS server name.",
            move |t| &get(t).tls_server_name,
            move |t| &mut get_mut(t).tls_server_name,
        );
        f.bool_var(
            &format!("{prefix}tls-insecure-skip-verify"),
            self.tls_insecure_skip_verify,
            "Skip TLS verification.",
            move |t| &get(t).tls_insecure_skip_verify,
            move |t| &mut get_mut(t).tls_insecure_skip_verify,
        );
        f.string_var(
            &format!("{prefix}tls-cipher-suites"),
            &self.tls_cipher_suites,
            "TLS cipher suites.",
            move |t| &get(t).tls_cipher_suites,
            move |t| &mut get_mut(t).tls_cipher_suites,
        );
        f.string_var(
            &format!("{prefix}tls-min-version"),
            &self.tls_min_version,
            "Minimum TLS version.",
            move |t| &get(t).tls_min_version,
            move |t| &mut get_mut(t).tls_min_version,
        );
    }

    pub fn validate(&self) -> Result<(), CacheError> {
        if self.addresses.is_empty() {
            return Err(CacheError::Other("no memcached addresses provided".into()));
        }
        if self.max_async_concurrency <= 0 {
            return Err(CacheError::Other(
                "max async concurrency must be positive".into(),
            ));
        }
        if self.addresses_lookup_period.0 <= 0 {
            return Err(CacheError::Other(
                "address lookup period must be greater than 0".into(),
            ));
        }
        if self.free_list_shards <= 0 {
            return Err(CacheError::Other(
                "free list shards must be greater than 0".into(),
            ));
        }
        Ok(())
    }
}

impl Default for MemcachedClientConfig {
    fn default() -> Self {
        Self {
            addresses: Default::default(),
            addresses_lookup_period: mimir_config::GoDuration::from_secs(30),
            addresses_lookup_pool_size: 0,
            timeout: mimir_config::GoDuration::from_millis(200),
            connect_timeout: mimir_config::GoDuration::from_millis(200),
            min_idle_connections_headroom_percentage: -1.0,
            max_idle_connections: 100,
            max_async_concurrency: 50,
            max_async_buffer_size: 25000,
            max_get_multi_concurrency: 100,
            max_get_multi_batch_size: 100,
            max_item_size: 1024 * 1024,
            free_list_shards: 1,
            tls_enabled: false,
            tls_cert_path: String::new(),
            tls_key_path: String::new(),
            tls_ca_path: String::new(),
            tls_server_name: String::new(),
            tls_insecure_skip_verify: false,
            tls_cipher_suites: String::new(),
            tls_min_version: String::new(),
        }
    }
}

/// cache.BackendConfig. The backend is "" (disabled) or "memcached".
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BackendConfig {
    pub backend: String,
    pub memcached: MemcachedClientConfig,
}

impl BackendConfig {
    pub fn validate(&self) -> Result<(), CacheError> {
        if !self.backend.is_empty() && self.backend != BACKEND_MEMCACHED {
            return Err(CacheError::Other(format!(
                "unsupported cache backend: {}",
                self.backend
            )));
        }
        if self.backend == BACKEND_MEMCACHED {
            self.memcached.validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct MetadataCacheConfig {
    pub backend_config: BackendConfig,
    pub tenants_list_ttl: mimir_config::GoDuration,
    pub tenant_blocks_list_ttl: mimir_config::GoDuration,
    pub chunks_list_ttl: mimir_config::GoDuration,
    pub metafile_exists_ttl: mimir_config::GoDuration,
    pub metafile_doesnt_exist_ttl: mimir_config::GoDuration,
    pub metafile_content_ttl: mimir_config::GoDuration,
    pub metafile_max_size: i64,
    pub metafile_attributes_ttl: mimir_config::GoDuration,
    pub block_index_attributes_ttl: mimir_config::GoDuration,
    pub bucket_index_content_ttl: mimir_config::GoDuration,
    pub bucket_index_max_size: i64,
}

impl Default for MetadataCacheConfig {
    fn default() -> Self {
        Self {
            backend_config: BackendConfig::default(),
            tenants_list_ttl: mimir_config::GoDuration::from_secs(15 * 60),
            tenant_blocks_list_ttl: mimir_config::GoDuration::from_secs(5 * 60),
            chunks_list_ttl: mimir_config::GoDuration::from_secs(24 * 60 * 60),
            metafile_exists_ttl: mimir_config::GoDuration::from_secs(2 * 60 * 60),
            metafile_doesnt_exist_ttl: mimir_config::GoDuration::from_secs(5 * 60),
            metafile_content_ttl: mimir_config::GoDuration::from_secs(24 * 60 * 60),
            metafile_max_size: 1024 * 1024,
            metafile_attributes_ttl: mimir_config::GoDuration::from_secs(168 * 60 * 60),
            block_index_attributes_ttl: mimir_config::GoDuration::from_secs(168 * 60 * 60),
            bucket_index_content_ttl: mimir_config::GoDuration::from_secs(5 * 60),
            bucket_index_max_size: 1024 * 1024,
        }
    }
}

impl MetadataCacheConfig {
    pub fn register_flags_with_prefix<T: 'static>(
        &self,
        prefix: &str,
        f: &mut mimir_config::FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        f.string_var(
            &format!("{prefix}backend"),
            &self.backend_config.backend,
            "Backend for metadata cache, if not empty. Supported values: memcached.",
            move |t| &get(t).backend_config.backend,
            move |t| &mut get_mut(t).backend_config.backend,
        );
        self.backend_config.memcached.register_flags_into(
            &format!("{prefix}memcached."),
            f,
            move |t| &get(t).backend_config.memcached,
            move |t| &mut get_mut(t).backend_config.memcached,
        );
        f.go_duration_var(
            &format!("{prefix}tenants-list-ttl"),
            self.tenants_list_ttl,
            "How long to cache list of tenants in the bucket.",
            move |t| &get(t).tenants_list_ttl,
            move |t| &mut get_mut(t).tenants_list_ttl,
        );
        f.go_duration_var(
            &format!("{prefix}tenant-blocks-list-ttl"),
            self.tenant_blocks_list_ttl,
            "How long to cache list of blocks for each tenant.",
            move |t| &get(t).tenant_blocks_list_ttl,
            move |t| &mut get_mut(t).tenant_blocks_list_ttl,
        );
        f.go_duration_var(
            &format!("{prefix}chunks-list-ttl"),
            self.chunks_list_ttl,
            "How long to cache list of chunks for a block.",
            move |t| &get(t).chunks_list_ttl,
            move |t| &mut get_mut(t).chunks_list_ttl,
        );
        f.go_duration_var(
            &format!("{prefix}metafile-exists-ttl"),
            self.metafile_exists_ttl,
            "How long to cache information that block metafile exists.",
            move |t| &get(t).metafile_exists_ttl,
            move |t| &mut get_mut(t).metafile_exists_ttl,
        );
        f.go_duration_var(
            &format!("{prefix}metafile-doesnt-exist-ttl"),
            self.metafile_doesnt_exist_ttl,
            "How long to cache information that block metafile doesn't exist.",
            move |t| &get(t).metafile_doesnt_exist_ttl,
            move |t| &mut get_mut(t).metafile_doesnt_exist_ttl,
        );
        f.go_duration_var(
            &format!("{prefix}metafile-content-ttl"),
            self.metafile_content_ttl,
            "How long to cache content of the metafile.",
            move |t| &get(t).metafile_content_ttl,
            move |t| &mut get_mut(t).metafile_content_ttl,
        );
        f.i64_var(
            &format!("{prefix}metafile-max-size-bytes"),
            self.metafile_max_size,
            "Maximum size of metafile content to cache in bytes.",
            move |t| &get(t).metafile_max_size,
            move |t| &mut get_mut(t).metafile_max_size,
        );
        f.go_duration_var(
            &format!("{prefix}metafile-attributes-ttl"),
            self.metafile_attributes_ttl,
            "How long to cache attributes of the block metafile.",
            move |t| &get(t).metafile_attributes_ttl,
            move |t| &mut get_mut(t).metafile_attributes_ttl,
        );
        f.go_duration_var(
            &format!("{prefix}block-index-attributes-ttl"),
            self.block_index_attributes_ttl,
            "How long to cache attributes of the block index.",
            move |t| &get(t).block_index_attributes_ttl,
            move |t| &mut get_mut(t).block_index_attributes_ttl,
        );
        f.go_duration_var(
            &format!("{prefix}bucket-index-content-ttl"),
            self.bucket_index_content_ttl,
            "How long to cache content of the bucket index.",
            move |t| &get(t).bucket_index_content_ttl,
            move |t| &mut get_mut(t).bucket_index_content_ttl,
        );
        f.i64_var(
            &format!("{prefix}bucket-index-max-size-bytes"),
            self.bucket_index_max_size,
            "Maximum size of bucket index content to cache in bytes.",
            move |t| &get(t).bucket_index_max_size,
            move |t| &mut get_mut(t).bucket_index_max_size,
        );
    }

    pub fn validate(&self) -> Result<(), CacheError> {
        self.backend_config.validate()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct IndexHeaderCacheConfig {
    pub backend_config: BackendConfig,
    pub attributes_ttl: mimir_config::GoDuration,
    pub attributes_in_memory_max_items: i64,
    pub subrange_ttl: mimir_config::GoDuration,
    pub subrange_in_memory_max_items: i64,
    pub max_get_range_requests: i64,
}

impl Default for IndexHeaderCacheConfig {
    fn default() -> Self {
        Self {
            backend_config: BackendConfig::default(),
            attributes_ttl: mimir_config::GoDuration::from_secs(168 * 60 * 60),
            attributes_in_memory_max_items: 10000,
            subrange_ttl: mimir_config::GoDuration::from_secs(24 * 60 * 60),
            subrange_in_memory_max_items: 100000,
            max_get_range_requests: 3,
        }
    }
}

impl IndexHeaderCacheConfig {
    pub fn register_flags_with_prefix<T: 'static>(
        &self,
        prefix: &str,
        f: &mut mimir_config::FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        f.string_var(
            &format!("{prefix}backend"),
            &self.backend_config.backend,
            "Backend for index-header cache, if not empty. Supported values: memcached.",
            move |t| &get(t).backend_config.backend,
            move |t| &mut get_mut(t).backend_config.backend,
        );
        self.backend_config.memcached.register_flags_into(
            &format!("{prefix}memcached."),
            f,
            move |t| &get(t).backend_config.memcached,
            move |t| &mut get_mut(t).backend_config.memcached,
        );
        f.go_duration_var(
            &format!("{prefix}attributes-ttl"),
            self.attributes_ttl,
            "TTL for caching object attributes of the block index.",
            move |t| &get(t).attributes_ttl,
            move |t| &mut get_mut(t).attributes_ttl,
        );
        f.i64_var(
            &format!("{prefix}attributes-in-memory-max-items"),
            self.attributes_in_memory_max_items,
            "Maximum number of individual attributes items to keep in a first level in-memory LRU cache.",
            move |t| &get(t).attributes_in_memory_max_items,
            move |t| &mut get_mut(t).attributes_in_memory_max_items,
        );
        f.go_duration_var(
            &format!("{prefix}subrange-ttl"),
            self.subrange_ttl,
            "TTL for caching individual index-header subranges.",
            move |t| &get(t).subrange_ttl,
            move |t| &mut get_mut(t).subrange_ttl,
        );
        f.i64_var(
            &format!("{prefix}subrange-in-memory-max-items"),
            self.subrange_in_memory_max_items,
            "Maximum number of individual subrange items to keep in a first level in-memory LRU cache.",
            move |t| &get(t).subrange_in_memory_max_items,
            move |t| &mut get_mut(t).subrange_in_memory_max_items,
        );
        f.i64_var(
            &format!("{prefix}max-get-range-requests"),
            self.max_get_range_requests,
            "Maximum number of sub-GetRange requests.",
            move |t| &get(t).max_get_range_requests,
            move |t| &mut get_mut(t).max_get_range_requests,
        );
    }

    pub fn validate(&self) -> Result<(), CacheError> {
        self.backend_config.validate()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChunksCacheConfig {
    pub backend_config: BackendConfig,
    pub max_get_range_requests: i64,
    pub attributes_ttl: mimir_config::GoDuration,
    pub attributes_in_memory_max_items: i64,
    pub subrange_ttl: mimir_config::GoDuration,
}

impl Default for ChunksCacheConfig {
    fn default() -> Self {
        Self {
            backend_config: BackendConfig::default(),
            max_get_range_requests: 3,
            attributes_ttl: mimir_config::GoDuration::from_secs(168 * 60 * 60),
            attributes_in_memory_max_items: 50000,
            subrange_ttl: mimir_config::GoDuration::from_secs(24 * 60 * 60),
        }
    }
}

impl ChunksCacheConfig {
    pub fn register_flags_with_prefix<T: 'static>(
        &self,
        prefix: &str,
        f: &mut mimir_config::FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        f.string_var(
            &format!("{prefix}backend"),
            &self.backend_config.backend,
            "Backend for chunks cache, if not empty. Supported values: memcached.",
            move |t| &get(t).backend_config.backend,
            move |t| &mut get_mut(t).backend_config.backend,
        );
        self.backend_config.memcached.register_flags_into(
            &format!("{prefix}memcached."),
            f,
            move |t| &get(t).backend_config.memcached,
            move |t| &mut get_mut(t).backend_config.memcached,
        );
        f.i64_var(
            &format!("{prefix}max-get-range-requests"),
            self.max_get_range_requests,
            "Maximum number of sub-GetRange requests that a single GetRange request can be split into when fetching chunks.",
            move |t| &get(t).max_get_range_requests,
            move |t| &mut get_mut(t).max_get_range_requests,
        );
        f.go_duration_var(
            &format!("{prefix}attributes-ttl"),
            self.attributes_ttl,
            "TTL for caching object attributes for chunks.",
            move |t| &get(t).attributes_ttl,
            move |t| &mut get_mut(t).attributes_ttl,
        );
        f.i64_var(
            &format!("{prefix}attributes-in-memory-max-items"),
            self.attributes_in_memory_max_items,
            "Maximum number of object attribute items to keep in a first-level in-memory LRU cache.",
            move |t| &get(t).attributes_in_memory_max_items,
            move |t| &mut get_mut(t).attributes_in_memory_max_items,
        );
        f.go_duration_var(
            &format!("{prefix}subrange-ttl"),
            self.subrange_ttl,
            "TTL for caching individual chunks subranges.",
            move |t| &get(t).subrange_ttl,
            move |t| &mut get_mut(t).subrange_ttl,
        );
    }

    pub fn validate(&self) -> Result<(), CacheError> {
        self.backend_config.validate()
    }
}

/// Local replacement for the BucketStore fields used by NewStoreCachingBucket.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StoreCachingConfig {
    pub metadata_cache: MetadataCacheConfig,
    pub index_header_cache: IndexHeaderCacheConfig,
    pub chunks_cache: ChunksCacheConfig,
}

/// Local replacement for BlocksStorageConfig, intentionally limited to cache settings.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BlocksStorageConfig {
    pub bucket_store: StoreCachingConfig,
}

pub type BucketStoreCachingConfig = StoreCachingConfig;
pub type StoreCachingConfigRoot = BlocksStorageConfig;

pub fn configure_metadata_caching(
    metadata_cache: &CacheHandle,
    metadata_cfg: &MetadataCacheConfig,
    caching_bucket_cfg: &mut CachingBucketConfig,
) {
    caching_bucket_cfg.cache_exists(
        "metafile",
        metadata_cache.clone(),
        is_meta_file,
        metadata_cfg
            .metafile_exists_ttl
            .as_std()
            .unwrap_or_default(),
        metadata_cfg
            .metafile_doesnt_exist_ttl
            .as_std()
            .unwrap_or_default(),
    );
    caching_bucket_cfg.cache_get(
        "metafile",
        metadata_cache.clone(),
        is_meta_file,
        metadata_cfg.metafile_max_size.max(0) as usize,
        metadata_cfg
            .metafile_content_ttl
            .as_std()
            .unwrap_or_default(),
        metadata_cfg
            .metafile_exists_ttl
            .as_std()
            .unwrap_or_default(),
        metadata_cfg
            .metafile_doesnt_exist_ttl
            .as_std()
            .unwrap_or_default(),
    );
    caching_bucket_cfg.cache_attributes(
        "metafile",
        metadata_cache.clone(),
        is_meta_file,
        metadata_cfg
            .metafile_attributes_ttl
            .as_std()
            .unwrap_or_default(),
    );
    caching_bucket_cfg.cache_attributes(
        "block-index",
        metadata_cache.clone(),
        is_block_index_file,
        metadata_cfg
            .block_index_attributes_ttl
            .as_std()
            .unwrap_or_default(),
    );
    caching_bucket_cfg.cache_get(
        "bucket-index",
        metadata_cache.clone(),
        is_bucket_index_file,
        metadata_cfg.bucket_index_max_size.max(0) as usize,
        metadata_cfg
            .bucket_index_content_ttl
            .as_std()
            .unwrap_or_default(),
        Duration::ZERO,
        Duration::ZERO,
    );

    let codec = Arc::new(SnappyIterCodec::new(JSONIterCodec));
    caching_bucket_cfg.cache_iter(
        "tenants-iter",
        metadata_cache.clone(),
        is_tenants_dir,
        metadata_cfg.tenants_list_ttl.as_std().unwrap_or_default(),
        codec.clone(),
    );
    caching_bucket_cfg.cache_iter(
        "tenant-blocks-iter",
        metadata_cache.clone(),
        is_tenant_blocks_dir,
        metadata_cfg
            .tenant_blocks_list_ttl
            .as_std()
            .unwrap_or_default(),
        codec.clone(),
    );
    caching_bucket_cfg.cache_iter(
        "chunks-iter",
        metadata_cache.clone(),
        is_chunks_dir,
        metadata_cfg.chunks_list_ttl.as_std().unwrap_or_default(),
        codec,
    );
}

pub fn is_tsdb_chunk_file(name: &str) -> bool {
    let Some((prefix, number)) = name.rsplit_once('/') else {
        return false;
    };
    prefix.ends_with("/chunks") && !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit())
}

pub fn is_meta_file(name: &str) -> bool {
    name.ends_with(&format!("/{META_FILENAME}"))
        || name.ends_with(&format!("/{DELETION_MARK_FILENAME}"))
        || name.ends_with(&format!("/{TENANT_DELETION_MARK_PATH}"))
}

pub fn is_block_index_file(name: &str) -> bool {
    let Some(dir) = name.strip_suffix(&format!("/{INDEX_FILENAME}")) else {
        return false;
    };
    let parent = dir.rsplit('/').next().unwrap_or(dir);
    Ulid::from_string(parent).is_ok()
}

pub fn is_bucket_index_file(name: &str) -> bool {
    name.ends_with(&format!("/{BUCKET_INDEX_FILENAME}"))
}

pub fn is_tenants_dir(name: &str) -> bool {
    name.is_empty()
}

pub fn is_tenant_blocks_dir(name: &str) -> bool {
    let trimmed = name.strip_suffix('/').unwrap_or(name);
    !trimmed.is_empty() && !trimmed.contains('/')
}

pub fn is_chunks_dir(name: &str) -> bool {
    name.ends_with("/chunks")
}

#[derive(Debug, Error)]
pub enum StoreCachingBucketError {
    #[error("{0}")]
    Bucket(#[from] BucketError),
    #[error("{0}")]
    Cache(#[from] CacheError),
}

#[allow(clippy::too_many_arguments)]
pub fn new_store_caching_bucket(
    caching_bucket_cfg: &mut CachingBucketConfig,
    cache_bucket_id: &str,
    cfg: &BlocksStorageConfig,
    metadata_cache: Option<CacheHandle>,
    index_header_cache: Option<CacheHandle>,
    chunks_cache: Option<CacheHandle>,
    bucket: BucketClient,
    registry: &Registry,
) -> Result<StoreCachingBucket, StoreCachingBucketError> {
    let mut caching_configured = false;

    if let Some(metadata_cache) = &metadata_cache {
        caching_configured = true;
        configure_metadata_caching(
            metadata_cache,
            &cfg.bucket_store.metadata_cache,
            caching_bucket_cfg,
        );
    }

    if let Some(index_header_cache) = &index_header_cache {
        caching_configured = true;
        let attributes_cache = metadata_cache
            .clone()
            .unwrap_or_else(|| index_header_cache.clone());
        caching_bucket_cfg.cache_get_range(
            "block-index-header",
            index_header_cache.clone(),
            is_block_index_file,
            SUBRANGE_SIZE,
            attributes_cache,
            cfg.bucket_store
                .index_header_cache
                .attributes_ttl
                .as_std()
                .unwrap_or_default(),
            cfg.bucket_store
                .index_header_cache
                .subrange_ttl
                .as_std()
                .unwrap_or_default(),
            cfg.bucket_store.index_header_cache.max_get_range_requests,
        );
    }

    if let Some(chunks_cache) = &chunks_cache {
        caching_configured = true;
        let attributes_cache = metadata_cache
            .clone()
            .unwrap_or_else(|| chunks_cache.clone());
        caching_bucket_cfg.cache_get_range(
            "chunks",
            chunks_cache.clone(),
            is_tsdb_chunk_file,
            SUBRANGE_SIZE,
            attributes_cache,
            cfg.bucket_store
                .chunks_cache
                .attributes_ttl
                .as_std()
                .unwrap_or_default(),
            cfg.bucket_store
                .chunks_cache
                .subrange_ttl
                .as_std()
                .unwrap_or_default(),
            cfg.bucket_store.chunks_cache.max_get_range_requests,
        );
    }

    if !caching_configured {
        return Ok(StoreCachingBucket::Plain(bucket));
    }

    let bucket_name = bucket.name().to_string();
    let caching_bucket = CachingBucket::new(
        cache_bucket_id,
        &bucket_name,
        bucket,
        caching_bucket_cfg.clone(),
        registry,
    )?;
    Ok(StoreCachingBucket::Caching(Box::new(caching_bucket)))
}

#[derive(Clone)]
pub enum StoreCachingBucket {
    Plain(BucketClient),
    Caching(Box<CachingBucket>),
}

impl StoreCachingBucket {
    pub fn as_caching(&self) -> Option<&CachingBucket> {
        match self {
            Self::Caching(bucket) => Some(bucket),
            Self::Plain(_) => None,
        }
    }

    pub fn is_caching(&self) -> bool {
        matches!(self, Self::Caching(_))
    }
}

pub fn validate_store_caching_config(
    cfg: &CachingBucketConfig,
    op: &str,
    config_name: &str,
    expected: Option<&CacheHandle>,
    expected_attrs: Option<&CacheHandle>,
) -> Result<(), CacheError> {
    validate_config(cfg, op, config_name, |cache, attrs| {
        if let Some(expected) = expected {
            if !Arc::ptr_eq(cache, expected) {
                return Err(CacheError::Other("unexpected operation cache".into()));
            }
        }
        if let Some(expected_attrs) = expected_attrs {
            let Some(attrs) = attrs else {
                return Err(CacheError::Other("attributes cache missing".into()));
            };
            if !Arc::ptr_eq(attrs, expected_attrs) {
                return Err(CacheError::Other("unexpected attributes cache".into()));
            }
        }
        Ok(())
    })
}
