//! High-level Memcached cache client.
//!
//! Ported from github.com/grafana/dskit/cache/memcached_client.go.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::hash::BuildHasherDefault;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::tls::ClientConfig as TlsClientConfig;
use mimir_ring::dns::{Provider, MIEKGDNS_RESOLVER_TYPE};
use prometheus::Registry;

use crate::async_queue::{AsyncQueue, AsyncQueueFull};
use crate::cache::{
    apply_options, debug_enabled, log_debug, log_error, log_warn, Cache, CacheContext, CacheError,
    Option, Options,
};
use crate::memcache::{
    self, ConnectTimeoutError, Item, MemcacheClient, MemcacheError, MemcacheOption, NetAddr,
    ServerSelector, DEFAULT_TIMEOUT,
};
use crate::memcached_client_metrics::{
    new_client_metrics, ClientMetrics, MetricsRegistry, BACKEND_VALUE_MEMCACHED,
    CACHE_METRIC_NAME_PREFIX, CLIENT_INFO_METRIC_NAME, GET_MULTI_METRIC_NAME_PREFIX,
    LABEL_CACHE_BACKEND, LABEL_CACHE_NAME, OP_ADD, OP_COMPARE_AND_SWAP, OP_DECREMENT, OP_DELETE,
    OP_FLUSH, OP_GET_MULTI, OP_INCREMENT, OP_SET, OP_TOUCH, REASON_ASYNC_BUFFER_FULL,
    REASON_CACHE_MISS, REASON_CANCELED, REASON_CAS_CONFLICT, REASON_CONNECT_TIMEOUT,
    REASON_INVALID_TTL, REASON_MALFORMED_KEY, REASON_MAX_ITEM_SIZE, REASON_NETWORK_ERROR,
    REASON_NOT_STORED, REASON_OTHER, REASON_SERVER_ERROR, REASON_TIMEOUT,
};
use crate::memcached_server_selector::MemcachedJumpHashSelector;

pub const DNS_PROVIDER_UPDATE_INTERVAL: Duration = Duration::from_secs(30);
fn take_item_value(item: Arc<Item>) -> Vec<u8> {
    match Arc::try_unwrap(item) {
        Ok(mut item) => std::mem::take(&mut item.value),
        Err(shared) => shared.value.clone(),
    }
}

pub const MAX_TTL: Duration = Duration::from_secs(30 * 24 * 60 * 60);

pub use crate::memcache::new_options as test_options;
pub use crate::memcache::Item as MemcachedItem;

/// Go `NewMemcachedClientWithConfig` equivalent used by
/// `cache.CreateClient`.
pub fn create_memcached_client(
    name: &str,
    config: MemcachedClientConfig,
    logger: std::option::Option<Arc<dyn Logger>>,
    registry: std::option::Option<Registry>,
) -> Result<MemcachedClient, CacheError> {
    MemcachedClient::new_with_config_and_registry(logger, name, config, registry)
}

/// Go `updatableServerSelector`.
pub trait UpdatableServerSelector: ServerSelector {
    fn set_servers(&self, servers: &[String]) -> Result<(), MemcacheError>;
}

impl UpdatableServerSelector for MemcachedJumpHashSelector {
    fn set_servers(&self, servers: &[String]) -> Result<(), MemcacheError> {
        MemcachedJumpHashSelector::set_servers(self, servers)
    }
}

#[derive(Default)]
struct IdentityHasher(u64);

impl std::hash::Hasher for IdentityHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 << 8) | u64::from(byte);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

thread_local! {
    static KEY_HASH_SCRATCH: RefCell<HashSet<u64, BuildHasherDefault<IdentityHasher>>> =
        RefCell::new(HashSet::with_capacity_and_hasher(0, Default::default()));
}

const MAX_KEY_HASH_SCRATCH_CAP: usize = 4096;

#[inline]
fn with_key_hash_scratch<R>(
    f: impl FnOnce(&mut HashSet<u64, BuildHasherDefault<IdentityHasher>>) -> R,
) -> R {
    KEY_HASH_SCRATCH.with(|cell| {
        let mut seen = cell.borrow_mut();
        seen.clear();
        let result = f(&mut seen);
        if seen.capacity() > MAX_KEY_HASH_SCRATCH_CAP {
            *seen = HashSet::with_capacity_and_hasher(0, Default::default());
        } else {
            seen.clear();
        }
        result
    })
}

/// Number of distinct keys in a batch, matching the length of the map dskit returns.
fn distinct_key_count(items: &[(String, Vec<u8>)]) -> usize {
    distinct_key_count_with_hash(items, |key| xxhash_rust::xxh64::xxh64(key.as_bytes(), 0))
}

fn distinct_key_count_with_hash(items: &[(String, Vec<u8>)], hash: impl Fn(&str) -> u64) -> usize {
    if items.len() < 2 {
        return items.len();
    }
    let mut all_distinct = true;
    with_key_hash_scratch(|seen| {
        for (key, _) in items {
            if !seen.insert(hash(key)) {
                all_distinct = false;
                break;
            }
        }
    });
    if all_distinct {
        return items.len();
    }
    let mut distinct: HashSet<&str> = HashSet::with_capacity(items.len());
    for (key, _) in items {
        distinct.insert(key.as_str());
    }
    distinct.len()
}

/// Bytes of the values a batch retains: one value per distinct key, the last record winning,
/// as in the map Go dskit returns. Duplicate records for a key are rare, so a pass over cheap
/// key hashes decides whether the exact accounting is needed at all.
fn distinct_value_bytes(items: &[(String, Vec<u8>)]) -> usize {
    distinct_value_bytes_with_hash(items, |key| xxhash_rust::xxh64::xxh64(key.as_bytes(), 0))
}

fn distinct_value_bytes_with_hash(
    items: &[(String, Vec<u8>)],
    hash: impl Fn(&str) -> u64,
) -> usize {
    let raw: usize = items.iter().map(|(_, value)| value.len()).sum();
    if items.len() < 2 {
        return raw;
    }
    let mut may_repeat = false;
    with_key_hash_scratch(|seen| {
        for (key, _) in items {
            if !seen.insert(hash(key)) {
                may_repeat = true;
                break;
            }
        }
    });
    if !may_repeat {
        return raw;
    }
    let mut last: HashMap<&str, usize> = HashMap::with_capacity(items.len());
    for (key, value) in items {
        last.insert(key.as_str(), value.len());
    }
    last.values().sum()
}

/// Go `memcachedClientBackend`.
#[async_trait]
pub trait MemcachedClientBackend: Send + Sync {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Arc<Item>>, MemcacheError>;
    async fn get_multi_values(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Vec<u8>>, MemcacheError> {
        self.get_multi(ctx, keys, opts).await.map(|map| {
            map.into_iter()
                .map(|(k, v)| (k, take_item_value(v)))
                .collect()
        })
    }
    /// `get_multi_values` as `(key, value)` pairs, so batches can be merged without hashing.
    async fn get_multi_value_pairs(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<Vec<(String, Vec<u8>)>, MemcacheError> {
        self.get_multi_values(ctx, keys, opts)
            .await
            .map(|map| map.into_iter().collect())
    }
    /// Allocation-free-key "gets" fan-out. Keys are read from "key_bytes"
    /// through "key_spans" and hits are returned in flat key/value arenas.
    /// Backends without a raw wire path use this default.
    async fn get_multi_raw(
        &self,
        ctx: &CacheContext,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
        opts: &[MemcacheOption],
    ) -> Result<crate::memcache::RawMultiValues, MemcacheError> {
        let mut keys = Vec::with_capacity(key_spans.len());
        for &(off, len) in key_spans {
            let start = off as usize;
            let end = start + len as usize;
            let key = std::str::from_utf8(
                key_bytes
                    .get(start..end)
                    .ok_or(MemcacheError::MalformedKey)?,
            )
            .map_err(|_| MemcacheError::MalformedKey)?;
            keys.push(key.to_string());
        }
        let pairs = self.get_multi_value_pairs(ctx, &keys, opts).await?;
        let mut raw = crate::memcache::RawMultiValues::default();
        for (key, value) in pairs {
            raw.push(key.as_bytes(), &value);
        }
        Ok(raw)
    }
    /// `get_multi_raw` for keys `prefix + decimal(id)`, with the same gating,
    /// server selection, errors and wire bytes.
    async fn get_multi_prefixed_ids(
        &self,
        ctx: &CacheContext,
        prefix: &str,
        ids: &[u64],
        opts: &[MemcacheOption],
    ) -> Result<crate::memcache::PrefixedIdValues, MemcacheError> {
        let (key_bytes, key_spans) = crate::memcache::prefixed_id_keys(prefix.as_bytes(), ids);
        self.get_multi_raw(ctx, &key_bytes, &key_spans, opts)
            .await
            .map(crate::memcache::PrefixedIdValues::Raw)
    }
    async fn set(&self, item: &Item) -> Result<(), MemcacheError>;
    async fn add(&self, item: &Item) -> Result<(), MemcacheError>;
    async fn delete(&self, key: &str) -> Result<(), MemcacheError>;
    async fn decrement(&self, key: &str, delta: u64) -> Result<u64, MemcacheError>;
    async fn increment(&self, key: &str, delta: u64) -> Result<u64, MemcacheError>;
    async fn touch(&self, key: &str, seconds: i32) -> Result<(), MemcacheError>;
    async fn close(&self);
    async fn compare_and_swap(&self, item: &Item) -> Result<(), MemcacheError>;
    async fn flush_all(&self) -> Result<(), MemcacheError>;
}

#[async_trait]
impl MemcachedClientBackend for MemcacheClient {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Arc<Item>>, MemcacheError> {
        MemcacheClient::get_multi(self, ctx, keys, opts).await
    }
    async fn get_multi_values(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Vec<u8>>, MemcacheError> {
        MemcacheClient::get_multi_values(self, ctx, keys, opts).await
    }
    async fn get_multi_value_pairs(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<Vec<(String, Vec<u8>)>, MemcacheError> {
        MemcacheClient::get_multi_value_pairs(self, ctx, keys, opts).await
    }
    async fn get_multi_raw(
        &self,
        ctx: &CacheContext,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
        opts: &[MemcacheOption],
    ) -> Result<crate::memcache::RawMultiValues, MemcacheError> {
        MemcacheClient::get_multi_raw(self, ctx, key_bytes, key_spans, opts).await
    }
    async fn get_multi_prefixed_ids(
        &self,
        ctx: &CacheContext,
        prefix: &str,
        ids: &[u64],
        opts: &[MemcacheOption],
    ) -> Result<crate::memcache::PrefixedIdValues, MemcacheError> {
        MemcacheClient::get_multi_prefixed_ids(self, ctx, prefix, ids, opts).await
    }

    async fn set(&self, item: &Item) -> Result<(), MemcacheError> {
        MemcacheClient::set(self, item).await
    }

    async fn add(&self, item: &Item) -> Result<(), MemcacheError> {
        MemcacheClient::add(self, item).await
    }

    async fn delete(&self, key: &str) -> Result<(), MemcacheError> {
        MemcacheClient::delete(self, key).await
    }

    async fn decrement(&self, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        MemcacheClient::decrement(self, key, delta).await
    }

    async fn increment(&self, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        MemcacheClient::increment(self, key, delta).await
    }

    async fn touch(&self, key: &str, seconds: i32) -> Result<(), MemcacheError> {
        MemcacheClient::touch(self, key, seconds).await
    }

    async fn close(&self) {
        MemcacheClient::close(self);
    }

    async fn compare_and_swap(&self, item: &Item) -> Result<(), MemcacheError> {
        MemcacheClient::compare_and_swap(self, item).await
    }

    async fn flush_all(&self) -> Result<(), MemcacheError> {
        MemcacheClient::flush_all(self).await
    }
}

/// Go `MemcachedClientConfig`.
#[derive(Clone, Debug, PartialEq)]
pub struct MemcachedClientConfig {
    pub addresses: String,
    pub addresses_lookup_period: Duration,
    pub addresses_lookup_pool_size: u64,
    pub timeout: Duration,
    pub connect_timeout: Duration,
    pub min_idle_connections_headroom_percentage: f64,
    pub max_idle_connections: usize,
    pub max_async_concurrency: usize,
    pub max_async_buffer_size: usize,
    pub max_get_multi_concurrency: usize,
    pub max_get_multi_batch_size: usize,
    pub max_item_size: usize,
    pub free_list_shards: usize,
    pub tls_enabled: bool,
    pub tls: TlsClientConfig,
}

impl Default for MemcachedClientConfig {
    fn default() -> Self {
        Self {
            addresses: String::new(),
            addresses_lookup_period: DNS_PROVIDER_UPDATE_INTERVAL,
            addresses_lookup_pool_size: 0,
            timeout: Duration::from_millis(200),
            connect_timeout: Duration::from_millis(200),
            min_idle_connections_headroom_percentage: -1.0,
            max_idle_connections: 100,
            max_async_concurrency: 50,
            max_async_buffer_size: 25000,
            max_get_multi_concurrency: 100,
            max_get_multi_batch_size: 100,
            max_item_size: 1024 * 1024,
            free_list_shards: 1,
            tls_enabled: false,
            tls: TlsClientConfig::default(),
        }
    }
}

impl serde::Serialize for MemcachedClientConfig {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_mimir_config().serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for MemcachedClientConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let cfg = mimir_config::MemcachedClientConfig::deserialize(deserializer)?;
        Ok(Self::from_mimir_config(&cfg))
    }
}

impl MemcachedClientConfig {
    /// Parses the comma-separated address list (`flagext.StringSliceCSV`).
    pub fn addresses(&self) -> Vec<String> {
        if self.addresses.is_empty() {
            return Vec::new();
        }
        self.addresses
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    }

    /// Go `MemcachedClientConfig.Validate`.
    pub fn validate(&self) -> Result<(), CacheError> {
        if self.addresses().is_empty() {
            return Err(CacheError::NoMemcachedAddresses);
        }
        if self.max_async_concurrency == 0 {
            return Err(CacheError::MaxAsyncConcurrencyNotPositive);
        }
        if self.addresses_lookup_period.is_zero() {
            return Err(CacheError::AddressLookupPeriodNotPositive);
        }
        if self.free_list_shards == 0 {
            return Err(CacheError::FreeListShardsNotPositive);
        }
        Ok(())
    }

    /// Converts the equivalent `mimir_config::MemcachedClientConfig` used by
    /// YAML/CLI parsing into this runtime config.
    pub fn from_mimir_config(cfg: &mimir_config::MemcachedClientConfig) -> Self {
        Self {
            addresses: cfg.addresses.clone(),
            addresses_lookup_period: Duration::from_nanos(
                cfg.addresses_lookup_period.as_nanos().max(0) as u64,
            ),
            addresses_lookup_pool_size: cfg.addresses_lookup_pool_size.max(0) as u64,
            timeout: Duration::from_nanos(cfg.timeout.as_nanos().max(0) as u64),
            connect_timeout: Duration::from_nanos(cfg.connect_timeout.as_nanos().max(0) as u64),
            min_idle_connections_headroom_percentage: cfg.min_idle_connections_headroom_percentage,
            max_idle_connections: cfg.max_idle_connections.max(0) as usize,
            max_async_concurrency: cfg.max_async_concurrency.max(0) as usize,
            max_async_buffer_size: cfg.max_async_buffer_size.max(0) as usize,
            max_get_multi_concurrency: cfg.max_get_multi_concurrency.max(0) as usize,
            max_get_multi_batch_size: cfg.max_get_multi_batch_size.max(0) as usize,
            max_item_size: cfg.max_item_size.max(0) as usize,
            free_list_shards: cfg.free_list_shards.max(0) as usize,
            tls_enabled: cfg.tls_enabled,
            tls: TlsClientConfig {
                cert_path: cfg.tls_cert_path.clone(),
                key_path: cfg.tls_key_path.clone(),
                ca_path: cfg.tls_ca_path.clone(),
                server_name: cfg.tls_server_name.clone(),
                insecure_skip_verify: cfg.tls_insecure_skip_verify,
                cipher_suites: cfg.tls_cipher_suites.clone(),
                min_version: cfg.tls_min_version.clone(),
            },
        }
    }

    /// Converts this runtime config into the YAML/CLI config used by
    /// `mimir_config`.
    pub fn to_mimir_config(&self) -> mimir_config::MemcachedClientConfig {
        let mut cfg = mimir_config::MemcachedClientConfig {
            addresses: self.addresses.clone(),
            ..Default::default()
        };
        cfg.addresses_lookup_period =
            mimir_config::GoDuration::from_nanos(self.addresses_lookup_period.as_nanos() as i64);
        cfg.addresses_lookup_pool_size = self.addresses_lookup_pool_size as i64;
        cfg.timeout = mimir_config::GoDuration::from_nanos(self.timeout.as_nanos() as i64);
        cfg.connect_timeout =
            mimir_config::GoDuration::from_nanos(self.connect_timeout.as_nanos() as i64);
        cfg.min_idle_connections_headroom_percentage =
            self.min_idle_connections_headroom_percentage;
        cfg.max_idle_connections = self.max_idle_connections as i64;
        cfg.max_async_concurrency = self.max_async_concurrency as i64;
        cfg.max_async_buffer_size = self.max_async_buffer_size as i64;
        cfg.max_get_multi_concurrency = self.max_get_multi_concurrency as i64;
        cfg.max_get_multi_batch_size = self.max_get_multi_batch_size as i64;
        cfg.max_item_size = self.max_item_size as i64;
        cfg.free_list_shards = self.free_list_shards as i64;
        cfg.tls_enabled = self.tls_enabled;
        cfg.tls_cert_path = self.tls.cert_path.clone();
        cfg.tls_key_path = self.tls.key_path.clone();
        cfg.tls_ca_path = self.tls.ca_path.clone();
        cfg.tls_server_name = self.tls.server_name.clone();
        cfg.tls_insecure_skip_verify = self.tls.insecure_skip_verify;
        cfg.tls_cipher_suites = self.tls.cipher_suites.clone();
        cfg.tls_min_version = self.tls.min_version.clone();
        cfg
    }
}

/// Go `AddressProvider`.
#[async_trait]
pub trait AddressProvider: Send + Sync {
    async fn resolve(&self, addrs: &[String]) -> Result<(), CacheError>;
    fn addresses(&self) -> Vec<String>;
}

/// DNS-backed address provider using `mimir_ring::dns`.
pub struct DnsAddressProvider {
    provider: Arc<Provider>,
}

impl DnsAddressProvider {
    pub fn new(logger: std::option::Option<Arc<dyn Logger>>) -> Result<Self, CacheError> {
        let _ = logger;
        let provider = Provider::new(&MIEKGDNS_RESOLVER_TYPE, 0, None, "", HashMap::new())
            .map_err(|e| CacheError::Other(e.to_string()))?;
        Ok(Self {
            provider: Arc::new(provider),
        })
    }

    /// Go `dns.NewProvider(dns.MiekgdnsResolverType, poolSize, logger, reg)`.
    pub fn new_with_registry(
        registry: &MetricsRegistry,
        max_idle_connections: u64,
    ) -> Result<Self, CacheError> {
        let provider = Provider::new(
            &MIEKGDNS_RESOLVER_TYPE,
            u32::try_from(max_idle_connections).unwrap_or(u32::MAX),
            Some(registry.registry()),
            registry.prefix(),
            registry.labels().clone(),
        )
        .map_err(|e| CacheError::Other(e.to_string()))?;
        Ok(Self {
            provider: Arc::new(provider),
        })
    }

    pub fn with_provider(provider: Arc<Provider>) -> Self {
        Self { provider }
    }
}

#[async_trait]
impl AddressProvider for DnsAddressProvider {
    async fn resolve(&self, addrs: &[String]) -> Result<(), CacheError> {
        self.provider
            .resolve(addrs)
            .await
            .map_err(|e| CacheError::Other(e.to_string()))
    }

    fn addresses(&self) -> Vec<String> {
        self.provider.addresses()
    }
}

fn client_info_labels(config: &MemcachedClientConfig) -> [(&'static str, String); 8] {
    [
        (
            "timeout",
            mimir_config::duration::format_go_duration(
                i64::try_from(config.timeout.as_nanos()).unwrap_or(i64::MAX),
            ),
        ),
        (
            "min_idle_connections_headroom_percentage",
            format!(
                "{}.2",
                go_format_f(config.min_idle_connections_headroom_percentage)
            ),
        ),
        (
            "max_idle_connections",
            config.max_idle_connections.to_string(),
        ),
        (
            "max_async_concurrency",
            config.max_async_concurrency.to_string(),
        ),
        (
            "max_async_buffer_size",
            config.max_async_buffer_size.to_string(),
        ),
        ("max_item_size", config.max_item_size.to_string()),
        (
            "max_get_multi_concurrency",
            config.max_get_multi_concurrency.to_string(),
        ),
        (
            "max_get_multi_batch_size",
            config.max_get_multi_batch_size.to_string(),
        ),
    ]
}

/// Go `fmt.Sprintf("%f", v)`.
fn go_format_f(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v.is_infinite() {
        if v > 0.0 { "+Inf" } else { "-Inf" }.to_string()
    } else {
        format!("{v:.6}")
    }
}

/// CAS value returned by `get_multi_with_cas`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CASItem {
    pub value: Vec<u8>,
    pub cas_id: u64,
}

/// Store operation selected by `store_operation`.
#[derive(Debug, Clone, Copy)]
pub enum StoreOperationKind {
    Set,
    Add,
    CompareAndSwap(u64),
}

#[doc(hidden)]
#[derive(Clone)]
pub struct ClientCore {
    logger: std::option::Option<Arc<dyn Logger>>,
    config: MemcachedClientConfig,
    client: Arc<dyn MemcachedClientBackend>,
    metrics: ClientMetrics,
}

/// Go `MemcachedClient`.
pub struct MemcachedClient {
    core: Arc<ClientCore>,
    selector: Arc<dyn UpdatableServerSelector>,
    queue: Arc<AsyncQueue>,
    name: String,
    address_provider: Arc<dyn AddressProvider>,
    stop: Arc<AtomicBool>,
    get_multi_gate: std::option::Option<Arc<GetMultiGate>>,
}

impl std::ops::Deref for MemcachedClient {
    type Target = ClientCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl MemcachedClient {
    /// Go `NewMemcachedClientWithConfig`.
    pub fn new_with_config(
        logger: std::option::Option<Arc<dyn Logger>>,
        name: &str,
        config: MemcachedClientConfig,
    ) -> Result<Self, CacheError> {
        Self::new_with_config_and_registry(logger, name, config, None)
    }

    pub fn new_with_config_and_registry(
        logger: std::option::Option<Arc<dyn Logger>>,
        name: &str,
        config: MemcachedClientConfig,
        registry: std::option::Option<Registry>,
    ) -> Result<Self, CacheError> {
        config.validate()?;

        let selector = Arc::new(MemcachedJumpHashSelector::new());
        let mut raw = MemcacheClient::unstarted(
            Arc::clone(&selector) as Arc<dyn ServerSelector>,
            config.free_list_shards,
        );
        raw.timeout = config.timeout;
        raw.connect_timeout = config.connect_timeout;
        raw.min_idle_conns_headroom_percentage = config.min_idle_connections_headroom_percentage;
        raw.max_idle_conns = config.max_idle_connections;
        if config.tls_enabled {
            raw.tls_config = Some(
                config
                    .tls
                    .get_tls_config()
                    .map_err(|e| CacheError::Tls(e.to_string()))?,
            );
        }
        let client: Arc<dyn MemcachedClientBackend> = raw.start_idle_reaper();
        let registry = registry.map(|reg| {
            let base = MetricsRegistry::new(reg);
            base.wrap_with([(LABEL_CACHE_NAME, name.to_string())])
        });
        let mc = Self::new_client(logger, client, selector, config, registry, name, None)?;

        // Initial DNS resolution. The background loop is started separately
        // by start_resolve_addrs_loop.
        if let Err(err) = mc.resolve_addrs_blocking() {
            mc.stop_client();
            return Err(err);
        }
        Ok(mc)
    }

    /// Test-facing constructor matching Go `newMemcachedClient`.
    pub fn new_client(
        logger: std::option::Option<Arc<dyn Logger>>,
        client: Arc<dyn MemcachedClientBackend>,
        selector: Arc<dyn UpdatableServerSelector>,
        config: MemcachedClientConfig,
        registry: std::option::Option<MetricsRegistry>,
        name: &str,
        address_provider: std::option::Option<Arc<dyn AddressProvider>>,
    ) -> Result<Self, CacheError> {
        let registry = registry.unwrap_or_else(|| MetricsRegistry::new(Registry::new()));
        let registry = registry
            .wrap_with([(LABEL_CACHE_BACKEND, BACKEND_VALUE_MEMCACHED.to_string())])
            .wrap_with_prefix(CACHE_METRIC_NAME_PREFIX);
        let address_provider = match address_provider {
            Some(provider) => provider,
            None => Arc::new(DnsAddressProvider::new_with_registry(
                &registry,
                config.addresses_lookup_pool_size,
            )?),
        };
        let metrics = new_client_metrics(&registry)
            .map_err(|e| CacheError::Other(format!("failed to register cache metrics: {e}")))?;

        let queue = AsyncQueue::new(config.max_async_buffer_size, config.max_async_concurrency);
        let get_multi_gate = if config.max_get_multi_concurrency > 0 {
            Some(Arc::new(GetMultiGate::new(
                config.max_get_multi_concurrency,
                &registry.wrap_with_prefix(GET_MULTI_METRIC_NAME_PREFIX),
            )?))
        } else {
            None
        };

        let client_info = registry
            .wrap_with(client_info_labels(&config))
            .register_gauge(
                CLIENT_INFO_METRIC_NAME,
                "A metric with a constant '1' value labeled by configuration options from which memcached client was configured.",
            )
            .map_err(|e| CacheError::Other(e.to_string()))?;
        client_info.set(1.0);

        Ok(Self {
            core: Arc::new(ClientCore {
                logger,
                config,
                client,
                metrics,
            }),
            selector,
            queue,
            name: name.to_string(),
            address_provider,
            stop: Arc::new(AtomicBool::new(false)),
            get_multi_gate,
        })
    }

    pub fn config(&self) -> &MemcachedClientConfig {
        &self.config
    }

    pub fn config_mut(&mut self) -> &mut MemcachedClientConfig {
        &mut Arc::make_mut(&mut self.core).config
    }

    pub fn metrics(&self) -> &ClientMetrics {
        &self.metrics
    }

    /// Go `MemcachedClient.Stop`.
    pub fn stop_client(&self) {
        self.stop.store(true, Ordering::SeqCst);
        let queue = Arc::clone(&self.queue);
        let client = Arc::clone(&self.client);
        tokio::spawn(async move {
            queue.stop().await;
            client.close().await;
        });
    }

    /// Test helper: submits a barrier operation and waits for it, like Go
    /// `wait()`.
    pub async fn wait(&self) -> Result<(), CacheError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.queue
            .submit(move || {
                let _ = tx.send(());
            })
            .map_err(|_: AsyncQueueFull| {
                CacheError::Other("the async queue is full".to_string())
            })?;
        rx.await
            .map_err(|_| CacheError::Other("async queue stopped".to_string()))
    }

    /// Go `SetAsync`. The queue slot is reserved before the future is
    /// allocated or the key/value are moved into it: 92% of production sets
    /// are dropped here, and that must not cost a boxed future or a cloned key.
    pub fn set_async_value(&self, key: String, value: Vec<u8>, ttl: Duration) {
        // Go checks item size before queueing. Do it first so an oversized
        // item records max-item-size, not async-buffer-full, even when the
        // queue is full. This is cheap and happens before the future/key move.
        if !self.item_size_is_acceptable(&key, &value, OP_SET) {
            return;
        }
        let permit = match self.queue.reserve() {
            Ok(permit) => permit,
            Err(_) => {
                self.metrics.inc_skipped(OP_SET, REASON_ASYNC_BUFFER_FULL);
                if debug_enabled(&self.logger) {
                    log_debug(
                        &self.logger,
                        &[
                            (
                                "msg",
                                "failed to store item to cache because the async buffer is full",
                            ),
                            ("key", ""),
                            ("err", "the async queue is full"),
                            (
                                "buffer_size",
                                &self.config.max_async_buffer_size.to_string(),
                            ),
                        ],
                    );
                }
                return;
            }
        };
        let core = Arc::clone(&self.core);
        let op = async move {
            let _ = core
                .store_operation_owned(
                    &CacheContext::background(),
                    key,
                    value,
                    ttl,
                    OP_SET,
                    StoreOperationKind::Set,
                )
                .await;
        };
        let _ = permit.send(op);
    }

    fn item_size_is_acceptable(&self, key: &str, value: &[u8], op: &str) -> bool {
        if self.config.max_item_size > 0 && value.len() > self.config.max_item_size {
            self.metrics.inc_skipped(op, REASON_MAX_ITEM_SIZE);
            self.metrics
                .observe_skipped_data_size(op, value.len() as f64);
            log_debug(
                &self.logger,
                &[
                    (
                        "msg",
                        "failed to store item to cache because it is too large",
                    ),
                    ("key", key),
                    ("size", &value.len().to_string()),
                    ("max_item_size", &self.config.max_item_size.to_string()),
                    ("op", op),
                ],
            );
            return false;
        }
        true
    }

    /// Go `Increment`.
    pub async fn increment(
        &self,
        ctx: &CacheContext,
        key: &str,
        delta: u64,
    ) -> Result<u64, CacheError> {
        self.incr_decr(ctx, key, OP_INCREMENT, delta, self.client.clone())
            .await
    }

    /// Go `Decrement`.
    pub async fn decrement(
        &self,
        ctx: &CacheContext,
        key: &str,
        delta: u64,
    ) -> Result<u64, CacheError> {
        self.incr_decr(ctx, key, OP_DECREMENT, delta, self.client.clone())
            .await
    }

    async fn incr_decr(
        &self,
        ctx: &CacheContext,
        key: &str,
        operation: &str,
        delta: u64,
        client: Arc<dyn MemcachedClientBackend>,
    ) -> Result<u64, CacheError> {
        let start = Instant::now();
        if let Ok(metric) = self
            .metrics
            .operations
            .get_metric_with_label_values(&[operation])
        {
            metric.inc();
        }
        let result = match ctx.err() {
            Some(err) => Err(err),
            None => match operation {
                OP_INCREMENT => client.increment(key, delta).await,
                _ => client.decrement(key, delta).await,
            }
            .map_err(CacheError::Memcache),
        };
        match &result {
            Ok(_) => {
                if let Ok(metric) = self
                    .metrics
                    .duration
                    .get_metric_with_label_values(&[operation])
                {
                    metric.observe(start.elapsed().as_secs_f64());
                }
            }
            Err(err) => self.track_error(
                operation,
                err,
                &[
                    "msg",
                    "failed to incr/decr cache item",
                    "operation",
                    operation,
                    "key",
                    key,
                ],
            ),
        }
        result
    }

    /// Go `Touch`.
    pub async fn touch(
        &self,
        ctx: &CacheContext,
        key: &str,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        let start = Instant::now();
        if let Ok(metric) = self
            .metrics
            .operations
            .get_metric_with_label_values(&[OP_TOUCH])
        {
            metric.inc();
        }
        let result = match ctx.err() {
            Some(err) => Err(err),
            None => self
                .client
                .touch(key, ttl.as_secs() as i32)
                .await
                .map_err(CacheError::Memcache),
        };
        match &result {
            Ok(()) => {
                if let Ok(metric) = self
                    .metrics
                    .duration
                    .get_metric_with_label_values(&[OP_TOUCH])
                {
                    metric.observe(start.elapsed().as_secs_f64());
                }
            }
            Err(err) => self.track_error(
                OP_TOUCH,
                err,
                &["msg", "failed to touch cache item", "key", key],
            ),
        }
        result
    }

    /// Go `CompareAndSwap`.
    pub async fn compare_and_swap(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
        cas_id: u64,
    ) -> Result<(), CacheError> {
        if !self.item_size_is_acceptable(key, &value, OP_COMPARE_AND_SWAP) {
            return Err(CacheError::ItemTooLarge.wrap(format!(
                "{} bytes for compare-and-swap operation on {key}",
                value.len()
            )));
        }
        self.store_operation(
            ctx,
            key,
            &value,
            ttl,
            OP_COMPARE_AND_SWAP,
            StoreOperationKind::CompareAndSwap(cas_id),
        )
        .await
    }

    /// Go `FlushAll`.
    pub async fn flush_all(&self, ctx: &CacheContext) -> Result<(), CacheError> {
        let start = Instant::now();
        if let Ok(metric) = self
            .metrics
            .operations
            .get_metric_with_label_values(&[OP_FLUSH])
        {
            metric.inc();
        }
        let result = match ctx.err() {
            Some(err) => Err(err),
            None => self.client.flush_all().await.map_err(CacheError::Memcache),
        };
        match &result {
            Ok(()) => {
                if let Ok(metric) = self
                    .metrics
                    .duration
                    .get_metric_with_label_values(&[OP_FLUSH])
                {
                    metric.observe(start.elapsed().as_secs_f64());
                }
            }
            Err(err) => self.track_error(OP_FLUSH, err, &["msg", "failed to flush all cache"]),
        }
        result
    }

    fn track_error(&self, op: &str, err: &CacheError, msg: &[&str]) {
        let mut severity = LogLevel::Debug;
        let reason = match err {
            CacheError::Memcache(MemcacheError::ConnectTimeout(_)) => REASON_CONNECT_TIMEOUT,
            CacheError::Memcache(MemcacheError::Io(io_err)) => {
                if io_err.kind() == std::io::ErrorKind::TimedOut {
                    REASON_TIMEOUT
                } else {
                    REASON_NETWORK_ERROR
                }
            }
            _ if err.is_not_stored() => REASON_NOT_STORED,
            _ if err.is_cas_conflict() => REASON_CAS_CONFLICT,
            _ if err.is_memcache(&MemcacheError::CacheMiss) => REASON_CACHE_MISS,
            _ if err.is_invalid_ttl() => REASON_INVALID_TTL,
            _ if err.is_memcache(&MemcacheError::MalformedKey) => REASON_MALFORMED_KEY,
            _ if err.is_memcache_server_error() => REASON_SERVER_ERROR,
            _ if err.is_canceled() => REASON_CANCELED,
            _ => {
                severity = LogLevel::Warn;
                REASON_OTHER
            }
        };
        if let Ok(metric) = self
            .metrics
            .failures
            .get_metric_with_label_values(&[op, reason])
        {
            metric.inc();
        }
        if let Some(logger) = &self.logger {
            let err_string = err.to_string();
            let mut kvs: Vec<(&str, &str)> = Vec::new();
            for pair in msg.chunks(2) {
                if let [k, v] = pair {
                    kvs.push((k, v));
                }
            }
            kvs.push(("err", &err_string));
            logger.log(severity, &kvs);
        }
    }

    async fn get_multi_batched(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<
        (
            Vec<HashMap<String, Arc<Item>>>,
            std::option::Option<MemcacheError>,
        ),
        CacheError,
    > {
        if self.config.max_get_multi_batch_size == 0
            || keys.len() <= self.config.max_get_multi_batch_size
        {
            let _gate_guard = match &self.get_multi_gate {
                Some(gate) => Some(gate.start(ctx).await.map_err(|err| {
                    err.wrap(format!("failed to wait for turn. Instance: {}", self.name))
                })?),
                None => None,
            };
            let result = self.get_multi_single(ctx, keys, opts).await;
            return match result {
                Ok(items) => Ok((vec![items], None)),
                Err(err) => Ok((Vec::new(), Some(err))),
            };
        }

        let batch_size = self.config.max_get_multi_batch_size;
        let num_results = keys.len().div_ceil(batch_size);
        let sorted_storage;
        let sorted_keys: &[String] = if self.selector.single_server().is_some() {
            self.metrics.observe_servers_touched(OP_GET_MULTI, 1.0);
            keys
        } else {
            sorted_storage = self.sort_keys_by_server(keys);
            &sorted_storage
        };
        let mut futures = Vec::with_capacity(num_results);

        for start in (0..keys.len()).step_by(batch_size) {
            let end = (start + batch_size).min(keys.len());
            let batch_keys = &sorted_keys[start..end];
            let ctx = ctx.clone();
            let opts = opts.to_vec();
            let gate = self.get_multi_gate.clone();
            futures.push(async move {
                let _gate_guard = match gate.as_deref() {
                    Some(gate) => match gate.start(&ctx).await {
                        Ok(guard) => Some(guard),
                        Err(err) => {
                            return (HashMap::new(), Some(MemcacheError::Other(err.to_string())));
                        }
                    },
                    None => None,
                };
                let result = self.get_multi_single(&ctx, batch_keys, &opts).await;
                match result {
                    Ok(items) => (items, None),
                    Err(err) => (HashMap::new(), Some(err)),
                }
            });
        }

        let mut items = Vec::with_capacity(num_results);
        let mut last_err = None;
        for (batch, err) in futures::future::join_all(futures).await {
            match err {
                None => items.push(batch),
                Some(err) => last_err = Some(err),
            }
        }
        Ok((items, last_err))
    }

    async fn get_multi_values_batched(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<(Vec<(String, Vec<u8>)>, std::option::Option<MemcacheError>), CacheError> {
        if self.config.max_get_multi_batch_size == 0
            || keys.len() <= self.config.max_get_multi_batch_size
        {
            let _gate_guard = match &self.get_multi_gate {
                Some(gate) => Some(gate.start(ctx).await.map_err(|err| {
                    err.wrap(format!("failed to wait for turn. Instance: {}", self.name))
                })?),
                None => None,
            };
            let result = self.get_multi_value_pairs_single(ctx, keys, opts).await;
            return match result {
                Ok(items) => Ok((items, None)),
                Err(err) => Ok((Vec::new(), Some(err))),
            };
        }

        let batch_size = self.config.max_get_multi_batch_size;
        let num_results = keys.len().div_ceil(batch_size);
        let sorted_storage;
        let sorted_keys: &[String] = if self.selector.single_server().is_some() {
            self.metrics.observe_servers_touched(OP_GET_MULTI, 1.0);
            keys
        } else {
            sorted_storage = self.sort_keys_by_server(keys);
            &sorted_storage
        };
        let mut futures = Vec::with_capacity(num_results);

        for start in (0..keys.len()).step_by(batch_size) {
            let end = (start + batch_size).min(keys.len());
            let batch_keys = &sorted_keys[start..end];
            let ctx = ctx.clone();
            let opts = opts.to_vec();
            let gate = self.get_multi_gate.clone();
            futures.push(async move {
                let _gate_guard = match gate.as_deref() {
                    Some(gate) => match gate.start(&ctx).await {
                        Ok(guard) => Some(guard),
                        Err(err) => {
                            return (Vec::new(), Some(MemcacheError::Other(err.to_string())));
                        }
                    },
                    None => None,
                };
                let result = self
                    .get_multi_value_pairs_single(&ctx, batch_keys, &opts)
                    .await;
                match result {
                    Ok(items) => (items, None),
                    Err(err) => (Vec::new(), Some(err)),
                }
            });
        }

        let mut batches: Vec<Vec<(String, Vec<u8>)>> = Vec::with_capacity(num_results);
        let mut last_err = None;
        for (batch, err) in futures::future::join_all(futures).await {
            match err {
                None => batches.push(batch),
                Some(err) => last_err = Some(err),
            }
        }
        let mut iter = batches.into_iter();
        let mut out = iter.next().unwrap_or_default();
        let rest: Vec<Vec<(String, Vec<u8>)>> = iter.collect();
        out.reserve(rest.iter().map(Vec::len).sum());
        for batch in rest {
            out.extend(batch);
        }
        Ok((out, last_err))
    }

    async fn get_multi_value_pairs_single(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<Vec<(String, Vec<u8>)>, MemcacheError> {
        let start = Instant::now();
        self.metrics.inc_operation(OP_GET_MULTI);
        let items = self.client.get_multi_value_pairs(ctx, keys, opts).await;
        match &items {
            Err(err) => self.track_error(
                OP_GET_MULTI,
                &CacheError::Memcache(err.clone()),
                &["msg", "failed to get multiple items from memcached"],
            ),
            Ok(items) => {
                let total = distinct_value_bytes(items);
                self.metrics.observe_data_size(OP_GET_MULTI, total as f64);
                self.metrics
                    .observe_duration(OP_GET_MULTI, start.elapsed().as_secs_f64());
            }
        }
        items
    }

    async fn get_multi_single(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Arc<Item>>, MemcacheError> {
        let start = Instant::now();
        self.metrics.inc_operation(OP_GET_MULTI);
        let items = self.client.get_multi(ctx, keys, opts).await;
        match &items {
            Err(err) => self.track_error(
                OP_GET_MULTI,
                &CacheError::Memcache(err.clone()),
                &["msg", "failed to get multiple items from memcached"],
            ),
            Ok(items) => {
                let total: usize = items.values().map(|item| item.value.len()).sum();
                self.metrics.observe_data_size(OP_GET_MULTI, total as f64);
                self.metrics
                    .observe_duration(OP_GET_MULTI, start.elapsed().as_secs_f64());
            }
        }
        items
    }

    fn sort_keys_by_server(&self, keys: &[String]) -> Vec<String> {
        let mut groups: Vec<(Arc<dyn NetAddr>, Vec<usize>)> = Vec::new();
        for (idx, key) in keys.iter().enumerate() {
            let addr = match self.selector.pick_server(key) {
                Ok(addr) => addr,
                Err(_) => return keys.to_vec(),
            };
            let at = match groups
                .iter()
                .position(|(known, _)| Arc::ptr_eq(known, &addr))
            {
                Some(at) => at,
                None => {
                    let name = addr.as_string();
                    match groups
                        .iter()
                        .position(|(known, _)| known.as_string() == name)
                    {
                        Some(at) => at,
                        None => {
                            groups.push((addr, Vec::new()));
                            groups.len() - 1
                        }
                    }
                }
            };
            groups[at].1.push(idx);
        }
        self.metrics
            .observe_servers_touched(OP_GET_MULTI, groups.len() as f64);
        let mut out = Vec::with_capacity(keys.len());
        for (_, indices) in groups {
            out.extend(indices.into_iter().map(|idx| keys[idx].clone()));
        }
        out
    }

    /// Per-batch raw fetch with the same gate, metrics and error semantics as
    /// `get_multi_value_pairs_single`, but without key/value `String`/`Vec`
    /// allocation.
    async fn get_multi_raw_single(
        &self,
        ctx: &CacheContext,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
        opts: &[MemcacheOption],
    ) -> Result<crate::memcache::RawMultiValues, MemcacheError> {
        let start = Instant::now();
        self.metrics.inc_operation(OP_GET_MULTI);
        let mut raw = self
            .client
            .get_multi_raw(ctx, key_bytes, key_spans, opts)
            .await;
        match &mut raw {
            Err(err) => self.track_error(
                OP_GET_MULTI,
                &CacheError::Memcache(err.clone()),
                &["msg", "failed to get multiple items from memcached"],
            ),
            Ok(items) => {
                items.dedup_last_wins();
                self.metrics
                    .observe_data_size(OP_GET_MULTI, items.value_bytes() as f64);
                self.metrics
                    .observe_duration(OP_GET_MULTI, start.elapsed().as_secs_f64());
            }
        }
        raw
    }

    /// Per-batch prefixed-id fetch with the same gate, metrics and error
    /// semantics as `get_multi_raw_single`.
    async fn get_multi_prefixed_single(
        &self,
        ctx: &CacheContext,
        prefix: &str,
        ids: &[u64],
        opts: &[MemcacheOption],
    ) -> Result<crate::memcache::PrefixedIdValues, MemcacheError> {
        let start = Instant::now();
        self.metrics.inc_operation(OP_GET_MULTI);
        let mut values = self
            .client
            .get_multi_prefixed_ids(ctx, prefix, ids, opts)
            .await;
        match &mut values {
            Err(err) => self.track_error(
                OP_GET_MULTI,
                &CacheError::Memcache(err.clone()),
                &["msg", "failed to get multiple items from memcached"],
            ),
            Ok(items) => {
                items.dedup_last_wins();
                self.metrics
                    .observe_data_size(OP_GET_MULTI, items.value_bytes() as f64);
                self.metrics
                    .observe_duration(OP_GET_MULTI, start.elapsed().as_secs_f64());
            }
        }
        values
    }

    fn sort_ids_by_server(&self, prefix: &str, ids: &[u64]) -> Vec<u64> {
        let mut groups: Vec<(Arc<dyn NetAddr>, Vec<u64>)> = Vec::new();
        let mut key = String::with_capacity(prefix.len() + 20);
        key.push_str(prefix);
        for &id in ids {
            key.truncate(prefix.len());
            std::fmt::Write::write_fmt(&mut key, format_args!("{id}")).expect("write to String");
            let addr = match self.selector.pick_server(&key) {
                Ok(addr) => addr,
                Err(_) => return ids.to_vec(),
            };
            let at = match groups
                .iter()
                .position(|(known, _)| Arc::ptr_eq(known, &addr))
            {
                Some(at) => at,
                None => {
                    let name = addr.as_string();
                    match groups
                        .iter()
                        .position(|(known, _)| known.as_string() == name)
                    {
                        Some(at) => at,
                        None => {
                            groups.push((addr, Vec::new()));
                            groups.len() - 1
                        }
                    }
                }
            };
            groups[at].1.push(id);
        }
        self.metrics
            .observe_servers_touched(OP_GET_MULTI, groups.len() as f64);
        let mut out = Vec::with_capacity(ids.len());
        for (_, group_ids) in groups {
            out.extend(group_ids);
        }
        out
    }

    fn sort_key_spans_by_server(
        &self,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
    ) -> Vec<(u32, u32)> {
        let mut groups: crate::memcache::ServerKeySpanGroups = Vec::new();
        for &(off, len) in key_spans {
            let start = off as usize;
            let Some(key) = key_bytes.get(start..start + len as usize) else {
                return key_spans.to_vec();
            };
            let Ok(key) = std::str::from_utf8(key) else {
                return key_spans.to_vec();
            };
            let addr = match self.selector.pick_server(key) {
                Ok(addr) => addr,
                Err(_) => return key_spans.to_vec(),
            };
            let at = match groups
                .iter()
                .position(|(known, _)| Arc::ptr_eq(known, &addr))
            {
                Some(at) => at,
                None => {
                    let name = addr.as_string();
                    match groups
                        .iter()
                        .position(|(known, _)| known.as_string() == name)
                    {
                        Some(at) => at,
                        None => {
                            groups.push((addr, Vec::new()));
                            groups.len() - 1
                        }
                    }
                }
            };
            groups[at].1.push((off, len));
        }
        self.metrics
            .observe_servers_touched(OP_GET_MULTI, groups.len() as f64);
        let mut out = Vec::with_capacity(key_spans.len());
        for (_, spans) in groups {
            out.extend(spans);
        }
        out
    }

    async fn get_multi_raw_batched(
        &self,
        ctx: &CacheContext,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
        opts: &[MemcacheOption],
    ) -> Result<
        (
            crate::memcache::RawMultiValues,
            std::option::Option<MemcacheError>,
        ),
        CacheError,
    > {
        if self.config.max_get_multi_batch_size == 0
            || key_spans.len() <= self.config.max_get_multi_batch_size
        {
            let _gate_guard = match &self.get_multi_gate {
                Some(gate) => Some(gate.start(ctx).await.map_err(|err| {
                    err.wrap(format!("failed to wait for turn. Instance: {}", self.name))
                })?),
                None => None,
            };
            let result = self
                .get_multi_raw_single(ctx, key_bytes, key_spans, opts)
                .await;
            return match result {
                Ok(items) => Ok((items, None)),
                Err(err) => Ok((crate::memcache::RawMultiValues::default(), Some(err))),
            };
        }

        let batch_size = self.config.max_get_multi_batch_size;
        let num_results = key_spans.len().div_ceil(batch_size);
        let sorted_storage;
        let sorted_spans: &[(u32, u32)] = if self.selector.single_server().is_some() {
            self.metrics.observe_servers_touched(OP_GET_MULTI, 1.0);
            key_spans
        } else {
            sorted_storage = self.sort_key_spans_by_server(key_bytes, key_spans);
            &sorted_storage
        };
        let mut futures = Vec::with_capacity(num_results);
        for start in (0..key_spans.len()).step_by(batch_size) {
            let end = (start + batch_size).min(key_spans.len());
            let batch_spans = &sorted_spans[start..end];
            let ctx = ctx.clone();
            let opts = opts.to_vec();
            let gate = self.get_multi_gate.clone();
            futures.push(async move {
                let _gate_guard = match gate.as_deref() {
                    Some(gate) => match gate.start(&ctx).await {
                        Ok(guard) => Some(guard),
                        Err(err) => {
                            return (
                                crate::memcache::RawMultiValues::default(),
                                Some(MemcacheError::Other(err.to_string())),
                            );
                        }
                    },
                    None => None,
                };
                let result = self
                    .get_multi_raw_single(&ctx, key_bytes, batch_spans, &opts)
                    .await;
                match result {
                    Ok(items) => (items, None),
                    Err(err) => (crate::memcache::RawMultiValues::default(), Some(err)),
                }
            });
        }

        let mut out = crate::memcache::RawMultiValues::default();
        let mut last_err = None;
        for (batch, err) in futures::future::join_all(futures).await {
            match err {
                None => out.extend(batch),
                Some(err) => last_err = Some(err),
            }
        }
        Ok((out, last_err))
    }

    async fn get_multi_prefixed_batched(
        &self,
        ctx: &CacheContext,
        prefix: &str,
        ids: &[u64],
        opts: &[MemcacheOption],
    ) -> Result<
        (
            crate::memcache::PrefixedIdValues,
            std::option::Option<MemcacheError>,
        ),
        CacheError,
    > {
        if self.config.max_get_multi_batch_size == 0
            || ids.len() <= self.config.max_get_multi_batch_size
        {
            let _gate_guard = match &self.get_multi_gate {
                Some(gate) => Some(gate.start(ctx).await.map_err(|err| {
                    err.wrap(format!("failed to wait for turn. Instance: {}", self.name))
                })?),
                None => None,
            };
            let result = self.get_multi_prefixed_single(ctx, prefix, ids, opts).await;
            return match result {
                Ok(items) => Ok((items, None)),
                Err(err) => Ok((crate::memcache::PrefixedIdValues::default(), Some(err))),
            };
        }

        let batch_size = self.config.max_get_multi_batch_size;
        let num_results = ids.len().div_ceil(batch_size);
        let sorted_storage;
        let sorted_ids: &[u64] = if self.selector.single_server().is_some() {
            self.metrics.observe_servers_touched(OP_GET_MULTI, 1.0);
            ids
        } else {
            sorted_storage = self.sort_ids_by_server(prefix, ids);
            &sorted_storage
        };
        let mut futures = Vec::with_capacity(num_results);
        for start in (0..sorted_ids.len()).step_by(batch_size) {
            let end = (start + batch_size).min(sorted_ids.len());
            let batch_ids = &sorted_ids[start..end];
            let ctx = ctx.clone();
            let opts = opts.to_vec();
            let gate = self.get_multi_gate.clone();
            futures.push(async move {
                let _gate_guard = match gate.as_deref() {
                    Some(gate) => match gate.start(&ctx).await {
                        Ok(guard) => Some(guard),
                        Err(err) => {
                            return (
                                crate::memcache::PrefixedIdValues::default(),
                                Some(MemcacheError::Other(err.to_string())),
                            );
                        }
                    },
                    None => None,
                };
                let result = self
                    .get_multi_prefixed_single(&ctx, prefix, batch_ids, &opts)
                    .await;
                match result {
                    Ok(items) => (items, None),
                    Err(err) => (crate::memcache::PrefixedIdValues::default(), Some(err)),
                }
            });
        }

        let mut out = crate::memcache::PrefixedIdValues::default();
        let mut last_err = None;
        for (batch, err) in futures::future::join_all(futures).await {
            match err {
                None => out.extend(batch, prefix.as_bytes()),
                Some(err) => last_err = Some(err),
            }
        }
        Ok((out, last_err))
    }

    /// Prefixed-id variant of `get_multi_raw_values`.
    pub async fn get_multi_prefixed_id_values(
        &self,
        ctx: &CacheContext,
        prefix: &str,
        ids: &[u64],
        opts: &[Option],
    ) -> (
        crate::memcache::PrefixedIdValues,
        std::option::Option<CacheError>,
    ) {
        if ids.is_empty() {
            return (crate::memcache::PrefixedIdValues::default(), None);
        }
        if !crate::memcache::strictly_increasing_pub(ids) {
            let (key_bytes, key_spans) = crate::memcache::prefixed_id_keys(prefix.as_bytes(), ids);
            let (raw, err) = self
                .get_multi_raw_values(ctx, &key_bytes, &key_spans, opts)
                .await;
            return (crate::memcache::PrefixedIdValues::Raw(raw), err);
        }
        self.metrics.requests.inc_by(ids.len() as f64);
        let options = to_memcache_options(opts);
        let (mut values, err) = match self
            .get_multi_prefixed_batched(ctx, prefix, ids, &options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                return (crate::memcache::PrefixedIdValues::default(), Some(err));
            }
        };
        values.dedup_last_wins();
        self.metrics.hits.inc_by(values.len() as f64);
        (values, err.map(CacheError::Memcache))
    }

    /// Allocation-free-key variant of `get_multi_value_pairs`. Request and hit
    /// accounting match it exactly: requests count every requested key, hits
    /// count distinct returned keys.
    pub async fn get_multi_raw_values(
        &self,
        ctx: &CacheContext,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
        opts: &[Option],
    ) -> (
        crate::memcache::RawMultiValues,
        std::option::Option<CacheError>,
    ) {
        if key_spans.is_empty() {
            return (crate::memcache::RawMultiValues::default(), None);
        }
        self.metrics.requests.inc_by(key_spans.len() as f64);
        let options = to_memcache_options(opts);
        let (mut raw, err) = match self
            .get_multi_raw_batched(ctx, key_bytes, key_spans, &options)
            .await
        {
            Ok(result) => result,
            Err(err) => return (crate::memcache::RawMultiValues::default(), Some(err)),
        };
        raw.dedup_last_wins();
        // Key arena may contain duplicate response records and foreign keys;
        // the caller filters requested IDs and records the index-cache hit
        // count. Memcached-level hits are distinct returned keys.
        self.metrics.hits.inc_by(raw.len() as f64);
        (raw, err.map(CacheError::Memcache))
    }

    async fn get_multi_inner<T>(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
        conv: impl Fn(Arc<Item>) -> T,
    ) -> (HashMap<String, T>, std::option::Option<CacheError>) {
        if keys.is_empty() {
            return (HashMap::new(), None);
        }
        self.metrics.requests.inc_by(keys.len() as f64);
        let options = to_memcache_options(opts);
        let (batches, err) = match self.get_multi_batched(ctx, keys, &options).await {
            Ok(result) => result,
            Err(err) => return (HashMap::new(), Some(err)),
        };
        let mut hits = HashMap::new();
        for batch in batches {
            for (key, item) in batch {
                hits.insert(key, conv(item));
            }
        }
        self.metrics.hits.inc_by(hits.len() as f64);
        (hits, err.map(CacheError::Memcache))
    }

    async fn get_multi_values_inner(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>) {
        if keys.is_empty() {
            return (HashMap::new(), None);
        }
        self.metrics.requests.inc_by(keys.len() as f64);
        let options = to_memcache_options(opts);
        let (pairs, err) = match self.get_multi_values_batched(ctx, keys, &options).await {
            Ok(result) => result,
            Err(err) => return (HashMap::new(), Some(err)),
        };
        let mut hits = HashMap::with_capacity(pairs.len());
        hits.extend(pairs);
        self.metrics.hits.inc_by(hits.len() as f64);
        (hits, err.map(CacheError::Memcache))
    }

    /// Go `GetMultiWithCAS`.
    pub async fn get_multi_with_cas(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> (HashMap<String, CASItem>, std::option::Option<CacheError>) {
        self.get_multi_inner(ctx, keys, opts, |item| {
            let cas_id = item.cas_id;
            CASItem {
                value: take_item_value(item),
                cas_id,
            }
        })
        .await
    }

    /// `get_multi` returning owned `(key, value)` pairs without building a result map.
    ///
    /// Request and hit accounting matches `get_multi_values_inner` exactly: requests count
    /// every requested key, hits count distinct returned keys.
    pub async fn get_multi_value_pairs(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> (Vec<(String, Vec<u8>)>, std::option::Option<CacheError>) {
        if keys.is_empty() {
            return (Vec::new(), None);
        }
        self.metrics.requests.inc_by(keys.len() as f64);
        let options = to_memcache_options(opts);
        let (pairs, err) = match self.get_multi_values_batched(ctx, keys, &options).await {
            Ok(result) => result,
            Err(err) => return (Vec::new(), Some(err)),
        };
        self.metrics.hits.inc_by(distinct_key_count(&pairs) as f64);
        (pairs, err.map(CacheError::Memcache))
    }

    /// Go `resolveAddrs`.
    pub fn resolve_addrs_blocking(&self) -> Result<(), CacheError> {
        let addrs = self.config.addresses();
        let provider = Arc::clone(&self.address_provider);
        let resolved = match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| handle.block_on(provider.resolve(&addrs)))
            }
            // block_in_place panics on a current-thread runtime; resolve on a helper thread.
            _ => std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .map_err(|err| CacheError::Other(err.to_string()))?
                            .block_on(provider.resolve(&addrs))
                    })
                    .join()
                    .unwrap_or_else(|_| {
                        Err(CacheError::Other(
                            "memcached address resolution panicked".into(),
                        ))
                    })
            }),
        };
        if let Err(err) = resolved {
            log_error(
                &self.logger,
                &[
                    ("msg", "failed to resolve addresses for memcached"),
                    ("addresses", &self.config.addresses),
                    ("err", &err.to_string()),
                ],
            );
        }
        let servers = provider.addresses();
        if servers.is_empty() {
            return Err(CacheError::NoResolvedAddresses);
        }
        self.selector
            .set_servers(&servers)
            .map_err(CacheError::Memcache)
    }

    /// Go `resolveAddrsLoop`.
    pub fn start_resolve_addrs_loop(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let period = self.config.addresses_lookup_period;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(period).await;
                let Some(client) = weak.upgrade() else {
                    return;
                };
                if client.stop.load(Ordering::SeqCst) {
                    return;
                }
                if let Err(err) = client.resolve_addrs().await {
                    log_warn(&client.logger, "failed update memcached servers list", &err);
                }
            }
        });
    }

    async fn resolve_addrs(&self) -> Result<(), CacheError> {
        let addrs = self.config.addresses();
        if let Err(err) = self.address_provider.resolve(&addrs).await {
            log_error(
                &self.logger,
                &[
                    ("msg", "failed to resolve addresses for memcached"),
                    ("addresses", &self.config.addresses),
                    ("err", &err.to_string()),
                ],
            );
        }
        let servers = self.address_provider.addresses();
        if servers.is_empty() {
            return Err(CacheError::NoResolvedAddresses);
        }
        self.selector
            .set_servers(&servers)
            .map_err(CacheError::Memcache)
    }
}

impl ClientCore {
    async fn store_operation(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: &[u8],
        ttl: Duration,
        operation: &str,
        operation_kind: StoreOperationKind,
    ) -> Result<(), CacheError> {
        if !self.item_size_is_acceptable(key, value, operation) {
            return Ok(());
        }
        let start = Instant::now();
        self.metrics.inc_operation(operation);
        let err = match ctx.err() {
            Some(err) => Err(err),
            None => match operation_kind {
                StoreOperationKind::Set => self.set_single_item(ctx, key, value, ttl).await,
                StoreOperationKind::Add => self.add_single_item(key, value, ttl).await,
                StoreOperationKind::CompareAndSwap(cas_id) => {
                    self.compare_and_swap_item(key, value, ttl, cas_id).await
                }
            },
        };
        if let Err(err) = &err {
            let size = value.len().to_string();
            self.track_error(
                operation,
                err,
                &[
                    "msg",
                    "failed to store item to cache",
                    "operation",
                    operation,
                    "key",
                    key,
                    "sizeBytes",
                    &size,
                ],
            );
        }
        self.metrics
            .observe_data_size(operation, value.len() as f64);
        self.metrics
            .observe_duration(operation, start.elapsed().as_secs_f64());
        err
    }

    async fn store_operation_owned(
        &self,
        ctx: &CacheContext,
        key: String,
        value: Vec<u8>,
        ttl: Duration,
        operation: &str,
        operation_kind: StoreOperationKind,
    ) -> Result<(), CacheError> {
        if !matches!(operation_kind, StoreOperationKind::Set) {
            return self
                .store_operation(ctx, &key, &value, ttl, operation, operation_kind)
                .await;
        }
        if !self.item_size_is_acceptable(&key, &value, operation) {
            return Ok(());
        }
        let start = Instant::now();
        self.metrics.inc_operation(operation);
        let size = value.len();
        let mut item = Item {
            key,
            value,
            ..Item::default()
        };
        let err = match ctx.err() {
            Some(err) => Err(err),
            None => match to_seconds(ttl) {
                None => Err(CacheError::InvalidTTL
                    .wrap(format!("for set operation on {} {ttl:?}", item.key))),
                Some(ttl_seconds) => {
                    item.expiration = ttl_seconds;
                    self.client.set(&item).await.map_err(CacheError::Memcache)
                }
            },
        };
        if let Err(err) = &err {
            let size_str = size.to_string();
            self.track_error(
                operation,
                err,
                &[
                    "msg",
                    "failed to store item to cache",
                    "operation",
                    operation,
                    "key",
                    &item.key,
                    "sizeBytes",
                    &size_str,
                ],
            );
        }
        self.metrics.observe_data_size(operation, size as f64);
        self.metrics
            .observe_duration(operation, start.elapsed().as_secs_f64());
        err
    }

    fn item_size_is_acceptable(&self, key: &str, value: &[u8], op: &str) -> bool {
        if self.config.max_item_size > 0 && value.len() > self.config.max_item_size {
            self.metrics.inc_skipped(op, REASON_MAX_ITEM_SIZE);
            self.metrics
                .observe_skipped_data_size(op, value.len() as f64);
            log_debug(
                &self.logger,
                &[
                    (
                        "msg",
                        "failed to store item to cache because it is too large",
                    ),
                    ("key", key),
                    ("size", &value.len().to_string()),
                    ("max_item_size", &self.config.max_item_size.to_string()),
                    ("op", op),
                ],
            );
            return false;
        }
        true
    }

    async fn set_single_item(
        &self,
        _ctx: &CacheContext,
        key: &str,
        value: &[u8],
        ttl: Duration,
    ) -> Result<(), CacheError> {
        let ttl_seconds = to_seconds(ttl).ok_or_else(|| {
            CacheError::InvalidTTL.wrap(format!("for set operation on {key} {ttl:?}"))
        })?;
        self.client
            .set(&Item {
                key: key.to_string(),
                value: value.to_vec(),
                expiration: ttl_seconds,
                ..Item::default()
            })
            .await
            .map_err(CacheError::Memcache)
    }

    async fn add_single_item(
        &self,
        key: &str,
        value: &[u8],
        ttl: Duration,
    ) -> Result<(), CacheError> {
        let ttl_seconds = to_seconds(ttl).ok_or_else(|| {
            CacheError::InvalidTTL.wrap(format!("for add operation on {key} {ttl:?}"))
        })?;
        match self
            .client
            .add(&Item {
                key: key.to_string(),
                value: value.to_vec(),
                expiration: ttl_seconds,
                ..Item::default()
            })
            .await
        {
            Ok(()) => Ok(()),
            Err(MemcacheError::NotStored) => {
                Err(CacheError::NotStored.wrap(format!("for add operation on {key}")))
            }
            Err(err) => Err(CacheError::Memcache(err)),
        }
    }

    async fn compare_and_swap_item(
        &self,
        key: &str,
        value: &[u8],
        ttl: Duration,
        cas_id: u64,
    ) -> Result<(), CacheError> {
        let ttl_seconds = to_seconds(ttl).ok_or_else(|| {
            CacheError::InvalidTTL.wrap(format!("for compare-and-swap operation on {key} {ttl:?}"))
        })?;
        match self
            .client
            .compare_and_swap(&Item {
                key: key.to_string(),
                value: value.to_vec(),
                expiration: ttl_seconds,
                cas_id,
                ..Item::default()
            })
            .await
        {
            Ok(()) => Ok(()),
            Err(MemcacheError::CASConflict) => {
                Err(CacheError::CASConflict
                    .wrap(format!("for compare-and-swap operation on {key}")))
            }
            Err(err) => Err(CacheError::Memcache(err)),
        }
    }

    fn track_error(&self, op: &str, err: &CacheError, msg: &[&str]) {
        let mut severity = LogLevel::Debug;
        let reason = match err {
            CacheError::Memcache(MemcacheError::ConnectTimeout(_)) => REASON_CONNECT_TIMEOUT,
            CacheError::Memcache(MemcacheError::Io(io_err)) => {
                if io_err.kind() == std::io::ErrorKind::TimedOut {
                    REASON_TIMEOUT
                } else {
                    REASON_NETWORK_ERROR
                }
            }
            _ if err.is_not_stored() => REASON_NOT_STORED,
            _ if err.is_cas_conflict() => REASON_CAS_CONFLICT,
            _ if err.is_memcache(&MemcacheError::CacheMiss) => REASON_CACHE_MISS,
            _ if err.is_invalid_ttl() => REASON_INVALID_TTL,
            _ if err.is_memcache(&MemcacheError::MalformedKey) => REASON_MALFORMED_KEY,
            _ if err.is_memcache_server_error() => REASON_SERVER_ERROR,
            _ if err.is_canceled() => REASON_CANCELED,
            _ => {
                severity = LogLevel::Warn;
                REASON_OTHER
            }
        };
        if let Ok(metric) = self
            .metrics
            .failures
            .get_metric_with_label_values(&[op, reason])
        {
            metric.inc();
        }
        if let Some(logger) = &self.logger {
            let err_string = err.to_string();
            let mut kvs: Vec<(&str, &str)> = Vec::new();
            for pair in msg.chunks(2) {
                if let [k, v] = pair {
                    kvs.push((k, v));
                }
            }
            kvs.push(("err", &err_string));
            logger.log(severity, &kvs);
        }
    }
}

#[async_trait]
impl Cache for MemcachedClient {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> HashMap<String, Vec<u8>> {
        let (hits, err) = self.get_multi_with_error(ctx, keys, opts).await;
        if let Some(err) = err {
            if err.is_canceled() {
                return HashMap::new();
            }
            let first_key = keys.first().map(String::as_str).unwrap_or("");
            let num_keys = keys.len().to_string();
            if let Some(logger) = &self.logger {
                logger.log(
                    LogLevel::Warn,
                    &[
                        ("msg", "failed to fetch items from memcached"),
                        ("numKeys", &num_keys),
                        ("firstKey", first_key),
                        ("err", &err.to_string()),
                    ],
                );
            }
        }
        hits
    }

    async fn get_multi_with_error(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>) {
        self.get_multi_values_inner(ctx, keys, opts).await
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.set_async_value(key, value, ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        for (key, value) in data {
            self.set_async_value(key, value, ttl);
        }
    }

    async fn set(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.core
            .store_operation(ctx, key, &value, ttl, OP_SET, StoreOperationKind::Set)
            .await
    }

    async fn add(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.core
            .store_operation(ctx, key, &value, ttl, OP_ADD, StoreOperationKind::Add)
            .await
    }

    async fn delete(&self, ctx: &CacheContext, key: &str) -> Result<(), CacheError> {
        let start = Instant::now();
        if let Ok(metric) = self
            .metrics
            .operations
            .get_metric_with_label_values(&[OP_DELETE])
        {
            metric.inc();
        }
        let result = match ctx.err() {
            Some(err) => Err(err),
            None => self.client.delete(key).await.map_err(CacheError::Memcache),
        };
        match &result {
            Ok(()) => {
                if let Ok(metric) = self
                    .metrics
                    .duration
                    .get_metric_with_label_values(&[OP_DELETE])
                {
                    metric.observe(start.elapsed().as_secs_f64());
                }
            }
            Err(err) => self.track_error(
                OP_DELETE,
                err,
                &["msg", "failed to delete cache item", "key", key],
            ),
        }
        result
    }

    fn stop(&self) {
        self.stop_client();
    }

    fn name(&self) -> String {
        self.name.clone()
    }
}

/// Go `toSeconds`.
pub fn to_seconds(ttl: Duration) -> std::option::Option<i32> {
    if ttl > MAX_TTL {
        return None;
    }
    let secs = ttl.as_secs() as i64 as i32;
    if !ttl.is_zero() && secs <= 0 {
        return None;
    }
    Some(secs)
}

fn to_memcache_options(opts: &[Option]) -> Vec<MemcacheOption> {
    if opts.is_empty() {
        return Vec::new();
    }
    let base: Options = apply_options(opts);
    let mut out = Vec::new();
    if let Some(alloc) = base.alloc {
        out.push(memcache::with_allocator(alloc));
    }
    out
}

/// Go `doWithBatch`.
pub async fn do_with_batch<F, Fut>(
    total_size: usize,
    batch_size: usize,
    gate: std::option::Option<Arc<GetMultiGate>>,
    f: F,
) -> Result<(), CacheError>
where
    F: Fn(usize, usize) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), CacheError>> + Send + 'static,
{
    if total_size == 0 {
        return Ok(());
    }
    if batch_size == 0 {
        return f(0, total_size).await;
    }
    let f = Arc::new(f);
    let mut handles = Vec::new();
    for start in (0..total_size).step_by(batch_size) {
        let end = (start + batch_size).min(total_size);
        let gate = gate.clone();
        let f = Arc::clone(&f);
        handles.push(tokio::spawn(async move {
            let _gate_guard = match gate.as_deref() {
                Some(gate) => match gate.start(&CacheContext::background()).await {
                    Ok(guard) => Some(guard),
                    Err(_) => return Ok(()),
                },
                None => None,
            };
            f(start, end).await
        }));
    }
    let mut result = Ok(());
    for handle in handles {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => result = Err(err),
            Err(err) => {
                result = Err(CacheError::Other(format!("batch task failed: {err}")));
            }
        }
    }
    result
}

/// Go `gate.New(reg, maxConcurrent)` subset used by the memcached client.
pub struct GetMultiGate {
    _max: prometheus::Gauge,
    inflight: prometheus::Gauge,
    duration: prometheus::HistogramVec,
    permits: Arc<tokio::sync::Semaphore>,
}

impl GetMultiGate {
    pub fn new(max_concurrent: usize, registry: &MetricsRegistry) -> Result<Self, CacheError> {
        let max = registry
            .register_gauge(
                "gate_queries_concurrent_max",
                "Number of maximum concurrent queries allowed.",
            )
            .map_err(|e| CacheError::Other(e.to_string()))?;
        let inflight = registry
            .register_gauge(
                "gate_queries_in_flight",
                "Number of queries that are currently in flight.",
            )
            .map_err(|e| CacheError::Other(e.to_string()))?;
        let duration = registry
            .register_histogram_vec(
                "gate_duration_seconds",
                "How many seconds it took for queries to wait at the gate.",
                &[
                    0.01, 0.1, 0.3, 0.6, 1.0, 3.0, 6.0, 9.0, 20.0, 30.0, 60.0, 90.0, 120.0, 240.0,
                    360.0, 720.0,
                ],
                &["outcome"],
            )
            .map_err(|e| CacheError::Other(e.to_string()))?;
        max.set(max_concurrent as f64);
        Ok(Self {
            _max: max,
            inflight,
            duration,
            permits: Arc::new(tokio::sync::Semaphore::new(max_concurrent)),
        })
    }

    pub async fn start(&self, ctx: &CacheContext) -> Result<GetMultiGateGuard, CacheError> {
        let start = Instant::now();
        let permit = match ctx.err() {
            Some(err) => Err(err),
            None => self
                .permits
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| CacheError::Other("gate semaphore closed".to_string())),
        };
        let outcome = match &permit {
            Ok(_) => "permitted",
            Err(CacheError::Canceled) => "rejected_canceled",
            Err(CacheError::DeadlineExceeded) => "rejected_deadline_exceeded",
            Err(_) => "rejected_other",
        };
        if let Ok(metric) = self.duration.get_metric_with_label_values(&[outcome]) {
            metric.observe(start.elapsed().as_secs_f64());
        }
        match permit {
            Ok(permit) => {
                self.inflight.inc();
                Ok(GetMultiGateGuard {
                    inflight: self.inflight.clone(),
                    _permit: permit,
                })
            }
            Err(err) => Err(err),
        }
    }
}

/// Holds one gate slot; dropping it (including on future cancellation) releases the slot.
pub struct GetMultiGateGuard {
    inflight: prometheus::Gauge,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for GetMultiGateGuard {
    fn drop(&mut self) {
        self.inflight.dec();
    }
}

#[allow(dead_code)]
fn _assert_connect_timeout(_: ConnectTimeoutError) {}

#[allow(dead_code)]
fn _assert_default_timeout() -> Duration {
    DEFAULT_TIMEOUT
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn configured_client_starts_with_a_literal_address() {
        let config = MemcachedClientConfig {
            addresses: "127.0.0.1:11211".into(),
            ..Default::default()
        };
        let client = MemcachedClient::new_with_config(None, "index-cache", config).unwrap();
        assert_eq!(
            client.selector.pick_server("key").unwrap().as_string(),
            "127.0.0.1:11211"
        );
        client.stop_client();
    }

    async fn spawn_fake_memcached() -> String {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let (sock, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let (rd, mut wr) = sock.into_split();
                    let mut rd = BufReader::new(rd);
                    let mut line = String::new();
                    loop {
                        line.clear();
                        if rd.read_line(&mut line).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let mut out = String::new();
                        for key in line.trim_end().split(' ').skip(1) {
                            if !key.starts_with("miss") {
                                let value = format!("v-{key}");
                                out.push_str(&format!(
                                    "VALUE {key} 0 {}\r\n{value}\r\n",
                                    value.len()
                                ));
                            }
                        }
                        out.push_str("END\r\n");
                        if wr.write_all(out.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn gate_slot_is_released_when_a_pending_read_is_dropped() {
        let gate = GetMultiGate::new(1, &MetricsRegistry::new(Registry::new())).unwrap();
        let ctx = CacheContext::background();
        let guard = gate.start(&ctx).await.unwrap();
        assert_eq!(gate.inflight.get(), 1.0);
        let pending = async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        };
        let timed_out = tokio::time::timeout(Duration::from_millis(20), pending).await;
        assert!(timed_out.is_err());
        assert_eq!(gate.inflight.get(), 0.0);
        let second = tokio::time::timeout(Duration::from_millis(500), gate.start(&ctx)).await;
        assert!(second
            .expect("slot must be free after the dropped read")
            .is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn single_server_get_multi_fast_path() {
        let addr = spawn_fake_memcached().await;
        let config = MemcachedClientConfig {
            addresses: addr,
            max_get_multi_batch_size: 2,
            ..Default::default()
        };
        let client = MemcachedClient::new_with_config(None, "fast-path", config).unwrap();
        assert!(client.selector.single_server().is_some());
        let ctx = CacheContext::background();

        let keys: Vec<String> = ["a", "b", "miss1", "c", "d", "miss2", "e"]
            .iter()
            .map(|k| k.to_string())
            .collect();
        let (batches, err) = client.get_multi_batched(&ctx, &keys, &[]).await.unwrap();
        assert!(err.is_none());
        let mut hits: HashMap<String, Vec<u8>> = HashMap::new();
        for batch in batches {
            for (k, item) in batch {
                hits.insert(k, item.value.clone());
            }
        }
        assert_eq!(hits.len(), 5);
        assert_eq!(hits["c"], b"v-c");
        assert!(!hits.contains_key("miss1"));

        let touched = client
            .metrics
            .servers_touched
            .get_metric_with_label_values(&[OP_GET_MULTI])
            .unwrap();
        assert_eq!(touched.get_sample_count(), 1);
        assert_eq!(touched.get_sample_sum(), 1.0);

        let (items, err) = client
            .get_multi_single(&ctx, &keys[..2], &[])
            .await
            .map_or_else(|e| (HashMap::new(), Some(e)), |i| (i, None));
        assert!(err.is_none());
        assert_eq!(items.len(), 2);

        let bad = vec!["bad key".to_string()];
        let err = client.get_multi_single(&ctx, &bad, &[]).await.unwrap_err();
        assert!(matches!(err, MemcacheError::MalformedKey));

        let empty = client.get_multi_single(&ctx, &[], &[]).await.unwrap();
        assert!(empty.is_empty());
        client.stop_client();
    }
}

#[cfg(test)]
#[path = "memcached_client_scratch_tests.rs"]
mod memcached_client_scratch_tests;

#[cfg(test)]
mod distinct_value_bytes_tests {
    use super::distinct_value_bytes;

    #[test]
    fn counts_each_key_once_with_the_last_value() {
        let items = vec![
            ("a".to_string(), vec![0u8; 3]),
            ("b".to_string(), vec![0u8; 5]),
            ("a".to_string(), vec![0u8; 3]),
        ];
        assert_eq!(8, distinct_value_bytes(&items));
        let items = vec![
            ("a".to_string(), vec![0u8; 3]),
            ("a".to_string(), vec![0u8; 4]),
        ];
        assert_eq!(4, distinct_value_bytes(&items));
        let distinct = vec![
            ("a".to_string(), vec![0u8; 3]),
            ("b".to_string(), vec![0u8; 5]),
        ];
        assert_eq!(8, distinct_value_bytes(&distinct));
        assert_eq!(0, distinct_value_bytes(&[]));
    }
}
