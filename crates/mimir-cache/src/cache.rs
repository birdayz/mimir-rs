//! Cache abstraction, backend configuration, and factory.
//!
//! Ported from github.com/grafana/dskit/cache/cache.go.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_common::logging::{LogLevel, Logger};
use prometheus::Registry;
use thiserror::Error;

use crate::memcached_client::{AddressProvider, MemcachedClientConfig};

/// Go `cache.BackendMemcached`.
pub const BACKEND_MEMCACHED: &str = "memcached";

/// Errors returned by cache operations. Sentinel values mirror
/// `ErrNotStored`, `ErrInvalidTTL`, `ErrCASConflict`, and `ErrItemTooLarge`
/// from cache.go; wrappers preserve `%w` semantics via [`CacheError::is`].
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum CacheError {
    #[error("item not stored")]
    NotStored,
    #[error("invalid TTL")]
    InvalidTTL,
    #[error("compare-and-swap conflict")]
    CASConflict,
    #[error("item too large")]
    ItemTooLarge,
    #[error("no memcached addresses provided")]
    NoMemcachedAddresses,
    #[error("max async concurrency must be positive")]
    MaxAsyncConcurrencyNotPositive,
    #[error("address lookup period must be greater than 0")]
    AddressLookupPeriodNotPositive,
    #[error("free list shards must be greater than 0")]
    FreeListShardsNotPositive,
    #[error("unsupported cache backend: {0}")]
    UnsupportedBackend(String),
    #[error("unsupported cache type for cache {cache}: {backend}")]
    UnsupportedCacheType { cache: String, backend: String },
    #[error("unsupported compression")]
    UnsupportedCompression,
    #[error("context canceled")]
    Canceled,
    #[error("context deadline exceeded")]
    DeadlineExceeded,
    #[error("TLS configuration: {0}")]
    Tls(String),
    #[error("no memcached server addresses were resolved")]
    NoResolvedAddresses,
    #[error("{0}")]
    Memcache(#[from] crate::memcache::MemcacheError),
    #[error("{inner}: {context}")]
    Wrapped {
        inner: Box<CacheError>,
        context: String,
    },
    #[error("{}", .errors.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n"))]
    Joined { errors: Vec<CacheError> },
    #[error("{0}")]
    Other(String),
}

impl CacheError {
    /// Go-style `errors.Is` against a sentinel (or any other) cache error.
    pub fn is(&self, target: &CacheError) -> bool {
        match self {
            CacheError::Wrapped { inner, .. } => inner.is(target),
            CacheError::Joined { errors } => errors.iter().any(|e| e.is(target)),
            _ => self == target,
        }
    }

    /// Adds `%w`-style context around an existing error.
    pub fn wrap(self, context: impl Into<String>) -> Self {
        CacheError::Wrapped {
            inner: Box::new(self),
            context: context.into(),
        }
    }

    /// Go `errors.Join`: `None` when every input is nil, a single error when
    /// only one is non-nil, otherwise a newline-joined error.
    pub fn join(
        errors: impl IntoIterator<Item = std::option::Option<CacheError>>,
    ) -> std::option::Option<CacheError> {
        let errors: Vec<CacheError> = errors.into_iter().flatten().collect();
        match errors.len() {
            0 => None,
            1 => errors.into_iter().next(),
            _ => Some(CacheError::Joined { errors }),
        }
    }

    pub fn is_not_stored(&self) -> bool {
        self.is(&CacheError::NotStored)
    }

    pub fn is_invalid_ttl(&self) -> bool {
        self.is(&CacheError::InvalidTTL)
    }

    pub fn is_cas_conflict(&self) -> bool {
        self.is(&CacheError::CASConflict)
    }

    pub fn is_item_too_large(&self) -> bool {
        self.is(&CacheError::ItemTooLarge)
    }

    pub fn is_canceled(&self) -> bool {
        self.is(&CacheError::Canceled)
    }

    pub fn is_memcache_server_error(&self) -> bool {
        match self {
            CacheError::Memcache(crate::memcache::MemcacheError::ServerError(_)) => true,
            CacheError::Wrapped { inner, .. } => inner.is_memcache_server_error(),
            CacheError::Joined { errors } => {
                errors.iter().any(CacheError::is_memcache_server_error)
            }
            _ => false,
        }
    }

    pub fn is_memcache_error(&self, target: &crate::memcache::MemcacheError) -> bool {
        self.is_memcache(target)
    }

    pub fn is_memcache(&self, target: &crate::memcache::MemcacheError) -> bool {
        match self {
            CacheError::Memcache(e) => e.is(target),
            CacheError::Wrapped { inner, .. } => inner.is_memcache(target),
            CacheError::Joined { errors } => errors.iter().any(|e| e.is_memcache(target)),
            _ => false,
        }
    }
}

/// Sentinel aliases matching the Go exported names.
#[allow(non_upper_case_globals)]
#[allow(non_snake_case)]
pub const ErrNotStored: CacheError = CacheError::NotStored;
#[allow(non_upper_case_globals)]
pub const ErrInvalidTTL: CacheError = CacheError::InvalidTTL;
#[allow(non_upper_case_globals)]
pub const ErrCASConflict: CacheError = CacheError::CASConflict;
#[allow(non_upper_case_globals)]
pub const ErrItemTooLarge: CacheError = CacheError::ItemTooLarge;

/// Go `cache.Allocator`.
pub trait Allocator: Send + Sync {
    /// Returns a byte slice with at least `sz` capacity (length is set to
    /// `sz` by the caller).
    fn get(&self, sz: usize) -> Vec<u8>;

    /// Returns a buffer to the allocator. The client calls this only on error
    /// paths where allocated values are not returned to the caller.
    fn put(&self, b: Vec<u8>);
}

/// Default allocator matching gomemcache's `defaultAllocator`.
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultAllocator;

impl Allocator for DefaultAllocator {
    fn get(&self, sz: usize) -> Vec<u8> {
        vec![0; sz]
    }

    fn put(&self, _b: Vec<u8>) {}
}

/// Go `cache.Options`.
#[derive(Clone, Default)]
pub struct Options {
    pub alloc: std::option::Option<Arc<dyn Allocator>>,
}

/// Go `cache.Option`.
#[derive(Clone)]
pub struct Option(Arc<dyn Fn(&mut Options) + Send + Sync>);

impl Option {
    pub fn apply(&self, opts: &mut Options) {
        (self.0)(opts)
    }
}

/// Go `cache.WithAllocator`.
#[allow(non_snake_case)]
pub fn WithAllocator(alloc: Arc<dyn Allocator>) -> Option {
    Option(Arc::new(move |opts| opts.alloc = Some(Arc::clone(&alloc))))
}

pub(crate) fn apply_options(opts: &[Option]) -> Options {
    let mut out = Options::default();
    for opt in opts {
        opt.apply(&mut out);
    }
    out
}

/// Minimal request-scoped cancellation token replacing Go's
/// `context.Context` in the ported API.
#[derive(Clone, Debug, Default)]
pub struct CacheContext {
    inner: Arc<CacheContextInner>,
}

#[derive(Debug, Default)]
struct CacheContextInner {
    cancelled: AtomicBool,
    deadline_exceeded: AtomicBool,
}

/// Handle used to cancel a [`CacheContext`].
#[derive(Clone, Debug)]
pub struct CancelHandle {
    inner: Arc<CacheContextInner>,
}

impl CancelHandle {
    pub fn cancel(&self) {
        self.inner.cancelled.store(true, Ordering::SeqCst);
    }

    pub fn deadline_exceeded(&self) {
        self.inner.deadline_exceeded.store(true, Ordering::SeqCst);
    }
}

impl CacheContext {
    pub fn background() -> Self {
        Self::default()
    }

    pub fn with_cancel() -> (Self, CancelHandle) {
        let ctx = Self::default();
        let handle = CancelHandle {
            inner: Arc::clone(&ctx.inner),
        };
        (ctx, handle)
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

    pub fn is_deadline_exceeded(&self) -> bool {
        self.inner.deadline_exceeded.load(Ordering::SeqCst)
    }

    /// Returns the Go `ctx.Err()` equivalent when the context is done.
    pub fn err(&self) -> std::option::Option<CacheError> {
        if self.is_cancelled() {
            Some(CacheError::Canceled)
        } else if self.is_deadline_exceeded() {
            Some(CacheError::DeadlineExceeded)
        } else {
            None
        }
    }
}

/// High level cache interface matching `cache.Cache`.
#[async_trait]
pub trait Cache: Send + Sync {
    /// Go `GetMulti`. Errors are logged and an empty map is returned.
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> HashMap<String, Vec<u8>>;

    /// Go `GetMultiWithError`. Returns the found entries together with an
    /// optional error: partial results are returned even when the operation
    /// failed for some keys.
    async fn get_multi_with_error(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>);

    /// Go `SetAsync`.
    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration);

    /// Go `SetMultiAsync`.
    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration);

    /// Go `Set`.
    async fn set(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError>;

    /// Go `Add`.
    async fn add(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError>;

    /// Go `Delete`.
    async fn delete(&self, ctx: &CacheContext, key: &str) -> Result<(), CacheError>;

    /// Go `Stop`.
    fn stop(&self);

    /// Go `Name`.
    fn name(&self) -> String;
}

/// Go `cache.BackendConfig`.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BackendConfig {
    pub backend: String,
    pub memcached: MemcachedClientConfig,
}

impl BackendConfig {
    /// Go `BackendConfig.Validate`.
    pub fn validate(&self) -> Result<(), CacheError> {
        if !self.backend.is_empty() && self.backend != BACKEND_MEMCACHED {
            return Err(CacheError::UnsupportedBackend(self.backend.clone()));
        }

        if self.backend == BACKEND_MEMCACHED {
            return self.memcached.validate();
        }
        Ok(())
    }
}

/// Options passed to `create_client` corresponding to dskit's logger and
/// Prometheus registerer arguments.
#[derive(Clone, Default)]
pub struct CreateClientOptions {
    pub logger: std::option::Option<Arc<dyn Logger>>,
    pub registry: std::option::Option<Registry>,
}

/// Go `cache.CreateClient`. Returns `Ok(None)` when no backend is
/// configured.
pub fn create_client(
    cache_name: &str,
    cfg: &BackendConfig,
    opts: CreateClientOptions,
) -> Result<std::option::Option<Arc<dyn Cache>>, CacheError> {
    match cfg.backend.as_str() {
        "" => Ok(None),
        BACKEND_MEMCACHED => {
            let client = crate::memcached_client::create_memcached_client(
                cache_name,
                cfg.memcached.clone(),
                opts.logger,
                opts.registry,
            )?;
            Ok(Some(Arc::new(client)))
        }
        _ => Err(CacheError::UnsupportedCacheType {
            cache: cache_name.to_string(),
            backend: cfg.backend.clone(),
        }),
    }
}

/// Builds the DNS-backed default address provider used by `MemcachedClient`.
pub fn default_address_provider(
    logger: std::option::Option<Arc<dyn Logger>>,
) -> Result<Arc<dyn AddressProvider>, CacheError> {
    crate::memcached_client::DnsAddressProvider::new(logger)
        .map(|p| Arc::new(p) as Arc<dyn AddressProvider>)
}

pub(crate) fn log_warn(logger: &std::option::Option<Arc<dyn Logger>>, msg: &str, err: &CacheError) {
    if let Some(logger) = logger {
        let err = err.to_string();
        logger.log(LogLevel::Warn, &[("msg", msg), ("err", &err)]);
    }
}

pub(crate) fn log_debug(logger: &std::option::Option<Arc<dyn Logger>>, kvs: &[(&str, &str)]) {
    if let Some(logger) = logger {
        logger.log(LogLevel::Debug, kvs);
    }
}

/// True only when `log_debug` would emit. Callers use this to avoid building
/// expensive log arguments on dropped hot-path operations.
#[inline]
pub(crate) fn debug_enabled(logger: &std::option::Option<Arc<dyn Logger>>) -> bool {
    logger
        .as_ref()
        .is_some_and(|logger| logger.is_enabled(LogLevel::Debug))
}

pub(crate) fn log_error(logger: &std::option::Option<Arc<dyn Logger>>, kvs: &[(&str, &str)]) {
    if let Some(logger) = logger {
        logger.log(LogLevel::Error, kvs);
    }
}

/// Helper used by wrappers to log errors and return the map unchanged.
pub(crate) fn log_get_multi_error(logger: &std::option::Option<Arc<dyn Logger>>, err: &CacheError) {
    log_warn(logger, "failed to get items from cache", err);
}
