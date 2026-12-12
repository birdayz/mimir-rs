//! Ported tests for dskit/cache/cache_test.go.

use mimir_cache::{BackendConfig, CacheError, BACKEND_MEMCACHED};

mod support;
use support::memcached_client_config_default_values;

// Upstream: github.com/grafana/dskit/cache/cache_test.go::TestBackendConfig_Validate
#[test]
fn test_backend_config_validate() {
    let mut cfg = BackendConfig::default();
    let runtime = mimir_cache::MemcachedClientConfig {
        addresses: "".to_string(),
        ..mimir_cache::MemcachedClientConfig::default()
    };
    cfg.memcached = runtime;
    assert_eq!(Ok(()), cfg.validate());

    let cfg = BackendConfig {
        backend: "invalid".to_string(),
        ..BackendConfig::default()
    };
    assert!(cfg.validate().is_err());

    let mut cfg = BackendConfig::default();
    let mut mem = mimir_config::MemcachedClientConfig::default();
    memcached_client_config_default_values(&mut mem);
    mem.addresses = "localhost:11211".to_string();
    mem.max_async_concurrency = 1;
    cfg.backend = BACKEND_MEMCACHED.to_string();
    cfg.memcached = mimir_cache::MemcachedClientConfig::from_mimir_config(&mem);
    assert_eq!(Ok(()), cfg.validate());

    let mut mem = mimir_config::MemcachedClientConfig::default();
    memcached_client_config_default_values(&mut mem);
    mem.addresses = "".to_string();
    cfg.backend = BACKEND_MEMCACHED.to_string();
    cfg.memcached = mimir_cache::MemcachedClientConfig::from_mimir_config(&mem);
    assert_eq!(Err(CacheError::NoMemcachedAddresses), cfg.validate());
}
