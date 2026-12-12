//! Spanless tracing cache wrapper.
//!
//! Ported from github.com/grafana/dskit/cache/tracing.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_common::logging::{LogLevel, Logger};

use crate::cache::{log_get_multi_error, Cache, CacheContext, CacheError, Option};

/// Equivalent of `spanlogger.TenantResolver`. Returns the tenant ID for
/// the current request, if any.
pub trait TenantResolver: Send + Sync {
    fn tenant_id(&self) -> std::option::Option<String>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct NoopTenantResolver;

impl TenantResolver for NoopTenantResolver {
    fn tenant_id(&self) -> std::option::Option<String> {
        None
    }
}

/// Go `SpanlessTracingCache`.
pub struct SpanlessTracingCache {
    next: Arc<dyn Cache>,
    resolver: Arc<dyn TenantResolver>,
    logger: std::option::Option<Arc<dyn Logger>>,
}

impl SpanlessTracingCache {
    pub fn new(
        cache: Arc<dyn Cache>,
        logger: std::option::Option<Arc<dyn Logger>>,
        resolver: Arc<dyn TenantResolver>,
    ) -> Self {
        Self {
            next: cache,
            resolver,
            logger,
        }
    }
}

#[async_trait]
impl Cache for SpanlessTracingCache {
    async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> HashMap<String, Vec<u8>> {
        let (result, err) = self.get_multi_with_error(ctx, keys, opts).await;
        if let Some(err) = err {
            log_get_multi_error(&self.logger, &err);
        }
        result
    }

    async fn get_multi_with_error(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[Option],
    ) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>) {
        let (map, err) = self.next.get_multi_with_error(ctx, keys, opts).await;
        let bytes: usize = map.values().map(|v| v.len()).sum();
        if let Some(logger) = &self.logger {
            let tenant = self.resolver.tenant_id().unwrap_or_default();
            let mut kvs = vec![
                ("msg", "cache_fetch".to_string()),
                ("name", self.next.name()),
                ("requested keys", keys.len().to_string()),
                ("returned keys", map.len().to_string()),
                ("returned bytes", bytes.to_string()),
            ];
            if !tenant.is_empty() {
                kvs.push(("tenant", tenant));
            }
            let rendered: Vec<(&str, &str)> = kvs.iter().map(|(k, v)| (*k, v.as_str())).collect();
            logger.log(LogLevel::Debug, &rendered);
        }
        (map, err)
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.next.set_async(key, value, ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        self.next.set_multi_async(data, ttl);
    }

    async fn set(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.next.set(ctx, key, value, ttl).await
    }

    async fn add(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.next.add(ctx, key, value, ttl).await
    }

    async fn delete(&self, ctx: &CacheContext, key: &str) -> Result<(), CacheError> {
        self.next.delete(ctx, key).await
    }

    fn stop(&self) {
        self.next.stop();
    }

    fn name(&self) -> String {
        self.next.name()
    }
}
