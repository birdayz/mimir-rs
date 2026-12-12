//! Version-prefixed cache wrapper.
//!
//! Ported from github.com/grafana/dskit/cache/versioned.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_common::logging::Logger;

use crate::cache::{log_get_multi_error, Cache, CacheContext, CacheError, Option};

/// Go `Versioned`.
pub struct Versioned {
    cache: Arc<dyn Cache>,
    logger: std::option::Option<Arc<dyn Logger>>,
    version_prefix: String,
}

impl Versioned {
    pub fn new(
        cache: Arc<dyn Cache>,
        version: u64,
        logger: std::option::Option<Arc<dyn Logger>>,
    ) -> Self {
        Self {
            cache,
            logger,
            version_prefix: format!("{version}@"),
        }
    }

    pub fn add_version(&self, key: &str) -> String {
        format!("{}{}", self.version_prefix, key)
    }

    pub fn remove_version(&self, key: &str) -> String {
        key.strip_prefix(&self.version_prefix)
            .unwrap_or(key)
            .to_string()
    }
}

#[async_trait]
impl Cache for Versioned {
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
        let versioned_keys: Vec<String> = keys.iter().map(|k| self.add_version(k)).collect();
        let (versioned_res, err) = self
            .cache
            .get_multi_with_error(ctx, &versioned_keys, opts)
            .await;
        let mut res = HashMap::with_capacity(versioned_res.len());
        for (key, value) in versioned_res {
            res.insert(self.remove_version(&key), value);
        }
        (res, err)
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.cache.set_async(self.add_version(&key), value, ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        let versioned = data
            .into_iter()
            .map(|(key, value)| (self.add_version(&key), value))
            .collect();
        self.cache.set_multi_async(versioned, ttl);
    }

    async fn set(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.cache
            .set(ctx, &self.add_version(key), value, ttl)
            .await
    }

    async fn add(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.cache
            .add(ctx, &self.add_version(key), value, ttl)
            .await
    }

    async fn delete(&self, ctx: &CacheContext, key: &str) -> Result<(), CacheError> {
        self.cache.delete(ctx, &self.add_version(key)).await
    }

    fn stop(&self) {
        self.cache.stop();
    }

    fn name(&self) -> String {
        self.cache.name()
    }
}
