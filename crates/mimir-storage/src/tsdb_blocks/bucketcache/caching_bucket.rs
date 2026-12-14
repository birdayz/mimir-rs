//! Caching bucket for object storage operations.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/tsdb/bucketcache/caching_bucket.go
//! - github.com/grafana/mimir/pkg/storage/tsdb/bucketcache/caching_bucket_config.go

use std::collections::HashMap;
use std::time::{Duration, Instant};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use prometheus::{CounterVec, Opts, Registry};
use serde::{Deserialize, Serialize};

use crate::bucket::{BucketClient, BucketError, ObjectAttributes, ObjectUploadOptions, ObjectVersion};
use crate::tsdb_blocks::bucketcache::blake2b;
use crate::tsdb_blocks::bucketcache::cache::{CacheError, CacheHandle};
use crate::tsdb_blocks::bucketcache::caching_bucket_config::{
    AttributesConfig, CachingBucketConfig, ExistsConfig, GetRangeConfig,
};

/// Result of a ranged read: either one contiguous buffer or the cached subrange slices.
#[derive(Debug, Clone)]
pub enum BucketRangeData {
    Contiguous(Bytes),
    Subranges {
        start_offset: u64,
        length: u64,
        base_offset: u64,
        subrange_size: u64,
        slices: Vec<Vec<u8>>,
    },
}

impl Drop for BucketRangeData {
    fn drop(&mut self) {
        if let Self::Subranges { slices, .. } = self {
            for slice in slices.drain(..) {
                mimir_cache::memcache::recycle_subrange_buf(slice);
            }
        }
    }
}

impl BucketRangeData {
    pub fn into_bytes(mut self) -> Result<Bytes, BucketError> {
        match &mut self {
            BucketRangeData::Contiguous(b) => Ok(std::mem::take(b)),
            BucketRangeData::Subranges {
                start_offset,
                length,
                base_offset,
                subrange_size,
                slices,
            } => {
                let (base_offset, subrange_size) = (*base_offset, *subrange_size);
                let length = *length;
                let mut result = Vec::with_capacity(length as usize);
                let mut read_offset = *start_offset;
                let mut remaining = length;
                while remaining > 0 {
                    let idx = ((read_offset - base_offset) / subrange_size) as usize;
                    let current_subrange_offset = base_offset + (idx as u64) * subrange_size;
                    let subrange = slices.get(idx).ok_or_else(|| {
                        BucketError::Config(format!(
                            "subrange for offset {current_subrange_offset} not found"
                        ))
                    })?;
                    let offset_in_subrange = (read_offset - current_subrange_offset) as usize;
                    if offset_in_subrange >= subrange.len() {
                        return Err(BucketError::Config(format!(
                            "no more data left in subrange at position {current_subrange_offset}, subrange length {}, reading position {read_offset}",
                            subrange.len()
                        )));
                    }
                    let to_copy = (subrange.len() - offset_in_subrange).min(remaining as usize);
                    result.extend_from_slice(&subrange[offset_in_subrange..offset_in_subrange + to_copy]);
                    read_offset += to_copy as u64;
                    remaining -= to_copy as u64;
                }
                Ok(Bytes::from(result))
            }
        }
    }
}

pub const ORIGIN_CACHE: &str = "cache";
pub const ORIGIN_BUCKET: &str = "bucket";

pub const OP_ITER: &str = "iter";
pub const OP_GET: &str = "get";
pub const OP_GET_RANGE: &str = "get_range";
pub const OP_EXISTS: &str = "exists";
pub const OP_ATTRIBUTES: &str = "attributes";

pub const INVALIDATION_LOCK_TTL: Duration = Duration::from_secs(15);
const INVALIDATION_MAX_RETRIES: usize = 3;

/// Rust replacement for the Go context skip-cache switches.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheOptions {
    pub skip_cache_lookup: bool,
    pub skip_cache_store: bool,
}

impl CacheOptions {
    pub const fn none() -> Self {
        Self {
            skip_cache_lookup: false,
            skip_cache_store: false,
        }
    }

    pub const fn skip_lookup() -> Self {
        Self {
            skip_cache_lookup: true,
            skip_cache_store: false,
        }
    }

    pub const fn skip_store() -> Self {
        Self {
            skip_cache_lookup: false,
            skip_cache_store: true,
        }
    }

    pub const fn skip_all() -> Self {
        Self {
            skip_cache_lookup: true,
            skip_cache_store: true,
        }
    }
}

/// Iter options used in cache keys (objstore.IterOption).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IterOptions {
    pub recursive: bool,
}

impl IterOptions {
    pub const fn recursive() -> Self {
        Self { recursive: true }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ByteRange {
    pub start: i64,
    pub end: i64,
}

pub fn merge_ranges(mut input: Vec<ByteRange>, limit: i64) -> Vec<ByteRange> {
    if input.is_empty() {
        return input;
    }
    let mut last = 0;
    for ix in 1..input.len() {
        if input[ix].start - input[last].end <= limit {
            input[last].end = input[ix].end;
        } else {
            last += 1;
            input[last] = input[ix].clone();
        }
    }
    input.truncate(last + 1);
    input
}

/// Cache key builder for bucket operation results.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheKeyBuilder {
    bucket_id: String,
    name: String,
}

pub fn maybe_hash_name(name: &str) -> String {
    // base64.RawURLEncoding.EncodedLen(blake2b.Size256) == 43.
    if name.len() <= 43 {
        return name.to_string();
    }
    URL_SAFE_NO_PAD.encode(blake2b::sum256(name.as_bytes()))
}

pub fn compose_caching_key(op: &str, bucket_id: &str, values: &[&str]) -> String {
    let mut key = String::new();
    if !bucket_id.is_empty() {
        key.push_str(bucket_id);
        key.push(':');
    }
    key.push_str(op);
    for value in values {
        key.push(':');
        key.push_str(value);
    }
    key
}

pub fn new_cache_key_builder(bucket_id: &str, name: &str) -> CacheKeyBuilder {
    CacheKeyBuilder {
        bucket_id: bucket_id.to_string(),
        name: maybe_hash_name(name),
    }
}

impl CacheKeyBuilder {
    pub fn attributes(&self) -> String {
        compose_caching_key("attrs", &self.bucket_id, &[&self.name])
    }

    pub fn attributes_lock(&self) -> String {
        compose_caching_key("attrs", &self.bucket_id, &[&self.name, "lock"])
    }

    pub fn object_subrange(&self, start: i64, end: i64) -> String {
        let start = start.to_string();
        let end = end.to_string();
        compose_caching_key("subrange", &self.bucket_id, &[&self.name, &start, &end])
    }

    pub fn iter(&self, options: IterOptions) -> String {
        if options.recursive {
            compose_caching_key("iter", &self.bucket_id, &[&self.name, "recursive"])
        } else {
            compose_caching_key("iter", &self.bucket_id, &[&self.name])
        }
    }

    pub fn exists(&self) -> String {
        compose_caching_key("exists", &self.bucket_id, &[&self.name])
    }

    pub fn exists_lock(&self) -> String {
        compose_caching_key("exists", &self.bucket_id, &[&self.name, "lock"])
    }

    pub fn content(&self) -> String {
        compose_caching_key("content", &self.bucket_id, &[&self.name])
    }

    pub fn content_lock(&self) -> String {
        compose_caching_key("content", &self.bucket_id, &[&self.name, "lock"])
    }
}

pub fn content_key(bucket_id: &str, name: &str) -> String {
    new_cache_key_builder(bucket_id, name).content()
}

/// Compatibility alias matching the Go exported ContentKey helper.
#[allow(non_snake_case)]
pub fn ContentKey(bucket_id: &str, name: &str) -> String {
    content_key(bucket_id, name)
}

#[derive(Clone, Debug)]
struct CacheMetrics {
    requested_get_range_bytes: CounterVec,
    fetched_get_range_bytes: CounterVec,
    refetched_get_range_bytes: CounterVec,
    operation_requests: CounterVec,
    operation_hits: CounterVec,
}

fn counter(
    registry: &Registry,
    name: &str,
    help: &str,
    bucket: &str,
    labels: &[&str],
) -> Result<CounterVec, prometheus::Error> {
    let mut const_labels = HashMap::new();
    const_labels.insert("bucket".to_string(), bucket.to_string());
    let counter = CounterVec::new(Opts::new(name, help).const_labels(const_labels), labels)?;
    registry.register(Box::new(counter.clone()))?;
    Ok(counter)
}

/// CachingBucket wraps BucketClient and caches configured operations in RemoteCache.
#[derive(Clone)]
pub struct CachingBucket {
    bucket: BucketClient,
    bucket_id: String,
    key_prefix: String,
    cfg: CachingBucketConfig,
    metrics: CacheMetrics,
}

impl CachingBucket {
    pub fn new(
        bucket_id: &str,
        bucket_name: &str,
        bucket: BucketClient,
        cfg: CachingBucketConfig,
        registry: &Registry,
    ) -> Result<Self, BucketError> {
        let metrics = CacheMetrics {
            requested_get_range_bytes: counter(
                registry,
                "thanos_store_bucket_cache_getrange_requested_bytes_total",
                "Total number of bytes requested via GetRange.",
                bucket_name,
                &["config"],
            )?,
            fetched_get_range_bytes: counter(
                registry,
                "thanos_store_bucket_cache_getrange_fetched_bytes_total",
                "Total number of bytes fetched because of GetRange operation. Data from bucket is then stored to cache.",
                bucket_name,
                &["origin", "config"],
            )?,
            refetched_get_range_bytes: counter(
                registry,
                "thanos_store_bucket_cache_getrange_refetched_bytes_total",
                "Total number of bytes re-fetched from storage because of GetRange operation, despite being in cache already.",
                bucket_name,
                &["origin", "config"],
            )?,
            operation_requests: counter(
                registry,
                "thanos_store_bucket_cache_operation_requests_total",
                "Number of requested operations matching given config which triggered a cache lookup.",
                bucket_name,
                &["operation", "config"],
            )?,
            operation_hits: counter(
                registry,
                "thanos_store_bucket_cache_operation_hits_total",
                "Number of operations served from cache for given config.",
                bucket_name,
                &["operation", "config"],
            )?,
        };

        for (op, names) in cfg.all_config_names() {
            for name in names {
                metrics
                    .operation_requests
                    .with_label_values(&[op, &name])
                    .inc_by(0.0);
                metrics
                    .operation_hits
                    .with_label_values(&[op, &name])
                    .inc_by(0.0);
                if op == OP_GET_RANGE {
                    metrics
                        .requested_get_range_bytes
                        .with_label_values(&[&name])
                        .inc_by(0.0);
                    for origin in [ORIGIN_CACHE, ORIGIN_BUCKET] {
                        metrics
                            .fetched_get_range_bytes
                            .with_label_values(&[origin, &name])
                            .inc_by(0.0);
                    }
                    metrics
                        .refetched_get_range_bytes
                        .with_label_values(&[ORIGIN_CACHE, &name])
                        .inc_by(0.0);
                }
            }
        }

        Ok(Self {
            bucket,
            bucket_id: bucket_id.to_string(),
            key_prefix: String::new(),
            cfg,
            metrics,
        })
    }

    pub fn bucket(&self) -> &BucketClient {
        &self.bucket
    }

    pub fn bucket_id(&self) -> &str {
        &self.bucket_id
    }

    pub fn config(&self) -> &CachingBucketConfig {
        &self.cfg
    }

    pub fn name(&self) -> String {
        format!("caching: {}", self.bucket.name())
    }

    pub fn clone_client(&self) -> BucketClient {
        self.bucket.clone()
    }

    /// Go wraps the caching bucket in the per-tenant prefixed bucket client, so cache keys are
    /// built from the tenant-prefixed object name (`withPrefix`: `prefix + "/" + name`).
    pub fn for_user(&self, user_id: &str) -> Self {
        Self {
            bucket: self.bucket.for_user(user_id),
            key_prefix: self.key_name(user_id),
            ..self.clone()
        }
    }

    fn key_name(&self, name: &str) -> String {
        if self.key_prefix.is_empty() {
            name.to_string()
        } else {
            format!("{}/{name}", self.key_prefix)
        }
    }

    /// Cached iter entries hold full object names like Go's (the prefixed bucket strips the
    /// prefix after reading through the caching bucket).
    fn strip_key_prefix(&self, list: Vec<String>) -> Vec<String> {
        if self.key_prefix.is_empty() {
            return list;
        }
        let prefix = format!("{}/", self.key_prefix);
        list.into_iter()
            .map(|entry| entry.strip_prefix(&prefix).map(str::to_string).unwrap_or(entry))
            .collect()
    }

    pub fn with_expected_not_found(&self) -> Self {
        Self {
            bucket: self.bucket.with_expected_not_found(),
            ..self.clone()
        }
    }

    pub async fn upload(&self, name: &str, data: impl Into<Bytes>) -> Result<(), BucketError> {
        let key_gen = new_cache_key_builder(&self.bucket_id, &self.key_name(name));
        self.invalidation_start(name, &key_gen).await;
        let result = self.bucket.upload(name, data).await;
        if result.is_ok() {
            self.invalidation_finish(name, &key_gen).await;
        }
        result
    }

    pub async fn upload_with_options(
        &self,
        name: &str,
        data: impl Into<Bytes>,
        opts: ObjectUploadOptions,
    ) -> Result<(), BucketError> {
        let key_gen = new_cache_key_builder(&self.bucket_id, &self.key_name(name));
        self.invalidation_start(name, &key_gen).await;
        let result = self.bucket.upload_with_options(name, data, opts).await;
        if result.is_ok() {
            self.invalidation_finish(name, &key_gen).await;
        }
        result
    }

    pub async fn delete(&self, name: &str) -> Result<(), BucketError> {
        let key_gen = new_cache_key_builder(&self.bucket_id, &self.key_name(name));
        self.invalidation_start(name, &key_gen).await;
        let result = self.bucket.delete(name).await;
        if result.is_ok() {
            self.invalidation_finish(name, &key_gen).await;
        }
        result
    }

    pub async fn iter(&self, dir: &str, options: IterOptions) -> Result<Vec<String>, BucketError> {
        self.iter_with_cache_options(dir, options, CacheOptions::none())
            .await
    }

    pub async fn iter_dir(&self, dir: &str) -> Result<Vec<String>, BucketError> {
        self.iter(dir, IterOptions::default()).await
    }

    pub async fn iter_with_cache_options(
        &self,
        dir: &str,
        options: IterOptions,
        cache_options: CacheOptions,
    ) -> Result<Vec<String>, BucketError> {
        let Some((cfg_name, cfg)) = self.cfg.find_iter_config(&self.key_name(dir)) else {
            return self.bucket_iter(dir, options).await;
        };
        let key_gen = new_cache_key_builder(&self.bucket_id, &self.key_name(dir));
        let key = key_gen.iter(options);

        if !cache_options.skip_cache_lookup {
            self.metrics
                .operation_requests
                .with_label_values(&[OP_ITER, cfg_name])
                .inc();
            let hits = cfg.operation.cache.get_multi(std::slice::from_ref(&key));
            if let Some(data) = hits.get(&key) {
                if let Ok(list) = cfg.codec.decode(data) {
                    self.metrics
                        .operation_hits
                        .with_label_values(&[OP_ITER, cfg_name])
                        .inc();
                    return Ok(self.strip_key_prefix(list));
                }
            }
        }

        let iter_time = Instant::now();
        let list = self.bucket_iter(dir, options).await?;
        if let Some(remaining) = cfg.ttl.checked_sub(iter_time.elapsed()) {
            if !remaining.is_zero() && !cache_options.skip_cache_store {
                let full: Vec<String> = list.iter().map(|entry| self.key_name(entry)).collect();
                if let Ok(data) = cfg.codec.encode(&full) {
                    cfg.operation.cache.set_async(key, data, remaining);
                }
            }
        }
        Ok(list)
    }

    async fn bucket_iter(
        &self,
        dir: &str,
        options: IterOptions,
    ) -> Result<Vec<String>, BucketError> {
        if options.recursive {
            self.bucket.list_all(dir).await
        } else {
            self.bucket.iter_dir(dir).await
        }
    }

    pub async fn exists(&self, name: &str) -> Result<bool, BucketError> {
        self.exists_with_cache_options(name, CacheOptions::none())
            .await
    }

    pub async fn exists_with_cache_options(
        &self,
        name: &str,
        cache_options: CacheOptions,
    ) -> Result<bool, BucketError> {
        let Some((cfg_name, cfg)) = self.cfg.find_exist_config(&self.key_name(name)) else {
            return self.bucket.exists(name).await;
        };
        let key_gen = new_cache_key_builder(&self.bucket_id, &self.key_name(name));
        let key = key_gen.exists();
        let lock_key = key_gen.exists_lock();

        if !cache_options.skip_cache_lookup {
            self.metrics
                .operation_requests
                .with_label_values(&[OP_EXISTS, cfg_name])
                .inc();
            let hits = cfg.operation.cache.get_multi(std::slice::from_ref(&key));
            if let Some(value) = hits.get(&key) {
                if let Some(exists) = parse_bool(value) {
                    self.metrics
                        .operation_hits
                        .with_label_values(&[OP_EXISTS, cfg_name])
                        .inc();
                    return Ok(exists);
                }
            }
        }

        let exists_time = Instant::now();
        let exists = self.bucket.exists(name).await?;
        if cache_options.skip_cache_store {
            return Ok(exists);
        }
        let ttl = if exists {
            cfg.exists_ttl
        } else {
            cfg.doesnt_exist_ttl
        };
        store_exists_cache_entry(
            &cfg.operation.cache,
            &key,
            &lock_key,
            exists,
            exists_time,
            ttl,
        )
        .await;
        Ok(exists)
    }

    pub async fn get(&self, name: &str) -> Result<Bytes, BucketError> {
        self.get_with_cache_options(name, CacheOptions::none())
            .await
    }

    pub async fn get_with_cache_options(
        &self,
        name: &str,
        cache_options: CacheOptions,
    ) -> Result<Bytes, BucketError> {
        let Some((cfg_name, cfg)) = self.cfg.find_get_config(&self.key_name(name)) else {
            return self.bucket.download(name).await;
        };
        let key_gen = new_cache_key_builder(&self.bucket_id, &self.key_name(name));
        let content_lock_key = key_gen.content_lock();
        let content_key = key_gen.content();
        let exists_lock_key = key_gen.exists_lock();
        let exists_key = key_gen.exists();

        if !cache_options.skip_cache_lookup {
            self.metrics
                .operation_requests
                .with_label_values(&[OP_GET, cfg_name])
                .inc();
            let hits = cfg
                .exists
                .operation
                .cache
                .get_multi(&[content_key.clone(), exists_key.clone()]);

            if let Some(value) = hits.get(&exists_key) {
                if parse_bool(value) == Some(false) {
                    self.metrics
                        .operation_hits
                        .with_label_values(&[OP_GET, cfg_name])
                        .inc();
                    return Err(BucketError::NotFound(name.to_string()));
                }
            }

            if let Some(content) = hits.get(&content_key) {
                self.metrics
                    .operation_hits
                    .with_label_values(&[OP_GET, cfg_name])
                    .inc();
                return Ok(Bytes::from(content.clone()));
            }
        }

        let get_time = Instant::now();
        let data = match self.bucket.download(name).await {
            Ok(data) => data,
            Err(err) => {
                if err.is_not_found() && !cache_options.skip_cache_store {
                    store_exists_cache_entry(
                        &cfg.exists.operation.cache,
                        &exists_key,
                        &exists_lock_key,
                        false,
                        get_time,
                        cfg.exists.doesnt_exist_ttl,
                    )
                    .await;
                }
                return Err(err);
            }
        };

        if cache_options.skip_cache_store {
            return Ok(data);
        }
        store_exists_cache_entry(
            &cfg.exists.operation.cache,
            &exists_key,
            &exists_lock_key,
            true,
            get_time,
            cfg.exists.exists_ttl,
        )
        .await;

        if data.len() <= cfg.max_cacheable_size {
            if let Some(ttl) = cfg.content_ttl.checked_sub(get_time.elapsed()) {
                if !ttl.is_zero()
                    && cfg
                        .exists
                        .operation
                        .cache
                        .add(content_lock_key, Vec::new(), INVALIDATION_LOCK_TTL)
                        .await
                        .is_ok()
                {
                    cfg.exists
                        .operation
                        .cache
                        .set_async(content_key, data.to_vec(), ttl);
                }
            }
        }
        Ok(data)
    }

    pub async fn get_range(
        &self,
        name: &str,
        offset: i64,
        length: i64,
    ) -> Result<Bytes, BucketError> {
        self.get_range_with_cache_options(name, offset, length, CacheOptions::none())
            .await
    }

    pub async fn get_range_with_cache_options(
        &self,
        name: &str,
        offset: i64,
        length: i64,
        cache_options: CacheOptions,
    ) -> Result<Bytes, BucketError> {
        self.get_range_data_with_cache_options(name, offset, length, cache_options)
            .await?
            .into_bytes()
    }

    pub async fn get_range_data(
        &self,
        name: &str,
        offset: i64,
        length: i64,
    ) -> Result<BucketRangeData, BucketError> {
        self.get_range_data_with_cache_options(name, offset, length, CacheOptions::none())
            .await
    }

    pub async fn get_range_data_with_cache_options(
        &self,
        name: &str,
        offset: i64,
        length: i64,
        cache_options: CacheOptions,
    ) -> Result<BucketRangeData, BucketError> {
        if offset < 0 || length <= 0 {
            return Err(BucketError::InvalidPath(
                name.to_string(),
                if offset < 0 {
                    format!("invalid offset: {offset}")
                } else {
                    format!("invalid length: {length}")
                },
            ));
        }
        if cache_options.skip_cache_lookup && cache_options.skip_cache_store {
            return self
                .bucket
                .get_range(name, offset as u64, length as u64)
                .await
                .map(BucketRangeData::Contiguous);
        }
        let Some((cfg_name, cfg)) = self.cfg.find_get_range_config(&self.key_name(name)) else {
            return self
                .bucket
                .get_range(name, offset as u64, length as u64)
                .await
                .map(BucketRangeData::Contiguous);
        };
        let key_gen = new_cache_key_builder(&self.bucket_id, &self.key_name(name));
        self.cached_get_range_data(name, &key_gen, offset, length, cfg_name, cfg, cache_options)
            .await
    }

    pub async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketError> {
        self.attributes_with_cache_options(name, CacheOptions::none())
            .await
    }

    pub async fn attributes_with_cache_options(
        &self,
        name: &str,
        cache_options: CacheOptions,
    ) -> Result<ObjectAttributes, BucketError> {
        let Some((cfg_name, cfg)) = self.cfg.find_attributes_config(&self.key_name(name)) else {
            return self.bucket.attributes(name).await;
        };
        let key_gen = new_cache_key_builder(&self.bucket_id, &self.key_name(name));
        self.cached_attributes(name, &key_gen, cfg_name, cfg, cache_options)
            .await
    }

    async fn cached_attributes(
        &self,
        name: &str,
        key_gen: &CacheKeyBuilder,
        cfg_name: &str,
        cfg: &AttributesConfig,
        cache_options: CacheOptions,
    ) -> Result<ObjectAttributes, BucketError> {
        let lock_key = key_gen.attributes_lock();
        let key = key_gen.attributes();

        if !cache_options.skip_cache_lookup {
            self.metrics
                .operation_requests
                .with_label_values(&[OP_ATTRIBUTES, cfg_name])
                .inc();
            let hits = cfg.operation.cache.get_multi(std::slice::from_ref(&key));
            if let Some(raw) = hits.get(&key) {
                if let Ok(attrs) = serde_json::from_slice::<CachedAttributes>(raw) {
                    self.metrics
                        .operation_hits
                        .with_label_values(&[OP_ATTRIBUTES, cfg_name])
                        .inc();
                    return Ok(attrs.into());
                }
            }
        }

        let attrs = self.bucket.attributes(name).await?;
        if cache_options.skip_cache_store {
            return Ok(attrs);
        }
        // Go's JSON string format cannot represent arbitrary filesystem checksum bytes.
        let Some(cached) = CachedAttributes::from_attributes(&attrs) else { return Ok(attrs); };
        if let Ok(raw) = serde_json::to_vec(&cached) {
            if cfg
                .operation
                .cache
                .add(lock_key, Vec::new(), INVALIDATION_LOCK_TTL)
                .await
                .is_ok()
            {
                cfg.operation.cache.set_async(key, raw, cfg.ttl);
            }
        }
        Ok(attrs)
    }

    #[allow(clippy::too_many_arguments)]
    async fn cached_get_range_data(
        &self,
        name: &str,
        key_gen: &CacheKeyBuilder,
        offset: i64,
        length: i64,
        cfg_name: &str,
        cfg: &GetRangeConfig,
        cache_options: CacheOptions,
    ) -> Result<BucketRangeData, BucketError> {
        let attrs = self
            .cached_attributes(name, key_gen, cfg_name, &cfg.attributes, cache_options)
            .await
            .map_err(|e| {
                BucketError::Config(format!("failed to get object attributes: {name}: {e}"))
            })?;

        let mut length = length;
        let object_size = attrs.size as i64;
        if offset.saturating_add(length) > object_size {
            length = object_size.saturating_sub(offset);
        }

        let start_range = (offset / cfg.subrange_size) * cfg.subrange_size;
        let mut end_range = ((offset + length) / cfg.subrange_size) * cfg.subrange_size;
        if (offset + length) % cfg.subrange_size > 0 {
            end_range += cfg.subrange_size;
        }

        let mut last_subrange_offset = end_range - cfg.subrange_size;
        let mut last_subrange_length = cfg.subrange_size as usize;
        if end_range > object_size {
            last_subrange_offset = (object_size / cfg.subrange_size) * cfg.subrange_size;
            last_subrange_length = (object_size - last_subrange_offset).max(0) as usize;
        }

        let num_subranges = ((end_range - start_range) / cfg.subrange_size).max(0) as usize;
        let mut keys: Vec<String> = Vec::with_capacity(num_subranges);
        for off in (start_range..end_range).step_by(cfg.subrange_size as usize) {
            if off >= object_size {
                continue;
            }
            let key = key_gen.object_subrange(off, (off + cfg.subrange_size).min(object_size));
            keys.push(key);
        }

        self.metrics
            .requested_get_range_bytes
            .with_label_values(&[cfg_name])
            .inc_by(length.max(0) as f64);

        let mut hits = HashMap::new();
        if !cache_options.skip_cache_lookup {
            let cached = cfg.operation.cache.get_multi(&keys);
            let cached_bytes: usize = cached.values().map(Vec::len).sum();
            self.metrics
                .fetched_get_range_bytes
                .with_label_values(&[ORIGIN_CACHE, cfg_name])
                .inc_by(cached_bytes as f64);
            self.metrics
                .operation_requests
                .with_label_values(&[OP_GET_RANGE, cfg_name])
                .inc();
            if !keys.is_empty() {
                self.metrics
                    .operation_hits
                    .with_label_values(&[OP_GET_RANGE, cfg_name])
                    .inc_by(cached.len() as f64 / keys.len() as f64);
            }
            hits = cached;
        }

        if hits.len() < keys.len() {
            self.fetch_missing_subranges(
                name,
                start_range,
                end_range,
                cfg.subrange_size,
                &keys,
                &mut hits,
                last_subrange_offset,
                last_subrange_length,
                cfg_name,
                cfg,
                cache_options,
            )
            .await?;
        }

        let mut slices: Vec<Vec<u8>> = Vec::with_capacity(keys.len());
        for (i, key) in keys.iter().enumerate() {
            let slice = hits.remove(key).ok_or_else(|| {
                BucketError::Config(format!(
                    "subrange for offset {} not found",
                    start_range + (i as i64) * cfg.subrange_size
                ))
            })?;
            slices.push(slice);
        }
        Ok(BucketRangeData::Subranges {
            start_offset: offset as u64,
            length: length.max(0) as u64,
            base_offset: start_range as u64,
            subrange_size: cfg.subrange_size as u64,
            slices,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_missing_subranges(
        &self,
        name: &str,
        start_range: i64,
        end_range: i64,
        subrange_size: i64,
        keys: &[String],
        hits: &mut HashMap<String, Vec<u8>>,
        last_subrange_offset: i64,
        last_subrange_length: usize,
        cfg_name: &str,
        cfg: &GetRangeConfig,
        cache_options: CacheOptions,
    ) -> Result<(), BucketError> {
        let mut missing = Vec::new();
        for off in (start_range..end_range).step_by(subrange_size as usize) {
            if let Some(key) = keys.get(((off - start_range) / subrange_size) as usize) {
                if !hits.contains_key(key) {
                    missing.push(ByteRange {
                        start: off,
                        end: off + cfg.subrange_size,
                    });
                }
            }
        }
        missing = merge_ranges(missing, 0);
        let mut limit = cfg.subrange_size;
        while cfg.max_sub_requests > 0 && missing.len() as i64 > cfg.max_sub_requests {
            missing = merge_ranges(missing, limit);
            limit = limit.saturating_mul(2);
        }

        for range in missing {
            let data = self
                .bucket
                .get_range(name, range.start as u64, (range.end - range.start) as u64)
                .await
                .map_err(|e| {
                    BucketError::Config(format!(
                        "fetching range [{}, {}]: {e}",
                        range.start, range.end
                    ))
                })?;

            let mut read = 0usize;
            for off in (range.start..range.end).step_by(cfg.subrange_size as usize) {
                let Some(key) = keys.get(((off - start_range) / subrange_size) as usize) else {
                    return Err(BucketError::Config(format!(
                        "fetching range [{}, {}]: caching key for offset {off} not found",
                        range.start, range.end
                    )));
                };
                let expected_len = if off == last_subrange_offset {
                    last_subrange_length
                } else {
                    cfg.subrange_size as usize
                };
                if read + expected_len > data.len() {
                    return Err(BucketError::Config(format!(
                        "fetching range [{}, {}]: unexpected end of data at offset {off}",
                        range.start, range.end
                    )));
                }
                let subrange = data[read..read + expected_len].to_vec();
                read += expected_len;

                if hits.contains_key(key) {
                    self.metrics
                        .refetched_get_range_bytes
                        .with_label_values(&[ORIGIN_CACHE, cfg_name])
                        .inc_by(subrange.len() as f64);
                } else {
                    hits.insert(key.clone(), subrange.clone());
                    self.metrics
                        .fetched_get_range_bytes
                        .with_label_values(&[ORIGIN_BUCKET, cfg_name])
                        .inc_by(subrange.len() as f64);
                    if !cache_options.skip_cache_store {
                        cfg.operation
                            .cache
                            .set_async(key.clone(), subrange, cfg.subrange_ttl);
                    }
                }
            }
        }
        Ok(())
    }

    async fn invalidation_start(&self, name: &str, key_gen: &CacheKeyBuilder) {
        let attr_cfg = self
            .cfg
            .find_attributes_config(&self.key_name(name))
            .map(|(_, config)| config);
        let mut exist_cfg = self.cfg.find_exist_config(&self.key_name(name)).map(|(_, config)| config);
        let get_cfg = self.cfg.find_get_config(&self.key_name(name)).map(|(_, config)| config);
        if exist_cfg.is_none() {
            if let Some(config) = get_cfg {
                exist_cfg = Some(&config.exists);
            }
        }
        if attr_cfg.is_none() && get_cfg.is_none() && exist_cfg.is_none() {
            return;
        }

        let attr_lock = key_gen.attributes_lock();
        let content_lock = key_gen.content_lock();
        let exists_lock = key_gen.exists_lock();
        let _ = run_with_retries(|| async {
            let mut error = None;
            if let Some(config) = attr_cfg {
                if let Err(e) = config
                    .operation
                    .cache
                    .set(attr_lock.clone(), Vec::new(), INVALIDATION_LOCK_TTL)
                    .await
                {
                    error = Some(e);
                }
            }
            if let Some(config) = get_cfg {
                if let Err(e) = config
                    .exists
                    .operation
                    .cache
                    .set(content_lock.clone(), Vec::new(), INVALIDATION_LOCK_TTL)
                    .await
                {
                    error = Some(e);
                }
            }
            if let Some(config) = exist_cfg {
                if let Err(e) = config
                    .operation
                    .cache
                    .set(exists_lock.clone(), Vec::new(), INVALIDATION_LOCK_TTL)
                    .await
                {
                    error = Some(e);
                }
            }
            match error {
                Some(e) => Err(e),
                None => Ok(()),
            }
        })
        .await;
    }

    async fn invalidation_finish(&self, name: &str, key_gen: &CacheKeyBuilder) {
        let attr_cfg = self
            .cfg
            .find_attributes_config(&self.key_name(name))
            .map(|(_, config)| config);
        let mut exist_cfg = self.cfg.find_exist_config(&self.key_name(name)).map(|(_, config)| config);
        let get_cfg = self.cfg.find_get_config(&self.key_name(name)).map(|(_, config)| config);
        if exist_cfg.is_none() {
            if let Some(config) = get_cfg {
                exist_cfg = Some(&config.exists);
            }
        }
        if attr_cfg.is_none() && get_cfg.is_none() && exist_cfg.is_none() {
            return;
        }

        let attr_key = key_gen.attributes();
        let content_key = key_gen.content();
        let exists_key = key_gen.exists();
        let _ = run_with_retries(|| async {
            let mut error = None;
            if let Some(config) = attr_cfg {
                match config.operation.cache.delete(attr_key.clone()).await {
                    Err(CacheError::ErrCacheMiss) | Ok(()) => {}
                    Err(e) => error = Some(e),
                }
            }
            if let Some(config) = get_cfg {
                match config
                    .exists
                    .operation
                    .cache
                    .delete(content_key.clone())
                    .await
                {
                    Err(CacheError::ErrCacheMiss) | Ok(()) => {}
                    Err(e) => error = Some(e),
                }
            }
            if let Some(config) = exist_cfg {
                match config.operation.cache.delete(exists_key.clone()).await {
                    Err(CacheError::ErrCacheMiss) | Ok(()) => {}
                    Err(e) => error = Some(e),
                }
            }
            match error {
                Some(e) => Err(e),
                None => Ok(()),
            }
        })
        .await;
    }
}

fn parse_bool(value: &[u8]) -> Option<bool> {
    match std::str::from_utf8(value).ok()? {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

async fn store_exists_cache_entry(
    cache: &CacheHandle,
    key: &str,
    lock_key: &str,
    exists: bool,
    ts: Instant,
    ttl: Duration,
) {
    let Some(remaining) = ttl.checked_sub(ts.elapsed()) else {
        return;
    };
    if remaining.is_zero() {
        return;
    }
    if cache
        .add(lock_key.to_string(), Vec::new(), INVALIDATION_LOCK_TTL)
        .await
        .is_ok()
    {
        cache.set_async(key.to_string(), exists.to_string().into_bytes(), remaining);
    }
}

async fn run_with_retries<F, Fut>(mut f: F) -> Result<(), CacheError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(), CacheError>>,
{
    let mut last = None;
    for _ in 0..INVALIDATION_MAX_RETRIES {
        match f().await {
            Ok(()) => return Ok(()),
            Err(e) => last = Some(e),
        }
    }
    Err(last.unwrap_or(CacheError::Other("cache operation failed".to_string())))
}

#[derive(Debug, Serialize, Deserialize)]
struct CachedAttributes {
    size: i64,
    #[serde(with = "go_time")]
    last_modified: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    version: Option<CachedVersion>,
}

#[derive(Debug, Serialize, Deserialize)]
struct CachedVersion {
    #[serde(rename = "Type")]
    kind: u8,
    #[serde(rename = "Value")]
    value: String,
}

impl CachedAttributes {
    fn from_attributes(attrs: &ObjectAttributes) -> Option<Self> {
        let version = match attrs.version.as_ref() {
            None => None,
            Some(ObjectVersion::Generation(g)) => Some(CachedVersion { kind: 0, value: g.clone() }),
            Some(ObjectVersion::ETag(e)) => Some(CachedVersion { kind: 1, value: std::str::from_utf8(e).ok()?.into() }),
        };
        let last_modified = DateTime::<Utc>::from_timestamp(attrs.last_modified_unix_secs, attrs.last_modified_subsec_nanos)
            .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
        Some(Self {
            size: attrs.size as i64,
            last_modified,
            version,
        })
    }
}

impl From<CachedAttributes> for ObjectAttributes {
    fn from(attrs: CachedAttributes) -> Self {
        Self {
            size: attrs.size.max(0) as u64,
            last_modified_unix_secs: attrs.last_modified.timestamp(),
            last_modified_subsec_nanos: attrs.last_modified.timestamp_subsec_nanos(),
            version: attrs.version.and_then(|v| match v.kind {
                0 => Some(ObjectVersion::Generation(v.value)),
                1 => Some(ObjectVersion::ETag(v.value.into_bytes())),
                _ => None,
            }),
        }
    }
}

mod go_time {
    use chrono::{DateTime, SecondsFormat, Utc};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(value: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&value.to_rfc3339_opts(SecondsFormat::Nanos, true))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        DateTime::parse_from_rfc3339(&value)
            .map(|date| date.with_timezone(&Utc))
            .map_err(serde::de::Error::custom)
    }
}

/// Public wrapper matching bucketcache.NewCachingBucket.
pub fn new_caching_bucket(
    bucket_id: &str,
    bucket_name: &str,
    bucket: BucketClient,
    cfg: CachingBucketConfig,
    registry: &Registry,
) -> Result<CachingBucket, BucketError> {
    CachingBucket::new(bucket_id, bucket_name, bucket, cfg, registry)
}

#[allow(dead_code)]
fn _exists_config_type_check(_cfg: &ExistsConfig) {}
