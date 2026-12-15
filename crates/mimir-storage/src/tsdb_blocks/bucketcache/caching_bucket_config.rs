//! Low-level caching bucket configuration.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/tsdb/bucketcache/caching_bucket_config.go
//! - github.com/grafana/dskit/cache/cache.go (cache error names and ValidateConfig contract)

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::tsdb_blocks::bucketcache::cache::{
    CacheError, CacheHandle, RemoteCache, BACKEND_MEMCACHED,
};
use crate::tsdb_blocks::bucketcache::{OP_ATTRIBUTES, OP_EXISTS, OP_GET, OP_GET_RANGE, OP_ITER};

/// Codec for Iter results.
pub trait IterCodec: Send + Sync {
    fn encode(&self, files: &[String]) -> Result<Vec<u8>, String>;
    fn decode(&self, data: &[u8]) -> Result<Vec<String>, String>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct JSONIterCodec;

pub const MAX_UNCOMPRESSED_ITER_BYTES: usize = 64 * 1024 * 1024;

impl IterCodec for JSONIterCodec {
    fn encode(&self, files: &[String]) -> Result<Vec<u8>, String> {
        if files.is_empty() {
            // Go CachingBucket.Iter initializes `var list []string` (nil slice), which
            // encoding/json marshals as `null`.
            return Ok(b"null".to_vec());
        }
        serde_json::to_vec(files).map_err(|e| e.to_string())
    }

    fn decode(&self, data: &[u8]) -> Result<Vec<String>, String> {
        let decoded: Option<Vec<String>> = serde_json::from_slice(data).map_err(|e| e.to_string())?;
        Ok(decoded.unwrap_or_default())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SnappyIterCodec<C = JSONIterCodec> {
    pub inner: C,
    max_uncompressed_bytes: usize,
}

impl<C> SnappyIterCodec<C> {
    pub fn new(inner: C) -> Self {
        Self::with_max_uncompressed_bytes(inner, MAX_UNCOMPRESSED_ITER_BYTES)
    }

    pub fn with_max_uncompressed_bytes(inner: C, max_uncompressed_bytes: usize) -> Self {
        Self {
            inner,
            max_uncompressed_bytes,
        }
    }

    pub fn max_uncompressed_bytes(&self) -> usize {
        self.max_uncompressed_bytes
    }
}

impl Default for SnappyIterCodec<JSONIterCodec> {
    fn default() -> Self {
        Self::new(JSONIterCodec)
    }
}

impl<C: IterCodec> IterCodec for SnappyIterCodec<C> {
    fn encode(&self, files: &[String]) -> Result<Vec<u8>, String> {
        let raw = self.inner.encode(files)?;
        if raw.len() > self.max_uncompressed_bytes {
            return Err(format!(
                "SnappyIterCodec: uncompressed length {} exceeds max {}",
                raw.len(),
                self.max_uncompressed_bytes
            ));
        }
        snap::raw::Encoder::new()
            .compress_vec(&raw)
            .map_err(|e| e.to_string())
    }

    fn decode(&self, data: &[u8]) -> Result<Vec<String>, String> {
        let decompressed_len = snap::raw::decompress_len(data)
            .map_err(|e| format!("SnappyIterCodec: {e}"))?;
        if decompressed_len > self.max_uncompressed_bytes {
            return Err(format!(
                "SnappyIterCodec: uncompressed length {decompressed_len} exceeds max {}",
                self.max_uncompressed_bytes
            ));
        }
        let raw = snap::raw::Decoder::new()
            .decompress_vec(data)
            .map_err(|e| format!("SnappyIterCodec: {e}"))?;
        self.inner.decode(&raw)
    }
}

#[derive(Clone)]
pub(crate) struct OperationConfig {
    pub(crate) matcher: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    pub(crate) cache: CacheHandle,
}

#[derive(Clone)]
pub(crate) struct IterConfig {
    pub(crate) operation: OperationConfig,
    pub(crate) ttl: Duration,
    pub(crate) codec: Arc<dyn IterCodec>,
}

#[derive(Clone)]
pub(crate) struct ExistsConfig {
    pub(crate) operation: OperationConfig,
    pub(crate) exists_ttl: Duration,
    pub(crate) doesnt_exist_ttl: Duration,
}

#[derive(Clone)]
pub(crate) struct GetConfig {
    pub(crate) exists: ExistsConfig,
    pub(crate) content_ttl: Duration,
    pub(crate) max_cacheable_size: usize,
}

#[derive(Clone)]
pub(crate) struct AttributesConfig {
    pub(crate) operation: OperationConfig,
    pub(crate) ttl: Duration,
}

#[derive(Clone)]
pub(crate) struct GetRangeConfig {
    pub(crate) operation: OperationConfig,
    pub(crate) subrange_size: i64,
    pub(crate) max_sub_requests: i64,
    pub(crate) subrange_ttl: Duration,
    pub(crate) attributes: AttributesConfig,
}

/// Per-operation bucket cache setup, mirroring CachingBucketConfig.
#[derive(Clone, Default)]
pub struct CachingBucketConfig {
    pub(crate) get: HashMap<String, GetConfig>,
    pub(crate) iter: HashMap<String, IterConfig>,
    pub(crate) exists: HashMap<String, ExistsConfig>,
    pub(crate) get_range: HashMap<String, GetRangeConfig>,
    pub(crate) attributes: HashMap<String, AttributesConfig>,
}

fn operation_config(
    cache: CacheHandle,
    matcher: impl Fn(&str) -> bool + Send + Sync + 'static,
) -> OperationConfig {
    OperationConfig {
        matcher: Arc::new(matcher),
        cache,
    }
}

impl CachingBucketConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cache_iter(
        &mut self,
        config_name: &str,
        cache: CacheHandle,
        matcher: impl Fn(&str) -> bool + Send + Sync + 'static,
        ttl: Duration,
        codec: Arc<dyn IterCodec>,
    ) {
        self.iter.insert(
            config_name.to_string(),
            IterConfig {
                operation: operation_config(cache, matcher),
                ttl,
                codec,
            },
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub fn cache_get(
        &mut self,
        config_name: &str,
        cache: CacheHandle,
        matcher: impl Fn(&str) -> bool + Send + Sync + 'static,
        max_cacheable_size: usize,
        content_ttl: Duration,
        exists_ttl: Duration,
        doesnt_exist_ttl: Duration,
    ) {
        let operation = operation_config(cache, matcher);
        self.get.insert(
            config_name.to_string(),
            GetConfig {
                exists: ExistsConfig {
                    operation,
                    exists_ttl,
                    doesnt_exist_ttl,
                },
                content_ttl,
                max_cacheable_size,
            },
        );
    }

    pub fn cache_exists(
        &mut self,
        config_name: &str,
        cache: CacheHandle,
        matcher: impl Fn(&str) -> bool + Send + Sync + 'static,
        exists_ttl: Duration,
        doesnt_exist_ttl: Duration,
    ) {
        self.exists.insert(
            config_name.to_string(),
            ExistsConfig {
                operation: operation_config(cache, matcher),
                exists_ttl,
                doesnt_exist_ttl,
            },
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub fn cache_get_range(
        &mut self,
        config_name: &str,
        cache: CacheHandle,
        matcher: impl Fn(&str) -> bool + Send + Sync + 'static,
        subrange_size: i64,
        attributes_cache: CacheHandle,
        attributes_ttl: Duration,
        subrange_ttl: Duration,
        max_sub_requests: i64,
    ) {
        self.get_range.insert(
            config_name.to_string(),
            GetRangeConfig {
                operation: operation_config(cache, matcher),
                subrange_size,
                max_sub_requests,
                subrange_ttl,
                attributes: AttributesConfig {
                    operation: operation_config(attributes_cache, |_| true),
                    ttl: attributes_ttl,
                },
            },
        );
    }

    pub fn cache_attributes(
        &mut self,
        config_name: &str,
        cache: CacheHandle,
        matcher: impl Fn(&str) -> bool + Send + Sync + 'static,
        ttl: Duration,
    ) {
        self.attributes.insert(
            config_name.to_string(),
            AttributesConfig {
                operation: operation_config(cache, matcher),
                ttl,
            },
        );
    }

    pub(crate) fn all_config_names(&self) -> HashMap<&'static str, Vec<String>> {
        let mut result: HashMap<&'static str, Vec<String>> = HashMap::new();
        for name in self.get.keys() {
            result.entry(OP_GET).or_default().push(name.clone());
        }
        for name in self.iter.keys() {
            result.entry(OP_ITER).or_default().push(name.clone());
        }
        for name in self.exists.keys() {
            result.entry(OP_EXISTS).or_default().push(name.clone());
        }
        for name in self.get_range.keys() {
            result.entry(OP_GET_RANGE).or_default().push(name.clone());
        }
        for name in self.attributes.keys() {
            result.entry(OP_ATTRIBUTES).or_default().push(name.clone());
        }
        result
    }

    fn find_config<'a, T>(
        map: &'a HashMap<String, T>,
        name: &str,
        matcher: impl Fn(&T) -> &OperationConfig,
    ) -> Option<(&'a str, &'a T)> {
        for (config_name, config) in map {
            if (matcher(config).matcher)(name) {
                return Some((config_name.as_str(), config));
            }
        }
        None
    }

    pub(crate) fn find_iter_config(&self, name: &str) -> Option<(&str, &IterConfig)> {
        Self::find_config(&self.iter, name, |c| &c.operation)
    }

    pub(crate) fn find_exist_config(&self, name: &str) -> Option<(&str, &ExistsConfig)> {
        Self::find_config(&self.exists, name, |c| &c.operation)
    }

    pub(crate) fn find_get_config(&self, name: &str) -> Option<(&str, &GetConfig)> {
        for (config_name, config) in &self.get {
            if (config.exists.operation.matcher)(name) {
                return Some((config_name.as_str(), config));
            }
        }
        None
    }

    pub(crate) fn find_get_range_config(&self, name: &str) -> Option<(&str, &GetRangeConfig)> {
        Self::find_config(&self.get_range, name, |c| &c.operation)
    }

    pub(crate) fn find_attributes_config(&self, name: &str) -> Option<(&str, &AttributesConfig)> {
        Self::find_config(&self.attributes, name, |c| &c.operation)
    }

    pub(crate) fn cache_for(&self, op: &str, config_name: &str) -> Option<CacheHandle> {
        match op {
            OP_GET => self
                .get
                .get(config_name)
                .map(|c| c.exists.operation.cache.clone()),
            OP_ITER => self
                .iter
                .get(config_name)
                .map(|c| c.operation.cache.clone()),
            OP_EXISTS => self
                .exists
                .get(config_name)
                .map(|c| c.operation.cache.clone()),
            OP_GET_RANGE => self
                .get_range
                .get(config_name)
                .map(|c| c.operation.cache.clone()),
            OP_ATTRIBUTES => self
                .attributes
                .get(config_name)
                .map(|c| c.operation.cache.clone()),
            _ => None,
        }
    }

    pub(crate) fn attributes_cache_for_get_range(&self, config_name: &str) -> Option<CacheHandle> {
        self.get_range
            .get(config_name)
            .map(|c| c.attributes.operation.cache.clone())
    }
}

/// Test/setup helper equivalent to bucketcache.ValidateConfig.
pub fn validate_config(
    cfg: &CachingBucketConfig,
    op: &str,
    config_name: &str,
    validate: impl FnOnce(&CacheHandle, Option<&CacheHandle>) -> Result<(), CacheError>,
) -> Result<(), CacheError> {
    let not_found = || CacheError::Other("operation config not found".to_string());
    match op {
        OP_GET | OP_ITER | OP_EXISTS | OP_ATTRIBUTES => {
            let cache = cfg.cache_for(op, config_name).ok_or_else(not_found)?;
            validate(&cache, None)
        }
        OP_GET_RANGE => {
            let cache = cfg.cache_for(op, config_name).ok_or_else(not_found)?;
            let attrs = cfg
                .attributes_cache_for_get_range(config_name)
                .ok_or_else(not_found)?;
            validate(&cache, Some(&attrs))
        }
        _ => Err(CacheError::Other(format!("unknown operation {op}"))),
    }
}

/// Convenience helper for callers that need Arc<RemoteCache> from a concrete cache.
pub fn cache_handle(cache: impl RemoteCache + 'static) -> CacheHandle {
    Arc::new(cache)
}

#[allow(dead_code)]
fn _assert_backend_name() {
    let _ = BACKEND_MEMCACHED;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_iter_codec_decodes_go_nil_slice_null_and_lists() {
        let codec = JSONIterCodec;
        assert_eq!(codec.decode(b"null").unwrap(), Vec::<String>::new());
        assert_eq!(codec.decode(b"[]").unwrap(), Vec::<String>::new());
        assert_eq!(
            codec.decode(br#"["tenant-a/","tenant-b/"]"#).unwrap(),
            vec!["tenant-a/".to_string(), "tenant-b/".to_string()]
        );
    }

    #[test]
    fn snappy_iter_codec_decodes_go_snappy_null_and_roundtrips() {
        let codec = SnappyIterCodec::default();
        // Go snappy.Encode(nil, []byte("null")) produces these exact 6 bytes.
        let go_snappy_null = [0x04, 0x0c, b'n', b'u', b'l', b'l'];
        assert_eq!(codec.decode(&go_snappy_null).unwrap(), Vec::<String>::new());

        let encoded_empty = codec.encode(&[]).unwrap();
        assert_eq!(encoded_empty, go_snappy_null);
        assert_eq!(codec.decode(&encoded_empty).unwrap(), Vec::<String>::new());

        let items = vec!["block-1/".to_string(), "block-2/".to_string()];
        let encoded = codec.encode(&items).unwrap();
        assert_eq!(codec.decode(&encoded).unwrap(), items);

        // Varint claiming 256 MiB decompressed payload must be rejected by the size budget guard
        // BEFORE snap::raw::Decoder::decompress_vec allocates or fails with HeaderMismatch.
        let oversized = [0x80, 0x80, 0x80, 0x80, 0x01];
        let err = codec.decode(&oversized).unwrap_err();
        assert!(
            err.contains("uncompressed length 268435456 exceeds max 67108864"),
            "expected size-budget error, got: {err}"
        );
    }

    #[test]
    fn snappy_iter_codec_enforces_symmetric_budget_on_encode_and_decode() {
        let at_limit = vec!["block-1/".to_string(), "block-2/".to_string()];
        let at_limit_json = JSONIterCodec.encode(&at_limit).unwrap();
        let budget = at_limit_json.len();

        let bounded = SnappyIterCodec::with_max_uncompressed_bytes(JSONIterCodec, budget);
        let compressed_at_limit = bounded
            .encode(&at_limit)
            .expect("listing exactly at budget must encode");
        assert_eq!(
            bounded
                .decode(&compressed_at_limit)
                .expect("listing exactly at budget must decode"),
            at_limit
        );

        // One byte over the budget: real valid JSON + valid Snappy payload.
        let over_limit = vec!["block-1/".to_string(), "block-2/x".to_string()];
        let over_limit_json = JSONIterCodec.encode(&over_limit).unwrap();
        assert_eq!(over_limit_json.len(), budget + 1);

        let enc_err = bounded
            .encode(&over_limit)
            .expect_err("encode must reject listing 1 byte over budget");
        let expected_err = format!(
            "SnappyIterCodec: uncompressed length {} exceeds max {budget}",
            budget + 1
        );
        assert_eq!(enc_err, expected_err);

        // Compress with an unbounded codec so decode sees a 100% valid Snappy payload
        // that would succeed if the pre-allocation guard were removed.
        let valid_over_limit_snappy =
            SnappyIterCodec::with_max_uncompressed_bytes(JSONIterCodec, budget + 1024)
                .encode(&over_limit)
                .unwrap();
        let dec_err = bounded
            .decode(&valid_over_limit_snappy)
            .expect_err("decode must reject valid compressed listing 1 byte over budget");
        assert_eq!(dec_err, expected_err);
    }
}
