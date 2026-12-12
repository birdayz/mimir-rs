//! Compression wrappers for cache values.
//!
//! Ported from github.com/grafana/dskit/cache/compression.go.
//!
//! dskit's `CompressionConfig` only accepts `""` (none) and `"snappy"`
//! and stores raw `github.com/golang/snappy.Encode` output (Snappy block
//! format, no framing). This crate keeps that wire format exactly and adds
//! the `"s2"` and `"zstd"` codecs accepted by Mimir-compatible cache
//! clients. Compressed payloads carry a one-byte header so values written by
//! one codec are never silently decoded by another; snappy values written by
//! Go dskit have no header and are detected by sniffing.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_common::logging::{LogLevel, Logger};
use mimir_proto::s2;
use snap::raw::{Decoder as SnappyDecoder, Encoder as SnappyEncoder};

use crate::cache::{log_get_multi_error, log_warn, Cache, CacheContext, CacheError, Option};

pub const COMPRESSION_SNAPPY: &str = "snappy";
pub const COMPRESSION_S2: &str = "s2";
pub const COMPRESSION_ZSTD: &str = "zstd";
pub const COMPRESSION_NONE: &str = "none";

pub const SUPPORTED_COMPRESSIONS: &[&str] = &[COMPRESSION_SNAPPY, COMPRESSION_S2, COMPRESSION_ZSTD];

/// Header bytes for the extended codecs. Snappy deliberately has no header
/// because dskit's wire format is a bare Snappy block.
pub const HEADER_S2: u8 = 0x01;
pub const HEADER_ZSTD: u8 = 0x02;
pub const HEADER_NONE: u8 = 0x00;

/// Go `CompressionConfig`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompressionConfig {
    pub compression: String,
}

impl CompressionConfig {
    pub fn validate(&self) -> Result<(), CacheError> {
        if !self.compression.is_empty()
            && self.compression != COMPRESSION_NONE
            && !SUPPORTED_COMPRESSIONS.contains(&self.compression.as_str())
        {
            return Err(CacheError::UnsupportedCompression);
        }
        Ok(())
    }
}

/// Go `NewCompression`.
pub fn new_compression(
    cfg: &CompressionConfig,
    next: Arc<dyn Cache>,
    logger: std::option::Option<Arc<dyn Logger>>,
) -> Arc<dyn Cache> {
    match cfg.compression.as_str() {
        COMPRESSION_SNAPPY => Arc::new(SnappyCache::new(next, logger)),
        COMPRESSION_S2 => Arc::new(CodecCache::new(Codec::S2, next, logger)),
        COMPRESSION_ZSTD => Arc::new(CodecCache::new(Codec::Zstd, next, logger)),
        COMPRESSION_NONE | "" => next,
        _ => next,
    }
}

fn decode_entries(
    found: HashMap<String, Vec<u8>>,
    backend_err: std::option::Option<CacheError>,
    decode: impl Fn(&[u8]) -> Result<Vec<u8>, io::Error>,
) -> (HashMap<String, Vec<u8>>, std::option::Option<CacheError>) {
    let mut errs = vec![backend_err];
    let mut decoded = HashMap::with_capacity(found.len());
    for (key, encoded) in found {
        match decode(&encoded) {
            Ok(value) => {
                decoded.insert(key, value);
            }
            Err(err) => errs.push(Some(CacheError::Other(format!(
                "failed to decode cache entry for key {key}: {err}"
            )))),
        }
    }
    (decoded, CacheError::join(errs))
}

/// Go `SnappyCache`.
pub struct SnappyCache {
    next: Arc<dyn Cache>,
    logger: std::option::Option<Arc<dyn Logger>>,
}

impl SnappyCache {
    pub fn new(next: Arc<dyn Cache>, logger: std::option::Option<Arc<dyn Logger>>) -> Self {
        Self { next, logger }
    }
}

#[async_trait]
impl Cache for SnappyCache {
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
        let (found, backend_err) = self.next.get_multi_with_error(ctx, keys, opts).await;
        decode_entries(found, backend_err, decode_snappy)
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.next.set_async(key, encode_snappy(&value), ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        let encoded = data
            .into_iter()
            .map(|(key, value)| (key, encode_snappy(&value)))
            .collect();
        self.next.set_multi_async(encoded, ttl);
    }

    async fn set(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.next.set(ctx, key, encode_snappy(&value), ttl).await
    }

    async fn add(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.next.add(ctx, key, encode_snappy(&value), ttl).await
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

/// Snappy block encoding (`snappy.Encode` in Go).
pub fn encode_snappy(value: &[u8]) -> Vec<u8> {
    let mut encoder = SnappyEncoder::new();
    encoder.compress_vec(value).unwrap_or_default()
}

/// Snappy block decoding (`snappy.Decode` in Go).
pub fn decode_snappy(value: &[u8]) -> Result<Vec<u8>, io::Error> {
    let mut decoder = SnappyDecoder::new();
    decoder
        .decompress_vec(value)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    None,
    Snappy,
    S2,
    Zstd,
}

impl Codec {
    pub fn from_name(name: &str) -> std::option::Option<Self> {
        match name {
            "" | COMPRESSION_NONE => Some(Codec::None),
            COMPRESSION_SNAPPY => Some(Codec::Snappy),
            COMPRESSION_S2 => Some(Codec::S2),
            COMPRESSION_ZSTD => Some(Codec::Zstd),
            _ => None,
        }
    }

    pub fn header(self) -> std::option::Option<u8> {
        match self {
            Codec::None => Some(HEADER_NONE),
            Codec::Snappy => None,
            Codec::S2 => Some(HEADER_S2),
            Codec::Zstd => Some(HEADER_ZSTD),
        }
    }
}

/// Encode a cache value for one of the extended codecs.
pub fn encode_value(codec: Codec, value: &[u8]) -> Vec<u8> {
    match codec {
        Codec::None => {
            let mut out = Vec::with_capacity(value.len() + 1);
            out.push(HEADER_NONE);
            out.extend_from_slice(value);
            out
        }
        Codec::Snappy => encode_snappy(value),
        Codec::S2 => {
            let mut out = Vec::with_capacity(value.len() / 2 + 16);
            out.push(HEADER_S2);
            out.extend_from_slice(&s2::encode(value));
            out
        }
        Codec::Zstd => {
            let mut out = Vec::with_capacity(value.len() / 2 + 16);
            out.push(HEADER_ZSTD);
            match zstd::stream::encode_all(value, 0) {
                Ok(encoded) => out.extend_from_slice(&encoded),
                Err(_) => return Vec::new(),
            }
            out
        }
    }
}

/// Decode a cache value written by any supported codec, detecting the
/// header or (for headerless dskit snappy values) sniffing the payload.
pub fn decode_value(value: &[u8]) -> Result<Vec<u8>, io::Error> {
    let Some((&header, payload)) = value.split_first() else {
        return decode_snappy(value);
    };
    match header {
        HEADER_S2 => s2::decode(payload).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
        HEADER_ZSTD => zstd::stream::decode_all(payload)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
        HEADER_NONE => Ok(payload.to_vec()),
        _ => decode_snappy(value),
    }
}

/// Wrapper for the extended `s2` / `zstd` codecs.
pub struct CodecCache {
    codec: Codec,
    next: Arc<dyn Cache>,
    logger: std::option::Option<Arc<dyn Logger>>,
}

impl CodecCache {
    pub fn new(
        codec: Codec,
        next: Arc<dyn Cache>,
        logger: std::option::Option<Arc<dyn Logger>>,
    ) -> Self {
        Self {
            codec,
            next,
            logger,
        }
    }
}

#[async_trait]
impl Cache for CodecCache {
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
        let (found, backend_err) = self.next.get_multi_with_error(ctx, keys, opts).await;
        decode_entries(found, backend_err, decode_value)
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.next
            .set_async(key, encode_value(self.codec, &value), ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        let encoded = data
            .into_iter()
            .map(|(key, value)| (key, encode_value(self.codec, &value)))
            .collect();
        self.next.set_multi_async(encoded, ttl);
    }

    async fn set(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.next
            .set(ctx, key, encode_value(self.codec, &value), ttl)
            .await
    }

    async fn add(
        &self,
        ctx: &CacheContext,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.next
            .add(ctx, key, encode_value(self.codec, &value), ttl)
            .await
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

/// Compatibility alias used by the task description.
pub type SnappyCompression = SnappyCache;

#[allow(dead_code)]
fn _log_unused(logger: &std::option::Option<Arc<dyn Logger>>, err: &CacheError) {
    log_warn(logger, "cache compression", err);
    if let Some(logger) = logger {
        logger.log(LogLevel::Debug, &[]);
    }
}
