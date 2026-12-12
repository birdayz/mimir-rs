//! Ported tests for dskit/cache/compression_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::compression::{decode_snappy, encode_snappy};
use mimir_cache::{Cache, CompressionConfig, ErroringMockCache, MockCache, SnappyCache};

mod support;
use support::{bytes_map, ctx, strings};

struct BufferLogger {
    lines: parking_lot::Mutex<Vec<String>>,
}

impl mimir_common::logging::Logger for BufferLogger {
    fn log(&self, _level: mimir_common::logging::LogLevel, kvs: &[(&str, &str)]) {
        let mut line = String::new();
        for (k, v) in kvs {
            if !line.is_empty() {
                line.push(' ');
            }
            line.push_str(&format!("{k}={v}"));
        }
        self.lines.lock().push(line);
    }
}

impl BufferLogger {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            lines: parking_lot::Mutex::new(Vec::new()),
        })
    }

    fn contains(&self, needle: &str) -> bool {
        self.lines.lock().iter().any(|line| line.contains(needle))
    }
}

// Upstream: github.com/grafana/dskit/cache/compression_test.go::TestCompressionConfig_Validate
#[test]
fn test_compression_config_validate() {
    let cases = [("", false), ("snappy", false), ("unsupported", true)];
    for (compression, should_fail) in cases {
        let cfg = CompressionConfig {
            compression: compression.to_string(),
        };
        let result = cfg.validate();
        if should_fail {
            assert_eq!(Err(mimir_cache::CacheError::UnsupportedCompression), result);
        } else {
            assert_eq!(Ok(()), result);
        }
    }
}

// Upstream: github.com/grafana/dskit/cache/compression_test.go::TestSnappyCache
#[tokio::test]
async fn test_snappy_cache() {
    let ctx = ctx();
    let backend = Arc::new(MockCache::new());
    let c = SnappyCache::new(backend.clone(), None);

    assert!(c
        .get_multi(&ctx, &strings(&["a", "b", "c"]), &[])
        .await
        .is_empty());

    let expected = bytes_map(&[("a", "value-a"), ("b", "value-b")]);
    c.set_multi_async(expected.clone(), Duration::from_secs(3600));
    assert_eq!(
        expected,
        c.get_multi(&ctx, &strings(&["a", "b", "c"]), &[]).await
    );

    // Go: set "a" through the snappy wrapper, "b" raw through the backend.
    c.set_multi_async(bytes_map(&[("a", "value-a")]), Duration::from_secs(3600));
    backend.set_multi_async(bytes_map(&[("b", "value-b")]), Duration::from_secs(3600));
    assert_eq!(
        bytes_map(&[("a", "value-a")]),
        c.get_multi(&ctx, &strings(&["a", "b", "c"]), &[]).await
    );

    let backend = Arc::new(MockCache::new());
    let c = SnappyCache::new(backend.clone(), None);
    c.set_multi_async(
        bytes_map(&[("a", "value-a"), ("b", "value-b")]),
        Duration::from_secs(3600),
    );
    let (result, err) = c
        .get_multi_with_error(&ctx, &strings(&["a", "b", "c"]), &[])
        .await;
    assert!(err.is_none());
    assert_eq!(bytes_map(&[("a", "value-a"), ("b", "value-b")]), result);

    let backend = Arc::new(MockCache::new());
    let c = SnappyCache::new(backend.clone(), None);
    c.set_multi_async(
        bytes_map(&[("valid", "valid-value")]),
        Duration::from_secs(3600),
    );
    backend.set_multi_async(
        bytes_map(&[("invalid", "not-snappy-encoded")]),
        Duration::from_secs(3600),
    );
    let (result, err) = c
        .get_multi_with_error(&ctx, &strings(&["valid", "invalid"]), &[])
        .await;
    assert_eq!(bytes_map(&[("valid", "valid-value")]), result);
    let err = err.expect("expected decode error");
    assert!(err
        .to_string()
        .contains("failed to decode cache entry for key invalid"));

    let buffer = BufferLogger::new();
    let backend = Arc::new(MockCache::new());
    let c = SnappyCache::new(backend.clone(), Some(buffer.clone()));
    c.set_multi_async(
        bytes_map(&[("valid", "valid-value")]),
        Duration::from_secs(3600),
    );
    backend.set_multi_async(
        bytes_map(&[("invalid", "not-snappy-encoded")]),
        Duration::from_secs(3600),
    );
    let result = c
        .get_multi(&ctx, &strings(&["valid", "invalid"]), &[])
        .await;
    assert_eq!(bytes_map(&[("valid", "valid-value")]), result);
    assert!(buffer.contains("failed to decode cache entry"));

    let backend_err = mimir_cache::CacheError::Other("backend error".to_string());
    let backend = Arc::new(ErroringMockCache::new(backend_err.clone()));
    let c = SnappyCache::new(backend.clone(), None);
    let encoded = encode_snappy(b"value");
    assert_eq!(encoded, encode_snappy(b"value"));
    backend.set_multi_async(
        [("key".to_string(), encoded)].into_iter().collect(),
        Duration::from_secs(3600),
    );
    let (result, err) = c.get_multi_with_error(&ctx, &strings(&["key"]), &[]).await;
    assert_eq!(bytes_map(&[("key", "value")]), result);
    assert!(err.is_some());
    assert!(err.unwrap().is(&backend_err));

    // Sanity: Go's snappy block format round-trips arbitrary bytes.
    let raw = b"snappy block payload";
    assert_eq!(raw.to_vec(), decode_snappy(&encode_snappy(raw)).unwrap());
}
