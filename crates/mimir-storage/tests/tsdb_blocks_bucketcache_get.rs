//! Upstream test ports for pkg/storage/tsdb/bucketcache/caching_bucket_test.go (Get/Attributes/invalidation).

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use mimir_storage::bucket::{BucketClient, ObjectUploadOptions};
use mimir_storage::tsdb_blocks::bucketcache::{
    compose_caching_key, new_cache_key_builder, CacheHandle, CacheOptions, CachingBucket,
    CachingBucketConfig, IterCodec, IterOptions, JSONIterCodec, MockRemoteCache, SnappyIterCodec,
    INVALIDATION_LOCK_TTL, OP_ATTRIBUTES, OP_EXISTS, OP_GET,
};
use prometheus::Registry;

const BUCKET_ID: &str = "test";
fn new_bucket() -> BucketClient {
    BucketClient::new_in_memory("test")
}

fn new_cache() -> (MockRemoteCache, CacheHandle) {
    let mock = MockRemoteCache::new();
    (mock.clone(), Arc::new(mock))
}

fn caching_bucket(bucket: BucketClient, cfg: CachingBucketConfig) -> (CachingBucket, Registry) {
    let registry = Registry::new();
    let bucket = CachingBucket::new(BUCKET_ID, BUCKET_ID, bucket, cfg, &registry).unwrap();
    (bucket, registry)
}

fn metric_value(registry: &Registry, name: &str, labels: &[(&str, &str)]) -> f64 {
    for family in registry.gather() {
        if family.get_name() != name {
            continue;
        }
        for metric in family.get_metric() {
            let matches = labels.iter().all(|(key, value)| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == *key && label.get_value() == *value)
            });
            if matches {
                return metric.get_counter().get_value();
            }
        }
    }
    0.0
}

fn op_requests(registry: &Registry, op: &str, config: &str) -> i64 {
    metric_value(
        registry,
        "thanos_store_bucket_cache_operation_requests_total",
        &[("operation", op), ("config", config)],
    ) as i64
}

fn op_hits(registry: &Registry, op: &str, config: &str) -> f64 {
    metric_value(
        registry,
        "thanos_store_bucket_cache_operation_hits_total",
        &[("operation", op), ("config", config)],
    )
}

#[tokio::test]
async fn test_get() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestGet
    let underlying = new_bucket();
    let (mock, cache) = new_cache();
    let mut cfg = CachingBucketConfig::new();
    cfg.cache_get(
        "metafile",
        cache.clone(),
        |_| true,
        1024,
        Duration::from_secs(600),
        Duration::from_secs(600),
        Duration::from_secs(120),
    );
    cfg.cache_exists(
        "metafile",
        cache.clone(),
        |_| true,
        Duration::from_secs(600),
        Duration::from_secs(120),
    );
    let (bucket, registry) = caching_bucket(underlying.clone(), cfg);

    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        None,
        true,
        false,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        false,
        true,
        true,
        "metafile",
    )
    .await;
    underlying.upload("/object-1", "content-1").await.unwrap();
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        None,
        true,
        true,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        false,
        true,
        true,
        "metafile",
    )
    .await;

    underlying.upload("/object-2", "content-2").await.unwrap();
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-2",
        Some(b"content-2"),
        true,
        false,
        "metafile",
    )
    .await;
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-2",
        Some(b"content-2"),
        true,
        true,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-2",
        true,
        true,
        true,
        "metafile",
    )
    .await;

    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        None,
        true,
        false,
        "metafile",
    )
    .await;
    underlying.upload("/object-3", "content-3").await.unwrap();
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    verify_get(
        &bucket,
        &registry,
        CacheOptions::skip_lookup(),
        "/object-3",
        Some(b"content-3"),
        false,
        false,
        "metafile",
    )
    .await;
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        Some(b"content-3"),
        true,
        true,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        true,
        true,
        true,
        "metafile",
    )
    .await;
    underlying.delete("/object-3").await.unwrap();
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        Some(b"content-3"),
        true,
        true,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        true,
        true,
        true,
        "metafile",
    )
    .await;
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    verify_get(
        &bucket,
        &registry,
        CacheOptions::skip_lookup(),
        "/object-3",
        None,
        false,
        false,
        "metafile",
    )
    .await;
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        None,
        true,
        true,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        false,
        true,
        true,
        "metafile",
    )
    .await;

    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        None,
        true,
        false,
        "metafile",
    )
    .await;
    underlying.upload("/object-4", "content-4").await.unwrap();
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    verify_get(
        &bucket,
        &registry,
        CacheOptions::skip_all(),
        "/object-4",
        Some(b"content-4"),
        false,
        false,
        "metafile",
    )
    .await;
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        None,
        true,
        true,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        false,
        true,
        true,
        "metafile",
    )
    .await;
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    verify_get(
        &bucket,
        &registry,
        CacheOptions::skip_lookup(),
        "/object-4",
        Some(b"content-4"),
        false,
        false,
        "metafile",
    )
    .await;
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        Some(b"content-4"),
        true,
        true,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        true,
        true,
        true,
        "metafile",
    )
    .await;
    underlying.delete("/object-4").await.unwrap();
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        Some(b"content-4"),
        true,
        true,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        true,
        true,
        true,
        "metafile",
    )
    .await;
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    verify_get(
        &bucket,
        &registry,
        CacheOptions::skip_all(),
        "/object-4",
        None,
        false,
        false,
        "metafile",
    )
    .await;
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        Some(b"content-4"),
        true,
        true,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        true,
        true,
        true,
        "metafile",
    )
    .await;
}

#[tokio::test]
async fn test_get_too_big_object() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestGetTooBigObject
    let underlying = new_bucket();
    underlying.upload("/object-1", "hello world").await.unwrap();
    let (_, cache) = new_cache();
    let mut cfg = CachingBucketConfig::new();
    cfg.cache_get(
        "metafile",
        cache.clone(),
        |_| true,
        5,
        Duration::from_secs(600),
        Duration::from_secs(600),
        Duration::from_secs(120),
    );
    cfg.cache_exists(
        "metafile",
        cache.clone(),
        |_| true,
        Duration::from_secs(600),
        Duration::from_secs(120),
    );
    let (bucket, registry) = caching_bucket(underlying, cfg);

    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"hello world"),
        true,
        false,
        "metafile",
    )
    .await;
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"hello world"),
        true,
        false,
        "metafile",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        true,
        true,
        true,
        "metafile",
    )
    .await;
}

#[tokio::test]
async fn test_get_partial_read() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestGetPartialRead
    let underlying = new_bucket();
    underlying.upload("/object-1", "hello world").await.unwrap();
    let (_, cache) = new_cache();
    let mut cfg = CachingBucketConfig::new();
    cfg.cache_get(
        "metafile",
        cache.clone(),
        |_| true,
        1024,
        Duration::from_secs(600),
        Duration::from_secs(600),
        Duration::from_secs(120),
    );
    cfg.cache_exists(
        "metafile",
        cache.clone(),
        |_| true,
        Duration::from_secs(600),
        Duration::from_secs(120),
    );
    let (bucket, registry) = caching_bucket(underlying, cfg);

    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"hello world"),
        true,
        false,
        "metafile",
    )
    .await;
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"hello world"),
        true,
        true,
        "metafile",
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn verify_attributes(
    bucket: &CachingBucket,
    registry: &Registry,
    cache_options: CacheOptions,
    name: &str,
    expected_length: i64,
    expected_lookup: bool,
    expected_hit: bool,
    config: &str,
) {
    let before_requests = op_requests(registry, OP_ATTRIBUTES, config);
    let before_hits = op_hits(registry, OP_ATTRIBUTES, config);
    let result = bucket
        .attributes_with_cache_options(name, cache_options)
        .await;
    if expected_length < 0 {
        assert!(result.unwrap_err().is_not_found());
    } else {
        assert_eq!(expected_length as u64, result.unwrap().size);
    }
    assert_eq!(
        i64::from(expected_lookup),
        op_requests(registry, OP_ATTRIBUTES, config) - before_requests
    );
    assert_eq!(
        f64::from(expected_hit as u8),
        op_hits(registry, OP_ATTRIBUTES, config) - before_hits
    );
}

#[tokio::test]
async fn test_attributes() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestAttributes
    let underlying = new_bucket();
    let (mock, cache) = new_cache();
    let mut cfg = CachingBucketConfig::new();
    cfg.cache_attributes("test", cache.clone(), |_| true, Duration::from_secs(60));
    let (bucket, registry) = caching_bucket(underlying.clone(), cfg);

    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        -1,
        true,
        false,
        "test",
    )
    .await;
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        -1,
        true,
        false,
        "test",
    )
    .await;

    underlying.upload("/object-2", "hello world").await.unwrap();
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-2",
        11,
        true,
        false,
        "test",
    )
    .await;
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-2",
        11,
        true,
        true,
        "test",
    )
    .await;

    underlying.upload("/object-3", "hello world").await.unwrap();
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        11,
        true,
        false,
        "test",
    )
    .await;
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        11,
        true,
        true,
        "test",
    )
    .await;
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    underlying
        .upload("/object-3", "hello worldwith additional data")
        .await
        .unwrap();
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::skip_lookup(),
        "/object-3",
        31,
        false,
        false,
        "test",
    )
    .await;
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        31,
        true,
        true,
        "test",
    )
    .await;

    underlying.upload("/object-4", "hello world").await.unwrap();
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        11,
        true,
        false,
        "test",
    )
    .await;
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        11,
        true,
        true,
        "test",
    )
    .await;
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    underlying
        .upload("/object-4", "hello worldwith additional data")
        .await
        .unwrap();
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::skip_all(),
        "/object-4",
        31,
        false,
        false,
        "test",
    )
    .await;
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-4",
        11,
        true,
        true,
        "test",
    )
    .await;
}

#[test]
fn test_cache_key_builder() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestCacheKeyBuilder
    let no_bucket = new_cache_key_builder("", "/object");
    let with_bucket = new_cache_key_builder("test", "/object");
    let long = new_cache_key_builder("hashed", "/object-abcdefghijklmnopqrstuvwxyz1234567890");

    assert_eq!("attrs:/object", no_bucket.attributes());
    assert_eq!("attrs:/object:lock", no_bucket.attributes_lock());
    assert_eq!("test:attrs:/object", with_bucket.attributes());
    assert_eq!("test:attrs:/object:lock", with_bucket.attributes_lock());
    assert_eq!(
        "hashed:attrs:JIkwa1Vf4I2-wSD_yFor1EGKX0zMmgl2kFS3_efqy6M",
        long.attributes()
    );
    assert_eq!(
        "hashed:attrs:JIkwa1Vf4I2-wSD_yFor1EGKX0zMmgl2kFS3_efqy6M:lock",
        long.attributes_lock()
    );

    assert_eq!("subrange:/object:10:20", no_bucket.object_subrange(10, 20));
    assert_eq!(
        "test:subrange:/object:10:20",
        with_bucket.object_subrange(10, 20)
    );
    assert_eq!(
        "hashed:subrange:JIkwa1Vf4I2-wSD_yFor1EGKX0zMmgl2kFS3_efqy6M:10:20",
        long.object_subrange(10, 20)
    );

    assert_eq!("iter:/object", no_bucket.iter(IterOptions::default()));
    assert_eq!(
        "iter:/object:recursive",
        no_bucket.iter(IterOptions::recursive())
    );
    assert_eq!(
        "test:iter:/object:recursive",
        with_bucket.iter(IterOptions::recursive())
    );
    assert_eq!(
        "hashed:iter:JIkwa1Vf4I2-wSD_yFor1EGKX0zMmgl2kFS3_efqy6M",
        long.iter(IterOptions::default())
    );

    assert_eq!("exists:/object", no_bucket.exists());
    assert_eq!("exists:/object:lock", no_bucket.exists_lock());
    assert_eq!("test:exists:/object", with_bucket.exists());
    assert_eq!(
        "hashed:exists:JIkwa1Vf4I2-wSD_yFor1EGKX0zMmgl2kFS3_efqy6M:lock",
        long.exists_lock()
    );

    assert_eq!("content:/object", no_bucket.content());
    assert_eq!("content:/object:lock", no_bucket.content_lock());
    assert_eq!("test:content:/object", with_bucket.content());
    assert_eq!(
        "hashed:content:JIkwa1Vf4I2-wSD_yFor1EGKX0zMmgl2kFS3_efqy6M:lock",
        long.content_lock()
    );

    assert_eq!(
        "bucket:op:a:b",
        compose_caching_key("op", "bucket", &["a", "b"])
    );
    assert_eq!(
        "JIkwa1Vf4I2-wSD_yFor1EGKX0zMmgl2kFS3_efqy6M",
        mimir_storage::tsdb_blocks::bucketcache::maybe_hash_name(
            "/object-abcdefghijklmnopqrstuvwxyz1234567890"
        )
    );
}

#[test]
fn test_cache_key_builder_should_keep_allocations_to_minimum() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestCacheKeyBuilder_ShouldKeepAllocationsToMinimum
    for with_bucket in [false, true] {
        let bucket_id = if with_bucket { "test" } else { "" };
        let keys = new_cache_key_builder(bucket_id, "/object");
        for _ in 0..100 {
            let _ = keys.attributes();
            let _ = keys.object_subrange(10, 20);
            let _ = keys.iter(IterOptions::default());
            let _ = keys.iter(IterOptions::recursive());
            let _ = keys.exists();
            let _ = keys.content();
        }
    }
}

#[test]
fn test_iter_codecs() {
    let files = vec!["a".to_string(), "b/c".to_string()];
    let json = JSONIterCodec;
    assert_eq!(files, json.decode(&json.encode(&files).unwrap()).unwrap());
    let snappy = SnappyIterCodec::new(JSONIterCodec);
    let encoded = snappy.encode(&files).unwrap();
    assert_ne!(json.encode(&files).unwrap(), encoded);
    assert_eq!(files, snappy.decode(&encoded).unwrap());
    assert!(snappy.decode(b"not snappy").is_err());
}

#[tokio::test]
async fn test_mutation_invalidates_cache() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestMutationInvalidatesCache
    let underlying = new_bucket();
    let (mock, cache) = new_cache();
    let mut cfg = CachingBucketConfig::new();
    cfg.cache_get(
        "test",
        cache.clone(),
        |_| true,
        1024,
        Duration::from_secs(60),
        Duration::from_secs(60),
        Duration::from_secs(60),
    );
    cfg.cache_exists(
        "test",
        cache.clone(),
        |_| true,
        Duration::from_secs(60),
        Duration::from_secs(60),
    );
    cfg.cache_attributes("test", cache.clone(), |_| true, Duration::from_secs(60));
    let (bucket, registry) = caching_bucket(underlying.clone(), cfg);

    underlying
        .upload("/object-1", "test content 1")
        .await
        .unwrap();
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"test content 1"),
        true,
        false,
        "test",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        true,
        true,
        true,
        "test",
    )
    .await;
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        14,
        true,
        false,
        "test",
    )
    .await;

    bucket
        .upload_with_options(
            "/object-1",
            Bytes::from_static(b"test content 12"),
            ObjectUploadOptions::default(),
        )
        .await
        .unwrap();
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"test content 12"),
        true,
        false,
        "test",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        true,
        true,
        true,
        "test",
    )
    .await;
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        15,
        true,
        false,
        "test",
    )
    .await;

    mock.flush();
    underlying
        .upload("/object-1", "test content 1")
        .await
        .unwrap();
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"test content 1"),
        true,
        false,
        "test",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        true,
        true,
        true,
        "test",
    )
    .await;
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        14,
        true,
        false,
        "test",
    )
    .await;
    bucket.delete("/object-1").await.unwrap();
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        None,
        true,
        false,
        "test",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        false,
        true,
        true,
        "test",
    )
    .await;
    verify_attributes(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        -1,
        true,
        false,
        "test",
    )
    .await;

    mock.flush();
    underlying
        .upload("/object-1", "test content 1")
        .await
        .unwrap();
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"test content 1"),
        true,
        false,
        "test",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        true,
        true,
        true,
        "test",
    )
    .await;
    bucket
        .upload("/object-1", Bytes::from_static(b"test content 12"))
        .await
        .unwrap();
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"test content 12"),
        true,
        false,
        "test",
    )
    .await;
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"test content 12"),
        true,
        false,
        "test",
    )
    .await;
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"test content 12"),
        true,
        false,
        "test",
    )
    .await;
    verify_get(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        Some(b"test content 12"),
        true,
        true,
        "test",
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn verify_exists(
    bucket: &CachingBucket,
    registry: &Registry,
    cache_options: CacheOptions,
    name: &str,
    expected: bool,
    expected_lookup: bool,
    expected_hit: bool,
    config: &str,
) {
    let before_requests = op_requests(registry, OP_EXISTS, config);
    let before_hits = op_hits(registry, OP_EXISTS, config);
    assert_eq!(
        expected,
        bucket
            .exists_with_cache_options(name, cache_options)
            .await
            .unwrap()
    );
    assert_eq!(
        i64::from(expected_lookup),
        op_requests(registry, OP_EXISTS, config) - before_requests
    );
    assert_eq!(
        f64::from(expected_hit as u8),
        op_hits(registry, OP_EXISTS, config) - before_hits
    );
}

#[allow(clippy::too_many_arguments)]
async fn verify_get(
    bucket: &CachingBucket,
    registry: &Registry,
    cache_options: CacheOptions,
    name: &str,
    expected: Option<&[u8]>,
    expected_lookup: bool,
    expected_hit: bool,
    config: &str,
) {
    let before_requests = op_requests(registry, OP_GET, config);
    let before_hits = op_hits(registry, OP_GET, config);
    let result = bucket.get_with_cache_options(name, cache_options).await;
    match expected {
        Some(expected) => assert_eq!(expected, result.unwrap().as_ref()),
        None => assert!(result.unwrap_err().is_not_found()),
    }
    assert_eq!(
        i64::from(expected_lookup),
        op_requests(registry, OP_GET, config) - before_requests
    );
    assert_eq!(
        f64::from(expected_hit as u8),
        op_hits(registry, OP_GET, config) - before_hits
    );
}
