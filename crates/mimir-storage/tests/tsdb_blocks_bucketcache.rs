//! Upstream test ports for pkg/storage/tsdb/bucketcache/caching_bucket_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_storage::bucket::BucketClient;
use mimir_storage::tsdb_blocks::bucketcache::{
    merge_ranges, new_cache_key_builder, ByteRange, CacheHandle, CacheOptions, CachingBucket,
    CachingBucketConfig, IterOptions, JSONIterCodec, MockRemoteCache, INVALIDATION_LOCK_TTL,
    OP_EXISTS, OP_GET_RANGE, OP_ITER, ORIGIN_BUCKET, ORIGIN_CACHE,
};
use prometheus::Registry;

const BUCKET_ID: &str = "test";
const HOUR: Duration = Duration::from_secs(3600);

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

fn fetched_bytes(registry: &Registry, origin: &str, config: &str) -> i64 {
    metric_value(
        registry,
        "thanos_store_bucket_cache_getrange_fetched_bytes_total",
        &[("origin", origin), ("config", config)],
    ) as i64
}

fn refetched_bytes(registry: &Registry, origin: &str, config: &str) -> i64 {
    metric_value(
        registry,
        "thanos_store_bucket_cache_getrange_refetched_bytes_total",
        &[("origin", origin), ("config", config)],
    ) as i64
}

#[tokio::test]
async fn test_chunks_caching() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestChunksCaching
    const LENGTH: i64 = 1024 * 1024;
    const SUBRANGE: i64 = 16000;

    let data: Vec<u8> = (0..LENGTH).map(|ix| ix as u8).collect();
    let name = "/test/chunks/000001";
    let underlying = new_bucket();
    underlying.upload(name, data).await.unwrap();
    let (mock, cache) = new_cache();
    let key_gen = new_cache_key_builder(BUCKET_ID, name);

    struct Case {
        name: &'static str,
        offset: i64,
        length: i64,
        max_requests: i64,
        skip_lookup: bool,
        skip_store: bool,
        expected_length: i64,
        expected_fetched: i64,
        expected_cached: i64,
        expected_refetched: i64,
        expected_requests: i64,
        expected_hits: f64,
    }

    let cases = [
        Case {
            name: "basic test",
            offset: 555555,
            length: 55555,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: 55555,
            expected_fetched: 5 * SUBRANGE,
            expected_cached: 0,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 0.0,
        },
        Case {
            name: "same request will hit all subranges in the cache",
            offset: 555555,
            length: 55555,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: 55555,
            expected_fetched: 0,
            expected_cached: 5 * SUBRANGE,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 1.0,
        },
        Case {
            name: "request data close to the end of object",
            offset: LENGTH - 10,
            length: 3000,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: 10,
            expected_fetched: 8576,
            expected_cached: 0,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 0.0,
        },
        Case {
            name: "another request data close to the end of object, cached by previous test",
            offset: 1040100,
            length: SUBRANGE,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: 8476,
            expected_fetched: 0,
            expected_cached: 8576,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 1.0,
        },
        Case {
            name: "entire object, combination of cached and uncached subranges",
            offset: 0,
            length: LENGTH,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: LENGTH,
            expected_fetched: 60 * SUBRANGE,
            expected_cached: 5 * SUBRANGE + 8576,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 0.09,
        },
        Case {
            name: "entire object again, everything is cached",
            offset: 0,
            length: LENGTH,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: LENGTH,
            expected_fetched: 0,
            expected_cached: LENGTH,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 1.0,
        },
        Case {
            name: "entire object again, nothing is cached",
            offset: 0,
            length: LENGTH,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: LENGTH,
            expected_fetched: LENGTH,
            expected_cached: 0,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 0.0,
        },
        Case {
            name: "missing first subranges",
            offset: 0,
            length: 10 * SUBRANGE,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: 10 * SUBRANGE,
            expected_fetched: 3 * SUBRANGE,
            expected_cached: 7 * SUBRANGE,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 7.0 / 10.0,
        },
        Case {
            name: "missing last subranges",
            offset: 0,
            length: 10 * SUBRANGE,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: 10 * SUBRANGE,
            expected_fetched: 3 * SUBRANGE,
            expected_cached: 7 * SUBRANGE,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 7.0 / 10.0,
        },
        Case {
            name: "missing middle subranges",
            offset: 0,
            length: 10 * SUBRANGE,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: 10 * SUBRANGE,
            expected_fetched: 3 * SUBRANGE,
            expected_cached: 7 * SUBRANGE,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 7.0 / 10.0,
        },
        Case {
            name: "missing everything except middle subranges",
            offset: 0,
            length: 10 * SUBRANGE,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: 10 * SUBRANGE,
            expected_fetched: 7 * SUBRANGE,
            expected_cached: 3 * SUBRANGE,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 3.0 / 10.0,
        },
        Case {
            name: "missing everything except middle subranges, one subrequest only",
            offset: 0,
            length: 10 * SUBRANGE,
            max_requests: 1,
            skip_lookup: false,
            skip_store: false,
            expected_length: 10 * SUBRANGE,
            expected_fetched: 7 * SUBRANGE,
            expected_cached: 3 * SUBRANGE,
            expected_refetched: 3 * SUBRANGE,
            expected_requests: 1,
            expected_hits: 3.0 / 10.0,
        },
        Case {
            name: "missing everything except middle subranges, two subrequests",
            offset: 0,
            length: 10 * SUBRANGE,
            max_requests: 2,
            skip_lookup: false,
            skip_store: false,
            expected_length: 10 * SUBRANGE,
            expected_fetched: 7 * SUBRANGE,
            expected_cached: 3 * SUBRANGE,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 3.0 / 10.0,
        },
        Case {
            name: "should skip cache look but store the subranges to cache when cache lookup is disabled",
            offset: 0,
            length: LENGTH,
            max_requests: 0,
            skip_lookup: true,
            skip_store: false,
            expected_length: LENGTH,
            expected_fetched: LENGTH,
            expected_cached: 0,
            expected_refetched: 0,
            expected_requests: 0,
            expected_hits: 0.0,
        },
        Case {
            name: "should have cached subranges in the previous call even if cache lookup was disabled",
            offset: 0,
            length: LENGTH,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: LENGTH,
            expected_fetched: 0,
            expected_cached: LENGTH,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 1.0,
        },
        Case {
            name: "should skip cache lookup and not store the subranges to cache when cache lookup and store are disabled",
            offset: 0,
            length: LENGTH,
            max_requests: 0,
            skip_lookup: true,
            skip_store: true,
            expected_length: LENGTH,
            expected_fetched: 0,
            expected_cached: 0,
            expected_refetched: 0,
            expected_requests: 0,
            expected_hits: 0.0,
        },
        Case {
            name: "should not have cached subranges in the previous call if cache lookup and store were disabled",
            offset: 0,
            length: LENGTH,
            max_requests: 0,
            skip_lookup: false,
            skip_store: false,
            expected_length: LENGTH,
            expected_fetched: LENGTH,
            expected_cached: 0,
            expected_refetched: 0,
            expected_requests: 1,
            expected_hits: 0.0,
        },
    ];

    for (ix, tc) in cases.into_iter().enumerate() {
        match ix {
            6 | 13 | 15 => mock.flush(),
            7 => {
                for i in 0..3 {
                    cache
                        .delete(key_gen.object_subrange(i * SUBRANGE, (i + 1) * SUBRANGE))
                        .await
                        .unwrap();
                }
            }
            8 => {
                for i in 7..10 {
                    cache
                        .delete(key_gen.object_subrange(i * SUBRANGE, (i + 1) * SUBRANGE))
                        .await
                        .unwrap();
                }
            }
            9 => {
                for i in 3..6 {
                    cache
                        .delete(key_gen.object_subrange(i * SUBRANGE, (i + 1) * SUBRANGE))
                        .await
                        .unwrap();
                }
            }
            10 => {
                for i in 0..10 {
                    if i > 0 && i % 3 == 0 {
                        continue;
                    }
                    cache
                        .delete(key_gen.object_subrange(i * SUBRANGE, (i + 1) * SUBRANGE))
                        .await
                        .unwrap();
                }
            }
            11 => {
                for i in 0..10 {
                    if i == 3 || i == 5 || i == 7 {
                        continue;
                    }
                    cache
                        .delete(key_gen.object_subrange(i * SUBRANGE, (i + 1) * SUBRANGE))
                        .await
                        .unwrap();
                }
            }
            12 => {
                for i in 0..10 {
                    if i == 5 || i == 6 || i == 7 {
                        continue;
                    }
                    cache
                        .delete(key_gen.object_subrange(i * SUBRANGE, (i + 1) * SUBRANGE))
                        .await
                        .unwrap();
                }
            }
            _ => {}
        }

        let mut cfg = CachingBucketConfig::new();
        cfg.cache_get_range(
            "chunks",
            cache.clone(),
            |name| name.ends_with("/chunks/000001"),
            SUBRANGE,
            cache.clone(),
            HOUR,
            HOUR,
            tc.max_requests,
        );
        let (bucket, registry) = caching_bucket(underlying.clone(), cfg);
        let cache_options = CacheOptions {
            skip_cache_lookup: tc.skip_lookup,
            skip_cache_store: tc.skip_store,
        };
        let before_requests = op_requests(&registry, OP_GET_RANGE, "chunks");
        let before_hits = op_hits(&registry, OP_GET_RANGE, "chunks");
        let before_cached = fetched_bytes(&registry, ORIGIN_CACHE, "chunks");
        let before_fetched = fetched_bytes(&registry, ORIGIN_BUCKET, "chunks");
        let before_refetched = refetched_bytes(&registry, ORIGIN_CACHE, "chunks");
        let read = bucket
            .get_range_with_cache_options(name, tc.offset, tc.length, cache_options)
            .await
            .unwrap();
        assert_eq!(tc.expected_length, read.len() as i64, "{}", tc.name);
        for (pos, byte) in read.iter().enumerate() {
            assert_eq!(
                (pos as u8).wrapping_add(tc.offset as u8),
                *byte,
                "{}: {pos}",
                tc.name
            );
        }
        assert_eq!(
            tc.expected_requests,
            op_requests(&registry, OP_GET_RANGE, "chunks") - before_requests,
            "{}",
            tc.name
        );
        let hit_delta = op_hits(&registry, OP_GET_RANGE, "chunks") - before_hits;
        assert!(
            (tc.expected_hits - hit_delta).abs() < 0.01,
            "{}: expected {}, got {hit_delta}",
            tc.name,
            tc.expected_hits
        );
        assert_eq!(
            tc.expected_cached,
            fetched_bytes(&registry, ORIGIN_CACHE, "chunks") - before_cached,
            "{}",
            tc.name
        );
        assert_eq!(
            tc.expected_fetched,
            fetched_bytes(&registry, ORIGIN_BUCKET, "chunks") - before_fetched,
            "{}",
            tc.name
        );
        assert_eq!(
            tc.expected_refetched,
            refetched_bytes(&registry, ORIGIN_CACHE, "chunks") - before_refetched,
            "{}",
            tc.name
        );
    }
}

#[test]
fn test_merge_ranges() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestMergeRanges
    let range = |start, end| ByteRange { start, end };
    assert_eq!(Vec::<ByteRange>::new(), merge_ranges(Vec::new(), 0));
    assert_eq!(
        vec![range(0, 200), range(500, 1000)],
        merge_ranges(vec![range(0, 100), range(100, 200), range(500, 1000)], 0)
    );
    assert_eq!(
        vec![range(0, 100), range(500, 1000)],
        merge_ranges(vec![range(0, 100), range(500, 1000)], 300)
    );
    assert_eq!(
        vec![range(0, 1000)],
        merge_ranges(vec![range(0, 100), range(500, 1000)], 400)
    );
}

#[tokio::test]
async fn test_invalid_offset_and_length() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestInvalidOffsetAndLength
    let (_, cache) = new_cache();
    let mut cfg = CachingBucketConfig::new();
    cfg.cache_get_range(
        "chunks",
        cache.clone(),
        |_| true,
        10000,
        cache,
        HOUR,
        HOUR,
        3,
    );
    let (bucket, _) = caching_bucket(new_bucket(), cfg);

    assert!(bucket.get_range("test", -1, 1000).await.is_err());
    assert!(bucket.get_range("test", 100, -1).await.is_err());
}

async fn verify_iter(
    bucket: &CachingBucket,
    registry: &Registry,
    cache_options: CacheOptions,
    expected_files: &[&str],
    expected_lookup: bool,
    expected_hit: bool,
) {
    let before_requests = op_requests(registry, OP_ITER, "dirs");
    let before_hits = op_hits(registry, OP_ITER, "dirs");
    let mut actual = bucket
        .iter_with_cache_options("/", IterOptions::default(), cache_options)
        .await
        .unwrap();
    actual.sort();
    assert_eq!(expected_files, actual);
    assert_eq!(
        i64::from(expected_lookup),
        op_requests(registry, OP_ITER, "dirs") - before_requests
    );
    assert_eq!(
        f64::from(expected_hit as u8),
        op_hits(registry, OP_ITER, "dirs") - before_hits
    );
}

#[tokio::test]
async fn test_cached_iter() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestCachedIter
    let underlying = new_bucket();
    for (name, data) in [
        ("/file-1", "hej"),
        ("/file-2", "ahoj"),
        ("/file-3", "hello"),
        ("/file-4", "ciao"),
    ] {
        underlying.upload(name, data).await.unwrap();
    }
    let (mock, cache) = new_cache();
    let mut cfg = CachingBucketConfig::new();
    cfg.cache_iter(
        "dirs",
        cache.clone(),
        |_| true,
        Duration::from_secs(300),
        Arc::new(JSONIterCodec),
    );
    let (bucket, registry) = caching_bucket(underlying.clone(), cfg);
    let mut all = vec!["file-1", "file-2", "file-3", "file-4"];

    verify_iter(&bucket, &registry, CacheOptions::none(), &all, true, false).await;
    underlying.upload("/file-5", "nazdar").await.unwrap();
    verify_iter(&bucket, &registry, CacheOptions::none(), &all, true, true).await;

    mock.flush();
    all.push("file-5");
    verify_iter(&bucket, &registry, CacheOptions::none(), &all, true, false).await;

    underlying.upload("/file-6", "world").await.unwrap();
    verify_iter(&bucket, &registry, CacheOptions::none(), &all, true, true).await;
    all.push("file-6");
    verify_iter(
        &bucket,
        &registry,
        CacheOptions::skip_lookup(),
        &all,
        false,
        false,
    )
    .await;
    verify_iter(&bucket, &registry, CacheOptions::none(), &all, true, true).await;

    mock.flush();
    verify_iter(&bucket, &registry, CacheOptions::none(), &all, true, false).await;
    underlying.upload("/file-7", "mundo").await.unwrap();
    verify_iter(&bucket, &registry, CacheOptions::none(), &all, true, true).await;
    let cached = all.clone();
    all.push("file-7");
    verify_iter(
        &bucket,
        &registry,
        CacheOptions::skip_all(),
        &all,
        false,
        false,
    )
    .await;
    verify_iter(
        &bucket,
        &registry,
        CacheOptions::none(),
        &cached,
        true,
        true,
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

#[tokio::test]
async fn test_exists() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestExists
    let underlying = new_bucket();
    let (mock, cache) = new_cache();
    let mut cfg = CachingBucketConfig::new();
    cfg.cache_exists(
        "test",
        cache.clone(),
        |_| true,
        Duration::from_secs(600),
        Duration::from_secs(120),
    );
    let (bucket, registry) = caching_bucket(underlying.clone(), cfg);

    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        false,
        true,
        false,
        "test",
    )
    .await;
    underlying.upload("/object-1", "hej").await.unwrap();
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
    mock.flush();
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        true,
        true,
        false,
        "test",
    )
    .await;
    underlying.delete("/object-1").await.unwrap();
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
    mock.flush();
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        false,
        true,
        false,
        "test",
    )
    .await;

    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-2",
        false,
        true,
        false,
        "test",
    )
    .await;
    underlying.upload("/object-2", "hej").await.unwrap();
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-2",
        false,
        true,
        true,
        "test",
    )
    .await;
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::skip_lookup(),
        "/object-2",
        true,
        false,
        false,
        "test",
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
        "test",
    )
    .await;

    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        false,
        true,
        false,
        "test",
    )
    .await;
    underlying.upload("/object-3", "hej").await.unwrap();
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-3",
        false,
        true,
        true,
        "test",
    )
    .await;
    mock.advance(2 * INVALIDATION_LOCK_TTL);
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::skip_all(),
        "/object-3",
        true,
        false,
        false,
        "test",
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
        "test",
    )
    .await;
}

#[tokio::test]
async fn test_exists_caching_disabled() {
    // Upstream: pkg/storage/tsdb/bucketcache/caching_bucket_test.go::TestExistsCachingDisabled
    let underlying = new_bucket();
    let (_, cache) = new_cache();
    let mut cfg = CachingBucketConfig::new();
    cfg.cache_exists(
        "test",
        cache.clone(),
        |_| false,
        Duration::from_secs(600),
        Duration::from_secs(120),
    );
    let (bucket, registry) = caching_bucket(underlying.clone(), cfg);

    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        false,
        false,
        false,
        "test",
    )
    .await;
    underlying.upload("/object-1", "hej").await.unwrap();
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        true,
        false,
        false,
        "test",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::skip_lookup(),
        "/object-1",
        true,
        false,
        false,
        "test",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::skip_all(),
        "/object-1",
        true,
        false,
        false,
        "test",
    )
    .await;
    underlying.delete("/object-1").await.unwrap();
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::none(),
        "/object-1",
        false,
        false,
        false,
        "test",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::skip_lookup(),
        "/object-1",
        false,
        false,
        false,
        "test",
    )
    .await;
    verify_exists(
        &bucket,
        &registry,
        CacheOptions::skip_all(),
        "/object-1",
        false,
        false,
        false,
        "test",
    )
    .await;
}
