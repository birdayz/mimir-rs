//! Ported tests for dskit/cache/lru_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{Cache, ErroringMockCache, LruCache, MockCache};

mod support;
use support::{bytes_map, ctx, strings};

fn new_lru(backend: Arc<dyn Cache>, max: usize) -> LruCache {
    LruCache::wrap(backend, "test", None, max, Duration::from_secs(7200), None).unwrap()
}

// Upstream: github.com/grafana/dskit/cache/lru_test.go::TestLRUCache_StoreFetchDelete
#[tokio::test]
async fn test_lru_cache_store_fetch_delete() {
    let mock = Arc::new(MockCache::new());
    mock.set_multi_async(bytes_map(&[("buzz", "buzz")]), Duration::from_secs(3600));

    let lru = new_lru(mock, 10000);
    lru.set_multi_async(
        bytes_map(&[("foo", "bar"), ("bar", "baz")]),
        Duration::from_secs(60),
    );
    lru.set_multi_async(bytes_map(&[("expired", "expired")]), Duration::from_secs(0));

    let result = lru
        .get_multi(&ctx(), &strings(&["buzz", "foo", "bar", "expired"]), &[])
        .await;
    assert_eq!(
        bytes_map(&[("buzz", "buzz"), ("foo", "bar"), ("bar", "baz")]),
        result
    );

    let item = lru.get_entry("buzz").unwrap();
    assert_eq!(b"buzz".to_vec(), item.data);
    assert!(item.expires_at > std::time::Instant::now() + Duration::from_secs(3600));

    assert_eq!(3.0, lru.item_count());
    assert_eq!(2.0, lru.hits());
    assert_eq!(4.0, lru.requests());

    lru.delete(&ctx(), "buzz").await.unwrap();
    let value = lru.get_multi(&ctx(), &strings(&["buzz"]), &[]).await;
    assert!(value.is_empty());
    assert_eq!(2.0, lru.item_count());
    assert_eq!(2.0, lru.hits());
    assert_eq!(5.0, lru.requests());
}

// Upstream: github.com/grafana/dskit/cache/lru_test.go::TestLRUCache_Evictions
#[tokio::test]
async fn test_lru_cache_evictions() {
    let lru = new_lru(Arc::new(MockCache::new()), 2);
    lru.set_multi_async(
        bytes_map(&[
            ("key_1", "value_1"),
            ("key_2", "value_2"),
            ("key_3", "value_3"),
        ]),
        Duration::from_secs(60),
    );
    assert_eq!(2.0, lru.item_count());
}

// Upstream: github.com/grafana/dskit/cache/lru_test.go::TestLRUCache_SetAdd
#[tokio::test]
async fn test_lru_cache_set_add() {
    let ctx = ctx();
    let lru = new_lru(Arc::new(MockCache::new()), 10);

    assert!(lru
        .set(&ctx, "key_1", b"value_1".to_vec(), Duration::from_secs(60))
        .await
        .is_ok());
    assert!(lru
        .set(&ctx, "key_2", b"value_2".to_vec(), Duration::from_secs(60))
        .await
        .is_ok());
    assert!(lru
        .set(&ctx, "key_3", b"value_3".to_vec(), Duration::from_secs(60))
        .await
        .is_ok());
    assert!(lru
        .add(
            &ctx,
            "key_1",
            b"value_1_2".to_vec(),
            Duration::from_secs(60)
        )
        .await
        .unwrap_err()
        .is_not_stored());
    assert_eq!(3.0, lru.item_count());

    let result = lru
        .get_multi(&ctx, &strings(&["key_1", "key_2", "key_3"]), &[])
        .await;
    assert_eq!(
        bytes_map(&[
            ("key_1", "value_1"),
            ("key_2", "value_2"),
            ("key_3", "value_3"),
        ]),
        result
    );

    let item = lru.get_entry("key_1").unwrap();
    assert_eq!(b"value_1".to_vec(), item.data);
}

// Upstream: github.com/grafana/dskit/cache/lru_test.go::TestLRUCache_GetMultiWithError
#[tokio::test]
async fn test_lru_cache_get_multi_with_error() {
    let mock = Arc::new(MockCache::new());
    mock.set_multi_async(
        bytes_map(&[("backend", "backend-value")]),
        Duration::from_secs(3600),
    );

    let lru = new_lru(mock, 10000);
    lru.set_multi_async(bytes_map(&[("lru", "lru-value")]), Duration::from_secs(60));

    let (result, err) = lru
        .get_multi_with_error(&ctx(), &strings(&["lru", "backend", "missing"]), &[])
        .await;
    assert!(err.is_none());
    assert_eq!(
        bytes_map(&[("lru", "lru-value"), ("backend", "backend-value")]),
        result
    );
}

// Upstream: github.com/grafana/dskit/cache/lru_test.go::TestLRUCache_GetMultiWithError_PropagatesError
#[tokio::test]
async fn test_lru_cache_get_multi_with_error_propagates_error() {
    let backend_err = mimir_cache::CacheError::Other("backend error".to_string());
    let backend = Arc::new(ErroringMockCache::new(backend_err.clone()));
    let lru = new_lru(backend, 10000);

    let (result, err) = lru
        .get_multi_with_error(&ctx(), &strings(&["missing"]), &[])
        .await;
    assert!(result.is_empty());
    assert!(err.unwrap().is(&backend_err));
}
