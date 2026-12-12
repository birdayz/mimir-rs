//! Ported tests for dskit/cache/versioned_test.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{Cache, ErroringMockCache, MockCache, Versioned};

mod support;
use support::{bytes_map, ctx, strings};

// Upstream: github.com/grafana/dskit/cache/versioned_test.go::TestVersioned
#[tokio::test]
async fn test_versioned() {
    let cache = Arc::new(MockCache::new());
    let v1 = Versioned::new(cache.clone(), 1, None);
    let data = bytes_map(&[("hit", "data")]);
    v1.set_multi_async(data.clone(), Duration::from_secs(60));
    let res = v1.get_multi(&ctx(), &strings(&["hit", "miss"]), &[]).await;
    assert_eq!(data, res);
    v1.delete(&ctx(), "hit").await.unwrap();
    let res = v1.get_multi(&ctx(), &strings(&["hit", "miss"]), &[]).await;
    assert_eq!(HashMap::<String, Vec<u8>>::new(), res);

    let cache = Arc::new(MockCache::new());
    let v1 = Versioned::new(cache.clone(), 1, None);
    let v1_data = bytes_map(&[("hit", "first version")]);
    v1.set_multi_async(v1_data.clone(), Duration::from_secs(60));
    let v2 = Versioned::new(cache.clone(), 2, None);
    let v2_data = bytes_map(&[("hit", "second version")]);
    v2.set_multi_async(v2_data.clone(), Duration::from_secs(60));

    assert_eq!(
        v1_data,
        v1.get_multi(&ctx(), &strings(&["hit", "miss"]), &[]).await
    );
    assert_eq!(
        v2_data,
        v2.get_multi(&ctx(), &strings(&["hit", "miss"]), &[]).await
    );

    v1.delete(&ctx(), "hit").await.unwrap();
    assert_eq!(
        HashMap::<String, Vec<u8>>::new(),
        v1.get_multi(&ctx(), &strings(&["hit", "miss"]), &[]).await
    );
    assert_eq!(
        v2_data,
        v2.get_multi(&ctx(), &strings(&["hit", "miss"]), &[]).await
    );
    v2.delete(&ctx(), "hit").await.unwrap();
    assert_eq!(
        HashMap::<String, Vec<u8>>::new(),
        v2.get_multi(&ctx(), &strings(&["hit", "miss"]), &[]).await
    );

    let cache = Arc::new(MockCache::new());
    let v1 = Versioned::new(cache, 1, None);
    let data = bytes_map(&[("hit", "data")]);
    v1.set_multi_async(data.clone(), Duration::from_secs(60));
    let (res, err) = v1
        .get_multi_with_error(&ctx(), &strings(&["hit", "miss"]), &[])
        .await;
    assert!(err.is_none());
    assert_eq!(data, res);

    let backend_err = mimir_cache::CacheError::Other("backend error".to_string());
    let backend = Arc::new(ErroringMockCache::new(backend_err.clone()));
    let v1 = Versioned::new(backend, 1, None);
    let (result, err) = v1
        .get_multi_with_error(&ctx(), &strings(&["key"]), &[])
        .await;
    assert!(result.is_empty());
    assert!(err.unwrap().is(&backend_err));
}
