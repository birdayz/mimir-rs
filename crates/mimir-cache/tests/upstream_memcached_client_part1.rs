//! Ported tests for dskit/cache/memcached_client_test.go (part 1).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_cache::memcache::{Item, MemcacheError};
use mimir_cache::memcached_client::MemcachedClient;
use mimir_cache::Cache;

mod support;
use support::{
    bytes_map, ctx, mock_selector, setup_default_memcached_client, strings, test_config,
    ErroringBackend, MockBackend, NopAllocator, SelectiveErrorBackend,
};

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_SetAsync
#[tokio::test]
async fn test_memcached_client_set_async() {
    let (client, _) = setup_default_memcached_client();
    client.set_async("foo".to_string(), b"bar".to_vec(), Duration::from_secs(10));
    client.wait().await.unwrap();
    assert_eq!(
        bytes_map(&[("foo", "bar")]),
        client.get_multi(&ctx(), &strings(&["foo"]), &[]).await
    );

    let (client, _) = setup_default_memcached_client();
    client.set_async(
        "foo".to_string(),
        b"bar".to_vec(),
        Duration::from_millis(100),
    );
    client.wait().await.unwrap();
    assert!(client
        .get_multi(&ctx(), &strings(&["foo"]), &[])
        .await
        .is_empty());

    let (client, _) = setup_default_memcached_client();
    client.set_async("foo".to_string(), b"bar".to_vec(), Duration::ZERO);
    client.wait().await.unwrap();
    assert_eq!(
        bytes_map(&[("foo", "bar")]),
        client.get_multi(&ctx(), &strings(&["foo"]), &[]).await
    );
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_Set
#[tokio::test]
async fn test_memcached_client_set() {
    let (client, _) = setup_default_memcached_client();
    assert!(client
        .set(&ctx(), "foo", b"bar".to_vec(), Duration::from_secs(60))
        .await
        .is_ok());
    assert_eq!(
        bytes_map(&[("foo", "bar")]),
        client.get_multi(&ctx(), &strings(&["foo"]), &[]).await
    );

    let (client, _) = setup_default_memcached_client();
    let err = client
        .set(&ctx(), "foo", b"bar".to_vec(), Duration::from_millis(100))
        .await
        .unwrap_err();
    assert!(err.is_invalid_ttl());

    let (client, _) = setup_default_memcached_client();
    assert!(client
        .set(&ctx(), "foo", b"bar".to_vec(), Duration::ZERO)
        .await
        .is_ok());
    assert_eq!(
        bytes_map(&[("foo", "bar")]),
        client.get_multi(&ctx(), &strings(&["foo"]), &[]).await
    );
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_Add
#[tokio::test]
async fn test_memcached_client_add() {
    let (client, _) = setup_default_memcached_client();
    assert!(client
        .add(&ctx(), "foo", b"bar".to_vec(), Duration::from_secs(60))
        .await
        .is_ok());

    let (client, backend) = setup_default_memcached_client();
    mimir_cache::memcached_client::MemcachedClientBackend::set(
        &*backend,
        &Item {
            key: "foo".to_string(),
            value: b"baz".to_vec(),
            expiration: 60,
            ..Item::default()
        },
    )
    .await
    .unwrap();
    let err = client
        .add(&ctx(), "foo", b"bar".to_vec(), Duration::from_secs(60))
        .await
        .unwrap_err();
    assert!(err.is_not_stored());
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_GetMulti
#[tokio::test]
async fn test_memcached_client_get_multi() {
    let (client, backend) = setup_default_memcached_client();
    client.set_async("foo".to_string(), b"bar".to_vec(), Duration::from_secs(10));
    client.wait().await.unwrap();
    assert_eq!(
        bytes_map(&[("foo", "bar")]),
        client.get_multi(&ctx(), &strings(&["foo"]), &[]).await
    );
    assert_eq!(0, *backend.allocations.lock());

    let (client, backend) = setup_default_memcached_client();
    client.set_async("foo".to_string(), b"bar".to_vec(), Duration::from_secs(10));
    client.wait().await.unwrap();
    let opts = [mimir_cache::WithAllocator(Arc::new(NopAllocator))];
    assert_eq!(
        bytes_map(&[("foo", "bar")]),
        client.get_multi(&ctx(), &strings(&["foo"]), &opts).await
    );
    assert_eq!(1, *backend.allocations.lock());

    let (mut client, backend) = setup_default_memcached_client();
    client.config_mut().max_get_multi_batch_size = 2;
    client.set_multi_async(
        bytes_map(&[
            ("foo1", "bar1"),
            ("foo2", "bar2"),
            ("foo3", "bar3"),
            ("foo4", "bar4"),
            ("foo5", "bar5"),
        ]),
        Duration::from_secs(10),
    );
    client.wait().await.unwrap();
    assert_eq!(
        bytes_map(&[
            ("foo1", "bar1"),
            ("foo2", "bar2"),
            ("foo3", "bar3"),
            ("foo4", "bar4"),
            ("foo5", "bar5"),
        ]),
        client
            .get_multi(
                &ctx(),
                &strings(&["foo1", "foo2", "foo3", "foo4", "foo5"]),
                &[],
            )
            .await
    );
    assert_eq!(0, *backend.allocations.lock());
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_GetMultiWithError
#[tokio::test]
async fn test_memcached_client_get_multi_with_error() {
    let backend_err = MemcacheError::Other("connection failed".to_string());
    let backend = Arc::new(ErroringBackend {
        inner: MockBackend::new(),
        err: backend_err.clone(),
    });
    let client = MemcachedClient::new_client(
        None,
        backend,
        mock_selector(),
        test_config(),
        None,
        "test",
        None,
    )
    .unwrap();
    let (res, err) = client
        .get_multi_with_error(&ctx(), &strings(&["foo"]), &[])
        .await;
    assert!(res.is_empty());
    assert!(err.unwrap().is_memcache(&backend_err));

    let backend = Arc::new(SelectiveErrorBackend {
        inner: MockBackend::new(),
        fail_on_calls: HashMap::from([(2, backend_err.clone())]),
        call_count: parking_lot::Mutex::new(0),
    });
    let mut cfg = test_config();
    cfg.max_get_multi_batch_size = 1;
    let client = MemcachedClient::new_client(
        None,
        backend.clone(),
        mock_selector(),
        cfg,
        None,
        "test",
        None,
    )
    .unwrap();
    for (key, value) in [("foo", "bar"), ("baz", "qux"), ("abc", "def")] {
        backend.inner.values.lock().insert(
            key.to_string(),
            Item {
                key: key.to_string(),
                value: value.as_bytes().to_vec(),
                ..Item::default()
            },
        );
    }
    let (res, err) = client
        .get_multi_with_error(&ctx(), &strings(&["foo", "baz", "abc"]), &[])
        .await;
    assert!(err.unwrap().is_memcache(&backend_err));
    assert_eq!(2, res.len());
}

// Upstream: github.com/grafana/dskit/cache/memcached_client.go::GetMulti returns the hits of the
// successful batches even when another batch failed.
#[tokio::test]
async fn test_memcached_client_get_multi_keeps_hits_of_successful_batches() {
    let backend_err = MemcacheError::Other("connection failed".to_string());
    let backend = Arc::new(SelectiveErrorBackend {
        inner: MockBackend::new(),
        fail_on_calls: HashMap::from([(2, backend_err)]),
        call_count: parking_lot::Mutex::new(0),
    });
    let mut cfg = test_config();
    cfg.max_get_multi_batch_size = 1;
    let client = MemcachedClient::new_client(
        None,
        backend.clone(),
        mock_selector(),
        cfg,
        None,
        "test",
        None,
    )
    .unwrap();
    for (key, value) in [("foo", "bar"), ("baz", "qux"), ("abc", "def")] {
        backend.inner.values.lock().insert(
            key.to_string(),
            Item {
                key: key.to_string(),
                value: value.as_bytes().to_vec(),
                ..Item::default()
            },
        );
    }
    let hits = client
        .get_multi(&ctx(), &strings(&["foo", "baz", "abc"]), &[])
        .await;
    assert_eq!(2, hits.len());
}
