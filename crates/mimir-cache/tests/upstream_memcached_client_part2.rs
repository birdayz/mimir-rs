//! Ported tests for dskit/cache/memcached_client_test.go (part 2).

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::memcache::MemcacheError;
use mimir_cache::memcached_client::MemcachedClient;
use mimir_cache::Cache;

mod support;
use support::{
    bytes_map, ctx, mock_selector, setup_default_memcached_client, strings, test_config,
    ErroringBackend, MockBackend,
};

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_Increment
#[tokio::test]
async fn test_memcached_client_increment() {
    let (client, _) = setup_default_memcached_client();
    client.set_async("foo".to_string(), b"2".to_vec(), Duration::from_secs(10));
    client.wait().await.unwrap();
    let incremented = client.increment(&ctx(), "foo", 1).await.unwrap();
    assert_eq!(3, incremented);
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_Decrement
#[tokio::test]
async fn test_memcached_client_decrement() {
    let (client, _) = setup_default_memcached_client();
    client.set_async("foo".to_string(), b"2".to_vec(), Duration::from_secs(10));
    client.wait().await.unwrap();
    let decremented = client.decrement(&ctx(), "foo", 1).await.unwrap();
    assert_eq!(1, decremented);
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_Touch
#[tokio::test]
async fn test_memcached_client_touch() {
    let (client, backend) = setup_default_memcached_client();
    client.set_async("foo".to_string(), b"bar".to_vec(), Duration::from_secs(10));
    client.wait().await.unwrap();
    client
        .touch(&ctx(), "foo", Duration::from_secs(20))
        .await
        .unwrap();
    assert_eq!(20, backend.values.lock()["foo"].expiration);
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_GetMultiWithCAS
#[tokio::test]
async fn test_memcached_client_get_multi_with_cas() {
    let (client, _) = setup_default_memcached_client();
    client
        .set(&ctx(), "foo", b"bar".to_vec(), Duration::from_secs(60))
        .await
        .unwrap();
    client
        .set(&ctx(), "baz", b"qux".to_vec(), Duration::from_secs(60))
        .await
        .unwrap();
    let (res, err) = client
        .get_multi_with_cas(&ctx(), &strings(&["foo", "baz", "missing"]), &[])
        .await;
    assert!(err.is_none());
    assert_eq!(2, res.len());
    assert_eq!(b"bar".to_vec(), res["foo"].value);
    assert_eq!(b"qux".to_vec(), res["baz"].value);
    assert_ne!(0, res["foo"].cas_id);
    assert_ne!(res["foo"].cas_id, res["baz"].cas_id);

    client
        .set(&ctx(), "foo", b"bar".to_vec(), Duration::from_secs(60))
        .await
        .unwrap();
    let (again, err) = client
        .get_multi_with_cas(&ctx(), &strings(&["foo"]), &[])
        .await;
    assert!(err.is_none());
    assert_ne!(res["foo"].cas_id, again["foo"].cas_id);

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
        .get_multi_with_cas(&ctx(), &strings(&["foo"]), &[])
        .await;
    assert!(res.is_empty());
    assert!(err.unwrap().is_memcache(&backend_err));
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_CompareAndSwap
#[tokio::test]
async fn test_memcached_client_compare_and_swap() {
    async fn setup() -> (MemcachedClient, Arc<MockBackend>, u64) {
        let (client, backend) = setup_default_memcached_client();
        client
            .set(&ctx(), "foo", b"bar".to_vec(), Duration::from_secs(10))
            .await
            .unwrap();
        let (res, err) = client
            .get_multi_with_cas(&ctx(), &strings(&["foo"]), &[])
            .await;
        assert!(err.is_none());
        (client, backend, res["foo"].cas_id)
    }

    let (client, backend, cas_id) = setup().await;
    client
        .compare_and_swap(
            &ctx(),
            "foo",
            b"baz".to_vec(),
            Duration::from_secs(20),
            cas_id,
        )
        .await
        .unwrap();
    {
        let values = backend.values.lock();
        assert_eq!(b"baz".to_vec(), values["foo"].value);
        assert_eq!(20, values["foo"].expiration);
    }

    let (client, backend, cas_id) = setup().await;
    client
        .set(&ctx(), "foo", b"other".to_vec(), Duration::from_secs(10))
        .await
        .unwrap();
    let err = client
        .compare_and_swap(
            &ctx(),
            "foo",
            b"baz".to_vec(),
            Duration::from_secs(20),
            cas_id,
        )
        .await
        .unwrap_err();
    assert!(err.is_cas_conflict());
    assert_eq!(b"other".to_vec(), backend.values.lock()["foo"].value);

    let (client, _, cas_id) = setup().await;
    client
        .compare_and_swap(
            &ctx(),
            "foo",
            b"baz".to_vec(),
            Duration::from_secs(20),
            cas_id,
        )
        .await
        .unwrap();
    let err = client
        .compare_and_swap(
            &ctx(),
            "foo",
            b"qux".to_vec(),
            Duration::from_secs(20),
            cas_id,
        )
        .await
        .unwrap_err();
    assert!(err.is_cas_conflict());

    let (client, _, cas_id) = setup().await;
    client.delete(&ctx(), "foo").await.unwrap();
    let err = client
        .compare_and_swap(
            &ctx(),
            "foo",
            b"baz".to_vec(),
            Duration::from_secs(20),
            cas_id,
        )
        .await
        .unwrap_err();
    assert!(err.is_memcache(&MemcacheError::CacheMiss));

    let (client, _, cas_id) = setup().await;
    let err = client
        .compare_and_swap(
            &ctx(),
            "foo",
            b"baz".to_vec(),
            Duration::from_millis(100),
            cas_id,
        )
        .await
        .unwrap_err();
    assert!(err.is_invalid_ttl());

    let backend = MockBackend::new();
    let mut cfg = test_config();
    cfg.max_item_size = 3;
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
    client
        .set(&ctx(), "foo", b"bar".to_vec(), Duration::from_secs(10))
        .await
        .unwrap();
    let (res, err) = client
        .get_multi_with_cas(&ctx(), &strings(&["foo"]), &[])
        .await;
    assert!(err.is_none());
    let err = client
        .compare_and_swap(
            &ctx(),
            "foo",
            b"too big".to_vec(),
            Duration::from_secs(20),
            res["foo"].cas_id,
        )
        .await
        .unwrap_err();
    assert!(err.is_item_too_large());
    assert_eq!(b"bar".to_vec(), backend.values.lock()["foo"].value);
    let err = client
        .compare_and_swap(
            &ctx(),
            "missing",
            b"too big".to_vec(),
            Duration::from_secs(20),
            42,
        )
        .await
        .unwrap_err();
    assert!(err.is_item_too_large());
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_FlushAll
#[tokio::test]
async fn test_memcached_client_flush_all() {
    let (client, _) = setup_default_memcached_client();
    client.set_multi_async(
        bytes_map(&[("foo", "bar"), ("bar", "baz")]),
        Duration::from_secs(10),
    );
    client.wait().await.unwrap();
    assert!(!client
        .get_multi(&ctx(), &strings(&["foo", "bar"]), &[])
        .await
        .is_empty());
    client.flush_all(&ctx()).await.unwrap();
    assert!(client
        .get_multi(&ctx(), &strings(&["foo", "bar"]), &[])
        .await
        .is_empty());
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_Delete
#[tokio::test]
async fn test_memcached_client_delete() {
    let (client, _) = setup_default_memcached_client();
    client.set_async("foo".to_string(), b"bar".to_vec(), Duration::from_secs(10));
    client.wait().await.unwrap();
    assert_eq!(
        bytes_map(&[("foo", "bar")]),
        client.get_multi(&ctx(), &strings(&["foo"]), &[]).await
    );
    client.delete(&ctx(), "foo").await.unwrap();
    assert!(client
        .get_multi(&ctx(), &strings(&["foo"]), &[])
        .await
        .is_empty());
}

// Upstream: github.com/grafana/dskit/cache/memcached_client_test.go::TestMemcachedClient_Name
#[tokio::test]
async fn test_memcached_client_name() {
    let (client, _) = setup_default_memcached_client();
    assert_eq!("test", client.name());
}
