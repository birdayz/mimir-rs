//! Regression tests for thread-local key-hash scratch retention and
//! partial-batch failures of the memcached pair API.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use prometheus::Registry;

use super::*;

fn large_distinct_batch(count: usize) -> Vec<(String, Vec<u8>)> {
    (0..count)
        .map(|i| (format!("key-{i}"), vec![0u8; i % 7 + 1]))
        .collect()
}

#[test]
fn oversized_key_hash_scratch_is_released_after_each_batch() {
    let items = large_distinct_batch(5_000);
    assert_eq!(distinct_key_count(&items), 5_000);
    KEY_HASH_SCRATCH.with(|cell| assert_eq!(cell.borrow().capacity(), 0));

    let mut expected = 0;
    for (_, value) in &items {
        expected += value.len();
    }
    assert_eq!(distinct_value_bytes(&items), expected);
    KEY_HASH_SCRATCH.with(|cell| assert_eq!(cell.borrow().capacity(), 0));

    assert_eq!(distinct_key_count(&items[..1]), 1);
    KEY_HASH_SCRATCH.with(|cell| assert_eq!(cell.borrow().capacity(), 0));
}

#[test]
fn colliding_hashes_use_exact_key_accounting_and_last_value_wins() {
    let constant_hash = |_: &str| 42u64;
    let items = vec![
        ("k1".to_string(), vec![0u8; 1]),
        ("k2".to_string(), vec![0u8; 2]),
    ];
    assert_eq!(distinct_key_count_with_hash(&items, constant_hash), 2);
    assert_eq!(distinct_value_bytes_with_hash(&items, constant_hash), 3);

    let replaced = vec![
        ("k1".to_string(), vec![0u8; 4]),
        ("k2".to_string(), vec![0u8; 2]),
        ("k1".to_string(), vec![0u8; 5]),
    ];
    assert_eq!(distinct_key_count_with_hash(&replaced, constant_hash), 2);
    assert_eq!(distinct_value_bytes_with_hash(&replaced, constant_hash), 7);

    let mut oracle: HashMap<&str, usize> = HashMap::new();
    for (key, value) in &replaced {
        oracle.insert(key.as_str(), value.len());
    }
    assert_eq!(oracle.len(), 2);
    assert_eq!(oracle.values().sum::<usize>(), 7);
}

#[derive(Debug)]
struct TestAddr;

impl NetAddr for TestAddr {
    fn network(&self) -> &str {
        "tcp"
    }

    fn as_string(&self) -> String {
        "127.0.0.1:11211".to_string()
    }
}

struct OneServerSelector;

impl ServerSelector for OneServerSelector {
    fn pick_server(&self, _key: &str) -> Result<Arc<dyn NetAddr>, MemcacheError> {
        Ok(Arc::new(TestAddr))
    }

    fn single_server(&self) -> std::option::Option<Arc<dyn NetAddr>> {
        Some(Arc::new(TestAddr))
    }

    fn each(
        &self,
        f: &mut dyn FnMut(Arc<dyn NetAddr>) -> Result<(), MemcacheError>,
    ) -> Result<(), MemcacheError> {
        f(Arc::new(TestAddr))
    }
}

impl UpdatableServerSelector for OneServerSelector {
    fn set_servers(&self, _servers: &[String]) -> Result<(), MemcacheError> {
        Ok(())
    }
}

/// The first batch (keys a, b) fails; the second batch (c, d) returns
/// duplicate records so distinct-hit accounting is exercised on a partial result.
struct PartialBatchBackend {
    calls: AtomicUsize,
}

#[async_trait]
impl MemcachedClientBackend for PartialBatchBackend {
    async fn get_multi(
        &self,
        _ctx: &CacheContext,
        _keys: &[String],
        _opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Arc<Item>>, MemcacheError> {
        panic!("pair API must use get_multi_value_pairs")
    }

    async fn get_multi_value_pairs(
        &self,
        _ctx: &CacheContext,
        keys: &[String],
        _opts: &[MemcacheOption],
    ) -> Result<Vec<(String, Vec<u8>)>, MemcacheError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if keys.iter().any(|key| key == "a") {
            return Err(MemcacheError::ServerError("scripted batch failure".into()));
        }
        assert_eq!(keys, &["c".to_string(), "d".to_string()]);
        Ok(vec![
            ("c".to_string(), vec![1]),
            ("d".to_string(), vec![2]),
            ("c".to_string(), vec![3]),
            ("c".to_string(), vec![4]),
        ])
    }

    async fn set(&self, _item: &Item) -> Result<(), MemcacheError> {
        panic!("unused")
    }

    async fn add(&self, _item: &Item) -> Result<(), MemcacheError> {
        panic!("unused")
    }

    async fn delete(&self, _key: &str) -> Result<(), MemcacheError> {
        panic!("unused")
    }

    async fn decrement(&self, _key: &str, _delta: u64) -> Result<u64, MemcacheError> {
        panic!("unused")
    }

    async fn increment(&self, _key: &str, _delta: u64) -> Result<u64, MemcacheError> {
        panic!("unused")
    }

    async fn touch(&self, _key: &str, _seconds: i32) -> Result<(), MemcacheError> {
        panic!("unused")
    }

    async fn close(&self) {}

    async fn compare_and_swap(&self, _item: &Item) -> Result<(), MemcacheError> {
        panic!("unused")
    }

    async fn flush_all(&self) -> Result<(), MemcacheError> {
        panic!("unused")
    }
}

fn partial_batch_client() -> (MemcachedClient, Arc<PartialBatchBackend>) {
    let backend = Arc::new(PartialBatchBackend {
        calls: AtomicUsize::new(0),
    });
    let client = MemcachedClient::new_client(
        None,
        backend.clone(),
        Arc::new(OneServerSelector),
        MemcachedClientConfig {
            max_get_multi_batch_size: 2,
            timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            ..Default::default()
        },
        Some(MetricsRegistry::new(Registry::new())),
        "partial-batch-test",
        None,
    )
    .unwrap();
    (client, backend)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pair_api_returns_successful_batches_and_error_together() {
    let (client, backend) = partial_batch_client();
    let keys: Vec<String> = ["a", "b", "c", "d"]
        .iter()
        .map(|key| key.to_string())
        .collect();
    let expected_pairs = vec![
        ("c".to_string(), vec![1]),
        ("d".to_string(), vec![2]),
        ("c".to_string(), vec![3]),
        ("c".to_string(), vec![4]),
    ];

    let requests_before = client.metrics.requests.get();
    let hits_before = client.metrics.hits.get();
    let (pairs, err) = client
        .get_multi_value_pairs(&CacheContext::background(), &keys, &[])
        .await;
    assert_eq!(pairs, expected_pairs);
    assert_eq!(
        err,
        Some(CacheError::Memcache(MemcacheError::ServerError(
            "scripted batch failure".into()
        )))
    );
    assert_eq!(backend.calls.load(Ordering::SeqCst), 2);
    assert_eq!(client.metrics.requests.get() - requests_before, 4.0);
    assert_eq!(client.metrics.hits.get() - hits_before, 2.0);

    let requests_before = client.metrics.requests.get();
    let hits_before = client.metrics.hits.get();
    let (hits, inner_err) = client
        .get_multi_values_inner(&CacheContext::background(), &keys, &[])
        .await;
    assert_eq!(
        inner_err,
        Some(CacheError::Memcache(MemcacheError::ServerError(
            "scripted batch failure".into()
        )))
    );
    assert_eq!(
        hits,
        HashMap::from([("c".to_string(), vec![4]), ("d".to_string(), vec![2]),])
    );
    assert_eq!(client.metrics.requests.get() - requests_before, 4.0);
    assert_eq!(client.metrics.hits.get() - hits_before, 2.0);
}
