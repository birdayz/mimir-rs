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

async fn spawn_fake_memcached() -> String {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let (rd, mut wr) = sock.into_split();
                let mut rd = BufReader::new(rd);
                let mut line = String::new();
                loop {
                    line.clear();
                    if rd.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut out = String::new();
                    for key in line.trim_end().split(' ').skip(1) {
                        if !key.starts_with("miss") {
                            let value = format!("v-{key}");
                            out.push_str(&format!("VALUE {key} 0 {}\r\n{value}\r\n", value.len()));
                        }
                    }
                    out.push_str("END\r\n");
                    if wr.write_all(out.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn value_pairs_metrics_match_get_multi_values_with_duplicate_keys() {
    let addr = spawn_fake_memcached().await;
    let config = MemcachedClientConfig {
        addresses: addr,
        max_get_multi_batch_size: 3,
        timeout: Duration::from_secs(5),
        connect_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let client = MemcachedClient::new_with_config(None, "pairs-metrics", config).unwrap();
    let ctx = CacheContext::background();
    let keys: Vec<String> = ["a", "a", "b", "miss1", "b", "c", "a"]
        .iter()
        .map(|key| key.to_string())
        .collect();

    let requests_before = client.metrics.requests.get();
    let hits_before = client.metrics.hits.get();
    let (pairs, err) = client.get_multi_value_pairs(&ctx, &keys, &[]).await;
    assert!(err.is_none());
    let mut pairs = pairs;
    pairs.sort();
    assert_eq!(
        pairs,
        vec![
            ("a".to_string(), b"v-a".to_vec()),
            ("a".to_string(), b"v-a".to_vec()),
            ("a".to_string(), b"v-a".to_vec()),
            ("b".to_string(), b"v-b".to_vec()),
            ("b".to_string(), b"v-b".to_vec()),
            ("c".to_string(), b"v-c".to_vec()),
        ]
    );
    assert_eq!(
        client.metrics.requests.get() - requests_before,
        keys.len() as f64
    );
    assert_eq!(client.metrics.hits.get() - hits_before, 3.0);

    let requests_before = client.metrics.requests.get();
    let hits_before = client.metrics.hits.get();
    let (hits, err) = client.get_multi_values_inner(&ctx, &keys, &[]).await;
    assert!(err.is_none());
    assert_eq!(hits.len(), 3);
    assert_eq!(hits["a"], b"v-a");
    assert_eq!(hits["b"], b"v-b");
    assert_eq!(hits["c"], b"v-c");
    assert_eq!(
        client.metrics.requests.get() - requests_before,
        keys.len() as f64
    );
    assert_eq!(client.metrics.hits.get() - hits_before, 3.0);
    client.stop_client();
}

#[test]
fn key_hash_scratch_is_reused_for_modest_batches_and_released_when_oversized() {
    let items = large_distinct_batch(32);
    for _ in 0..2 {
        assert_eq!(distinct_key_count(&items), 32);
        KEY_HASH_SCRATCH.with(|cell| {
            let seen = cell.borrow();
            assert!(seen.is_empty());
            assert!(seen.capacity() > 0, "scratch must be retained");
            assert!(seen.capacity() <= MAX_KEY_HASH_SCRATCH_CAP);
        });
    }

    let oversized = large_distinct_batch(5_000);
    assert_eq!(distinct_key_count(&oversized), 5_000);
    KEY_HASH_SCRATCH.with(|cell| assert_eq!(cell.borrow().capacity(), 0));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_and_pair_metrics_match_for_duplicate_and_foreign_keys() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let (rd, mut wr) = sock.into_split();
                let mut rd = BufReader::new(rd);
                let mut line = String::new();
                loop {
                    line.clear();
                    if rd.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut out = Vec::new();
                    for key in line.trim_end().split(' ').skip(1) {
                        if !key.starts_with("miss") {
                            let value = format!("v-{key}");
                            out.extend_from_slice(
                                format!("VALUE {key} 0 {}\r\n", value.len()).as_bytes(),
                            );
                            out.extend_from_slice(value.as_bytes());
                            out.extend_from_slice(b"\r\n");
                        }
                    }
                    // A response key the caller never requested must not
                    // affect distinct-key accounting or fail the batch.
                    out.extend_from_slice(b"VALUE foreign 0 1\r\nx\r\n");
                    out.extend_from_slice(b"END\r\n");
                    if wr.write_all(&out).await.is_err() {
                        return;
                    }
                }
            });
        }
    });

    let client = MemcachedClient::new_with_config(
        None,
        "raw-metrics",
        MemcachedClientConfig {
            addresses: addr,
            max_get_multi_batch_size: 3,
            timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            ..Default::default()
        },
    )
    .unwrap();
    let ctx = CacheContext::background();
    let keys: Vec<String> = ["a", "a", "miss", "b", "b"]
        .iter()
        .map(|k| k.to_string())
        .collect();

    let requests_before = client.metrics.requests.get();
    let hits_before = client.metrics.hits.get();
    let operations_before = client
        .metrics
        .operations
        .get_metric_with_label_values(&[OP_GET_MULTI])
        .unwrap()
        .get();
    let data_size = client
        .metrics
        .data_size
        .get_metric_with_label_values(&[OP_GET_MULTI])
        .unwrap();
    let data_count_before = data_size.get_sample_count();
    let data_sum_before = data_size.get_sample_sum();
    let (pairs, err) = client.get_multi_value_pairs(&ctx, &keys, &[]).await;
    assert!(err.is_none());
    assert_eq!(pairs.len(), 6);
    assert!(
        pairs
            .iter()
            .any(|(key, value)| key == "foreign" && value == b"x"),
        "fake response must include the unsolicited foreign key"
    );
    let pair_metrics = (
        client.metrics.requests.get() - requests_before,
        client.metrics.hits.get() - hits_before,
        client
            .metrics
            .operations
            .get_metric_with_label_values(&[OP_GET_MULTI])
            .unwrap()
            .get()
            - operations_before,
        data_size.get_sample_count() - data_count_before,
        data_size.get_sample_sum() - data_sum_before,
    );
    client.stop_client();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let (rd, mut wr) = sock.into_split();
                let mut rd = BufReader::new(rd);
                let mut line = String::new();
                loop {
                    line.clear();
                    if rd.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut out = Vec::new();
                    for key in line.trim_end().split(' ').skip(1) {
                        if !key.starts_with("miss") {
                            let value = format!("v-{key}");
                            out.extend_from_slice(
                                format!("VALUE {key} 0 {}\r\n", value.len()).as_bytes(),
                            );
                            out.extend_from_slice(value.as_bytes());
                            out.extend_from_slice(b"\r\n");
                        }
                    }
                    // A response key the caller never requested must not
                    // affect distinct-key accounting or fail the batch.
                    out.extend_from_slice(b"VALUE foreign 0 1\r\nx\r\n");
                    out.extend_from_slice(b"END\r\n");
                    if wr.write_all(&out).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    let client = MemcachedClient::new_with_config(
        None,
        "raw-metrics-2",
        MemcachedClientConfig {
            addresses: addr,
            max_get_multi_batch_size: 3,
            timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            ..Default::default()
        },
    )
    .unwrap();
    let mut key_bytes = Vec::new();
    let mut spans = Vec::new();
    for key in &keys {
        spans.push((key_bytes.len() as u32, key.len() as u32));
        key_bytes.extend_from_slice(key.as_bytes());
    }
    let requests_before = client.metrics.requests.get();
    let hits_before = client.metrics.hits.get();
    let operations_before = client
        .metrics
        .operations
        .get_metric_with_label_values(&[OP_GET_MULTI])
        .unwrap()
        .get();
    let data_size = client
        .metrics
        .data_size
        .get_metric_with_label_values(&[OP_GET_MULTI])
        .unwrap();
    let data_count_before = data_size.get_sample_count();
    let data_sum_before = data_size.get_sample_sum();
    let (raw, err) = client
        .get_multi_raw_values(&ctx, &key_bytes, &spans, &[])
        .await;
    assert!(err.is_none(), "raw error: {err:?}");
    assert_eq!(raw.entries.len(), 3);
    assert!(
        raw.entries
            .iter()
            .any(|entry| raw.key(entry) == b"foreign" && raw.value(entry) == b"x"),
        "raw response must keep the foreign key for the caller to filter"
    );
    let raw_metrics = (
        client.metrics.requests.get() - requests_before,
        client.metrics.hits.get() - hits_before,
        client
            .metrics
            .operations
            .get_metric_with_label_values(&[OP_GET_MULTI])
            .unwrap()
            .get()
            - operations_before,
        data_size.get_sample_count() - data_count_before,
        data_size.get_sample_sum() - data_sum_before,
    );
    assert_eq!(raw_metrics, pair_metrics);
    client.stop_client();
}

#[derive(Debug)]
struct TwoServerAddr(&'static str);

impl NetAddr for TwoServerAddr {
    fn network(&self) -> &str {
        "tcp"
    }

    fn as_string(&self) -> String {
        self.0.to_string()
    }
}

struct TwoServerSelector {
    a: Arc<dyn NetAddr>,
    b: Arc<dyn NetAddr>,
}

impl ServerSelector for TwoServerSelector {
    fn pick_server(&self, key: &str) -> Result<Arc<dyn NetAddr>, MemcacheError> {
        if key.as_bytes().last().is_some_and(|b| b % 2 == 0) {
            Ok(Arc::clone(&self.a))
        } else {
            Ok(Arc::clone(&self.b))
        }
    }

    fn each(
        &self,
        f: &mut dyn FnMut(Arc<dyn NetAddr>) -> Result<(), MemcacheError>,
    ) -> Result<(), MemcacheError> {
        f(Arc::clone(&self.a))?;
        f(Arc::clone(&self.b))
    }
}

impl UpdatableServerSelector for TwoServerSelector {
    fn set_servers(&self, _servers: &[String]) -> Result<(), MemcacheError> {
        Ok(())
    }
}

#[tokio::test]
async fn raw_span_sorting_matches_string_key_sorting_across_servers() {
    let selector = Arc::new(TwoServerSelector {
        a: Arc::new(TwoServerAddr("a")),
        b: Arc::new(TwoServerAddr("b")),
    });
    let client = MemcachedClient::new_client(
        None,
        Arc::new(PartialBatchBackend {
            calls: AtomicUsize::new(0),
            sets: AtomicUsize::new(0),
            block_next_set: AtomicUsize::new(0),
            release_sets: tokio::sync::Notify::new(),
        }),
        selector,
        MemcachedClientConfig::default(),
        Some(MetricsRegistry::new(Registry::new())),
        "span-sort-test",
        None,
    )
    .unwrap();
    let keys: Vec<String> = ["a", "b", "c", "d", "e", "f"]
        .iter()
        .map(|key| key.to_string())
        .collect();
    let mut key_bytes = Vec::new();
    let mut spans = Vec::new();
    for key in &keys {
        spans.push((key_bytes.len() as u32, key.len() as u32));
        key_bytes.extend_from_slice(key.as_bytes());
    }
    let sorted_spans = client.sort_key_spans_by_server(&key_bytes, &spans);
    let sorted_keys = client.sort_keys_by_server(&keys);
    // Server a gets the even final bytes; server b gets the odd ones. Each
    // server group keeps first-seen key order.
    let expected = vec![
        "a".to_string(),
        "c".to_string(),
        "e".to_string(),
        "b".to_string(),
        "d".to_string(),
        "f".to_string(),
    ];
    assert_eq!(sorted_keys, expected);
    let mut reconstructed = Vec::new();
    for (off, len) in sorted_spans {
        reconstructed
            .push(std::str::from_utf8(&key_bytes[off as usize..(off + len) as usize]).unwrap());
    }
    assert_eq!(reconstructed, vec!["a", "c", "e", "b", "d", "f"]);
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
    sets: AtomicUsize,
    block_next_set: AtomicUsize,
    release_sets: tokio::sync::Notify,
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
        let call = self.sets.fetch_add(1, Ordering::SeqCst);
        if call < self.block_next_set.load(Ordering::SeqCst) {
            self.release_sets.notified().await;
        }
        Ok(())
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
        sets: AtomicUsize::new(0),
        block_next_set: AtomicUsize::new(0),
        release_sets: tokio::sync::Notify::new(),
    });
    let client = MemcachedClient::new_client(
        None,
        backend.clone(),
        Arc::new(OneServerSelector),
        MemcachedClientConfig {
            max_get_multi_batch_size: 2,
            max_async_buffer_size: 1,
            max_async_concurrency: 1,
            max_item_size: 4,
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
async fn set_async_reserves_before_allocating_and_counts_each_drop_once() {
    let (client, backend) = partial_batch_client();
    let skipped = client
        .metrics
        .skipped
        .get_metric_with_label_values(&[OP_SET, REASON_ASYNC_BUFFER_FULL])
        .unwrap();
    let before = skipped.get();

    // Block the only worker inside the first set. The second set occupies the
    // single queue slot; the third must be dropped before it builds a future.
    backend.block_next_set.store(1, Ordering::SeqCst);
    client.set_async_value("blocking".to_string(), vec![1], Duration::ZERO);
    while backend.sets.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    client.set_async_value("queued".to_string(), vec![2], Duration::ZERO);
    // Wait until the queue slot is occupied, so the drop is deterministic.
    while client.queue.reserve().is_ok() {
        tokio::task::yield_now().await;
    }
    client.set_async_value("dropped".to_string(), vec![3], Duration::ZERO);
    assert_eq!(skipped.get() - before, 1.0, "exactly one dropped item");
    assert_eq!(
        backend.sets.load(Ordering::SeqCst),
        1,
        "dropped future never ran"
    );

    backend.release_sets.notify_waiters();
    while backend.sets.load(Ordering::SeqCst) < 2 {
        tokio::task::yield_now().await;
    }
    client.wait().await.unwrap();
    assert_eq!(backend.sets.load(Ordering::SeqCst), 2);
    assert_eq!(skipped.get() - before, 1.0, "no double increment");

    client.set_async_value("too-big".to_string(), vec![0; 8], Duration::ZERO);
    let max_item = client
        .metrics
        .skipped
        .get_metric_with_label_values(&[OP_SET, REASON_MAX_ITEM_SIZE])
        .unwrap();
    assert_eq!(max_item.get(), 1.0);
    client.stop_client();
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

// ---------------------------------------------------------------------------
// W8-SG2: prefixed-id metrics parity with the raw `get_multi_values` path.

#[derive(Clone, Copy, Debug)]
enum MetricResponse {
    HitsAndMisses,
    Foreign,
    ServerErrorSecondBatch,
}

async fn spawn_metric_fake(response: MetricResponse) -> String {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let (rd, mut wr) = sock.into_split();
                let mut rd = BufReader::new(rd);
                let mut line = String::new();
                loop {
                    line.clear();
                    if rd.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let keys: Vec<&str> = line.trim_end().split(' ').skip(1).collect();
                    if matches!(response, MetricResponse::ServerErrorSecondBatch)
                        && keys.contains(&"p:3")
                    {
                        if wr.write_all(b"SERVER_ERROR busy\r\n").await.is_err() {
                            return;
                        }
                        continue;
                    }
                    let mut out = Vec::new();
                    for (index, key) in keys.iter().enumerate() {
                        if matches!(response, MetricResponse::HitsAndMisses) && index % 5 == 0 {
                            continue;
                        }
                        let value = format!("value-{key}");
                        out.extend_from_slice(
                            format!("VALUE {key} 0 {}\r\n", value.len()).as_bytes(),
                        );
                        out.extend_from_slice(value.as_bytes());
                        out.extend_from_slice(b"\r\n");
                    }
                    if matches!(response, MetricResponse::Foreign) {
                        out.extend_from_slice(b"VALUE foreign 0 1\r\nx\r\n");
                    }
                    out.extend_from_slice(b"END\r\n");
                    if wr.write_all(&out).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

#[derive(Debug, Clone, PartialEq)]
struct MetricSnapshot {
    requests: f64,
    hits: f64,
    operations: f64,
    failures: Vec<(String, f64)>,
    data_size_count: u64,
    data_size_sum: f64,
    servers_touched_count: u64,
    servers_touched_sum: f64,
}

fn metric_snapshot(client: &MemcachedClient) -> MetricSnapshot {
    let mut failures = Vec::new();
    for reason in [
        REASON_CONNECT_TIMEOUT,
        REASON_TIMEOUT,
        REASON_MALFORMED_KEY,
        REASON_INVALID_TTL,
        REASON_NOT_STORED,
        REASON_SERVER_ERROR,
        REASON_NETWORK_ERROR,
        REASON_CANCELED,
        REASON_OTHER,
    ] {
        failures.push((
            reason.to_string(),
            client
                .metrics
                .failures
                .get_metric_with_label_values(&[OP_GET_MULTI, reason])
                .unwrap()
                .get(),
        ));
    }
    let data_size = client
        .metrics
        .data_size
        .get_metric_with_label_values(&[OP_GET_MULTI])
        .unwrap();
    let servers_touched = client
        .metrics
        .servers_touched
        .get_metric_with_label_values(&[OP_GET_MULTI])
        .unwrap();
    MetricSnapshot {
        requests: client.metrics.requests.get(),
        hits: client.metrics.hits.get(),
        operations: client
            .metrics
            .operations
            .get_metric_with_label_values(&[OP_GET_MULTI])
            .unwrap()
            .get(),
        failures,
        data_size_count: data_size.get_sample_count(),
        data_size_sum: data_size.get_sample_sum(),
        servers_touched_count: servers_touched.get_sample_count(),
        servers_touched_sum: servers_touched.get_sample_sum(),
    }
}

fn metric_delta(before: &MetricSnapshot, after: &MetricSnapshot) -> MetricSnapshot {
    MetricSnapshot {
        requests: after.requests - before.requests,
        hits: after.hits - before.hits,
        operations: after.operations - before.operations,
        failures: before
            .failures
            .iter()
            .zip(&after.failures)
            .map(|((reason, before), (_, after))| (reason.clone(), after - before))
            .collect(),
        data_size_count: after.data_size_count - before.data_size_count,
        data_size_sum: after.data_size_sum - before.data_size_sum,
        servers_touched_count: after.servers_touched_count - before.servers_touched_count,
        servers_touched_sum: after.servers_touched_sum - before.servers_touched_sum,
    }
}

fn prefixed_raw_map(
    mut values: crate::memcache::PrefixedIdValues,
    prefix: &str,
) -> std::collections::HashMap<Vec<u8>, Vec<u8>> {
    values.dedup_last_wins();
    let mut raw = values.into_raw(prefix.as_bytes());
    raw.dedup_last_wins();
    raw.entries
        .iter()
        .map(|entry| (raw.key(entry).to_vec(), raw.value(entry).to_vec()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prefixed_id_values_metrics_match_raw_values() {
    for max_batch in [0usize, 3, 100] {
        for servers in [1usize, 2] {
            for response in [
                MetricResponse::HitsAndMisses,
                MetricResponse::Foreign,
                MetricResponse::ServerErrorSecondBatch,
            ] {
                let addr_a = spawn_metric_fake(response).await;
                let addr_b = spawn_metric_fake(response).await;
                let addresses = if servers == 1 {
                    addr_a.clone()
                } else {
                    format!("{addr_a},{addr_b}")
                };
                let config = MemcachedClientConfig {
                    addresses,
                    max_get_multi_batch_size: max_batch,
                    timeout: Duration::from_secs(5),
                    connect_timeout: Duration::from_secs(5),
                    ..Default::default()
                };
                let raw_client =
                    MemcachedClient::new_with_config(None, "sg2-raw-metrics", config.clone())
                        .unwrap();
                let prefixed_client =
                    MemcachedClient::new_with_config(None, "sg2-prefixed-metrics", config).unwrap();
                let ctx = CacheContext::background();
                let ids: Vec<u64> = (0..12).collect();
                let (key_bytes, key_spans) = crate::memcache::prefixed_id_keys(b"p:", &ids);
                let prefix = "p:";

                let raw_before = metric_snapshot(&raw_client);
                let (raw, raw_err) = raw_client
                    .get_multi_raw_values(&ctx, &key_bytes, &key_spans, &[])
                    .await;
                let raw_after = metric_snapshot(&raw_client);
                let raw_delta = metric_delta(&raw_before, &raw_after);

                let prefixed_before = metric_snapshot(&prefixed_client);
                let (prefixed, prefixed_err) = prefixed_client
                    .get_multi_prefixed_id_values(&ctx, prefix, &ids, &[])
                    .await;
                let prefixed_after = metric_snapshot(&prefixed_client);
                let prefixed_delta = metric_delta(&prefixed_before, &prefixed_after);

                assert_eq!(
                    prefixed_err.as_ref().map(ToString::to_string),
                    raw_err.as_ref().map(ToString::to_string),
                    "batch={max_batch} servers={servers} response={response:?}"
                );
                assert_eq!(
                    prefixed_delta, raw_delta,
                    "batch={max_batch} servers={servers} response={response:?}"
                );
                assert_eq!(
                    prefixed_raw_map(prefixed, prefix),
                    prefixed_raw_map(crate::memcache::PrefixedIdValues::Raw(raw), prefix),
                    "batch={max_batch} servers={servers} response={response:?}"
                );

                let unsorted_ids = [5u64, 5, 7];
                let (unsorted_bytes, unsorted_spans) =
                    crate::memcache::prefixed_id_keys(b"p:", &unsorted_ids);
                let raw_before_unsorted = metric_snapshot(&raw_client);
                let (raw_unsorted, raw_unsorted_err) = raw_client
                    .get_multi_raw_values(&ctx, &unsorted_bytes, &unsorted_spans, &[])
                    .await;
                let raw_unsorted_delta =
                    metric_delta(&raw_before_unsorted, &metric_snapshot(&raw_client));
                let prefixed_before_unsorted = metric_snapshot(&prefixed_client);
                let (prefixed_unsorted, prefixed_unsorted_err) = prefixed_client
                    .get_multi_prefixed_id_values(&ctx, prefix, &unsorted_ids, &[])
                    .await;
                let prefixed_unsorted_delta = metric_delta(
                    &prefixed_before_unsorted,
                    &metric_snapshot(&prefixed_client),
                );
                assert_eq!(prefixed_unsorted_delta, raw_unsorted_delta);
                assert_eq!(
                    prefixed_unsorted_err.as_ref().map(ToString::to_string),
                    raw_unsorted_err.as_ref().map(ToString::to_string)
                );
                assert_eq!(
                    prefixed_raw_map(prefixed_unsorted, prefix),
                    prefixed_raw_map(crate::memcache::PrefixedIdValues::Raw(raw_unsorted), prefix)
                );
                raw_client.stop_client();
                prefixed_client.stop_client();
            }
        }
    }
}
