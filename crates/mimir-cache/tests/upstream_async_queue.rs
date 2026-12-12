//! Ported tests for dskit/cache/async_queue_test.go.

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{err_async_queue_full, AsyncQueue};

// Upstream: github.com/grafana/dskit/cache/async_queue_test.go::TestAsyncQueue_Run
#[tokio::test]
async fn test_async_queue_run() {
    let q = AsyncQueue::new(10, 10);
    let i = Arc::new(AtomicI32::new(0));
    for delta in [1, -1, 1, -1, 1] {
        let i = Arc::clone(&i);
        q.submit(move || {
            i.fetch_add(delta, Ordering::SeqCst);
        })
        .unwrap();
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(1, i.load(Ordering::SeqCst));
    q.stop().await;
}

// Upstream: github.com/grafana/dskit/cache/async_queue_test.go::TestAsyncQueue_QueueFullError
#[tokio::test]
async fn test_async_queue_queue_full_error() {
    const QUEUE_LENGTH: usize = 10;

    let q = AsyncQueue::new(QUEUE_LENGTH, 1);
    let release = Arc::new(tokio::sync::Notify::new());
    let release_worker = Arc::clone(&release);
    q.submit_async(async move { release_worker.notified().await })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Fill the queue.
    for _ in 0..QUEUE_LENGTH {
        q.submit(|| {}).unwrap();
    }
    assert_eq!(Err(err_async_queue_full), q.submit(|| {}));

    release.notify_waiters();
    q.stop().await;
}
