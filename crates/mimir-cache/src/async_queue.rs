//! Asynchronous operation queue.
//!
//! Ported from github.com/grafana/dskit/cache/async_queue.go.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use thiserror::Error;
use tokio::sync::{broadcast, mpsc, Mutex};

/// Error returned when the async queue is full.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
#[error("the async queue is full")]
pub struct AsyncQueueFull;

#[allow(non_upper_case_globals)]
pub const err_async_queue_full: AsyncQueueFull = AsyncQueueFull;

type SyncOp = Box<dyn FnOnce() + Send + 'static>;
type AsyncOp = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

enum Op {
    Sync(SyncOp),
    Async(AsyncOp),
}

/// Go `asyncQueue`: a bounded channel of operations consumed by
/// `max_concurrency` workers.
pub struct AsyncQueue {
    sender: mpsc::Sender<Op>,
    stop_tx: broadcast::Sender<()>,
    stopped: Arc<AtomicBool>,
    workers: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

/// Reservation of one queue slot. Holding it guarantees the subsequent
/// `send` succeeds unless the queue is closed. This lets hot-path callers
/// avoid allocating an operation future until a slot is known to exist.
pub struct AsyncQueuePermit<'a> {
    permit: mpsc::Permit<'a, Op>,
}

impl AsyncQueuePermit<'_> {
    pub fn send<F>(self, op: F) -> Result<(), AsyncQueueFull>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.permit.send(Op::Async(Box::pin(op)));
        Ok(())
    }

    pub fn release(self) {}
}

impl AsyncQueue {
    /// Go `newAsyncQueue`.
    pub fn new(length: usize, max_concurrency: usize) -> Arc<Self> {
        let (sender, receiver) = mpsc::channel::<Op>(length);
        let receiver = Arc::new(Mutex::new(receiver));
        let (stop_tx, _) = broadcast::channel::<()>(1);
        let stopped = Arc::new(AtomicBool::new(false));

        let mut workers = Vec::with_capacity(max_concurrency);
        for _ in 0..max_concurrency {
            let receiver = Arc::clone(&receiver);
            let mut stop_rx = stop_tx.subscribe();
            let stopped = Arc::clone(&stopped);
            workers.push(tokio::spawn(async move {
                loop {
                    let op = {
                        let mut receiver = receiver.lock().await;
                        tokio::select! {
                            op = receiver.recv() => op,
                            _ = stop_rx.recv() => None,
                        }
                    };
                    match op {
                        Some(op) => run_op(op).await,
                        None => return,
                    }
                    if stopped.load(Ordering::SeqCst) {
                        return;
                    }
                }
            }));
        }

        Arc::new(Self {
            sender,
            stop_tx,
            stopped,
            workers: Mutex::new(workers),
        })
    }

    /// Reserves a queue slot before the caller allocates its operation.
    pub fn reserve(&self) -> Result<AsyncQueuePermit<'_>, AsyncQueueFull> {
        if self.stopped.load(Ordering::SeqCst) {
            return Err(AsyncQueueFull);
        }
        self.sender
            .try_reserve()
            .map(|permit| AsyncQueuePermit { permit })
            .map_err(|_| AsyncQueueFull)
    }

    /// Go `submit`: adds an operation to the queue or returns
    /// `errAsyncQueueFull` when the buffer is full.
    pub fn submit(&self, op: impl FnOnce() + Send + 'static) -> Result<(), AsyncQueueFull> {
        if self.stopped.load(Ordering::SeqCst) {
            return Err(AsyncQueueFull);
        }
        self.sender
            .try_send(Op::Sync(Box::new(op)))
            .map_err(|_| AsyncQueueFull)
    }

    /// Adds an async operation to the queue. Kept for API compatibility; the
    /// memcached hot path uses `reserve` to avoid building dropped futures.
    pub fn submit_async<F>(&self, op: F) -> Result<(), AsyncQueueFull>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if self.stopped.load(Ordering::SeqCst) {
            return Err(AsyncQueueFull);
        }
        self.sender
            .try_send(Op::Async(Box::pin(op)))
            .map_err(|_| AsyncQueueFull)
    }

    /// Go `stop`: stops workers and waits for them to finish.
    pub async fn stop(&self) {
        if self.stopped.swap(true, Ordering::SeqCst) {
            return;
        }
        let _ = self.stop_tx.send(());
        let mut workers = self.workers.lock().await;
        for handle in workers.drain(..) {
            let _ = handle.await;
        }
    }
}

async fn run_op(op: Op) {
    match op {
        Op::Sync(op) => op(),
        Op::Async(op) => op.await,
    }
}
