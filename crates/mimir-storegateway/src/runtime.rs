//! Process-wide runtime for blocking store-gateway entry points.
//!
//! The synchronous bucket-store API (block sync worker threads, series/label reads issued from
//! plain OS threads) has to drive async bucket and index-header I/O. Running that I/O on a
//! throw-away runtime would also kill every task spawned onto it, such as the control loop of a
//! lazily loaded index-header reader, as soon as the runtime is dropped. Everything that has no
//! ambient multi-thread runtime therefore blocks on this long-lived one.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::OnceLock;

pub(crate) fn shared_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("storegateway-io")
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(err) => panic!("failed to create the shared store-gateway I/O runtime: {err}"),
        }
    })
}

pub(crate) const MAX_PER_CALL_WORKERS: usize = 8;
const MAX_GLOBAL_EXTRA_WORKERS: usize = 64;

fn worker_pool() -> &'static rayon::ThreadPool {
    static POOL: OnceLock<rayon::ThreadPool> = OnceLock::new();
    POOL.get_or_init(|| {
        rayon::ThreadPoolBuilder::new()
            .num_threads(MAX_GLOBAL_EXTRA_WORKERS)
            .thread_name(|i| format!("sg-worker-{i}"))
            .build()
            .unwrap_or_else(|err| panic!("failed to create store-gateway worker pool: {err}"))
    })
}

static GLOBAL_EXTRA_WORKERS: AtomicUsize = AtomicUsize::new(0);

struct ExtraWorkerPermits(usize);

impl ExtraWorkerPermits {
    fn acquire(wanted: usize) -> Self {
        let mut current = GLOBAL_EXTRA_WORKERS.load(Ordering::Acquire);
        loop {
            let granted = wanted.min(MAX_GLOBAL_EXTRA_WORKERS.saturating_sub(current));
            if granted == 0 {
                return Self(0);
            }
            match GLOBAL_EXTRA_WORKERS.compare_exchange_weak(
                current,
                current + granted,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Self(granted),
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for ExtraWorkerPermits {
    fn drop(&mut self) {
        if self.0 > 0 {
            GLOBAL_EXTRA_WORKERS.fetch_sub(self.0, Ordering::AcqRel);
        }
    }
}

/// Runs `work` over `items` on the calling thread plus up to `MAX_PER_CALL_WORKERS - 1`
/// helper threads drawn from a process-wide budget. The caller always works, so a call makes
/// progress even when the budget is exhausted. `work` receives a cancel probe that also trips
/// once a sibling item failed. Results come back in item order; the first failure wins.
pub(crate) fn run_bounded_parallel<I, T, F>(
    items: &[I],
    is_canceled: &crate::bucket::CancelFn,
    work: F,
) -> Result<Vec<T>, String>
where
    I: Sync,
    T: Send,
    F: Fn(&I, &crate::bucket::CancelFn) -> Result<T, String> + Sync,
{
    if items.is_empty() {
        return Ok(Vec::new());
    }
    if items.len() == 1 {
        crate::bucket::check_canceled(is_canceled)?;
        return Ok(vec![work(&items[0], is_canceled)?]);
    }
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let root_error: parking_lot::Mutex<Option<String>> = parking_lot::Mutex::new(None);
    let results: parking_lot::Mutex<Vec<(usize, Result<T, String>)>> =
        parking_lot::Mutex::new(Vec::with_capacity(items.len()));
    let stop = || failed.load(Ordering::Acquire) || is_canceled();
    let run = || loop {
        if failed.load(Ordering::Acquire) {
            break;
        }
        let i = next.fetch_add(1, Ordering::SeqCst);
        if i >= items.len() {
            break;
        }
        let result = match crate::bucket::check_canceled(&stop) {
            Ok(()) => work(&items[i], &stop),
            Err(err) => Err(err),
        };
        if let Err(err) = &result {
            if !failed.swap(true, Ordering::AcqRel) {
                *root_error.lock() = Some(err.clone());
            }
        }
        results.lock().push((i, result));
    };
    let nested = rayon::current_thread_index().is_some();
    let permits = if nested {
        ExtraWorkerPermits(0)
    } else {
        ExtraWorkerPermits::acquire(items.len().min(MAX_PER_CALL_WORKERS).saturating_sub(1))
    };
    if permits.0 == 0 {
        run();
    } else {
        let handle = tokio::runtime::Handle::try_current().ok();
        worker_pool().scope(|scope| {
            for _ in 0..permits.0 {
                scope.spawn(|_| {
                    let _entered = handle.as_ref().map(|h| h.enter());
                    run();
                });
            }
            run();
        });
    }
    drop(permits);
    if let Some(err) = root_error.into_inner() {
        return Err(err);
    }
    let mut collected = results.into_inner();
    collected.sort_by_key(|(i, _)| *i);
    collected.into_iter().map(|(_, r)| r).collect()
}
