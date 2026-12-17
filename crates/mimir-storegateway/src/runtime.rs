//! Process-wide runtime for blocking store-gateway entry points.
//!
//! The synchronous bucket-store API (block sync worker threads, series/label reads issued from
//! plain OS threads) has to drive async bucket and index-header I/O. Running that I/O on a
//! throw-away runtime would also kill every task spawned onto it, such as the control loop of a
//! lazily loaded index-header reader, as soon as the runtime is dropped. Everything that has no
//! ambient multi-thread runtime therefore blocks on this long-lived one.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::OnceLock;

thread_local! {
    static IN_BOUNDED_PARALLEL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    #[cfg(test)]
    static LAST_HELPERS_SPAWNED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn record_helpers_spawned(helpers: usize) {
    LAST_HELPERS_SPAWNED.with(|spawned| spawned.set(helpers));
}

#[cfg(not(test))]
fn record_helpers_spawned(_helpers: usize) {}

struct BoundedParallelGuard;

impl BoundedParallelGuard {
    fn enter() -> Option<Self> {
        IN_BOUNDED_PARALLEL.with(|active| {
            if active.get() {
                None
            } else {
                active.set(true);
                Some(Self)
            }
        })
    }
}

impl Drop for BoundedParallelGuard {
    fn drop(&mut self) {
        IN_BOUNDED_PARALLEL.with(|active| active.set(false));
    }
}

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
const MIN_GLOBAL_EXTRA_WORKERS: usize = 8;
const MAX_GLOBAL_EXTRA_WORKERS: usize = 32;

/// Process-wide helper-thread budget. Store-gateway fans out I/O-blocking index reads, so two
/// helpers per CPU keep cores busy without the 8x oversubscription a fixed 64-thread pool causes
/// on small nodes.
fn max_global_extra_workers() -> usize {
    static MAX: OnceLock<usize> = OnceLock::new();
    *MAX.get_or_init(|| {
        (mimir_common::cached_available_parallelism().saturating_mul(2))
            .clamp(MIN_GLOBAL_EXTRA_WORKERS, MAX_GLOBAL_EXTRA_WORKERS)
    })
}

/// Per-call helper ceiling. One caller always participates, so the helper count is this minus
/// one. Even a 1-vCPU container keeps one helper so blocking object-storage reads overlap.
fn max_per_call_workers_for(cpus: usize) -> usize {
    cpus.clamp(2, MAX_PER_CALL_WORKERS)
}

fn max_per_call_workers() -> usize {
    max_per_call_workers_for(mimir_common::cached_available_parallelism())
}

fn worker_pool() -> Option<&'static rayon::ThreadPool> {
    static POOL: OnceLock<Option<rayon::ThreadPool>> = OnceLock::new();
    POOL.get_or_init(|| {
        rayon::ThreadPoolBuilder::new()
            .num_threads(max_global_extra_workers())
            .thread_name(|i| format!("sg-worker-{i}"))
            .build()
            .ok()
    })
    .as_ref()
}

static GLOBAL_EXTRA_WORKERS: AtomicUsize = AtomicUsize::new(0);

struct ExtraWorkerPermits(usize);

impl ExtraWorkerPermits {
    fn acquire(wanted: usize) -> Self {
        let mut current = GLOBAL_EXTRA_WORKERS.load(Ordering::Acquire);
        loop {
            let granted = wanted.min(max_global_extra_workers().saturating_sub(current));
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

/// Runs `work` over `items` on the calling thread plus up to `max_per_call_workers() - 1`
/// helper threads drawn from a CPU-scaled process-wide budget. The caller always works, so a
/// call makes progress even when the budget is exhausted. `work` receives a cancel probe that
/// also trips once a sibling item failed. Results come back in item order; the first failure
/// wins.
pub(crate) fn run_bounded_parallel<I, T, F>(
    items: &[I],
    is_canceled: &crate::bucket::CancelFn,
    work: F,
) -> Result<Vec<T>, String>
where
    I: Sync,
    T: Send + Sync,
    F: Fn(&I, &crate::bucket::CancelFn) -> Result<T, String> + Sync,
{
    if rayon::current_thread_index().is_some() {
        record_helpers_spawned(0);
        return run_bounded_parallel_with_helpers(items, is_canceled, work, 0);
    }
    let Some(_nesting_guard) = BoundedParallelGuard::enter() else {
        record_helpers_spawned(0);
        return run_bounded_parallel_with_helpers(items, is_canceled, work, 0);
    };
    if items.len() <= 1 {
        record_helpers_spawned(0);
        return run_bounded_parallel_with_helpers(items, is_canceled, work, 0);
    }
    let permits = match worker_pool() {
        Some(_) => ExtraWorkerPermits::acquire(
            items
                .len()
                .saturating_sub(1)
                .min(max_per_call_workers().saturating_sub(1)),
        ),
        None => ExtraWorkerPermits(0),
    };
    record_helpers_spawned(permits.0);
    let result = run_bounded_parallel_with_helpers(items, is_canceled, work, permits.0);
    drop(permits);
    result
}

/// Same as `run_bounded_parallel`, with an explicit helper-thread count so tests can exercise
/// concurrent execution deterministically instead of depending on the process-wide permit
/// budget.
fn run_bounded_parallel_with_helpers<I, T, F>(
    items: &[I],
    is_canceled: &crate::bucket::CancelFn,
    work: F,
    helper_threads: usize,
) -> Result<Vec<T>, String>
where
    I: Sync,
    T: Send + Sync,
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
    let slots: Vec<OnceLock<Result<T, String>>> =
        (0..items.len()).map(|_| OnceLock::new()).collect();
    let stop = || failed.load(Ordering::Acquire) || is_canceled();
    let run = || {
        while !failed.load(Ordering::Acquire) {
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
            // Every index is handed out exactly once, so the slot is empty. A worker stops
            // early only after observing a sibling failure, leaving the remaining slots empty.
            let _ = slots[i].set(result);
        }
    };
    let nested = rayon::current_thread_index().is_some();
    let pool = if nested { None } else { worker_pool() };
    match pool {
        Some(pool) if helper_threads > 0 => {
            let handle = tokio::runtime::Handle::try_current().ok();
            pool.in_place_scope(|scope| {
                for _ in 0..helper_threads {
                    scope.spawn(|_| {
                        let _entered = handle.as_ref().map(|h| h.enter());
                        run();
                    });
                }
                // The caller participates too, so a call progresses even when every helper
                // permit in the process is already held by other calls.
                run();
            });
        }
        _ => run(),
    }
    if let Some(err) = root_error.into_inner() {
        return Err(err);
    }
    let mut out = Vec::with_capacity(items.len());
    for slot in slots {
        match slot.into_inner() {
            Some(Ok(value)) => out.push(value),
            Some(Err(err)) => return Err(err),
            None => return Err("worker did not produce a result".to_string()),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    static RUNTIME_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

    fn wait_until(deadline: Duration, condition: impl Fn() -> bool) -> bool {
        let start = Instant::now();
        while !condition() {
            if start.elapsed() > deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        true
    }

    #[test]
    fn the_calling_thread_participates_in_a_parallel_call() {
        let caller = std::thread::current().id();
        let arrived = AtomicUsize::new(0);
        let ids = run_bounded_parallel_with_helpers(
            &[0usize, 1],
            &|| false,
            |_, _| {
                arrived.fetch_add(1, Ordering::SeqCst);
                assert!(
                    wait_until(Duration::from_secs(10), || arrived.load(Ordering::SeqCst)
                        >= 2),
                    "both items must run concurrently"
                );
                Ok(std::thread::current().id())
            },
            1,
        )
        .unwrap();
        assert!(
            ids.contains(&caller),
            "the caller must run one of the items"
        );
    }

    #[test]
    fn per_call_workers_keep_one_helper_on_a_single_cpu() {
        assert_eq!(max_per_call_workers_for(1), 2);
        assert_eq!(max_per_call_workers_for(2), 2);
        assert_eq!(max_per_call_workers_for(3), 3);
        assert_eq!(
            max_per_call_workers_for(MAX_PER_CALL_WORKERS),
            MAX_PER_CALL_WORKERS
        );
        assert_eq!(
            max_per_call_workers_for(MAX_PER_CALL_WORKERS + 1),
            MAX_PER_CALL_WORKERS
        );
    }

    #[test]
    fn results_keep_item_order_under_concurrency() {
        let _serial = RUNTIME_TEST_LOCK.lock();
        let items: Vec<usize> = (0..64).collect();
        let out = run_bounded_parallel(&items, &|| false, |i, _| {
            // Reverse the completion order.
            std::thread::sleep(Duration::from_micros((64 - *i) as u64 * 20));
            Ok(*i * 3)
        })
        .unwrap();
        assert_eq!(out, items.iter().map(|i| i * 3).collect::<Vec<_>>());
    }

    #[test]
    fn a_failure_propagates_and_trips_the_sibling_cancel_probe() {
        let items: Vec<usize> = (0..16).collect();
        let err = run_bounded_parallel_with_helpers(
            &items,
            &|| false,
            |i, stop| -> Result<usize, String> {
                if *i == 3 {
                    return Err("boom".to_string());
                }
                if !wait_until(Duration::from_secs(10), stop) {
                    panic!("cancel probe never tripped after a sibling failure");
                }
                Err("sibling observed cancellation".to_string())
            },
            7,
        )
        .unwrap_err();
        assert_eq!(err, "boom");
    }

    #[test]
    fn nested_calls_run_inline_and_keep_order() {
        let _serial = RUNTIME_TEST_LOCK.lock();
        let caller = std::thread::current().id();
        let out = run_bounded_parallel(&[0usize], &|| false, |i, _| {
            assert_eq!(
                std::thread::current().id(),
                caller,
                "the outer item must run on the calling thread"
            );
            let inner: Vec<usize> = (0..8).collect();
            let inner = run_bounded_parallel(&inner, &|| false, |j, _| {
                assert_eq!(
                    std::thread::current().id(),
                    caller,
                    "nested work must stay on the calling thread"
                );
                Ok(i * 100 + j)
            })?;
            assert_eq!(inner, (0..8).map(|j| i * 100 + j).collect::<Vec<_>>());
            Ok(*i)
        })
        .unwrap();
        assert_eq!(out, vec![0]);
        assert_eq!(
            LAST_HELPERS_SPAWNED.with(std::cell::Cell::get),
            0,
            "nested calls must not spawn helper threads"
        );
    }

    #[test]
    fn saturated_global_permits_do_not_block_the_caller() {
        let _serial = RUNTIME_TEST_LOCK.lock();
        let budget = max_global_extra_workers();
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut held = Vec::new();
        let mut held_total = 0;
        while held_total < budget {
            let permits = ExtraWorkerPermits::acquire(budget - held_total);
            if permits.0 == 0 {
                assert!(
                    Instant::now() < deadline,
                    "timed out acquiring the full global helper budget"
                );
                std::thread::sleep(Duration::from_millis(1));
            } else {
                held_total += permits.0;
                held.push(permits);
            }
        }
        assert_eq!(held_total, budget);

        let caller = std::thread::current().id();
        let ids = run_bounded_parallel(&[0usize, 1, 2, 3], &|| false, |_, _| {
            Ok(std::thread::current().id())
        })
        .unwrap();
        assert_eq!(
            ids,
            vec![caller; 4],
            "saturated permits must leave the work inline on the caller"
        );
        assert_eq!(
            LAST_HELPERS_SPAWNED.with(std::cell::Cell::get),
            0,
            "permit-saturated calls must not spawn helper threads"
        );
        drop(held);
    }

    #[test]
    fn an_eligible_top_level_call_spawns_helpers() {
        let items: Vec<usize> = (0..64).collect();
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let out = run_bounded_parallel(&items, &|| false, |i, _| Ok(*i)).unwrap();
            assert_eq!(out, items);
            let helpers = LAST_HELPERS_SPAWNED.with(std::cell::Cell::get);
            if helpers > 0 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "an eligible top-level call never spawned helper threads"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn waiting_callers_cannot_starve_the_leader_that_would_release_them() {
        let _serial = RUNTIME_TEST_LOCK.lock();
        let waiters = max_per_call_workers();
        let released = AtomicBool::new(false);
        let running = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..waiters {
                scope.spawn(|| {
                    run_bounded_parallel(&[0usize, 1], &|| false, |_, _| {
                        running.fetch_add(1, Ordering::SeqCst);
                        assert!(
                            wait_until(Duration::from_secs(30), || released.load(Ordering::SeqCst)),
                            "waiter was never released"
                        );
                        Ok(())
                    })
                    .unwrap();
                });
            }
            assert!(wait_until(Duration::from_secs(30), || running
                .load(Ordering::SeqCst)
                >= waiters));
            run_bounded_parallel(&[0usize, 1], &|| false, |_, _| {
                released.store(true, Ordering::SeqCst);
                Ok(())
            })
            .unwrap();
        });
    }
}

#[cfg(test)]
mod perf_w5a_bench;
