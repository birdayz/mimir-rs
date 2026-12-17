//! Perf Wave 5A microbenchmark for the store-gateway bounded worker pool.
//!
//! Run with:
//! `cargo test --release -p mimir-storegateway runtime::perf_w5a_bench -- --nocapture`

use super::*;
use std::time::{Duration, Instant};

const CALLERS: usize = 16;
const ITEMS_PER_CALL: usize = 32;
const WORK_PER_ITEM: Duration = Duration::from_micros(50);

fn work_for(
    duration: Duration,
) -> impl Fn(&usize, &crate::bucket::CancelFn) -> Result<u64, String> + Sync {
    move |seed, _stop| {
        let mut x = *seed as u64;
        if !duration.is_zero() {
            let start = Instant::now();
            while start.elapsed() < duration {
                for _ in 0..32 {
                    x = x
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                }
                std::hint::spin_loop();
            }
        }
        Ok(std::hint::black_box(x))
    }
}

fn run_bench(name: &str, work_per_item: Duration, rounds: usize) {
    let items: Vec<usize> = (0..ITEMS_PER_CALL).collect();
    let work = work_for(work_per_item);

    // Build the process-wide pool before timing.
    std::hint::black_box(run_bounded_parallel(&items, &|| false, &work).unwrap());

    let barrier = std::sync::Barrier::new(CALLERS + 1);
    let start = Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..CALLERS {
            let barrier = &barrier;
            let items = &items;
            let work = &work;
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..rounds {
                    let out = run_bounded_parallel(items, &|| false, work).unwrap();
                    std::hint::black_box(out);
                }
            });
        }
        barrier.wait();
    });
    let elapsed = start.elapsed();
    let total = CALLERS * rounds * ITEMS_PER_CALL;
    println!(
        "[BENCH w5a run_bounded_parallel] case={name} callers={CALLERS} items={ITEMS_PER_CALL} rounds={rounds} total_items={total} wall={:.3}ms throughput={:.0} items/s per_call={:.1}us",
        elapsed.as_secs_f64() * 1e3,
        total as f64 / elapsed.as_secs_f64(),
        elapsed.as_secs_f64() * 1e6 / (CALLERS * rounds) as f64,
    );
}

fn rounds(default: usize) -> usize {
    std::env::var("PERF_W5A_SG_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(default)
}

#[test]
fn bench_run_bounded_parallel_high_concurrency() {
    run_bench("work50us", WORK_PER_ITEM, rounds(30));
}

#[test]
fn bench_run_bounded_parallel_orchestration() {
    run_bench("noop", Duration::ZERO, rounds(1000));
    run_bench("work2us", Duration::from_micros(2), rounds(300));
}
