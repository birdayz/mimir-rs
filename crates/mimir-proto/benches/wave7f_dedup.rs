//! Wave 7F series-label dedup benchmarks. Self-contained, public APIs only, so the same
//! file can run unchanged on the unmodified baseline.

use std::hint::black_box;
use std::time::{Duration, Instant};

use mimir_proto::client::streaming::{
    MemoryConsumptionTracker, SeriesDeduplicatorMetrics, SeriesLabelsDeduplicator,
};

const WARMUP: usize = 2;
const MEASURE: usize = 7;
const SERIES: usize = 2_000;
const OPS: usize = 1;

fn measure<F: FnMut()>(name: &str, mut run: F) -> Duration {
    for _ in 0..WARMUP {
        run();
    }
    let mut best = Duration::MAX;
    for _ in 0..MEASURE {
        let start = Instant::now();
        run();
        let elapsed = start.elapsed();
        if elapsed < best {
            best = elapsed;
        }
    }
    println!(
        "bench={name} ops={OPS} best_ns={} ns_per_op={:.2}",
        best.as_nanos(),
        best.as_nanos() as f64 / OPS as f64
    );
    best
}

fn label_sets(nlabels: usize, reversed: bool) -> Vec<Vec<(String, String)>> {
    (0..SERIES)
        .map(|i| {
            let mut labels = Vec::with_capacity(nlabels);
            for j in 0..nlabels {
                let name = format!("label_{j:02}_{}", (i * 17 + j) % 31);
                let value = format!("value-{i:05}-{j:02}-{}", (i * 31 + j) % 97);
                labels.push((name, value));
            }
            labels.sort_by(|a, b| a.0.cmp(&b.0));
            if reversed {
                labels.reverse();
            }
            labels
        })
        .collect()
}

fn run_dedup(sets: &[Vec<(String, String)>], repeats: usize) {
    let tracker = MemoryConsumptionTracker::unlimited();
    let dedup = SeriesLabelsDeduplicator::new(SeriesDeduplicatorMetrics::new(None));
    let pairs: Vec<Vec<(&str, &str)>> = sets
        .iter()
        .map(|s| s.iter().map(|(n, v)| (n.as_str(), v.as_str())).collect())
        .collect();
    let batch: Vec<&[(&str, &str)]> = pairs.iter().map(Vec::as_slice).collect();
    let mut out = Vec::new();
    for _ in 0..repeats {
        dedup
            .deduplicate_str_pairs_batch(black_box(&batch), &tracker, &mut out)
            .unwrap();
        for (shared, _) in out.drain(..) {
            black_box(shared.try_valid_stringlabels().unwrap());
        }
    }
}

fn main() {
    let sorted = label_sets(10, false);
    let unsorted = label_sets(10, true);
    let wide = label_sets(30, false);
    measure("dedup_unique_2k_x10", || run_dedup(&sorted, 1));
    measure("dedup_rf3_2k_x10", || run_dedup(&sorted, 3));
    measure("dedup_unique_2k_x10_unsorted", || run_dedup(&unsorted, 1));
    measure("dedup_unique_2k_x30", || run_dedup(&wide, 1));
}
