//! W6a benchmark: k-way MergedSeriesSet::new on 4 sorted sets x 20k series.

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use mimir_querier::blocks_store_queryable::MergedSeriesSet;
use mimir_storage::series::{
    Annotations, ConcreteSeries, ConcreteSeriesSet, Labels, Series, SeriesSet,
};

const SETS: usize = 4;
const PER_SET: usize = 20_000;
const SHARED_PER_SET: usize = PER_SET / 2;
const DEFAULT_WARMUP_ITERS: usize = 2;
const DEFAULT_MEASURE_ITERS: usize = 7;

fn env_iterations(name: &str, default: usize, allow_zero: bool) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|&value| allow_zero || value > 0)
        .unwrap_or(default)
}

fn labels_for(set_idx: usize, key: &str, shared: bool) -> Labels {
    if shared {
        Labels::from_pairs([("__name__", "bench"), ("key", key)])
    } else {
        Labels::from_pairs([
            ("__name__", "bench"),
            ("key", key),
            ("set", &set_idx.to_string()),
        ])
    }
}

fn make_sets() -> Vec<Box<dyn SeriesSet>> {
    (0..SETS)
        .map(|set_idx| {
            let mut entries: Vec<(Labels, Arc<dyn Series>)> = Vec::with_capacity(PER_SET);
            for j in 0..PER_SET {
                let shared = j < SHARED_PER_SET;
                let key = if shared {
                    format!("shared-{j:08}")
                } else {
                    format!("unique-{set_idx:02}-{j:08}")
                };
                let labels = labels_for(set_idx, &key, shared);
                let series = Arc::new(ConcreteSeries::new(
                    labels.clone(),
                    vec![mimir_storage::series::SamplePair::new(
                        10,
                        (set_idx * PER_SET + j) as f64,
                    )],
                    Vec::new(),
                )) as Arc<dyn Series>;
                entries.push((labels, series));
            }
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            Box::new(ConcreteSeriesSet::from_sorted_series(
                entries.into_iter().map(|(_, series)| series).collect(),
            )) as Box<dyn SeriesSet>
        })
        .collect()
}

fn merged_group_count(sets: Vec<Box<dyn SeriesSet>>) -> (usize, usize) {
    let mut merged = MergedSeriesSet::new(sets, Annotations::new());
    let mut groups = 0usize;
    let mut samples = 0usize;
    while merged.next() {
        groups += 1;
        let mut iter = merged.at().unwrap().iterator();
        while iter.next() != mimir_storage::series::ValueType::None {
            samples += 1;
        }
        assert_eq!(iter.err(), None);
    }
    assert_eq!(merged.err(), None);
    (groups, samples)
}

#[test]
fn perf_w6a_merged_series_set_bench() {
    let warmup_iterations = env_iterations("MIMIR_W6A_MERGE_WARMUP", DEFAULT_WARMUP_ITERS, true);
    let measure_iterations = env_iterations("MIMIR_W6A_MERGE_ITERS", DEFAULT_MEASURE_ITERS, false);

    let (groups, samples) = merged_group_count(make_sets());
    assert_eq!(groups, 50_000);
    assert_eq!(samples, 50_000);
    println!(
        "bench=merged_series_set sets={SETS} series={} groups={groups} samples={samples} shared_per_set={SHARED_PER_SET}",
        SETS * PER_SET
    );

    for _ in 0..warmup_iterations {
        let merged = MergedSeriesSet::new(make_sets(), Annotations::new());
        black_box(merged);
    }

    let mut samples_ns = Vec::with_capacity(measure_iterations);
    for _ in 0..measure_iterations {
        let sets = make_sets();
        let start = Instant::now();
        let merged = black_box(MergedSeriesSet::new(sets, Annotations::new()));
        let elapsed_ns = start.elapsed().as_nanos();
        samples_ns.push(u64::try_from(elapsed_ns).unwrap_or(u64::MAX));
        drop(merged);
    }
    let total_ns: u128 = samples_ns.iter().map(|&ns| ns as u128).sum();
    let mut sorted = samples_ns.clone();
    sorted.sort_unstable();
    let median_ns = if sorted.len() % 2 == 1 {
        sorted[sorted.len() / 2] as u128
    } else {
        (sorted[sorted.len() / 2 - 1] as u128 + sorted[sorted.len() / 2] as u128) / 2
    };
    println!(
        "bench=merged_series_set impl=current iterations={} warmup={warmup_iterations} total_ns={total_ns} ns_per_op={} median_ns_per_op={median_ns} min_ns_per_op={} max_ns_per_op={} samples_ns={samples_ns:?}",
        samples_ns.len(),
        total_ns / samples_ns.len() as u128,
        sorted[0],
        sorted[sorted.len() - 1],
    );
}
