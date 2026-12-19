//! W8B MQE in-place histogram handoff microbenchmarks.
//!
//! Self-contained and public-API-only so this file can be copied unchanged onto
//! the baseline checkout. Run with:
//!   cargo bench --locked --release -p mimir-querier --bench wave8b_mqe_hist

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_querier::batch::{new_chunk_merge_iterator_owned, ChunkSlice};
use mimir_querier::dispatcher::{LazyStorageSeries, LazyStorageSeriesSet};
use mimir_storage::chunk::{new_for_encoding, Encoding};
use mimir_storage::series::{
    new_concrete_series_set_from_unsorted_series, Labels, Series, SeriesIterator,
};
use mimir_streamingpromql::operators::selectors::{
    SelectHints, Storage, StorageQuerier, StorageSeries, StorageSeriesSet,
};
use mimir_streamingpromql::{Engine, EngineOptions, QueryLimits, Value};
use mimir_tsdb::chunkenc::{CounterResetHint, Histogram, HistogramSpan};
use mimir_tsdb::matcher::LabelMatcher;

const WARMUP: usize = 2;
const MEASURE: usize = 7;
const SERIES: usize = 1_000;
const CHUNKS_PER_SERIES: usize = 3;
const SAMPLES_PER_CHUNK: usize = 120;
const INTERVAL_MS: i64 = 10_000;
const STEP_MS: i64 = 30_000;
const RANGE_MS: i64 = 5 * 60 * 1000;
const QUERY_STEPS: i64 = 60;
const BASE_T: i64 = 1_700_000_000_000;

fn measure<F: FnMut() -> u64>(name: &str, samples: usize, mut run: F) -> Duration {
    for _ in 0..WARMUP {
        black_box(run());
    }
    let mut best = Duration::MAX;
    for _ in 0..MEASURE {
        let start = Instant::now();
        black_box(run());
        let elapsed = start.elapsed();
        if elapsed < best {
            best = elapsed;
        }
    }
    println!(
        "bench={name} samples={samples} best_ns={} ns_per_sample={:.2}",
        best.as_nanos(),
        best.as_nanos() as f64 / samples as f64
    );
    best
}

fn hist_for(sample: usize, prev_counts: &mut [i64; 6]) -> Histogram {
    let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ sample as u64;
    for count in prev_counts.iter_mut() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *count += 1 + (state % 5) as i64;
    }
    let mut deltas = Vec::with_capacity(prev_counts.len());
    let mut previous = 0i64;
    for &count in prev_counts.iter() {
        deltas.push(count - previous);
        previous = count;
    }
    Histogram {
        counter_reset_hint: CounterResetHint::UnknownCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: (sample as u64 + 1) * 2,
        count: prev_counts.iter().sum::<i64>() as u64 + (sample as u64 + 1) * 2,
        sum: (sample as f64 + 1.0) * 12.5,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 6,
        }],
        negative_spans: Vec::new(),
        positive_buckets: deltas,
        negative_buckets: Vec::new(),
        custom_values: Vec::new(),
    }
}

fn histogram_chunk(chunk_idx: usize) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).expect("histogram chunk");
    let first = chunk_idx * SAMPLES_PER_CHUNK;
    let mut counts = [0i64; 6];
    for sample in first..first + SAMPLES_PER_CHUNK {
        let t = BASE_T + sample as i64 * INTERVAL_MS;
        let overflow = data
            .add_histogram(t, &hist_for(sample, &mut counts))
            .expect("append histogram");
        assert!(
            overflow.is_none(),
            "monotonic histogram must stay within one 120-sample chunk (sample={sample})"
        );
    }
    let from = BASE_T + first as i64 * INTERVAL_MS;
    let through = BASE_T + (first + SAMPLES_PER_CHUNK - 1) as i64 * INTERVAL_MS;
    ChunkSlice::new(from, through, data)
}

fn chunks() -> Vec<ChunkSlice> {
    (0..CHUNKS_PER_SERIES).map(histogram_chunk).collect()
}

fn merged_chunks(one: &[ChunkSlice]) -> Vec<ChunkSlice> {
    let mut out = Vec::with_capacity(one.len() * 3);
    for _ in 0..3 {
        out.extend(one.iter().cloned());
    }
    out
}

struct HistSource {
    labels: Labels,
    chunks: Vec<ChunkSlice>,
}

impl Series for HistSource {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }

    fn iterator(&self) -> Box<dyn SeriesIterator> {
        new_chunk_merge_iterator_owned(self.labels.clone(), self.chunks.clone())
    }
}

struct BenchStorage {
    series: Vec<Arc<dyn Series>>,
}

impl Storage for BenchStorage {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn StorageQuerier>, mimir_streamingpromql::types::Error> {
        Ok(Box::new(BenchQuerier {
            series: self.series.clone(),
        }))
    }
}

struct BenchQuerier {
    series: Vec<Arc<dyn Series>>,
}

impl StorageQuerier for BenchQuerier {
    fn select(
        &mut self,
        _hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Result<Box<dyn StorageSeriesSet>, mimir_streamingpromql::types::Error> {
        let selected: Vec<Arc<dyn Series>> = self
            .series
            .iter()
            .filter(|series| {
                let labels = series.labels();
                matchers
                    .iter()
                    .all(|matcher| matcher.matches(labels.get(&matcher.name)))
            })
            .cloned()
            .collect();
        Ok(Box::new(LazyStorageSeriesSet::new_for_bench(
            new_concrete_series_set_from_unsorted_series(selected),
        )))
    }
}

fn labels_for(i: usize) -> Labels {
    Labels::from_pairs([
        ("__name__", "hist_metric"),
        ("job", "bench"),
        (
            "instance",
            &format!("10.42.{}.{}:9100", (i >> 8) & 0xff, i & 0xff),
        ),
        ("pod", &format!("hist-{i:05}")),
    ])
}

fn storage(series_count: usize, chunks: &[ChunkSlice]) -> Arc<dyn Storage> {
    let series = (0..series_count)
        .map(|i| {
            Arc::new(HistSource {
                labels: labels_for(i),
                chunks: chunks.to_vec(),
            }) as Arc<dyn Series>
        })
        .collect();
    Arc::new(BenchStorage { series })
}

fn query_start() -> i64 {
    BASE_T + RANGE_MS / 2
}

fn query_end() -> i64 {
    query_start() + (QUERY_STEPS - 1) * STEP_MS
}

fn expected_step_timestamps() -> impl Iterator<Item = i64> {
    (0..QUERY_STEPS).map(|step| query_start() + step * STEP_MS)
}

fn check_matrix(value: &Value, context: &str, expect_histograms: bool) -> u64 {
    let Value::Matrix(series) = value else {
        panic!("{context}: expected matrix, got {value:?}");
    };
    assert!(!series.is_empty(), "{context}: empty result");
    let mut checksum = series.len() as u64;
    for item in series {
        if expect_histograms {
            assert!(
                item.floats.is_empty(),
                "{context}: unexpected float samples"
            );
            assert_eq!(
                item.histograms.len(),
                QUERY_STEPS as usize,
                "{context}: step count"
            );
            for (point, expected_t) in item.histograms.iter().zip(expected_step_timestamps()) {
                assert_eq!(point.t, expected_t, "{context}: step timestamp");
                let histogram = point.h.as_ref().expect("histogram point");
                checksum = checksum
                    .wrapping_add(histogram.count.to_bits())
                    .wrapping_add(histogram.sum.to_bits());
            }
        } else {
            assert!(
                item.histograms.is_empty(),
                "{context}: unexpected histogram samples"
            );
            assert_eq!(
                item.floats.len(),
                QUERY_STEPS as usize,
                "{context}: step count"
            );
            for (point, expected_t) in item.floats.iter().zip(expected_step_timestamps()) {
                assert_eq!(point.t, expected_t, "{context}: step timestamp");
                assert!(point.f.is_finite(), "{context}: non-finite value");
                checksum = checksum.wrapping_add((point.t as u64) ^ point.f.to_bits());
            }
        }
    }
    assert!(checksum != 0, "{context}: empty checksum");
    checksum
}

fn eval_matrix(
    engine: &Engine,
    storage: Arc<dyn Storage>,
    expr: &str,
    expect_histograms: bool,
) -> u64 {
    let mut query = engine
        .new_range_query(storage, expr, query_start(), query_end(), STEP_MS)
        .expect("range query");
    let result = query.exec();
    query.close();
    assert!(
        result.is_success(),
        "{expr} query failed: {:?}",
        result.error
    );
    check_matrix(&result.value, expr, expect_histograms)
}

fn eval_histogram_selector(engine: &Engine, storage: Arc<dyn Storage>) -> u64 {
    let mut query = engine
        .new_range_query(storage, "hist_metric", query_start(), query_end(), STEP_MS)
        .expect("histogram selector query");
    let result = query.exec();
    query.close();
    assert!(
        result.is_success(),
        "histogram selector failed: {:?}",
        result.error
    );
    let Value::Matrix(series) = &result.value else {
        panic!("histogram selector: expected matrix");
    };
    assert_eq!(series.len(), SERIES);
    let mut checksum = 0u64;
    for item in series {
        assert_eq!(item.histograms.len(), QUERY_STEPS as usize);
        for (point, expected_t) in item.histograms.iter().zip(expected_step_timestamps()) {
            assert_eq!(point.t, expected_t);
            let histogram = point.h.as_ref().expect("histogram point");
            assert_eq!(histogram.positive_buckets.len(), 6);
            checksum = checksum
                .wrapping_add(histogram.count.to_bits())
                .wrapping_add(histogram.sum.to_bits());
        }
    }
    assert!(checksum != 0);
    checksum
}

fn run_cases(engine: &Engine, storage: Arc<dyn Storage>, label: &str) {
    let input_samples = SERIES * CHUNKS_PER_SERIES * SAMPLES_PER_CHUNK;
    measure(&format!("rate_5m_step30s_{label}"), input_samples, || {
        eval_matrix(engine, Arc::clone(&storage), "rate(hist_metric[5m])", true)
    });
    measure(&format!("sum_rate_5m_{label}"), input_samples, || {
        eval_matrix(
            engine,
            Arc::clone(&storage),
            "sum(rate(hist_metric[5m]))",
            true,
        )
    });
    measure(
        &format!("count_over_time_5m_{label}"),
        input_samples,
        || {
            eval_matrix(
                engine,
                Arc::clone(&storage),
                "count_over_time(hist_metric[5m])",
                false,
            )
        },
    );
    measure(
        &format!("instant_selector_step30s_{label}"),
        input_samples,
        || eval_histogram_selector(engine, Arc::clone(&storage)),
    );
    measure(&format!("hq_0_9_sum_rate_{label}"), input_samples, || {
        eval_matrix(
            engine,
            Arc::clone(&storage),
            "histogram_quantile(0.9, sum(rate(hist_metric[5m])))",
            false,
        )
    });
}

fn main() {
    let one = chunks();
    let merged = merged_chunks(&one);
    let non_overlap = storage(SERIES, &one);
    let overlap = storage(SERIES, &merged);
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).expect("engine");

    // Validate before timing, including the explicit lazy adapter.
    let lazy = LazyStorageSeries::new_for_bench(
        labels_for(0),
        Arc::new(HistSource {
            labels: labels_for(0),
            chunks: one.clone(),
        }),
    );
    let mut iter = lazy.lazy_iterator().expect("lazy iterator");
    let mut count = 0usize;
    while iter.next() != mimir_streamingpromql::operators::selectors::ValueType::None {
        count += 1;
    }
    assert!(iter.err().is_none());
    assert_eq!(count, CHUNKS_PER_SERIES * SAMPLES_PER_CHUNK);
    assert_ne!(
        eval_matrix(
            &engine,
            Arc::clone(&non_overlap),
            "rate(hist_metric[5m])",
            true
        ),
        0
    );
    assert_ne!(
        eval_histogram_selector(&engine, Arc::clone(&non_overlap)),
        0
    );

    run_cases(&engine, non_overlap, "nonoverlap");
    run_cases(&engine, overlap, "overlap_rf3");
}
