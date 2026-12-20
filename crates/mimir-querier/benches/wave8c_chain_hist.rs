//! W8C chained native-histogram handoff microbenchmarks.
//!
//! Self-contained and public-API-only so this file can be copied unchanged onto
//! the baseline checkout. Run with:
//!   cargo bench --locked --release -p mimir-querier --bench wave8c_chain_hist

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_querier::batch::{new_chunk_merge_iterator_owned, ChunkSlice};
use mimir_querier::blocks_store_queryable::ChainedSeries;
use mimir_storage::chunk::{
    new_for_encoding, Encoding, FloatHistogram, Histogram, HistogramSpan, SamplePair,
};
use mimir_storage::series::{Labels, Series, SeriesIterator};
use mimir_tsdb::chunkenc::CounterResetHint;

const WARMUP: usize = 2;
const MEASURE: usize = 7;
const SERIES: usize = 2_000;
const CHUNK_SAMPLES: i64 = 120;
const STEP_MS: i64 = 10_000;
const BASE_MS: i64 = 1_700_000_000_000;
const SAMPLES_PER_SERIES: usize = 360;

fn measure(name: &str, samples: usize, mut one: impl FnMut() -> u64) -> Duration {
    for _ in 0..WARMUP {
        black_box(one());
    }
    let mut best = Duration::MAX;
    for _ in 0..MEASURE {
        let start = Instant::now();
        black_box(one());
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

fn labels(i: usize) -> Labels {
    Labels::from_pairs([
        ("__name__", "http_request_duration_seconds"),
        ("job", "api"),
        ("instance", &format!("10.0.{}.{}:8080", i / 256, i % 256)),
        ("pod", &format!("api-{i:05}")),
    ])
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn hist_for(series_idx: usize, sample_idx: i64) -> Histogram {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ ((series_idx as u64) << 21));
    let mut deltas = Vec::with_capacity(6);
    let mut total_buckets = 0i64;
    let mut prev_bucket = 0i64;
    for b in 0..6i64 {
        let rate = 1 + (rng.below(5) as i64) + b;
        let abs_count = (sample_idx + 1) * rate + b + 1;
        deltas.push(abs_count - prev_bucket);
        prev_bucket = abs_count;
        total_buckets += abs_count;
    }
    let zero_count = (sample_idx as u64 + 1) * 2;
    Histogram {
        counter_reset_hint: if sample_idx == 0 {
            CounterResetHint::UnknownCounterReset
        } else {
            CounterResetHint::NotCounterReset
        },
        schema: 0,
        zero_threshold: 0.001,
        zero_count,
        count: total_buckets as u64 + zero_count,
        sum: total_buckets as f64 * 0.75,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 6,
        }],
        positive_buckets: deltas,
        negative_spans: Vec::new(),
        negative_buckets: Vec::new(),
        custom_values: Vec::new(),
    }
}

fn float_hist_for(series_idx: usize, sample_idx: i64) -> FloatHistogram {
    let h = hist_for(series_idx, sample_idx);
    let mut fh = FloatHistogram::default();
    h.to_float_in_place(&mut fh);
    fh
}

fn hist_chunk_offset(series_idx: usize, chunk_idx: i64, offset_ms: i64) -> ChunkSlice {
    let mut raw = mimir_tsdb::chunkenc::HistogramChunk::new();
    let start = chunk_idx * CHUNK_SAMPLES;
    let from = BASE_MS + start * STEP_MS + offset_ms;
    let through = from + (CHUNK_SAMPLES - 1) * STEP_MS;
    {
        let mut app = raw.appender().expect("histogram appender");
        for i in 0..CHUNK_SAMPLES {
            let sample_idx = start + i;
            let t = BASE_MS + sample_idx * STEP_MS + offset_ms;
            let out = app
                .append_histogram(None, 0, t, &hist_for(series_idx, sample_idx), false)
                .expect("append histogram");
            assert!(
                matches!(
                    out,
                    mimir_tsdb::chunkenc::histogram::AppendHistogramOutcome::Appended { .. }
                ),
                "histogram chunk unexpectedly split"
            );
        }
    }
    let data = mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes(
        Encoding::PrometheusHistogramChunk as u8,
        raw.as_bytes(),
    )
    .expect("histogram chunk bytes");
    ChunkSlice::new(from, through, Arc::from(data))
}

fn xor_chunk_offset(series_idx: usize, chunk_idx: i64, offset_ms: i64) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).expect("xor chunk");
    let start = chunk_idx * CHUNK_SAMPLES;
    let from = BASE_MS + start * STEP_MS + offset_ms;
    let through = from + (CHUNK_SAMPLES - 1) * STEP_MS;
    for i in 0..CHUNK_SAMPLES {
        let sample_idx = start + i;
        let t = BASE_MS + sample_idx * STEP_MS + offset_ms;
        let v = (series_idx as f64) * 0.5 + (sample_idx as f64) * 1.25;
        let overflow = data
            .add(SamplePair {
                timestamp: t,
                value: v,
            })
            .expect("append xor");
        assert!(overflow.is_none(), "xor chunk unexpectedly split");
    }
    ChunkSlice::new(from, through, Arc::from(data))
}

fn hist_chunk(series_idx: usize, chunk_idx: i64) -> ChunkSlice {
    let mut raw = mimir_tsdb::chunkenc::HistogramChunk::new();
    let start = chunk_idx * CHUNK_SAMPLES;
    let from = BASE_MS + start * STEP_MS;
    let through = from + (CHUNK_SAMPLES - 1) * STEP_MS;
    {
        let mut app = raw.appender().expect("histogram appender");
        for i in 0..CHUNK_SAMPLES {
            let sample_idx = start + i;
            let t = BASE_MS + sample_idx * STEP_MS;
            let out = app
                .append_histogram(None, 0, t, &hist_for(series_idx, sample_idx), false)
                .expect("append histogram");
            assert!(
                matches!(
                    out,
                    mimir_tsdb::chunkenc::histogram::AppendHistogramOutcome::Appended { .. }
                ),
                "histogram chunk unexpectedly split"
            );
        }
    }
    let data = mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes(
        Encoding::PrometheusHistogramChunk as u8,
        raw.as_bytes(),
    )
    .expect("histogram chunk bytes");
    ChunkSlice::new(from, through, Arc::from(data))
}

fn float_hist_chunk(series_idx: usize, chunk_idx: i64) -> ChunkSlice {
    let mut raw = mimir_tsdb::chunkenc::FloatHistogramChunk::new();
    let start = chunk_idx * CHUNK_SAMPLES;
    let from = BASE_MS + start * STEP_MS;
    let through = from + (CHUNK_SAMPLES - 1) * STEP_MS;
    {
        let mut app = raw.appender().expect("float histogram appender");
        for i in 0..CHUNK_SAMPLES {
            let sample_idx = start + i;
            let t = BASE_MS + sample_idx * STEP_MS;
            let out = app
                .append_float_histogram(None, 0, t, &float_hist_for(series_idx, sample_idx), false)
                .expect("append float histogram");
            assert!(
                matches!(
                    out,
                    mimir_tsdb::chunkenc::float_histogram::AppendFloatHistogramOutcome::Appended { .. }
                ),
                "float histogram chunk unexpectedly split"
            );
        }
    }
    let data = mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes(
        Encoding::PrometheusFloatHistogramChunk as u8,
        raw.as_bytes(),
    )
    .expect("float histogram chunk bytes");
    ChunkSlice::new(from, through, Arc::from(data))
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

fn hist_source(series_idx: usize, chunks: Vec<ChunkSlice>) -> Arc<dyn Series> {
    Arc::new(HistSource {
        labels: labels(series_idx),
        chunks,
    })
}

fn chain2_series(series_idx: usize) -> Arc<dyn Series> {
    // Store-gateway older half and ingester recent half, sharing exactly one chunk.
    let old = hist_source(
        series_idx,
        vec![hist_chunk(series_idx, 0), hist_chunk(series_idx, 1)],
    );
    let recent = hist_source(
        series_idx,
        vec![hist_chunk(series_idx, 1), hist_chunk(series_idx, 2)],
    );
    Arc::new(ChainedSeries::new(labels(series_idx), vec![old, recent]))
}

fn chain3_series(series_idx: usize, float_chunks: bool) -> Arc<dyn Series> {
    let sources = (0..3)
        .map(|_| {
            let chunks = (0..3)
                .map(|chunk_idx| {
                    if float_chunks {
                        float_hist_chunk(series_idx, chunk_idx)
                    } else {
                        hist_chunk(series_idx, chunk_idx)
                    }
                })
                .collect();
            hist_source(series_idx, chunks)
        })
        .collect();
    Arc::new(ChainedSeries::new(labels(series_idx), sources))
}

fn checksum(h: &FloatHistogram) -> u64 {
    h.positive_buckets.first().copied().unwrap_or(0.0).to_bits()
        ^ h.sum.to_bits()
        ^ h.counter_reset_hint as u64
}

fn run_into(series: &[Arc<dyn Series>]) -> u64 {
    let mut dst = FloatHistogram::default();
    let mut total = 0usize;
    let mut sum = 0u64;
    for source in series {
        let mut it = source.iterator();
        loop {
            if it.next() == mimir_storage::series::ValueType::None {
                break;
            }
            let t = it.at_tsdb_float_histogram_into(&mut dst);
            sum = sum.wrapping_add(t as u64 ^ checksum(&dst));
            total += 1;
        }
    }
    assert_eq!(total, SERIES * SAMPLES_PER_SERIES);
    sum
}

fn run_owned(series: &[Arc<dyn Series>]) -> u64 {
    let mut total = 0usize;
    let mut sum = 0u64;
    for source in series {
        let mut it = source.iterator();
        loop {
            if it.next() == mimir_storage::series::ValueType::None {
                break;
            }
            let (t, h) = it.at_tsdb_float_histogram();
            sum = sum.wrapping_add(t as u64 ^ checksum(&h));
            total += 1;
        }
    }
    assert_eq!(total, SERIES * SAMPLES_PER_SERIES);
    sum
}

fn run_seek(series: &[Arc<dyn Series>]) -> u64 {
    let mut dst = FloatHistogram::default();
    let mut total = 0usize;
    let mut sum = 0u64;
    for source in series {
        let mut it = source.iterator();
        for step in (0..SAMPLES_PER_SERIES as i64).step_by(3) {
            let target = BASE_MS + step * STEP_MS;
            let vt = it.seek(target);
            assert_ne!(vt, mimir_storage::series::ValueType::None);
            let t = it.at_tsdb_float_histogram_into(&mut dst);
            sum = sum.wrapping_add(t as u64 ^ checksum(&dst));
            total += 1;
        }
    }
    assert_eq!(total, SERIES * (SAMPLES_PER_SERIES / 3));
    sum
}

fn main() {
    let chain2 = (0..SERIES).map(chain2_series).collect::<Vec<_>>();
    let chain3 = (0..SERIES)
        .map(|i| chain3_series(i, false))
        .collect::<Vec<_>>();
    let chain3_float = (0..SERIES)
        .map(|i| chain3_series(i, true))
        .collect::<Vec<_>>();

    measure("chain2_next_into", SERIES * SAMPLES_PER_SERIES, || {
        black_box(run_into(black_box(&chain2)))
    });
    measure("chain3_rf_next_into", SERIES * SAMPLES_PER_SERIES, || {
        black_box(run_into(black_box(&chain3)))
    });
    measure(
        "chain3_rf_float_next_into",
        SERIES * SAMPLES_PER_SERIES,
        || black_box(run_into(black_box(&chain3_float))),
    );
    measure(
        "chain3_seek30s_into",
        SERIES * (SAMPLES_PER_SERIES / 3),
        || black_box(run_seek(black_box(&chain3))),
    );
    measure("chain2_owned", SERIES * SAMPLES_PER_SERIES, || {
        black_box(run_owned(black_box(&chain2)))
    });

    // Nested ChainedSeries over float Xor sources (SG blocks [0,1,2] + ingester [2,3], outer chain sets allow_prefetch=false).
    let nested_float_series = 500usize;
    let nested_float: Vec<Arc<dyn Series>> = (0..nested_float_series)
        .map(|i| {
            let mk_leaf = |chunks: &[i64], offset_ms: i64| {
                hist_source(
                    i,
                    chunks
                        .iter()
                        .map(|&c_idx| xor_chunk_offset(i, c_idx, offset_ms))
                        .collect(),
                )
            };
            let inner1: Arc<dyn Series> = Arc::new(ChainedSeries::new(
                labels(i),
                vec![mk_leaf(&[0, 1, 2], 0), mk_leaf(&[0, 1, 2], 2_500)],
            ));
            let inner2: Arc<dyn Series> = Arc::new(ChainedSeries::new(
                labels(i),
                vec![mk_leaf(&[2, 3], 5_000), mk_leaf(&[2, 3], 7_500)],
            ));
            Arc::new(ChainedSeries::new(labels(i), vec![inner1, inner2])) as Arc<dyn Series>
        })
        .collect();
    let nested_samples_per_series = 10 * CHUNK_SAMPLES as usize;
    measure(
        "nested_chain_float_batch",
        nested_float_series * nested_samples_per_series,
        || {
            let mut buf = [(0i64, 0.0f64); 64];
            let mut total = 0usize;
            let mut sum = 0u64;
            for source in black_box(&nested_float) {
                let mut it = source.iterator();
                loop {
                    let (n, vt) = it.next_float_batch(&mut buf, i64::MAX);
                    for &(t, v) in &buf[..n] {
                        sum = sum.wrapping_add(t as u64 ^ v.to_bits());
                    }
                    total += n;
                    if vt != mimir_storage::series::ValueType::Float {
                        break;
                    }
                }
            }
            assert_eq!(total, nested_float_series * nested_samples_per_series);
            sum
        },
    );

    // 2-source overlapping native histograms exercising heap.len()==1 swap in advance().
    let chain2_overlap_series = 1_000usize;
    let chain2_overlap: Vec<Arc<dyn Series>> = (0..chain2_overlap_series)
        .map(|i| {
            let s0 = hist_source(
                i,
                (0..3).map(|c_idx| hist_chunk_offset(i, c_idx, 0)).collect(),
            );
            let s1 = hist_source(
                i,
                (0..3)
                    .map(|c_idx| hist_chunk_offset(i, c_idx, 5_000))
                    .collect(),
            );
            Arc::new(ChainedSeries::new(labels(i), vec![s0, s1])) as Arc<dyn Series>
        })
        .collect();
    measure(
        "chain_2src_hist_advance",
        chain2_overlap_series * 2 * SAMPLES_PER_SERIES,
        || {
            let mut dst = FloatHistogram::default();
            let mut total = 0usize;
            let mut sum = 0u64;
            for source in black_box(&chain2_overlap) {
                let mut it = source.iterator();
                while it.next() != mimir_storage::series::ValueType::None {
                    let t = it.at_tsdb_float_histogram_into(&mut dst);
                    sum = sum.wrapping_add(t as u64 ^ checksum(&dst));
                    total += 1;
                }
            }
            assert_eq!(total, chain2_overlap_series * 2 * SAMPLES_PER_SERIES);
            sum
        },
    );
}
