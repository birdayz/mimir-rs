//! W8A native-histogram batch microbenchmarks.
//!
//! Self-contained and public-API-only so this file can be copied unchanged onto
//! the baseline checkout. Run with:
//!   cargo bench --locked --release -p mimir-querier --bench wave8a_hist_batch

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_querier::batch::{BatchIterator, ChunkSlice};
use mimir_storage::chunk::iterator::StreamingHistogramIterator;
use mimir_storage::chunk::{new_for_encoding, Encoding, Iterator as _};
use mimir_storage::series::{Labels, SeriesIterator};
use mimir_tsdb::chunkenc::{CounterResetHint, Histogram, HistogramChunk, HistogramSpan, ValueType};

const WARMUP: usize = 1;
const MEASURE: usize = 5;
const SERIES: usize = 200;
const CHUNKS_PER_SERIES: usize = 4;
const SAMPLES_PER_CHUNK: usize = 120;
const DECODE_SERIES: usize = 500;
const INTERVAL_MS: i64 = 10_000;
const BASE_T: i64 = 1_700_000_000_000;

fn measure<F: FnMut() -> usize>(name: &str, expected_samples: usize, mut run: F) -> Duration {
    for _ in 0..WARMUP {
        let got = black_box(run());
        assert_eq!(got, expected_samples, "{name} warmup sample count");
    }
    let mut best = Duration::MAX;
    for _ in 0..MEASURE {
        let start = Instant::now();
        let got = black_box(run());
        let elapsed = start.elapsed();
        assert_eq!(got, expected_samples, "{name} measured sample count");
        if elapsed < best {
            best = elapsed;
        }
    }
    println!(
        "bench={name} samples={expected_samples} best_ns={} ns_per_sample={:.2}",
        best.as_nanos(),
        best.as_nanos() as f64 / expected_samples as f64
    );
    best
}

fn hist_for(sample: usize, prev_counts: &mut [i64; 16]) -> Histogram {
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
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 8,
            },
            HistogramSpan {
                offset: 2,
                length: 8,
            },
        ],
        negative_spans: Vec::new(),
        positive_buckets: deltas,
        negative_buckets: Vec::new(),
        custom_values: Vec::new(),
    }
}

fn histogram_chunk(chunk_idx: usize) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).expect("histogram chunk");
    let first = chunk_idx * SAMPLES_PER_CHUNK;
    let mut counts = [0i64; 16];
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

fn drive_next(chunks: Vec<ChunkSlice>) -> usize {
    let mut it = BatchIterator::from_chunks(Labels::default(), chunks);
    let mut h = mimir_tsdb::chunkenc::FloatHistogram::default();
    let mut n = 0usize;
    while it.next() != ValueType::None {
        it.at_tsdb_float_histogram_into(&mut h);
        black_box(&h);
        n += 1;
    }
    assert!(it.err().is_none());
    n
}

fn main() {
    let one = chunks();
    let merged = merged_chunks(&one);

    measure(
        "nonoverlap_4chunks",
        SERIES * CHUNKS_PER_SERIES * SAMPLES_PER_CHUNK,
        || {
            let mut n = 0;
            for _ in 0..SERIES {
                n += drive_next(black_box(one.clone()));
            }
            n
        },
    );

    measure(
        "overlap_rf3",
        SERIES * CHUNKS_PER_SERIES * SAMPLES_PER_CHUNK,
        || {
            let mut n = 0;
            for _ in 0..SERIES {
                n += drive_next(black_box(merged.clone()));
            }
            n
        },
    );

    let seek_steps = CHUNKS_PER_SERIES * SAMPLES_PER_CHUNK * INTERVAL_MS as usize / 30_000;
    measure("overlap_rf3_seek30s", SERIES * seek_steps, || {
        let mut n = 0;
        for _ in 0..SERIES {
            let mut it = BatchIterator::from_chunks(Labels::default(), merged.clone());
            let mut h = mimir_tsdb::chunkenc::FloatHistogram::default();
            for step in 0..seek_steps {
                let t = BASE_T + step as i64 * 30_000;
                if it.seek(black_box(t)) == ValueType::None {
                    break;
                }
                it.at_tsdb_float_histogram_into(&mut h);
                black_box(&h);
                n += 1;
            }
            assert!(it.err().is_none());
        }
        n
    });

    let raw = {
        let mut data =
            new_for_encoding(Encoding::PrometheusHistogramChunk).expect("histogram chunk");
        let mut counts = [0i64; 16];
        for sample in 0..SAMPLES_PER_CHUNK {
            let t = BASE_T + sample as i64 * INTERVAL_MS;
            let overflow = data
                .add_histogram(t, &hist_for(sample, &mut counts))
                .expect("append histogram");
            assert!(overflow.is_none());
        }
        HistogramChunk::from_bytes(data.marshal().expect("marshal"))
    };
    let raw = Arc::new(mimir_tsdb::chunkenc::EncodedChunk::Histogram(raw));
    measure("decode_only", DECODE_SERIES * SAMPLES_PER_CHUNK, || {
        let mut n = 0;
        for _ in 0..DECODE_SERIES {
            let mut it = StreamingHistogramIterator::new(Arc::clone(&raw));
            while it.scan() != ValueType::None {
                n += 1;
            }
            assert!(it.err().is_none());
        }
        n
    });
}
