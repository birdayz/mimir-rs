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
use mimir_tsdb::chunkenc::{
    CounterResetHint, Histogram, HistogramChunk, HistogramSpan, ValueType,
};

const WARMUP: usize = 2;
const MEASURE: usize = 7;
const OPS: usize = 10;
const DECODE_OPS: usize = 50;
const SERIES: usize = 2_000;
const CHUNKS_PER_SERIES: usize = 4;
const SAMPLES_PER_CHUNK: usize = 120;
const INTERVAL_MS: i64 = 10_000;
const BASE_T: i64 = 1_700_000_000_000;

fn measure<F: FnMut() -> usize>(name: &str, samples_per_op: usize, mut run: F) -> Duration {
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
        "bench={name} ops={} best_ns={} ns_per_sample={:.2}",
        if name == "decode_only" { DECODE_OPS } else { OPS },
        best.as_nanos(),
        best.as_nanos() as f64 / samples_per_op as f64
    );
    best
}

fn hist_for(sample: usize) -> Histogram {
    let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ sample as u64;
    let mut counts = [0i64; 6];
    for count in &mut counts {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *count = 1 + (state % 50) as i64;
    }
    let mut deltas = Vec::with_capacity(6);
    let mut previous = 0;
    for count in counts {
        deltas.push(count - previous);
        previous = count;
    }
    Histogram {
        counter_reset_hint: CounterResetHint::UnknownCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 0,
        count: counts.iter().sum::<i64>() as u64,
        sum: sample as f64 * 1.25,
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
    for sample in first..first + SAMPLES_PER_CHUNK {
        let t = BASE_T + sample as i64 * INTERVAL_MS;
        data.add_histogram(t, &hist_for(sample)).expect("append histogram");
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
    let mut n = 0usize;
    while it.next() != ValueType::None {
        let (_, h) = it.at_tsdb_float_histogram();
        black_box(h);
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
        OPS * SERIES * CHUNKS_PER_SERIES * SAMPLES_PER_CHUNK,
        || {
            let mut n = 0;
            for _ in 0..OPS {
                for _ in 0..SERIES {
                    n += drive_next(black_box(one.clone()));
                }
            }
            n
        },
    );

    measure(
        "overlap_rf3",
        OPS * SERIES * CHUNKS_PER_SERIES * SAMPLES_PER_CHUNK,
        || {
            let mut n = 0;
            for _ in 0..OPS {
                for _ in 0..SERIES {
                    n += drive_next(black_box(merged.clone()));
                }
            }
            n
        },
    );

    let seek_steps = CHUNKS_PER_SERIES * SAMPLES_PER_CHUNK * INTERVAL_MS as usize / 30_000;
    measure("overlap_rf3_seek30s", OPS * SERIES * seek_steps, || {
        let mut n = 0;
        for _ in 0..OPS {
            for _ in 0..SERIES {
                let mut it = BatchIterator::from_chunks(Labels::default(), merged.clone());
                for step in 0..seek_steps {
                    let t = BASE_T + step as i64 * 30_000;
                    if it.seek(black_box(t)) == ValueType::None {
                        break;
                    }
                    let (_, h) = it.at_tsdb_float_histogram();
                    black_box(h);
                    n += 1;
                }
                assert!(it.err().is_none());
            }
        }
        n
    });

    let raw = {
        let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).expect("histogram chunk");
        for sample in 0..SAMPLES_PER_CHUNK {
            let t = BASE_T + sample as i64 * INTERVAL_MS;
            data.add_histogram(t, &hist_for(sample)).expect("append histogram");
        }
        HistogramChunk::from_bytes(data.marshal().expect("marshal"))
    };
    let raw = Arc::new(mimir_tsdb::chunkenc::EncodedChunk::Histogram(raw));
    measure(
        "decode_only",
        DECODE_OPS * SERIES * SAMPLES_PER_CHUNK,
        || {
            let mut n = 0;
            for _ in 0..DECODE_OPS {
                for _ in 0..SERIES {
                    let mut it = StreamingHistogramIterator::new(Arc::clone(&raw));
                    while it.scan() != ValueType::None {
                        n += 1;
                    }
                    assert!(it.err().is_none());
                }
            }
            n
        },
    );
}
