//! W8-ChunkCtor construction microbenchmarks.
//!
//! Copied unchanged onto the baseline checkout. The baseline build uses
//! `--features w8_chunkctor_bench` only on the candidate; baseline rows use
//! the borrowed APIs. The caller builds both binaries once and interleaves them.
//!
//! Run: cargo bench --locked --release -p mimir-querier --bench wave8d_chunkctor -- xor

use std::hint::black_box;
#[cfg(feature = "w8_chunkctor_bench")]
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use mimir_proto::ingesterpb::Chunk;
use mimir_proto::storepb::{AggrChunk, Chunk as StoreChunk};
use mimir_querier::batch::{new_chunk_merge_iterator_owned, ChunkSlice};
use mimir_querier::block::new_block_querier_series_iterator;
#[cfg(feature = "w8_chunkctor_bench")]
use mimir_querier::block_streaming::{
    sort_aggr_chunks_by_min_time, BlockStreamingQuerierSeries, ChunkStreamReader, StreamError,
};
use mimir_querier::distributor_queryable::chunks_from_wire;
#[cfg(feature = "w8_chunkctor_bench")]
use mimir_querier::distributor_queryable::chunks_from_wire_owned;
use mimir_storage::chunk::{new_for_encoding, EncodedChunk, Encoding, SamplePair, ValueType};
#[cfg(feature = "w8_chunkctor_bench")]
use mimir_storage::series::Series;
use mimir_storage::series::{Labels, SeriesIterator};
use mimir_tsdb::chunkenc::{self, CounterResetHeader, FloatHistogram, Histogram};

const WARMUP: usize = 2;
const MEASURE: usize = 7;
const OPS: usize = 30;
const SERIES: usize = 2_000;
const CHUNKS_PER_SERIES: usize = 8;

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
        "bench={name} ops={OPS} best_ns={} ns_per_chunk={:.2}",
        best.as_nanos(),
        best.as_nanos() as f64 / (OPS * SERIES * CHUNKS_PER_SERIES) as f64
    );
    best
}

fn labels(i: usize) -> Labels {
    Labels::from_pairs([
        ("__name__", "http_requests_total"),
        ("job", "api"),
        ("instance", &format!("10.0.{}.{}:8080", i / 256, i % 256)),
        ("pod", &format!("api-{i:05}")),
    ])
}

fn sample_int_hist(i: i64) -> Histogram {
    Histogram {
        schema: 1,
        zero_threshold: 0.001,
        zero_count: (i as u64 + 1) * 2,
        count: (i as u64 + 1) * 10,
        sum: (i as f64 + 1.0) * 42.25,
        positive_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 3,
        }],
        positive_buckets: vec![i + 2, 1, 3],
        negative_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 2,
        }],
        negative_buckets: vec![i + 1, 0],
        ..Default::default()
    }
}

fn sample_float_hist(i: i64) -> FloatHistogram {
    FloatHistogram {
        schema: 1,
        zero_threshold: 0.001,
        zero_count: (i as f64 + 1.0) * 2.5,
        count: (i as f64 + 1.0) * 10.5,
        sum: (i as f64 + 1.0) * 42.125,
        positive_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 3,
        }],
        positive_buckets: vec![(i as f64) + 2.5, 1.25, 3.0],
        negative_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 2,
        }],
        negative_buckets: vec![(i as f64) + 1.0, 0.5],
        ..Default::default()
    }
}

fn xor_chunk(chunk_idx: usize, samples: usize) -> AggrChunk {
    let mut xor = chunkenc::XorChunk::new();
    {
        let mut app = xor.appender().expect("xor appender");
        for sample in 0..samples {
            let t = 1_700_000_000_000 + (chunk_idx * samples + sample) as i64 * 15_000;
            app.append(0, t, 1.0 + sample as f64).expect("append");
        }
    }
    let from = 1_700_000_000_000 + chunk_idx as i64 * samples as i64 * 15_000;
    AggrChunk {
        min_time: from,
        max_time: from + (samples as i64 - 1) * 15_000,
        raw: StoreChunk {
            r#type: mimir_proto::storepb::chunk::Encoding::Chunk_XOR as i32,
            data: Bytes::copy_from_slice(xor.as_bytes()),
        },
    }
}

fn hist_chunk(chunk_idx: usize) -> AggrChunk {
    let mut c = chunkenc::HistogramChunk::new();
    {
        let mut app = c.appender().unwrap();
        for sample in 0..6 {
            let t = 1_700_000_000_000 + (chunk_idx * 6 + sample) as i64 * 15_000;
            app.append_histogram(
                None,
                0,
                t,
                &sample_int_hist((chunk_idx * 6 + sample) as i64),
                true,
            )
            .unwrap();
        }
        app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
    }
    let from = 1_700_000_000_000 + chunk_idx as i64 * 6 * 15_000;
    AggrChunk {
        min_time: from,
        max_time: from + 5 * 15_000,
        raw: StoreChunk {
            r#type: mimir_proto::storepb::chunk::Encoding::Chunk_Histogram as i32,
            data: Bytes::copy_from_slice(c.as_bytes()),
        },
    }
}

fn fhist_chunk(chunk_idx: usize) -> AggrChunk {
    let mut c = chunkenc::FloatHistogramChunk::new();
    {
        let mut app = c.appender().unwrap();
        for sample in 0..6 {
            let t = 1_700_000_000_000 + (chunk_idx * 6 + sample) as i64 * 15_000;
            app.append_float_histogram(
                None,
                0,
                t,
                &sample_float_hist((chunk_idx * 6 + sample) as i64),
                true,
            )
            .unwrap();
        }
        app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
    }
    let from = 1_700_000_000_000 + chunk_idx as i64 * 6 * 15_000;
    AggrChunk {
        min_time: from,
        max_time: from + 5 * 15_000,
        raw: StoreChunk {
            r#type: mimir_proto::storepb::chunk::Encoding::Chunk_FloatHistogram as i32,
            data: Bytes::copy_from_slice(c.as_bytes()),
        },
    }
}

fn wire_input_slots(wire_chunk_sets: &[Vec<Chunk>]) -> Vec<Option<Vec<Chunk>>> {
    let runs = (WARMUP + MEASURE) * OPS;
    let mut slots = Vec::with_capacity(runs * wire_chunk_sets.len());
    for _ in 0..runs {
        slots.extend(wire_chunk_sets.iter().cloned().map(Some));
    }
    slots
}

fn store_chunks(kind: &str) -> Vec<AggrChunk> {
    (0..CHUNKS_PER_SERIES)
        .map(|i| match kind {
            "hist" => hist_chunk(i),
            "fhist" => fhist_chunk(i),
            _ => xor_chunk(i, 12),
        })
        .collect()
}

fn storage_encoding(raw_type: i32) -> i32 {
    match raw_type {
        0 => Encoding::PrometheusXorChunk as i32,
        1 => Encoding::PrometheusHistogramChunk as i32,
        2 => Encoding::PrometheusFloatHistogramChunk as i32,
        3 => Encoding::PrometheusXor2Chunk as i32,
        4 => Encoding::PrometheusHistogramSTChunk as i32,
        5 => Encoding::PrometheusFloatHistogramSTChunk as i32,
        other => other,
    }
}

fn wire_chunks(chunks: &[AggrChunk]) -> Vec<Chunk> {
    chunks
        .iter()
        .map(|chunk| Chunk {
            start_timestamp_ms: chunk.min_time,
            end_timestamp_ms: chunk.max_time,
            encoding: storage_encoding(chunk.raw.r#type),
            data: chunk.raw.data.clone(),
        })
        .collect()
}

fn scan(it: &mut dyn SeriesIterator) -> usize {
    let mut n = 0usize;
    loop {
        match it.next() {
            ValueType::None => break,
            ValueType::Float => {
                black_box(it.at());
                n += 1;
            }
            ValueType::Histogram => {
                black_box(it.at_histogram());
                n += 1;
            }
            ValueType::FloatHistogram => {
                black_box(it.at_float_histogram());
                n += 1;
            }
        }
    }
    n
}

#[cfg(feature = "w8_chunkctor_bench")]
struct FakeReader {
    chunks: Vec<Vec<AggrChunk>>,
}

#[cfg(feature = "w8_chunkctor_bench")]
impl ChunkStreamReader for FakeReader {
    fn get_chunks(&self, series_index: u64) -> Result<Vec<AggrChunk>, StreamError> {
        Ok(self.chunks[series_index as usize].clone())
    }
}

fn main() {
    let kind = std::env::args().nth(1).unwrap_or_else(|| "xor".to_string());
    let chunks = store_chunks(&kind);
    let store_chunks: Vec<Vec<AggrChunk>> = (0..SERIES).map(|_| chunks.clone()).collect();
    let wire_chunk_sets: Vec<Vec<Chunk>> = store_chunks.iter().map(|c| wire_chunks(c)).collect();
    let store_labels: Vec<Labels> = (0..SERIES).map(labels).collect();
    let wire_labels = store_labels.clone();

    measure("sg_owned_adapt", || {
        for _ in 0..OPS {
            let mut total = 0usize;
            for (lbls, chunks) in store_labels.iter().zip(&store_chunks) {
                let mut iter = new_block_querier_series_iterator(
                    None,
                    black_box(lbls.clone()),
                    black_box(chunks.clone()),
                );
                total += black_box(iter.next()) as usize;
            }
            black_box(total);
        }
    });

    #[cfg(feature = "w8_chunkctor_bench")]
    {
        let reader = Arc::new(FakeReader {
            chunks: vec![chunks.clone()],
        });
        let series = BlockStreamingQuerierSeries::new(Labels::empty(), 0, 0, reader);
        measure("sg_stream_iterator_inner_sorted_1idx", || {
            for _ in 0..OPS {
                let mut total = 0usize;
                for _ in 0..SERIES {
                    let mut it = series.iterator();
                    total += black_box(it.next()) as usize;
                }
                black_box(total);
            }
        });

        let reader = Arc::new(FakeReader {
            chunks: vec![chunks.clone(), chunks.clone(), chunks.clone()],
        });
        let series = BlockStreamingQuerierSeries::new(Labels::empty(), 0, 2, reader);
        measure("sg_stream_iterator_inner_unsorted_3idx", || {
            for _ in 0..OPS {
                let mut total = 0usize;
                for _ in 0..SERIES {
                    let mut it = series.iterator();
                    total += black_box(it.next()) as usize;
                }
                black_box(total);
            }
        });
    }

    {
        // One prebuilt Vec per row invocation. take() keeps the input clone
        // outside the timed section, so owned construction is what is measured.
        let mut slots = wire_input_slots(&wire_chunk_sets);
        let mut next = 0usize;
        measure("ingester_owned", || {
            for _ in 0..OPS {
                let mut total = 0usize;
                for lbls in &wire_labels {
                    let chunks = black_box(slots[next].take().expect("prebuilt wire input"));
                    next += 1;
                    #[cfg(feature = "w8_chunkctor_bench")]
                    let decoded = chunks_from_wire_owned(black_box(lbls), chunks).unwrap();
                    #[cfg(not(feature = "w8_chunkctor_bench"))]
                    let decoded = chunks_from_wire(black_box(lbls), &chunks).unwrap();
                    total += decoded.len();
                }
                black_box(total);
            }
        });
    }

    measure("ingester_borrowed", || {
        for _ in 0..OPS {
            let mut total = 0usize;
            for (lbls, chunks) in wire_labels.iter().zip(&wire_chunk_sets) {
                let decoded =
                    chunks_from_wire(black_box(lbls), black_box(chunks.as_slice())).unwrap();
                total += decoded.len();
            }
            black_box(total);
        }
    });

    {
        let mut slots = wire_input_slots(&wire_chunk_sets);
        let mut next = 0usize;
        measure("construct_and_scan", || {
            for _ in 0..OPS {
                let mut total = 0usize;
                for lbls in &store_labels {
                    let chunks = black_box(slots[next].take().expect("prebuilt wire input"));
                    next += 1;
                    #[cfg(feature = "w8_chunkctor_bench")]
                    let slices = chunks_from_wire_owned(lbls, chunks).unwrap();
                    #[cfg(not(feature = "w8_chunkctor_bench"))]
                    let slices = chunks_from_wire(lbls, &chunks).unwrap();
                    let mut iter = new_chunk_merge_iterator_owned(lbls.clone(), slices);
                    total += black_box(scan(iter.as_mut()));
                }
                black_box(total);
            }
        });
    }

    measure("hist3_overlapping", || {
        let mut group = Vec::new();
        for (idx, chunk) in chunks.iter().take(3).enumerate() {
            let mut shifted = chunk.clone();
            shifted.min_time += idx as i64 * 5_000;
            shifted.max_time += idx as i64 * 5_000;
            group.push(shifted);
        }
        for _ in 0..OPS {
            let mut total = 0usize;
            for lbls in &store_labels {
                let mut iter = new_block_querier_series_iterator(None, lbls.clone(), group.clone());
                total += black_box(scan(iter.as_mut()));
            }
            black_box(total);
        }
    });

    // Keep these APIs linked on both sides of the A/B comparison.
    let mut direct = chunks.clone();
    #[cfg(feature = "w8_chunkctor_bench")]
    sort_aggr_chunks_by_min_time(&mut direct);
    let mut encoded: Box<dyn EncodedChunk> =
        new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
    encoded
        .add(SamplePair {
            timestamp: 1,
            value: 1.0,
        })
        .unwrap();
    let _ = (
        new_chunk_merge_iterator_owned(Labels::empty(), Vec::<ChunkSlice>::new()),
        &mut direct,
    );
}
