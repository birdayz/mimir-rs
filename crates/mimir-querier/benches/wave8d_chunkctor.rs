//! W8-ChunkCtor construction microbenchmarks.
//!
//! Copied unchanged onto the baseline checkout. The baseline build uses
//! `--features w8_chunkctor_bench` only on the candidate; baseline rows use
//! the borrowed APIs. The caller builds both binaries once and interleaves them.
//!
//! Run: cargo bench --locked --release -p mimir-querier --bench wave8d_chunkctor -- xor

use std::collections::VecDeque;
use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use mimir_distributor::query::StreamingSeriesSource;
use mimir_proto::client::streaming::{
    MemoryConsumptionTracker, QueryLimiter, QueryMetrics, QueryStreamClient,
    SeriesChunksStreamReader, StreamError as IngesterStreamError,
};
use mimir_proto::ingesterpb::{Chunk, QueryStreamResponse, QueryStreamSeriesChunks};
use mimir_proto::storepb::{AggrChunk, Chunk as StoreChunk};
use mimir_querier::batch::{new_chunk_merge_iterator_owned, BatchIterator, ChunkSlice};
use mimir_querier::block::new_block_querier_series_iterator;
#[cfg(feature = "w8_chunkctor_bench")]
use mimir_querier::block_streaming::{
    sort_aggr_chunks_by_min_time, BlockStreamingQuerierSeries, ChunkStreamReader, StreamError,
};
#[cfg(feature = "w8_chunkctor_bench")]
use mimir_querier::distributor_queryable::chunks_from_wire_owned;
use mimir_querier::distributor_queryable::{
    chunks_from_wire, StreamingChunkSeries, StreamingChunkSeriesContext,
};
use mimir_querier::stats::SafeStats;
use mimir_storage::chunk::{new_for_encoding, EncodedChunk, Encoding, SamplePair, ValueType};
use mimir_storage::series::{Labels, Series, SeriesIterator};
use mimir_tsdb::chunkenc::{self, CounterResetHeader, FloatHistogram, Histogram};
use tokio::sync::{watch, Mutex};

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

fn store_input_slots(store_chunk_sets: &[Vec<AggrChunk>]) -> Vec<Option<Vec<AggrChunk>>> {
    let runs = (WARMUP + MEASURE) * OPS;
    let mut slots = Vec::with_capacity(runs * store_chunk_sets.len());
    for _ in 0..runs {
        slots.extend(store_chunk_sets.iter().cloned().map(Some));
    }
    slots
}

fn packed_store_chunks(chunks: &[AggrChunk]) -> Vec<AggrChunk> {
    let mut frame = Vec::new();
    let mut ranges = Vec::with_capacity(chunks.len());
    for c in chunks {
        let start = frame.len();
        frame.extend_from_slice(&c.raw.data);
        ranges.push(start..frame.len());
    }
    let backing = Bytes::from(frame);
    chunks
        .iter()
        .zip(ranges)
        .map(|(c, range)| AggrChunk {
            min_time: c.min_time,
            max_time: c.max_time,
            raw: StoreChunk {
                r#type: c.raw.r#type,
                data: backing.slice(range),
            },
        })
        .collect()
}

fn measure_setup<S, B, F>(name: &str, total_chunks: usize, mut setup: B, mut run: F) -> Duration
where
    B: FnMut() -> S,
    F: FnMut(S),
{
    for _ in 0..WARMUP {
        let s = setup();
        run(s);
    }
    let mut best = Duration::MAX;
    for _ in 0..MEASURE {
        let s = setup();
        let start = Instant::now();
        run(s);
        let elapsed = start.elapsed();
        if elapsed < best {
            best = elapsed;
        }
    }
    println!(
        "bench={name} ops={OPS} best_ns={} ns_per_chunk={:.2}",
        best.as_nanos(),
        best.as_nanos() as f64 / total_chunks as f64
    );
    best
}

struct MockQueryStreamClient {
    batches: VecDeque<Vec<QueryStreamSeriesChunks>>,
}

#[tonic::async_trait]
impl QueryStreamClient for MockQueryStreamClient {
    async fn recv(&mut self) -> Result<Option<QueryStreamResponse>, IngesterStreamError> {
        let Some(batch) = self.batches.pop_front() else {
            return Ok(None);
        };
        Ok(Some(QueryStreamResponse {
            streaming_series_chunks: batch,
            ..Default::default()
        }))
    }

    fn close_send(&mut self) {}
}

fn make_hist_120(sample: usize, prev_counts: &mut [i64; 16]) -> Histogram {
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
        counter_reset_hint: chunkenc::CounterResetHint::UnknownCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: (sample as u64 + 1) * 2,
        count: prev_counts.iter().sum::<i64>() as u64 + (sample as u64 + 1) * 2,
        sum: (sample as f64 + 1.0) * 12.5,
        positive_spans: vec![
            chunkenc::HistogramSpan {
                offset: 0,
                length: 8,
            },
            chunkenc::HistogramSpan {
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

fn nonoverlap_hist_8chunks() -> Vec<ChunkSlice> {
    const SAMPLES_PER_CHUNK: usize = 120;
    const INTERVAL_MS: i64 = 10_000;
    const BASE_T: i64 = 1_700_000_000_000;
    (0..CHUNKS_PER_SERIES)
        .map(|chunk_idx| {
            let mut data =
                new_for_encoding(Encoding::PrometheusHistogramChunk).expect("histogram chunk");
            let first = chunk_idx * SAMPLES_PER_CHUNK;
            let mut counts = [0i64; 16];
            for sample in first..first + SAMPLES_PER_CHUNK {
                let t = BASE_T + sample as i64 * INTERVAL_MS;
                let overflow = data
                    .add_histogram(t, &make_hist_120(sample, &mut counts))
                    .expect("append histogram");
                assert!(overflow.is_none());
            }
            let from = BASE_T + first as i64 * INTERVAL_MS;
            let through = BASE_T + (first + SAMPLES_PER_CHUNK - 1) as i64 * INTERVAL_MS;
            ChunkSlice::new(from, through, data)
        })
        .collect()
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

    {
        let packed = packed_store_chunks(&chunks);
        let packed_sets: Vec<Vec<AggrChunk>> = (0..SERIES).map(|_| packed.clone()).collect();
        let mut slots = store_input_slots(&packed_sets);
        let mut next = 0usize;
        let row_name = format!("sg_ctor_and_scan_{kind}");
        measure(&row_name, || {
            for _ in 0..OPS {
                let mut total = 0usize;
                for lbls in &store_labels {
                    let chunks = black_box(slots[next].take().expect("prebuilt store input"));
                    next += 1;
                    let mut iter = new_block_querier_series_iterator(None, lbls.clone(), chunks);
                    total += black_box(scan(iter.as_mut()));
                }
                black_box(total);
            }
        });
    }

    {
        const RF3_OPS: usize = 10;
        let packed_wire = wire_chunks(&packed_store_chunks(&chunks));
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime");
        let _rt_guard = rt.enter();
        measure_setup(
            "ingester_rf3_dedup_and_scan",
            RF3_OPS * SERIES * CHUNKS_PER_SERIES,
            || {
                let (_cancel_tx, cancel_rx) = watch::channel(false);
                let context = Arc::new(StreamingChunkSeriesContext {
                    query_metrics: Arc::new(QueryMetrics::new(None)),
                    query_stats: Arc::new(SafeStats::default()),
                });
                let total_series = RF3_OPS * SERIES;
                let mut readers = Vec::with_capacity(3);
                for _replica in 0..3 {
                    let mut batches = VecDeque::with_capacity(RF3_OPS);
                    for op in 0..RF3_OPS {
                        let mut batch = Vec::with_capacity(SERIES);
                        for s in 0..SERIES {
                            batch.push(QueryStreamSeriesChunks {
                                series_index: (op * SERIES + s) as u64,
                                chunks: packed_wire.clone(),
                            });
                        }
                        batches.push_back(batch);
                    }
                    let client = Box::new(MockQueryStreamClient { batches });
                    let mut reader = SeriesChunksStreamReader::new(
                        cancel_rx.clone(),
                        client,
                        "ingester",
                        total_series,
                        Arc::new(QueryLimiter::new(0, 0, 0, 0)),
                        Arc::new(MemoryConsumptionTracker::unlimited()),
                        Arc::new(|| {}),
                    );
                    reader.start_buffering();
                    readers.push(Arc::new(Mutex::new(reader)));
                }
                rt.block_on(tokio::task::yield_now());
                let mut all_series = Vec::with_capacity(total_series);
                for idx in 0..total_series {
                    let lbls = store_labels[idx % SERIES].clone();
                    let sources = readers
                        .iter()
                        .map(|r| StreamingSeriesSource {
                            series_index: idx as u64,
                            stream_reader: Arc::clone(r),
                        })
                        .collect();
                    all_series.push(StreamingChunkSeries::new(
                        lbls,
                        sources,
                        Arc::clone(&context),
                    ));
                }
                (all_series, readers)
            },
            |(all_series, readers)| {
                let mut total = 0usize;
                for s in &all_series {
                    let mut iter = s.iterator();
                    total += black_box(scan(iter.as_mut()));
                }
                black_box(total);
                drop(all_series);
                drop(readers);
            },
        );
    }

    {
        const HIST_SERIES: usize = 500;
        let hist_chunks = nonoverlap_hist_8chunks();
        let hist_sets: Vec<Vec<ChunkSlice>> =
            (0..HIST_SERIES).map(|_| hist_chunks.clone()).collect();
        measure_setup(
            "non_overlapping_hist_scan",
            HIST_SERIES * CHUNKS_PER_SERIES,
            || hist_sets.clone(),
            |sets| {
                let mut total = 0usize;
                let mut h = chunkenc::FloatHistogram::default();
                for set in sets {
                    let mut it = BatchIterator::from_chunks(Labels::default(), set);
                    while it.next() != ValueType::None {
                        it.at_tsdb_float_histogram_into(&mut h);
                        black_box(&h);
                        total += 1;
                    }
                    assert!(it.err().is_none());
                }
                black_box(total);
            },
        );
    }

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
