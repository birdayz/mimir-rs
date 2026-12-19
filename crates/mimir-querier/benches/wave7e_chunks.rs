//! W7E chunk construction microbenchmarks.
//!
//! Self-contained and public-API-only so this file can be copied unchanged onto
//! the baseline checkout. Run with:
//!   cargo bench --locked --release -p mimir-querier --bench wave7e_chunks

use std::hint::black_box;
use std::time::{Duration, Instant};

use bytes::Bytes;
use mimir_proto::ingesterpb::Chunk;
use mimir_proto::storepb::{AggrChunk, Chunk as StoreChunk};
use mimir_querier::block::new_block_querier_series_iterator_from_aggr_chunks;
use mimir_querier::distributor_queryable::chunks_from_wire;
use mimir_storage::chunk::Encoding;
use mimir_storage::series::Labels;
use mimir_tsdb::chunkenc::XorChunk;

const WARMUP: usize = 2;
const MEASURE: usize = 7;
const OPS: usize = 50;
const SERIES: usize = 2_000;
const CHUNKS_PER_SERIES: usize = 8;
const SAMPLES_PER_CHUNK: usize = 12;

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

fn store_chunks() -> Vec<AggrChunk> {
    let mut out = Vec::with_capacity(CHUNKS_PER_SERIES);
    for chunk_idx in 0..CHUNKS_PER_SERIES {
        let mut xor = XorChunk::new();
        {
            let mut app = xor.appender().expect("xor appender");
            for sample in 0..SAMPLES_PER_CHUNK {
                let t =
                    1_700_000_000_000 + (chunk_idx * SAMPLES_PER_CHUNK + sample) as i64 * 15_000;
                app.append(0, t, 1.0 + sample as f64).expect("append");
            }
        }
        let from = 1_700_000_000_000 + chunk_idx as i64 * 180_000;
        out.push(AggrChunk {
            min_time: from,
            max_time: from + (SAMPLES_PER_CHUNK as i64 - 1) * 15_000,
            raw: StoreChunk {
                r#type: Encoding::PrometheusXorChunk as i32,
                data: Bytes::copy_from_slice(xor.as_bytes()),
            },
        });
    }
    out
}

fn wire_chunks(chunks: &[AggrChunk]) -> Vec<Chunk> {
    chunks
        .iter()
        .map(|chunk| Chunk {
            start_timestamp_ms: chunk.min_time,
            end_timestamp_ms: chunk.max_time,
            encoding: chunk.raw.r#type,
            data: chunk.raw.data.clone(),
        })
        .collect()
}

fn main() {
    let chunks = store_chunks();
    let store_chunks: Vec<Vec<AggrChunk>> = (0..SERIES).map(|_| chunks.clone()).collect();
    let wire_chunks: Vec<Vec<Chunk>> = store_chunks.iter().map(|c| wire_chunks(c)).collect();
    let store_labels: Vec<Labels> = (0..SERIES).map(labels).collect();
    let wire_labels = store_labels.clone();

    measure("sg_adapt_chunks_2k_x8", || {
        for _ in 0..OPS {
            let mut total = 0usize;
            for (lbls, chunks) in store_labels.iter().zip(&store_chunks) {
                let mut iter = new_block_querier_series_iterator_from_aggr_chunks(
                    black_box(lbls.clone()),
                    black_box(chunks),
                );
                total += black_box(iter.next()) as usize;
            }
            black_box(total);
        }
    });

    measure("ingester_chunks_from_wire_2k_x8", || {
        for _ in 0..OPS {
            let mut total = 0usize;
            for (lbls, chunks) in wire_labels.iter().zip(&wire_chunks) {
                let decoded =
                    chunks_from_wire(black_box(lbls), black_box(chunks.as_slice())).unwrap();
                total += decoded.len();
            }
            black_box(total);
        }
    });
}
