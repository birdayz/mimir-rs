//! Release microbenchmark for the multi-source lazy chunk-stream hot path.
//!
//! Builds a 50,000-series Head plus two compacted ULID blocks (the same shape as a 15-minute
//! ingester query spanning Head + two blocks), then times
//! `stream_prepared_chunks_lazy_raw_with_shard_observed` and the owned lazy stream.
//!
//! Run on the VM with:
//!   CARGO_TARGET_DIR=/workspace/mimir-rs/target cargo bench -p mimir-tsdb --bench lazy_stream_hotpath

use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use mimir_tsdb::db::{Tsdb, TsdbOptions};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use mimir_tsdb::querier::{LazyRawStreamEvent, LazyStreamEvent, TsdbChunkQuerier};

const SERIES: usize = 50_000;
const BLOCK_SPAN: i64 = 21_600_000; // 6h, like a compacted ingester block.
const HEAD_BASE: i64 = 2 * BLOCK_SPAN;

fn labels_for(i: usize) -> Vec<(&'static str, String)> {
    vec![
        ("__name__", "bench_metric".to_string()),
        ("cluster", "prod-us-east-1".to_string()),
        (
            "instance",
            format!("10.42.{}.{}:8080", (i >> 8) & 0xff, i & 0xff),
        ),
        ("job", "api".to_string()),
        ("namespace", format!("ns-{}", i % 10)),
        ("pod", format!("pod-{i:05}")),
    ]
}

fn append_series(db: &Tsdb, base: i64, value_base: f64) {
    let mut app = db.appender_with_capacity(SERIES);
    for i in 0..SERIES {
        let owned = labels_for(i);
        let pairs: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
        for step in 0..4i64 {
            app.append_float(
                None,
                &pairs,
                base + step * 1_000,
                value_base + i as f64 + step as f64,
            )
            .expect("append");
        }
    }
    app.commit().expect("commit");
}

fn build_dataset(dir: &Path) -> Tsdb {
    let db = Tsdb::open(dir, TsdbOptions::default()).expect("open tsdb");
    for block_idx in 0..2i64 {
        let base = block_idx * BLOCK_SPAN;
        append_series(&db, base, (block_idx * 1_000_000) as f64);
        db.compact_head_range(base, base + BLOCK_SPAN)
            .expect("compact");
    }
    assert_eq!(db.blocks().len(), 2);
    append_series(&db, HEAD_BASE, 2_000_000.0);
    db
}

#[derive(Clone, Copy, Debug, Default)]
struct QueryOutput {
    series: usize,
    chunks: usize,
    payload_bytes: usize,
    checksum: u64,
}

fn run_raw_query(
    cq: &TsdbChunkQuerier<'_>,
    matchers: &[LabelMatcher],
    _unordered: bool,
) -> QueryOutput {
    let prepared = cq.prepare_select(matchers).expect("prepare");
    let mut out = QueryOutput::default();
    cq.stream_prepared_chunks_lazy_raw_with_shard_observed(
        prepared,
        matchers,
        true,
        None,
        None,
        |_| {},
        |ev| {
            match ev {
                LazyRawStreamEvent::Series(labels, count) => {
                    out.series += 1;
                    out.payload_bytes += labels.as_bytes().len();
                    out.checksum = out.checksum.wrapping_add(count as u64);
                }
                LazyRawStreamEvent::SeriesEnd => {}
                LazyRawStreamEvent::SeriesChunks(_, chks) => {
                    out.chunks += chks.len();
                    for c in chks {
                        out.payload_bytes += c.data.len();
                        out.checksum = out
                            .checksum
                            .wrapping_add(c.min_time as u64 ^ c.max_time as u64);
                    }
                }
            }
            Ok(true)
        },
    )
    .expect("raw stream");
    black_box(out)
}

fn run_owned_query(
    cq: &TsdbChunkQuerier<'_>,
    matchers: &[LabelMatcher],
    _unordered: bool,
) -> QueryOutput {
    let prepared = cq.prepare_select(matchers).expect("prepare");
    let mut out = QueryOutput::default();
    cq.stream_prepared_chunks_lazy_with_shard(prepared, matchers, true, None, None, |ev| {
        match ev {
            LazyStreamEvent::Series(labels, count) => {
                out.series += 1;
                out.payload_bytes += labels.as_bytes().len();
                out.checksum = out.checksum.wrapping_add(count as u64);
            }
            LazyStreamEvent::SeriesEnd => {}
            LazyStreamEvent::SeriesChunks(_, chks) => {
                out.chunks += chks.len();
                for c in &chks {
                    out.payload_bytes += c.chunk.as_ref().map_or(0, |e| e.as_bytes().len());
                    out.checksum = out
                        .checksum
                        .wrapping_add(c.min_time as u64 ^ c.max_time as u64);
                }
            }
        }
        Ok(true)
    })
    .expect("owned stream");
    black_box(out)
}

fn main() {
    let dir = tempfile::tempdir().expect("tempdir");
    let build_start = Instant::now();
    let db = build_dataset(dir.path());
    eprintln!(
        "dataset: {} series, {} blocks, build {:.2}s",
        SERIES,
        db.blocks().len(),
        build_start.elapsed().as_secs_f64()
    );

    let matchers =
        [LabelMatcher::new(MatchType::Equal, "__name__", "bench_metric").expect("matcher")];
    let mint = 0;
    let maxt = HEAD_BASE + 10_000;

    for unordered in [false, true] {
        let cq = if unordered {
            db.unordered_chunk_querier(mint, maxt)
        } else {
            db.chunk_querier(mint, maxt)
        };

        // Warm up caches, then measure wall-clock time over repeated full queries.
        let mut expected = QueryOutput::default();
        for _ in 0..3 {
            expected = run_raw_query(&cq, &matchers, unordered);
        }
        let iters = 20usize;
        let start = Instant::now();
        for _ in 0..iters {
            black_box(run_raw_query(&cq, &matchers, unordered));
        }
        let elapsed = start.elapsed();
        let ms_per_query = elapsed.as_secs_f64() * 1000.0 / iters as f64;

        println!(
            "raw unordered={unordered}: {ms_per_query:.3} ms/query, payload bytes/query {} (series={} chunks={} checksum={})",
            expected.payload_bytes,
            expected.series,
            expected.chunks,
            expected.checksum,
        );

        let mut expected_owned = QueryOutput::default();
        for _ in 0..3 {
            expected_owned = run_owned_query(&cq, &matchers, unordered);
        }
        let start = Instant::now();
        for _ in 0..iters {
            black_box(run_owned_query(&cq, &matchers, unordered));
        }
        let elapsed = start.elapsed();
        let owned_ms = elapsed.as_secs_f64() * 1000.0 / iters as f64;
        println!(
            "owned unordered={unordered}: {owned_ms:.3} ms/query, payload bytes/query {} (series={} chunks={} checksum={})",
            expected_owned.payload_bytes,
            expected_owned.series,
            expected_owned.chunks,
            expected_owned.checksum,
        );
    }
}
