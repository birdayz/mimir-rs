//! W7E receive/decode benchmarks: whole-span UTF-8 validation and label spans.
//!
//! Self-contained and public-API-only so this file can be copied unchanged onto
//! the baseline checkout. Run with:
//!   cargo bench --locked --release -p mimir-proto --bench wave7e_label_utf8

use std::hint::black_box;
use std::time::{Duration, Instant};

use bytes::Bytes;
use mimir_proto::query_stream_dec::RawQueryStreamFrame;
use mimir_proto::query_stream_enc::QueryStreamBatchBuilder;
use mimir_proto::storepb_dec::{RawSeriesResponse, RawSeriesResult};
use mimir_proto::storepb_enc::SeriesBatchEncoder;

const WARMUP: usize = 2;
const MEASURE: usize = 7;
const OPS: usize = 100;
const SERIES: usize = 2_000;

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
        "bench={name} ops={OPS} best_ns={} ns_per_series={:.2}",
        best.as_nanos(),
        best.as_nanos() as f64 / (OPS * SERIES) as f64
    );
    best
}

fn label_pairs(i: usize, long: bool) -> Vec<(String, String)> {
    let mut pairs = Vec::with_capacity(10);
    let long_value = if long { "x".repeat(200) } else { String::new() };
    for label in 0..10 {
        let name = format!("label_{label:02}_{}", "n".repeat(3 + (label + i) % 8));
        let mut value = format!(
            "value_{label:02}_{i:05}_{}",
            "v".repeat(8 + (label * 3 + i) % 30)
        );
        if label == 3 {
            value.push('é');
        }
        if long && label == 7 {
            value.push_str(&long_value);
        }
        pairs.push((name, value));
    }
    pairs
}

fn build_store_series(long: bool) -> Bytes {
    let mut enc = SeriesBatchEncoder::with_capacity(SERIES * 512);
    enc.begin_series_batch();
    for i in 0..SERIES {
        let pairs = label_pairs(i, long);
        enc.push_series(
            pairs
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str())),
        );
    }
    enc.finish_series_batch(true)
}

fn build_query_stream(long: bool) -> Bytes {
    let mut builder = QueryStreamBatchBuilder::with_capacity(SERIES * 512);
    for i in 0..SERIES {
        let pairs = label_pairs(i, long);
        builder.push_series_pairs(
            pairs
                .iter()
                .map(|(name, value)| (name.as_bytes(), value.as_bytes())),
            1,
        );
    }
    builder.set_end_of_series_stream();
    builder.finish()
}

fn store_bench(name: &str, frame: &Bytes) {
    measure(name, || {
        for _ in 0..OPS {
            let response = RawSeriesResponse::decode(black_box(frame.clone())).unwrap();
            assert!(matches!(
                response.result(),
                Some(RawSeriesResult::StreamingSeries { .. })
            ));
            let mut pairs = Vec::new();
            let mut ranges = Vec::new();
            response
                .decode_all_series_pairs(&mut pairs, &mut ranges)
                .unwrap();
            black_box((response.series_len(), pairs.len()));
        }
    });
}

fn query_bench(name: &str, frame: &Bytes) {
    measure(name, || {
        for _ in 0..OPS {
            let response = RawQueryStreamFrame::decode(black_box(frame.clone())).unwrap();
            let mut pairs = Vec::new();
            let mut ranges = Vec::new();
            response
                .decode_all_series_pairs(&mut pairs, &mut ranges)
                .unwrap();
            black_box((response.parsed().streaming_series.len(), pairs.len()));
        }
    });
}

fn main() {
    store_bench("store_series_decode_pairs_2k", &build_store_series(false));
    store_bench(
        "store_series_decode_pairs_2k_long",
        &build_store_series(true),
    );
    query_bench("query_stream_decode_pairs_2k", &build_query_stream(false));
    query_bench(
        "query_stream_decode_pairs_2k_long",
        &build_query_stream(true),
    );
}
