//! Release-only ingester QueryStream encoding and Snappy framing hot path.
//!
//! Run on the VM with:
//!   CARGO_TARGET_DIR=/workspace/mimir-rs/target cargo bench --locked --release --bench ingester_read_hotpath

use std::hint::black_box;
use std::time::Instant;

use bytes::BytesMut;
use mimir_ingester::query::tsdb_encoding_to_wire;
use mimir_proto::query_stream_enc::{QueryStreamBatchBuilder, RawChunk};
use mimir_proto::snappy::compress_framed_into_bytes_mut;
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair};

const SERIES: usize = 10_000;
const CHUNKS: usize = 20_000;
const LABELS: usize = 10;
const WIRE_BYTES: usize = 2 * 1024 * 1024;

fn labels_for(i: usize) -> Vec<(String, String)> {
    let instance = format!("10.42.{}.{}:9100", (i >> 8) & 0xff, i & 0xff);
    let pod = format!("api-{i:05}-7d9f8c6b5-x2k4p");
    let node = format!("ip-10-42-{}-{}.ec2.internal", (i >> 8) & 0xff, i & 0xff);
    vec![
        ("__name__".to_string(), "http_requests_total".to_string()),
        ("cluster".to_string(), "prod-us-east-1".to_string()),
        ("container".to_string(), "api".to_string()),
        ("instance".to_string(), instance),
        (
            "job".to_string(),
            if i.is_multiple_of(2) {
                "api"
            } else {
                "gateway"
            }
            .to_string(),
        ),
        (
            "namespace".to_string(),
            ["checkout", "search", "identity", "billing"][i % 4].to_string(),
        ),
        ("node".to_string(), node),
        ("pod".to_string(), pod),
        (
            "region".to_string(),
            ["us-east-1", "us-east-2", "us-west-2"][i % 3].to_string(),
        ),
        (
            "version".to_string(),
            ["v1.8.2", "v1.8.3", "v1.9.0"][i % 3].to_string(),
        ),
    ]
    .into_iter()
    .take(LABELS)
    .collect()
}

fn xor_chunk(series_idx: usize, chunk_idx: usize) -> Vec<u8> {
    let mut chunk = new_for_encoding(Encoding::PrometheusXorChunk).expect("xor chunk");
    let base = 1_700_000_000_000 + chunk_idx as i64 * 120 * 15_000;
    let mut value = 1_000.0 + series_idx as f64 * 17.0;
    for sample in 0..120 {
        value += 1.5 + (sample % 11) as f64;
        chunk
            .add(SamplePair {
                timestamp: base + sample * 15_000,
                value,
            })
            .expect("append sample");
    }
    chunk.as_bytes().to_vec()
}

fn make_wire_payload() -> Vec<u8> {
    let mut builder = QueryStreamBatchBuilder::with_capacity(WIRE_BYTES + WIRE_BYTES / 8);
    let chunk = xor_chunk(0, 0);
    let mut series_idx = 0usize;
    while builder.len() + 4096 < WIRE_BYTES {
        let labels = labels_for(series_idx);
        let refs: Vec<(&[u8], &[u8])> = labels
            .iter()
            .map(|(name, value)| (name.as_bytes(), value.as_bytes()))
            .collect();
        builder.push_series_pairs(refs, 2);
        let raw = [RawChunk {
            encoding: tsdb_encoding_to_wire(mimir_tsdb::chunkenc::Encoding::Xor),
            min_timestamp_ms: 1_700_000_000_000,
            max_timestamp_ms: 1_700_000_000_000 + 119 * 15_000,
            data: &chunk,
        }];
        builder.push_series_chunks(series_idx as u64, &raw);
        series_idx += 1;
    }
    builder.set_end_of_series_stream();
    let mut payload = builder.finish().to_vec();
    payload.resize(WIRE_BYTES, 0x5a);
    payload
}

fn compress_into(input: &[u8], out: &mut BytesMut) -> usize {
    out.clear();
    compress_framed_into_bytes_mut(input, out).expect("snappy frame");
    out.len()
}

fn measure(name: &str, items: usize, mut one: impl FnMut() -> usize) {
    for _ in 0..2 {
        black_box(one());
    }
    let mut runs = [0.0f64; 7];
    let mut checksum = 0usize;
    for run in &mut runs {
        let start = Instant::now();
        checksum = black_box(one());
        *run = start.elapsed().as_secs_f64() * 1000.0;
    }
    runs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median_ms = runs[runs.len() / 2];
    let ns_per_item = median_ms * 1e6 / items as f64;
    let throughput = items as f64 / (median_ms / 1000.0);
    println!(
        "BENCH {name} median_ms={median_ms:.6} ns_per_item={ns_per_item:.3} throughput={throughput:.3} checksum={checksum}"
    );
}

fn main() {
    let payload = make_wire_payload();
    assert_eq!(payload.len(), WIRE_BYTES);
    let mut compressed = BytesMut::with_capacity(mimir_proto::snappy::max_framed_compress_reserve(
        payload.len(),
    ));
    measure("ingester_snappy_frame_compress_2mb", payload.len(), || {
        compress_into(black_box(&payload), &mut compressed)
    });

    let chunks: Vec<Vec<u8>> = (0..CHUNKS).map(|i| xor_chunk(i % SERIES, i)).collect();
    let mut builder = QueryStreamBatchBuilder::with_capacity(WIRE_BYTES * 12);
    let mut out = BytesMut::new();
    measure("ingester_qs_encode_and_snappy_10k", SERIES + CHUNKS, || {
        let mut checksum = 0usize;
        for series_idx in 0..SERIES {
            let labels = labels_for(series_idx);
            let refs: Vec<(&[u8], &[u8])> = labels
                .iter()
                .map(|(name, value)| (name.as_bytes(), value.as_bytes()))
                .collect();
            builder.push_series_pairs(refs, 2);
            let first = series_idx * 2;
            let raw = [
                RawChunk {
                    encoding: tsdb_encoding_to_wire(mimir_tsdb::chunkenc::Encoding::Xor),
                    min_timestamp_ms: 1_700_000_000_000,
                    max_timestamp_ms: 1_700_000_000_000 + 119 * 15_000,
                    data: &chunks[first],
                },
                RawChunk {
                    encoding: tsdb_encoding_to_wire(mimir_tsdb::chunkenc::Encoding::Xor),
                    min_timestamp_ms: 1_700_000_000_000 + 120 * 15_000,
                    max_timestamp_ms: 1_700_000_000_000 + 239 * 15_000,
                    data: &chunks[first + 1],
                },
            ];
            builder.push_series_chunks(series_idx as u64, &raw);
        }
        builder.set_end_of_series_stream();
        let wire = builder.finish();
        checksum = checksum.wrapping_add(wire.len());
        checksum = checksum.wrapping_add(compress_into(&wire, &mut out));
        checksum
    });
}
