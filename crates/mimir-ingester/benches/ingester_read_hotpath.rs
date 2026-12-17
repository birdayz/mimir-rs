//! Release-only ingester QueryStream encoding and Snappy framing hot paths.
//!
//! Upstream Go references (the harness itself is Rust-specific and has no Go counterpart):
//! - `pkg/ingester/client/streaming.go` for QueryStream label/chunk streaming.
//! - `pkg/ingester/ingester_query.go` for the ingester query response flow.
//!
//! Run on the VM with:
//!   CARGO_TARGET_DIR=/workspace/mimir-rs/target cargo bench --locked --release --bench ingester_read_hotpath

use std::hint::black_box;
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use mimir_ingester::query::{
    tsdb_encoding_to_wire, QUERY_STREAM_BATCH_MESSAGE_SIZE, QUERY_STREAM_BATCH_SIZE,
};
use mimir_proto::query_stream_dec::{RawQueryChunk, RawQueryStreamFrame};
use mimir_proto::query_stream_enc::{
    series_chunks_payload_len_iter, varint_len, QueryStreamBatchBuilder, RawChunk,
};
use mimir_proto::snappy::{
    compress_framed_into_bytes_mut, decompress_framed, max_framed_compress_reserve,
};
use mimir_tsdb::chunkenc::{Encoding, XorChunk};
use mimir_tsdb::labels::Labels;

const SERIES: usize = 10_000;
const CHUNKS_PER_SERIES: usize = 2;
const CHUNKS: usize = SERIES * CHUNKS_PER_SERIES;
const LABELS: usize = 10;
const STREAMING_CHUNKS_BATCH_SIZE: usize = 128;
const SNAPPY_FIXTURE_MIN_BYTES: usize = 2 * 1024 * 1024;
const SAMPLES_PER_CHUNK: i64 = 120;
const SAMPLE_INTERVAL_MS: i64 = 15_000;
const BASE_TIMESTAMP_MS: i64 = 1_700_000_000_000;

struct PreparedChunk {
    data: Vec<u8>,
    encoding: i32,
    min_time_ms: i64,
    max_time_ms: i64,
}

struct PreparedSeries {
    labels: Labels,
    chunks: [PreparedChunk; CHUNKS_PER_SERIES],
}

struct RunOutput {
    checksum: usize,
    responses: Vec<Bytes>,
}

fn labels_for(i: usize) -> Labels {
    let instance = format!("10.42.{}.{}:9100", (i >> 8) & 0xff, i & 0xff);
    let pod = format!("api-{i:05}-7d9f8c6b5-x2k4p");
    let node = format!("ip-10-42-{}-{}.ec2.internal", (i >> 8) & 0xff, i & 0xff);
    let mut pairs = vec![
        ("__name__", "http_requests_total".to_string()),
        ("cluster", "prod-us-east-1".to_string()),
        ("container", "api".to_string()),
        ("instance", instance),
        (
            "job",
            if i.is_multiple_of(2) {
                "api"
            } else {
                "gateway"
            }
            .to_string(),
        ),
        (
            "namespace",
            ["checkout", "search", "identity", "billing"][i % 4].to_string(),
        ),
        ("node", node),
        ("pod", pod),
        (
            "region",
            ["us-east-1", "us-east-2", "us-west-2"][i % 3].to_string(),
        ),
        ("version", ["v1.8.2", "v1.8.3", "v1.9.0"][i % 3].to_string()),
    ];
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    debug_assert_eq!(pairs.len(), LABELS);
    Labels::from_pairs(pairs.iter().map(|(name, value)| (*name, value.as_str())))
}

/// Each series occupies its own consecutive time range, and each per-series
/// chunk index maps to exactly one encoded sample interval.
fn chunk_bounds(series_idx: usize, chunk_idx: usize) -> (i64, i64) {
    let chunk_ordinal = series_idx * CHUNKS_PER_SERIES + chunk_idx;
    let min_time_ms =
        BASE_TIMESTAMP_MS + chunk_ordinal as i64 * SAMPLES_PER_CHUNK * SAMPLE_INTERVAL_MS;
    let max_time_ms = min_time_ms + (SAMPLES_PER_CHUNK - 1) * SAMPLE_INTERVAL_MS;
    (min_time_ms, max_time_ms)
}

/// Builds one TSDB XOR chunk with a single appender. Re-opening the appender
/// per sample would re-decode the whole prefix on every append.
fn make_xor_chunk(series_idx: usize, chunk_idx: usize) -> PreparedChunk {
    let (min_time_ms, max_time_ms) = chunk_bounds(series_idx, chunk_idx);
    let mut chunk = XorChunk::new();
    let mut value = 1_000.0 + series_idx as f64 * 17.0;
    {
        let mut appender = chunk.appender().expect("new XOR chunk appender");
        for sample in 0..SAMPLES_PER_CHUNK {
            value += 1.5 + (sample % 11) as f64;
            appender
                .append(0, min_time_ms + sample * SAMPLE_INTERVAL_MS, value)
                .expect("append XOR sample");
        }
    }
    PreparedChunk {
        data: chunk.into_bytes(),
        encoding: tsdb_encoding_to_wire(Encoding::Xor),
        min_time_ms,
        max_time_ms,
    }
}

fn prepare_series() -> Vec<PreparedSeries> {
    (0..SERIES)
        .map(|series_idx| PreparedSeries {
            labels: labels_for(series_idx),
            chunks: std::array::from_fn(|chunk_idx| make_xor_chunk(series_idx, chunk_idx)),
        })
        .collect()
}

fn raw_chunks(series: &PreparedSeries) -> [RawChunk<'_>; CHUNKS_PER_SERIES] {
    std::array::from_fn(|chunk_idx| {
        let chunk = &series.chunks[chunk_idx];
        RawChunk {
            encoding: chunk.encoding,
            min_timestamp_ms: chunk.min_time_ms,
            max_timestamp_ms: chunk.max_time_ms,
            data: &chunk.data,
        }
    })
}

fn compress_into(input: &[u8], out: &mut BytesMut) -> usize {
    out.clear();
    compress_framed_into_bytes_mut(input, out).expect("snappy frame");
    out.len()
}

fn emit_response(
    wire: Bytes,
    compressed: &mut BytesMut,
    responses: &mut Vec<Bytes>,
    collect: bool,
    checksum: &mut usize,
) {
    *checksum = checksum.wrapping_add(wire.len());
    *checksum = checksum.wrapping_add(compress_into(&wire, compressed));
    black_box(compressed.as_ref());
    if collect {
        responses.push(Bytes::copy_from_slice(compressed));
    }
}

/// Mirrors the production lazy QueryStream path in query.rs:
/// label batches (128 series + end marker) are finished and compressed before
/// chunk batches, which flush at the streaming chunk batch size or 1 MiB.
fn encode_and_compress(
    prepared: &[PreparedSeries],
    builder: &mut QueryStreamBatchBuilder,
    compressed: &mut BytesMut,
    collect: bool,
) -> RunOutput {
    debug_assert!(builder.is_empty());
    let mut responses = Vec::new();
    let mut checksum = 0usize;

    let mut label_count = 0usize;
    let mut label_started = false;
    for series in prepared {
        if !label_started {
            builder.reserve(QUERY_STREAM_BATCH_SIZE * 384);
            label_started = true;
        }
        builder
            .push_series_stringlabels(series.labels.as_bytes(), CHUNKS_PER_SERIES as i64)
            .expect("encode stringlabels series");
        label_count += 1;
        if label_count == QUERY_STREAM_BATCH_SIZE {
            emit_response(
                builder.finish(),
                compressed,
                &mut responses,
                collect,
                &mut checksum,
            );
            label_count = 0;
            label_started = false;
        }
    }
    builder.set_end_of_series_stream();
    emit_response(
        builder.finish(),
        compressed,
        &mut responses,
        collect,
        &mut checksum,
    );

    let mut chunk_payload_bytes = 0usize;
    let mut chunk_series = 0usize;
    for (series_idx, series) in prepared.iter().enumerate() {
        let raw = raw_chunks(series);
        let size = series_chunks_payload_len_iter(series_idx as u64, raw.iter().copied());
        let entry_len = 1 + varint_len(size as u64) + size;
        let full = (chunk_payload_bytes > 0
            && chunk_payload_bytes + size > QUERY_STREAM_BATCH_MESSAGE_SIZE)
            || chunk_series >= STREAMING_CHUNKS_BATCH_SIZE;
        let previous = if full {
            chunk_payload_bytes = 0;
            chunk_series = 0;
            Some(builder.finish())
        } else {
            None
        };
        if chunk_series == 0 {
            let batch_budget = entry_len
                .saturating_add(16)
                .saturating_mul(STREAMING_CHUNKS_BATCH_SIZE)
                .min(
                    QUERY_STREAM_BATCH_MESSAGE_SIZE
                        .saturating_add(QUERY_STREAM_BATCH_MESSAGE_SIZE / 64)
                        .saturating_add(entry_len),
                );
            builder.reserve(batch_budget.max(entry_len));
        } else {
            builder.reserve(entry_len);
        }
        builder.push_series_chunks_iter_with_len(series_idx as u64, size, raw.iter().copied());
        chunk_payload_bytes += size;
        chunk_series += 1;
        if let Some(wire) = previous {
            emit_response(wire, compressed, &mut responses, collect, &mut checksum);
        }
    }
    if chunk_payload_bytes != 0 {
        emit_response(
            builder.finish(),
            compressed,
            &mut responses,
            collect,
            &mut checksum,
        );
    }

    debug_assert!(builder.is_empty());
    RunOutput {
        checksum,
        responses,
    }
}

fn validate_xor_chunk(
    actual: &RawQueryChunk,
    expected: &PreparedChunk,
    series_idx: usize,
    chunk_idx: usize,
    context: &str,
) {
    assert_eq!(actual.encoding, expected.encoding, "{context}: encoding");
    assert_eq!(
        actual.start_timestamp_ms, expected.min_time_ms,
        "{context}: advertised min timestamp"
    );
    assert_eq!(
        actual.end_timestamp_ms, expected.max_time_ms,
        "{context}: advertised max timestamp"
    );
    assert_eq!(
        actual.data.as_ref(),
        expected.data.as_slice(),
        "{context}: encoded bytes"
    );

    let (fixture_min_time_ms, _) = chunk_bounds(series_idx, chunk_idx);
    let chunk = XorChunk::from_bytes(actual.data.to_vec());
    let mut iter = chunk.iter();
    let mut expected_value = 1_000.0 + series_idx as f64 * 17.0;
    let mut count = 0usize;
    let mut min_time = i64::MAX;
    let mut max_time = i64::MIN;
    while let Some((timestamp, value)) = iter.next_sample().expect("decode XOR sample") {
        let sample = count as i64;
        expected_value += 1.5 + (sample % 11) as f64;
        assert_eq!(
            timestamp,
            fixture_min_time_ms + sample * SAMPLE_INTERVAL_MS,
            "{context}: sample {count} timestamp"
        );
        assert_eq!(
            value.to_bits(),
            expected_value.to_bits(),
            "{context}: sample {count} value"
        );
        min_time = min_time.min(timestamp);
        max_time = max_time.max(timestamp);
        count += 1;
    }
    assert_eq!(count, SAMPLES_PER_CHUNK as usize, "{context}: sample count");
    assert_eq!(min_time, actual.start_timestamp_ms, "{context}: actual min");
    assert_eq!(max_time, actual.end_timestamp_ms, "{context}: actual max");
}

fn validate_frame_labels(frame: &RawQueryStreamFrame, prepared: &[PreparedSeries], context: &str) {
    let mut pairs = Vec::new();
    let mut ranges = Vec::new();
    frame
        .decode_all_series_pairs(&mut pairs, &mut ranges)
        .expect("decode query stream labels");
    assert_eq!(ranges.len(), prepared.len(), "{context}: series count");
    for (series_idx, (range, series)) in ranges.iter().zip(prepared).enumerate() {
        let expected: Vec<(&str, &str)> = series.labels.iter().collect();
        assert_eq!(
            &pairs[range.clone()],
            expected.as_slice(),
            "{context}: series {series_idx} labels"
        );
    }
}

/// Untimed validation: Snappy-decompress and protobuf-decode every response,
/// then check the full two-phase stream, counts, chunk metadata and samples.
fn validate_encoded_stream(responses: &[Bytes], prepared: &[PreparedSeries]) {
    let mut label_series_seen = 0usize;
    let mut chunk_series_seen = 0usize;
    let mut chunks_seen = 0usize;
    let mut label_responses = 0usize;
    let mut chunk_responses = 0usize;
    let mut in_chunks = false;

    for (response_idx, compressed) in responses.iter().enumerate() {
        let wire = decompress_framed(compressed).expect("decompress QueryStream response");
        let frame =
            RawQueryStreamFrame::decode(Bytes::from(wire)).expect("decode QueryStream response");
        let parsed = frame.parsed();
        let context = format!("response {response_idx}");

        if !in_chunks {
            label_responses += 1;
            assert!(
                parsed.streaming_series_chunks.is_empty(),
                "{context}: label response contains chunks"
            );
            assert!(
                parsed.streaming_series.len() <= QUERY_STREAM_BATCH_SIZE,
                "{context}: label batch too large"
            );
            let end = label_series_seen + parsed.streaming_series.len();
            assert!(end <= prepared.len(), "{context}: too many label series");
            validate_frame_labels(&frame, &prepared[label_series_seen..end], &context);
            for series in &parsed.streaming_series {
                assert_eq!(
                    series.chunk_count, CHUNKS_PER_SERIES as i64,
                    "{context}: advertised chunk count"
                );
            }
            label_series_seen = end;
            if parsed.is_end_of_series_stream {
                in_chunks = true;
            }
        } else {
            chunk_responses += 1;
            assert!(
                parsed.streaming_series.is_empty(),
                "{context}: chunk response contains labels"
            );
            assert!(
                !parsed.is_end_of_series_stream,
                "{context}: repeated end-of-series marker"
            );
            assert!(
                parsed.streaming_series_chunks.len() <= STREAMING_CHUNKS_BATCH_SIZE,
                "{context}: chunk batch too large"
            );
            for entry in &parsed.streaming_series_chunks {
                let series_idx = usize::try_from(entry.series_index).expect("series index");
                assert_eq!(
                    series_idx, chunk_series_seen,
                    "{context}: unexpected chunk series index"
                );
                assert_eq!(
                    entry.chunks.len(),
                    CHUNKS_PER_SERIES,
                    "{context}: series {series_idx} chunk count"
                );
                for (chunk_idx, chunk) in entry.chunks.iter().enumerate() {
                    validate_xor_chunk(
                        chunk,
                        &prepared[series_idx].chunks[chunk_idx],
                        series_idx,
                        chunk_idx,
                        &format!("{context}: series {series_idx} chunk {chunk_idx}"),
                    );
                }
                chunks_seen += entry.chunks.len();
                chunk_series_seen += 1;
            }
        }
    }

    assert!(in_chunks, "missing end-of-series marker");
    assert_eq!(label_series_seen, SERIES, "label series count");
    assert_eq!(chunk_series_seen, SERIES, "chunk series count");
    assert_eq!(chunks_seen, CHUNKS, "chunk count");
    assert_eq!(
        label_responses,
        SERIES.div_ceil(QUERY_STREAM_BATCH_SIZE),
        "label response count"
    );
    assert_eq!(
        chunk_responses,
        SERIES.div_ceil(STREAMING_CHUNKS_BATCH_SIZE),
        "chunk response count"
    );
}

fn build_snappy_fixture(prepared: &[PreparedSeries]) -> (Bytes, usize) {
    let mut builder = QueryStreamBatchBuilder::with_capacity(
        SNAPPY_FIXTURE_MIN_BYTES + SNAPPY_FIXTURE_MIN_BYTES / 8,
    );
    let mut series_count = 0usize;
    while builder.len() < SNAPPY_FIXTURE_MIN_BYTES {
        assert!(
            series_count < prepared.len(),
            "distinct prepared series exhausted before 2 MiB"
        );
        let series = &prepared[series_count];
        builder
            .push_series_stringlabels(series.labels.as_bytes(), CHUNKS_PER_SERIES as i64)
            .expect("encode fixture stringlabels");
        let raw = raw_chunks(series);
        let size = series_chunks_payload_len_iter(series_count as u64, raw.iter().copied());
        builder.push_series_chunks_iter_with_len(series_count as u64, size, raw.iter().copied());
        series_count += 1;
    }
    builder.set_end_of_series_stream();
    let payload = builder.finish();
    assert!(payload.len() >= SNAPPY_FIXTURE_MIN_BYTES);
    (payload, series_count)
}

/// Untimed validation for the Snappy fixture: decompress the exact timed
/// input, decode the protobuf, and check every distinct series/chunk.
fn validate_snappy_fixture(compressed: &[u8], expected_wire: &[u8], prepared: &[PreparedSeries]) {
    let wire = decompress_framed(compressed).expect("Snappy fixture round-trip");
    assert_eq!(wire, expected_wire, "Snappy fixture round-trip bytes");
    let frame = RawQueryStreamFrame::decode(Bytes::from(wire)).expect("decode Snappy fixture");
    let parsed = frame.parsed();
    assert!(parsed.is_end_of_series_stream, "fixture end marker");
    assert_eq!(
        parsed.streaming_series.len(),
        parsed.streaming_series_chunks.len(),
        "fixture label/chunk series counts"
    );
    let series_count = parsed.streaming_series.len();
    assert!(series_count > 0 && series_count <= prepared.len());
    validate_frame_labels(&frame, &prepared[..series_count], "fixture");

    let mut chunks_seen = 0usize;
    for (series_idx, entry) in parsed.streaming_series_chunks.iter().enumerate() {
        assert_eq!(
            entry.series_index, series_idx as u64,
            "fixture series index"
        );
        assert_eq!(
            entry.chunks.len(),
            CHUNKS_PER_SERIES,
            "fixture series {series_idx} chunk count"
        );
        for (chunk_idx, chunk) in entry.chunks.iter().enumerate() {
            validate_xor_chunk(
                chunk,
                &prepared[series_idx].chunks[chunk_idx],
                series_idx,
                chunk_idx,
                &format!("fixture series {series_idx} chunk {chunk_idx}"),
            );
        }
        chunks_seen += entry.chunks.len();
    }
    assert_eq!(
        chunks_seen,
        series_count * CHUNKS_PER_SERIES,
        "fixture chunk count"
    );
    println!(
        "FIXTURE ingester_snappy_frame_compress_2mb wire_bytes={} series={series_count} chunks={chunks_seen} compressed_bytes={}",
        expected_wire.len(),
        compressed.len()
    );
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
    let prepared = prepare_series();
    let mut builder = QueryStreamBatchBuilder::with_capacity(QUERY_STREAM_BATCH_SIZE * 384);
    let mut compressed = BytesMut::new();

    let validation = encode_and_compress(&prepared, &mut builder, &mut compressed, true);
    validate_encoded_stream(&validation.responses, &prepared);
    drop(validation);
    measure("ingester_qs_encode_and_snappy_10k", SERIES + CHUNKS, || {
        encode_and_compress(&prepared, &mut builder, &mut compressed, false).checksum
    });

    let (payload, _) = build_snappy_fixture(&prepared);
    let mut fixture_compressed =
        BytesMut::with_capacity(max_framed_compress_reserve(payload.len()));
    compress_into(&payload, &mut fixture_compressed);
    validate_snappy_fixture(&fixture_compressed, &payload, &prepared);
    measure("ingester_snappy_frame_compress_2mb", payload.len(), || {
        compress_into(black_box(payload.as_ref()), &mut fixture_compressed)
    });
}
