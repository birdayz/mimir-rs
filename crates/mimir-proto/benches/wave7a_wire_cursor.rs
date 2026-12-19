//! Matched Wave 7A wire decode microbenchmarks (WireCursor / QueryStream / Store.Series).
//!
//! The source is deliberately self-contained: it only uses existing public APIs and can be
//! copied unchanged onto a baseline checkout.

use std::hint::black_box;
use std::time::{Duration, Instant};

use bytes::Bytes;
use mimir_proto::prost::Message as _;
use mimir_proto::query_stream_dec::RawQueryStreamFrame;
use mimir_proto::query_stream_enc::{QueryStreamBatchBuilder, RawChunk};
use mimir_proto::raw_wire::{WireCursor, WireType};
use mimir_proto::storepb::{AggrChunk, Chunk};
use mimir_proto::storepb_dec::{RawSeriesResponse, RawSeriesResult};
use mimir_proto::storepb_enc::SeriesBatchEncoder;

const WARMUP: usize = 2;
const MEASURE: usize = 7;
const OPS: usize = 2_000;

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
        "bench={name} ops={OPS} best_ns={} ns_per_op={:.2}",
        best.as_nanos(),
        best.as_nanos() as f64 / OPS as f64
    );
    best
}

fn bench_wire_cursor_multibyte(buf: &[u8]) {
    measure("wire_cursor_read_key_multibyte_fields", || {
        for _ in 0..OPS {
            let mut cursor = WireCursor::new(black_box(buf));
            let mut sum = 0u64;
            while !cursor.is_empty() {
                let (tag, wire_type) = cursor.read_key().unwrap();
                sum = sum.wrapping_add(u64::from(tag) + wire_type as u64);
                match wire_type {
                    WireType::Varint => sum = sum.wrapping_add(cursor.read_varint().unwrap()),
                    _ => cursor.skip_field(wire_type, tag, 100).unwrap(),
                }
            }
            black_box(sum);
        }
    });
}

fn bench_wire_cursor(buf: &[u8]) {
    measure("wire_cursor_read_key_mixed_fields", || {
        for _ in 0..OPS {
            let mut cursor = WireCursor::new(black_box(buf));
            let mut sum = 0u64;
            while !cursor.is_empty() {
                let (tag, wire_type) = cursor.read_key().unwrap();
                sum = sum.wrapping_add(u64::from(tag) + wire_type as u64);
                match wire_type {
                    WireType::Varint => sum = sum.wrapping_add(cursor.read_varint().unwrap()),
                    _ => cursor.skip_field(wire_type, tag, 100).unwrap(),
                }
            }
            black_box(sum);
        }
    });
}

fn build_query_stream(series: usize) -> Bytes {
    let mut builder = QueryStreamBatchBuilder::with_capacity(series * 256);
    let chunk_data = vec![0xabu8; 64];
    let chunks = [
        RawChunk {
            min_timestamp_ms: 1_700_000_000_000,
            max_timestamp_ms: 1_700_000_600_000,
            encoding: 1,
            data: &chunk_data,
        },
        RawChunk {
            min_timestamp_ms: 1_700_000_600_001,
            max_timestamp_ms: 1_700_001_200_000,
            encoding: 1,
            data: &chunk_data,
        },
    ];
    for i in 0..series {
        let pod = format!("api-pod-{i:05}");
        let pairs = [
            (&b"__name__"[..], &b"http_requests_total"[..]),
            (b"cluster", b"prod-us-east-1"),
            (b"instance", b"10.10.0.1:8080"),
            (b"job", b"api-server"),
            (b"namespace", b"prod-api"),
            (b"pod", pod.as_bytes()),
        ];
        let encoded = encode_stringlabels(&pairs);
        builder
            .push_series_stringlabels(&encoded, chunks.len() as i64)
            .unwrap();
    }
    builder.set_end_of_series_stream();
    for i in 0..series {
        builder.push_series_chunks(i as u64, &chunks);
    }
    builder.finish()
}

fn encode_stringlabels(pairs: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut buf = Vec::new();
    for &(k, v) in pairs {
        for part in [k, v] {
            if part.len() < 255 {
                buf.push(part.len() as u8);
            } else {
                buf.push(255);
                buf.push((part.len() & 0xff) as u8);
                buf.push(((part.len() >> 8) & 0xff) as u8);
                buf.push(((part.len() >> 16) & 0xff) as u8);
            }
            buf.extend_from_slice(part);
        }
    }
    buf
}

fn build_store_series(series: usize) -> Bytes {
    let mut enc = SeriesBatchEncoder::with_capacity(series * 256);
    enc.begin_series_batch();
    for i in 0..series {
        let pod = format!("api-pod-{i:05}");
        enc.push_series(
            [
                ("__name__", "http_requests_total"),
                ("cluster", "prod-us-east-1"),
                ("instance", "10.10.0.1:8080"),
                ("job", "api-server"),
                ("namespace", "prod-api"),
                ("pod", &pod),
            ]
            .into_iter(),
        );
    }
    enc.finish_series_batch(true)
}

fn build_store_chunks(entries: usize) -> Bytes {
    let mut enc = SeriesBatchEncoder::with_capacity(entries * 256);
    enc.begin_chunks_batch();
    let chunk_data = vec![0xabu8; 128];
    for i in 0..entries {
        let chunks = [
            AggrChunk {
                min_time: 1_700_000_000_000 + i as i64,
                max_time: 1_700_000_600_000 + i as i64,
                raw: Chunk {
                    r#type: 1,
                    data: Bytes::from(chunk_data.clone()),
                },
            },
            AggrChunk {
                min_time: 1_700_000_600_001 + i as i64,
                max_time: 1_700_001_200_000 + i as i64,
                raw: Chunk {
                    r#type: 1,
                    data: Bytes::from(chunk_data.clone()),
                },
            },
        ];
        enc.push_chunks(i as u64, &chunks);
    }
    enc.finish_chunks_batch()
}

fn main() {
    // Mixed one-byte-tag protobuf stream: fields 1..=8 with varint and length-delimited payloads.
    let mut key_buf = Vec::new();
    for i in 0..64u64 {
        let field = (i % 8) as u32 + 1;
        match field % 4 {
            0 => {
                key_buf.push(((field << 3) | 1) as u8);
                key_buf.extend_from_slice(&[0; 8]);
            }
            1 => {
                key_buf.push((field << 3) as u8);
                key_buf.push(0x96);
                key_buf.push(0x01);
            }
            2 => {
                key_buf.push(((field << 3) | 2) as u8);
                key_buf.push(3);
                key_buf.extend_from_slice(b"abc");
            }
            _ => {
                key_buf.push(((field << 3) | 5) as u8);
                key_buf.extend_from_slice(&[0; 4]);
            }
        }
    }
    bench_wire_cursor(&key_buf);

    // Large field numbers (>= 16) take the multi-byte varint key path.
    let mut multibyte = Vec::new();
    for i in 0..64u64 {
        let field = 16 + (i % 16) as u32;
        multibyte.push((((field << 3) | 2) as u8) | 0x80);
        multibyte.push((field << 3 >> 7) as u8);
        multibyte.push(3);
        multibyte.extend_from_slice(b"abc");
    }
    bench_wire_cursor_multibyte(&multibyte);

    let query_frame = build_query_stream(2_000);
    measure("query_stream_decode_2k_series", || {
        for _ in 0..OPS {
            let frame = RawQueryStreamFrame::decode(black_box(query_frame.clone())).unwrap();
            let mut pairs = Vec::new();
            let mut ranges = Vec::new();
            frame
                .decode_all_series_pairs(&mut pairs, &mut ranges)
                .unwrap();
            black_box((frame.parsed().streaming_series_chunks.len(), pairs.len()));
        }
    });

    let store_series = build_store_series(2_000);
    let store_chunks = build_store_chunks(2_000);
    measure("store_series_decode_2k_series_labels", || {
        for _ in 0..OPS {
            let response = RawSeriesResponse::decode(black_box(store_series.clone())).unwrap();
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
    measure("store_series_decode_2k_chunks", || {
        for _ in 0..OPS {
            let response = RawSeriesResponse::decode(black_box(store_chunks.clone())).unwrap();
            assert!(matches!(
                response.result(),
                Some(RawSeriesResult::StreamingChunks(_))
            ));
            black_box(response.encoded_len());
        }
    });

    // Sanity: the generated frames must also be valid prost messages.
    let _ = mimir_proto::ingesterpb::QueryStreamResponse::decode(query_frame).unwrap();
    let _ = mimir_proto::storepb::SeriesResponse::decode(store_series).unwrap();
    let _ = mimir_proto::storepb::SeriesResponse::decode(store_chunks).unwrap();
}
