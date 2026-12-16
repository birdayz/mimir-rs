//! Differential parity tests for the zero-copy raw protobuf decoders.
//!
//! The raw decoders are exercised through their public APIs and compared with
//! the prost-generated types in storepb and ingesterpb.

use bytes::{BufMut, Bytes};
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb;
use mimir_proto::ingesterpb;
use mimir_proto::prost::encoding::{encode_key, encode_varint, WireType as ProstWireType};
use mimir_proto::prost::Message;
use mimir_proto::query_stream_dec::{self, RawQueryStreamFrame, RawQueryStreamResponse};
use mimir_proto::storepb;
use mimir_proto::storepb_dec::{
    self, RawAggrChunk, RawBlock, RawSeriesResponse, RawSeriesResponseHints, RawSeriesResult,
    RawStats, RawStreamingChunks, RawStreamingChunksEstimate,
};

fn ld(field: u32, payload: &[u8], out: &mut Vec<u8>) {
    encode_key(field, ProstWireType::LengthDelimited, out);
    encode_varint(payload.len() as u64, out);
    out.extend_from_slice(payload);
}

fn vi(field: u32, value: u64, out: &mut Vec<u8>) {
    encode_key(field, ProstWireType::Varint, out);
    encode_varint(value, out);
}

fn msg(value: impl Message) -> Vec<u8> {
    value.encode_to_vec()
}

fn store_response_with(result: storepb::series_response::Result) -> Bytes {
    storepb::SeriesResponse {
        result: Some(result),
    }
    .encode_to_vec()
    .into()
}

fn query_response_with(
    series: Vec<ingesterpb::QueryStreamSeries>,
    chunks: Vec<ingesterpb::QueryStreamSeriesChunks>,
    end: bool,
) -> Bytes {
    ingesterpb::QueryStreamResponse {
        streaming_series: series,
        streaming_series_chunks: chunks,
        is_end_of_series_stream: end,
    }
    .encode_to_vec()
    .into()
}

fn sample_query_series() -> Vec<ingesterpb::QueryStreamSeries> {
    vec![
        ingesterpb::QueryStreamSeries {
            labels: vec![
                cortexpb::LabelPair::from_strs("__name__", "requests_total"),
                cortexpb::LabelPair::from_strs("job", "api"),
            ],
            chunk_count: 3,
        },
        ingesterpb::QueryStreamSeries {
            labels: vec![
                cortexpb::LabelPair::from_strs("__name__", "requests_total"),
                cortexpb::LabelPair::from_strs("job", "worker"),
            ],
            chunk_count: 0,
        },
    ]
}

fn sample_query_chunks() -> Vec<ingesterpb::QueryStreamSeriesChunks> {
    vec![
        ingesterpb::QueryStreamSeriesChunks {
            series_index: 0,
            chunks: vec![
                ingesterpb::Chunk {
                    start_timestamp_ms: 1_000,
                    end_timestamp_ms: 2_000,
                    encoding: 1,
                    data: Bytes::from_static(b"first-chunk"),
                },
                ingesterpb::Chunk {
                    start_timestamp_ms: 2_001,
                    end_timestamp_ms: 3_000,
                    encoding: 2,
                    data: Bytes::from_static(b"second-chunk"),
                },
            ],
        },
        ingesterpb::QueryStreamSeriesChunks {
            series_index: 1,
            chunks: vec![ingesterpb::Chunk {
                start_timestamp_ms: -5,
                end_timestamp_ms: 0,
                encoding: 0,
                data: Bytes::from_static(b""),
            }],
        },
    ]
}

fn assert_store_owned_matches_prost(raw: RawSeriesResponse, expected: &storepb::SeriesResponse) {
    assert_eq!(&raw.into_owned(), expected);
}

fn assert_query_owned_matches_prost(
    raw: RawQueryStreamFrame,
    expected: &ingesterpb::QueryStreamResponse,
) {
    assert_eq!(&raw.into_owned(), expected);
}

#[test]
fn store_series_response_all_result_variants_match_prost() {
    let cases: Vec<storepb::series_response::Result> = vec![
        storepb::series_response::Result::Warning("careful".to_string()),
        storepb::series_response::Result::Stats(storepb::Stats {
            fetched_index_bytes: 123_456,
        }),
        storepb::series_response::Result::StreamingSeries(storepb::StreamingSeriesBatch {
            series: vec![
                storepb::StreamingSeries {
                    labels: vec![
                        LabelAdapter::new("__name__", "up"),
                        LabelAdapter::new("job", "api"),
                    ],
                },
                storepb::StreamingSeries {
                    labels: vec![LabelAdapter::new("__name__", "requests_total")],
                },
            ],
            is_end_of_series_stream: true,
        }),
        storepb::series_response::Result::StreamingChunks(storepb::StreamingChunksBatch {
            series: vec![
                storepb::StreamingChunks {
                    series_index: 7,
                    chunks: vec![
                        storepb::AggrChunk {
                            min_time: -100,
                            max_time: 200,
                            raw: storepb::Chunk {
                                r#type: 1,
                                data: Bytes::from_static(b"histogram-chunk"),
                            },
                        },
                        storepb::AggrChunk {
                            min_time: 300,
                            max_time: 400,
                            raw: storepb::Chunk {
                                r#type: 0,
                                data: Bytes::new(),
                            },
                        },
                    ],
                },
                storepb::StreamingChunks {
                    series_index: 9,
                    chunks: Vec::new(),
                },
            ],
        }),
        storepb::series_response::Result::StreamingChunksEstimate(
            storepb::StreamingChunksEstimate {
                estimated_chunk_count: 42,
            },
        ),
        storepb::series_response::Result::ResponseHints(storepb::SeriesResponseHints {
            queried_blocks: vec![
                storepb::Block {
                    id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string(),
                },
                storepb::Block {
                    id: "01ARZ3NDEKTSV4RRFFQ69G5FAW".to_string(),
                },
            ],
        }),
    ];

    for result in cases {
        let expected = storepb::SeriesResponse {
            result: Some(result),
        };
        let frame = expected.encode_to_vec().into();
        let raw = RawSeriesResponse::decode(frame).unwrap();
        assert_eq!(
            raw.encoded_len(),
            expected.encoded_len(),
            "encoded length for {expected:?}"
        );
        assert_store_owned_matches_prost(raw, &expected);
    }
}

#[test]
fn store_series_response_raw_results_are_typed_and_zero_copy() {
    let warning = RawSeriesResponse::decode(store_response_with(
        storepb::series_response::Result::Warning("warn".to_string()),
    ))
    .unwrap();
    assert_eq!(
        warning.result(),
        Some(&RawSeriesResult::Warning("warn".to_string()))
    );

    let stats = RawSeriesResponse::decode(store_response_with(
        storepb::series_response::Result::Stats(storepb::Stats {
            fetched_index_bytes: u64::MAX,
        }),
    ))
    .unwrap();
    assert_eq!(
        stats.result(),
        Some(&RawSeriesResult::Stats(RawStats {
            fetched_index_bytes: u64::MAX,
        }))
    );

    let frame = store_response_with(storepb::series_response::Result::StreamingChunks(
        storepb::StreamingChunksBatch {
            series: vec![storepb::StreamingChunks {
                series_index: 3,
                chunks: vec![storepb::AggrChunk {
                    min_time: 1,
                    max_time: 2,
                    raw: storepb::Chunk {
                        r#type: 1,
                        data: Bytes::from_static(b"zero-copy-data"),
                    },
                }],
            }],
        },
    ));
    let raw = RawSeriesResponse::decode(frame.clone()).unwrap();
    let Some(RawSeriesResult::StreamingChunks(entries)) = raw.result() else {
        panic!("expected streaming chunks");
    };
    assert_eq!(
        entries,
        &vec![RawStreamingChunks {
            series_index: 3,
            chunks: vec![RawAggrChunk {
                min_time: 1,
                max_time: 2,
                raw_type: 1,
                data: Bytes::from_static(b"zero-copy-data"),
            }],
        }]
    );
    assert!(storepb_dec::chunk_data_is_zero_copy(
        &frame,
        &entries[0].chunks[0].data
    ));
    let ptr = entries[0].chunks[0].data.as_ptr() as usize;
    assert!(ptr >= frame.as_ptr() as usize);
    assert!(ptr + entries[0].chunks[0].data.len() <= frame.as_ptr() as usize + frame.len());
}

#[test]
fn store_streaming_series_pairs_and_lengths_match_prost() {
    let expected = storepb::SeriesResponse {
        result: Some(storepb::series_response::Result::StreamingSeries(
            storepb::StreamingSeriesBatch {
                series: vec![
                    storepb::StreamingSeries {
                        labels: vec![LabelAdapter::new("a", "1"), LabelAdapter::new("b", "2")],
                    },
                    storepb::StreamingSeries {
                        labels: vec![LabelAdapter::new(
                            "long-label-name",
                            "long-label-value-that-allocates",
                        )],
                    },
                ],
                is_end_of_series_stream: true,
            },
        )),
    };
    let raw = RawSeriesResponse::decode(expected.encode_to_vec().into()).unwrap();
    assert_eq!(raw.series_len(), 2);

    let mut pairs = Vec::new();
    let mut ranges = Vec::new();
    raw.decode_all_series_pairs(&mut pairs, &mut ranges)
        .unwrap();
    assert_eq!(ranges, vec![0..2, 2..3]);
    assert_eq!(
        pairs,
        vec![
            ("a", "1"),
            ("b", "2"),
            ("long-label-name", "long-label-value-that-allocates")
        ]
    );

    let mut one = Vec::new();
    assert_eq!(raw.decode_series_pairs(1, &mut one).unwrap(), 1);
    assert_eq!(
        one,
        vec![("long-label-name", "long-label-value-that-allocates")]
    );
    assert_eq!(raw.encoded_len(), expected.encoded_len());
    assert_store_owned_matches_prost(raw, &expected);
}

#[test]
fn store_field_order_unknown_fields_and_repeated_interleaving_match_prost() {
    // Interleave labels of two StreamingSeries entries across repeated field 1
    // occurrences, plus unknown varint/fixed/length-delimited/group fields.
    let series_a_labels = [
        LabelAdapter::new("__name__", "a"),
        LabelAdapter::new("job", "one"),
    ];
    let series_b_labels = [
        LabelAdapter::new("__name__", "b"),
        LabelAdapter::new("job", "two"),
    ];
    let mut entry_a_first = Vec::new();
    ld(1, &msg(series_a_labels[0].clone()), &mut entry_a_first);
    let mut entry_a_second = Vec::new();
    ld(1, &msg(series_a_labels[1].clone()), &mut entry_a_second);
    let mut entry_b_first = Vec::new();
    ld(1, &msg(series_b_labels[0].clone()), &mut entry_b_first);
    let mut entry_b_second = Vec::new();
    ld(1, &msg(series_b_labels[1].clone()), &mut entry_b_second);

    let mut series_payload = Vec::new();
    ld(1, &entry_a_first, &mut series_payload);
    ld(1, &entry_b_first, &mut series_payload);
    vi(2, 1, &mut series_payload);
    ld(1, &entry_a_second, &mut series_payload);
    ld(1, &entry_b_second, &mut series_payload);

    let mut frame = Vec::new();
    encode_key(100, ProstWireType::SixtyFourBit, &mut frame);
    frame.put_u64_le(0x1122_3344_5566_7788);
    encode_key(101, ProstWireType::StartGroup, &mut frame);
    vi(1, 9, &mut frame);
    encode_key(101, ProstWireType::EndGroup, &mut frame);
    ld(5, &series_payload, &mut frame);
    ld(200, b"unknown-payload", &mut frame);
    encode_key(102, ProstWireType::ThirtyTwoBit, &mut frame);
    frame.put_u32_le(0xAABB_CCDD);

    let expected = storepb::SeriesResponse::decode(frame.as_slice()).unwrap();
    let raw = RawSeriesResponse::decode(Bytes::from(frame)).unwrap();
    assert_store_owned_matches_prost(raw, &expected);

    // Unknown fields are skipped at nested levels too.
    let mut chunk = Vec::new();
    vi(1, 10, &mut chunk);
    ld(99, b"nested-unknown", &mut chunk);
    vi(2, 20, &mut chunk);
    let mut raw_chunk = Vec::new();
    vi(1, 3, &mut raw_chunk);
    ld(2, b"data", &mut raw_chunk);
    ld(3, &raw_chunk, &mut chunk);
    let mut chunks_entry = Vec::new();
    vi(1, 0, &mut chunks_entry);
    ld(99, b"entry-unknown", &mut chunks_entry);
    ld(2, &chunk, &mut chunks_entry);
    let mut chunks_payload = Vec::new();
    ld(1, &chunks_entry, &mut chunks_payload);
    ld(77, b"batch-unknown", &mut chunks_payload);
    let mut chunks_frame = Vec::new();
    ld(6, &chunks_payload, &mut chunks_frame);
    ld(88, b"top-unknown", &mut chunks_frame);

    let expected = storepb::SeriesResponse::decode(chunks_frame.as_slice()).unwrap();
    let raw = RawSeriesResponse::decode(Bytes::from(chunks_frame)).unwrap();
    assert_store_owned_matches_prost(raw, &expected);
}

#[test]
fn store_oneof_last_field_wins_and_same_message_merges_like_prost() {
    let mut frame = Vec::new();
    ld(2, b"first warning", &mut frame);
    ld(
        4,
        &msg(storepb::Stats {
            fetched_index_bytes: 10,
        }),
        &mut frame,
    );
    ld(2, b"last warning", &mut frame);
    let mut series = Vec::new();
    ld(
        1,
        &msg(storepb::StreamingSeries { labels: vec![] }),
        &mut series,
    );
    ld(5, &series, &mut frame);
    let expected = storepb::SeriesResponse::decode(frame.as_slice()).unwrap();
    assert!(matches!(
        expected.result,
        Some(storepb::series_response::Result::StreamingSeries(_))
    ));
    let raw = RawSeriesResponse::decode(Bytes::from(frame)).unwrap();
    assert!(matches!(
        raw.result(),
        Some(RawSeriesResult::StreamingSeries { .. })
    ));

    // Oneof message occurrences merge into the currently selected message.
    let mut stats_frame = Vec::new();
    ld(
        4,
        &msg(storepb::Stats {
            fetched_index_bytes: 1,
        }),
        &mut stats_frame,
    );
    ld(
        4,
        &msg(storepb::Stats {
            fetched_index_bytes: 2,
        }),
        &mut stats_frame,
    );
    let expected = storepb::SeriesResponse::decode(stats_frame.as_slice()).unwrap();
    assert_eq!(
        expected,
        storepb::SeriesResponse {
            result: Some(storepb::series_response::Result::Stats(storepb::Stats {
                fetched_index_bytes: 2,
            })),
        }
    );
    let raw = RawSeriesResponse::decode(Bytes::from(stats_frame)).unwrap();
    assert_eq!(
        raw.result(),
        Some(&RawSeriesResult::Stats(RawStats {
            fetched_index_bytes: 2,
        }))
    );

    // A different oneof tag in between resets the message: earlier bytes of
    // the previous same-variant message must not be merged.
    let mut reset_frame = Vec::new();
    ld(
        4,
        &msg(storepb::Stats {
            fetched_index_bytes: 5,
        }),
        &mut reset_frame,
    );
    ld(
        7,
        &msg(storepb::StreamingChunksEstimate {
            estimated_chunk_count: 7,
        }),
        &mut reset_frame,
    );
    let mut stats_with_unknown_only = Vec::new();
    ld(99, b"unknown", &mut stats_with_unknown_only);
    ld(4, &stats_with_unknown_only, &mut reset_frame);
    let expected = storepb::SeriesResponse::decode(reset_frame.as_slice()).unwrap();
    let raw = RawSeriesResponse::decode(Bytes::from(reset_frame)).unwrap();
    assert_store_owned_matches_prost(raw, &expected);

    // Repeated ResponseHints message fields append block entries.
    let mut hints = Vec::new();
    ld(1, &msg(storepb::Block { id: "a".into() }), &mut hints);
    ld(1, &msg(storepb::Block { id: "b".into() }), &mut hints);
    let mut hints_frame = Vec::new();
    ld(8, &hints, &mut hints_frame);
    let mut hints_second = Vec::new();
    ld(
        1,
        &msg(storepb::Block { id: "c".into() }),
        &mut hints_second,
    );
    ld(8, &hints_second, &mut hints_frame);
    let expected = storepb::SeriesResponse::decode(hints_frame.as_slice()).unwrap();
    assert_eq!(
        expected,
        storepb::SeriesResponse {
            result: Some(storepb::series_response::Result::ResponseHints(
                storepb::SeriesResponseHints {
                    queried_blocks: vec![
                        storepb::Block { id: "a".into() },
                        storepb::Block { id: "b".into() },
                        storepb::Block { id: "c".into() },
                    ],
                }
            )),
        }
    );
    let raw = RawSeriesResponse::decode(Bytes::from(hints_frame)).unwrap();
    assert_eq!(
        raw.result(),
        Some(&RawSeriesResult::ResponseHints(RawSeriesResponseHints {
            queried_blocks: vec![
                RawBlock { id: "a".into() },
                RawBlock { id: "b".into() },
                RawBlock { id: "c".into() },
            ],
        }))
    );
}

#[test]
fn store_empty_messages_defaults_and_invalid_utf8_match_prost_errors() {
    let empty = RawSeriesResponse::decode(Bytes::new()).unwrap();
    assert_eq!(empty.result(), None);
    assert_eq!(empty.series_len(), 0);
    assert_eq!(empty.encoded_len(), 0);
    assert_eq!(empty.into_owned(), storepb::SeriesResponse::default());

    let mut empty_nested = Vec::new();
    ld(4, &[], &mut empty_nested);
    let expected = storepb::SeriesResponse::decode(empty_nested.as_slice()).unwrap();
    let raw = RawSeriesResponse::decode(Bytes::from(empty_nested)).unwrap();
    assert_eq!(
        raw.result(),
        Some(&RawSeriesResult::Stats(RawStats::default()))
    );
    assert_store_owned_matches_prost(raw, &expected);

    let mut bad_warning = Vec::new();
    ld(2, &[0xff, 0xfe], &mut bad_warning);
    let prost_err = storepb::SeriesResponse::decode(bad_warning.as_slice()).unwrap_err();
    let raw_err = RawSeriesResponse::decode(Bytes::from(bad_warning)).unwrap_err();
    assert!(prost_err.to_string().contains("invalid string value"));
    assert_eq!(
        raw_err.to_string(),
        "invalid string value: data is not UTF-8 encoded"
    );

    let mut bad_pair = Vec::new();
    ld(1, &[0xff], &mut bad_pair);
    let mut entry = Vec::new();
    ld(1, &bad_pair, &mut entry);
    let mut batch = Vec::new();
    ld(1, &entry, &mut batch);
    let mut bad_label = Vec::new();
    ld(5, &batch, &mut bad_label);
    let prost_err = storepb::SeriesResponse::decode(bad_label.as_slice()).unwrap_err();
    let raw_err = RawSeriesResponse::decode(Bytes::from(bad_label)).unwrap_err();
    assert!(prost_err.to_string().contains("invalid string value"));
    assert!(raw_err.to_string().contains("invalid string value"));

    let mut bad_block = Vec::new();
    ld(1, &[0xff], &mut bad_block);
    let mut hints = Vec::new();
    ld(1, &bad_block, &mut hints);
    let mut bad_hints = Vec::new();
    ld(8, &hints, &mut bad_hints);
    assert!(storepb::SeriesResponse::decode(bad_hints.as_slice()).is_err());
    assert!(RawSeriesResponse::decode(Bytes::from(bad_hints)).is_err());
}

#[test]
fn store_truncated_and_overlong_varints_are_rejected_like_prost() {
    let cases: Vec<Vec<u8>> = vec![
        vec![0x80],
        vec![0x80, 0x80],
        vec![0x0a, 0x05, b'a'],
        vec![0x20, 0x80],
        vec![
            0x08, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00,
        ],
        vec![
            0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02,
        ],
    ];
    for frame in cases {
        assert!(
            storepb::SeriesResponse::decode(frame.as_slice()).is_err(),
            "prost should reject {frame:02x?}"
        );
        assert!(
            RawSeriesResponse::decode(Bytes::from(frame.clone())).is_err(),
            "raw should reject {frame:02x?}"
        );
    }

    let mut truncated_stream = Vec::new();
    ld(5, &[0x0a, 0x05, b'a'], &mut truncated_stream);
    assert!(storepb::SeriesResponse::decode(truncated_stream.as_slice()).is_err());
    assert!(RawSeriesResponse::decode(Bytes::from(truncated_stream)).is_err());

    let mut overlong_nested = Vec::new();
    let mut stats = Vec::new();
    stats.extend_from_slice(&[
        0x08, 0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00,
    ]);
    ld(4, &stats, &mut overlong_nested);
    assert!(storepb::SeriesResponse::decode(overlong_nested.as_slice()).is_err());
    assert!(RawSeriesResponse::decode(Bytes::from(overlong_nested)).is_err());
}

#[test]
fn query_stream_series_chunks_and_end_match_prost() {
    let expected = ingesterpb::QueryStreamResponse {
        streaming_series: sample_query_series(),
        is_end_of_series_stream: true,
        streaming_series_chunks: sample_query_chunks(),
    };
    let frame: Bytes = expected.encode_to_vec().into();
    let raw = RawQueryStreamFrame::decode(frame).unwrap();
    let parsed = raw.parsed();
    assert_eq!(parsed.streaming_series.len(), 2);
    assert_eq!(parsed.streaming_series_chunks.len(), 2);
    assert!(parsed.is_end_of_series_stream);
    assert_eq!(parsed.streaming_series[0].chunk_count, 3);
    assert_eq!(parsed.streaming_series_chunks[0].series_index, 0);
    assert_eq!(parsed.streaming_series_chunks[0].chunks.len(), 2);
    assert_eq!(
        parsed.streaming_series_chunks[0].chunks[0].start_timestamp_ms,
        1_000
    );
    assert_eq!(
        parsed.streaming_series_chunks[0].chunks[1].end_timestamp_ms,
        3_000
    );
    assert_eq!(parsed.streaming_series_chunks[1].chunks[0].encoding, 0);
    assert_eq!(
        parsed.streaming_series_chunks[1].chunks[0].data,
        Bytes::new()
    );
    assert_eq!(raw.encoded_len(), expected.encoded_len());

    let mut pairs = Vec::new();
    let mut ranges = Vec::new();
    raw.decode_all_series_pairs(&mut pairs, &mut ranges)
        .unwrap();
    assert_eq!(ranges, vec![0..2, 2..4]);
    assert_eq!(
        pairs,
        vec![
            ("__name__", "requests_total"),
            ("job", "api"),
            ("__name__", "requests_total"),
            ("job", "worker"),
        ]
    );
    let mut second = Vec::new();
    assert_eq!(raw.decode_series_pairs(1, &mut second).unwrap(), 2);
    assert_eq!(
        second,
        vec![("__name__", "requests_total"), ("job", "worker")]
    );
    assert!(!raw.has_invalid_utf8_labels().unwrap());
    assert_query_owned_matches_prost(raw, &expected);
}

#[test]
fn query_stream_zero_copy_chunk_pointer_and_data_match_prost() {
    let expected = ingesterpb::QueryStreamResponse {
        streaming_series: vec![],
        is_end_of_series_stream: false,
        streaming_series_chunks: vec![ingesterpb::QueryStreamSeriesChunks {
            series_index: 11,
            chunks: vec![ingesterpb::Chunk {
                start_timestamp_ms: 123,
                end_timestamp_ms: 456,
                encoding: 3,
                data: Bytes::from_static(b"borrowed-chunk-payload"),
            }],
        }],
    };
    let frame: Bytes = expected.encode_to_vec().into();
    let raw = RawQueryStreamFrame::decode(frame.clone()).unwrap();
    let data = &raw.parsed().streaming_series_chunks[0].chunks[0].data;
    assert_eq!(data.as_ref(), b"borrowed-chunk-payload");
    assert_eq!(raw.frame(), &frame);
    let start = frame.as_ptr() as usize;
    let ptr = data.as_ptr() as usize;
    assert!(ptr >= start && ptr + data.len() <= start + frame.len());
    assert_eq!(
        query_stream_dec::owned_chunk(raw.parsed().streaming_series_chunks[0].chunks[0].clone()),
        expected.streaming_series_chunks[0].chunks[0]
    );
    assert_query_owned_matches_prost(raw, &expected);
}

#[test]
fn query_stream_unknown_fields_order_and_interleaved_repeated_fields_match_prost() {
    let mut frame = Vec::new();
    vi(1, 99, &mut frame);
    let series_a = msg(ingesterpb::QueryStreamSeries {
        labels: vec![cortexpb::LabelPair::from_strs("job", "a")],
        chunk_count: 1,
    });
    let series_b = msg(ingesterpb::QueryStreamSeries {
        labels: vec![cortexpb::LabelPair::from_strs("job", "b")],
        chunk_count: 2,
    });
    let chunks_a = msg(ingesterpb::QueryStreamSeriesChunks {
        series_index: 0,
        chunks: vec![ingesterpb::Chunk {
            start_timestamp_ms: 10,
            end_timestamp_ms: 20,
            encoding: 1,
            data: Bytes::from_static(b"a"),
        }],
    });
    let chunks_b = msg(ingesterpb::QueryStreamSeriesChunks {
        series_index: 1,
        chunks: vec![ingesterpb::Chunk {
            start_timestamp_ms: 30,
            end_timestamp_ms: 40,
            encoding: 1,
            data: Bytes::from_static(b"b"),
        }],
    });

    ld(5, &chunks_a, &mut frame);
    encode_key(200, ProstWireType::SixtyFourBit, &mut frame);
    frame.put_u64_le(7);
    ld(3, &series_a, &mut frame);
    vi(4, 1, &mut frame);
    ld(3, &series_b, &mut frame);
    vi(300, 123, &mut frame);
    ld(5, &chunks_b, &mut frame);

    let expected = ingesterpb::QueryStreamResponse::decode(frame.as_slice()).unwrap();
    let raw = RawQueryStreamFrame::decode(Bytes::from(frame)).unwrap();
    assert_eq!(raw.parsed().streaming_series.len(), 2);
    assert_eq!(raw.parsed().streaming_series_chunks.len(), 2);
    assert_query_owned_matches_prost(raw, &expected);

    // Unknown fields nested in series, labels, chunks, and chunk payloads.
    let mut label = Vec::new();
    ld(2, b"v", &mut label);
    ld(99, b"unknown", &mut label);
    ld(1, b"k", &mut label);
    let mut series = Vec::new();
    ld(1, &label, &mut series);
    ld(88, b"unknown", &mut series);
    vi(2, 5, &mut series);
    let mut chunk = Vec::new();
    vi(1, 1, &mut chunk);
    ld(99, b"unknown", &mut chunk);
    vi(2, 2, &mut chunk);
    vi(3, 1, &mut chunk);
    ld(4, b"x", &mut chunk);
    let mut chunks_entry = Vec::new();
    ld(2, &chunk, &mut chunks_entry);
    ld(99, b"unknown", &mut chunks_entry);
    vi(1, 0, &mut chunks_entry);
    let mut nested_frame = Vec::new();
    ld(3, &series, &mut nested_frame);
    ld(5, &chunks_entry, &mut nested_frame);

    let expected = ingesterpb::QueryStreamResponse::decode(nested_frame.as_slice()).unwrap();
    let raw = RawQueryStreamFrame::decode(Bytes::from(nested_frame)).unwrap();
    assert_query_owned_matches_prost(raw, &expected);
}

#[test]
fn query_stream_repeated_series_entries_merge_chunks_and_end_like_prost() {
    let mut frame = Vec::new();
    let mut series1 = Vec::new();
    ld(
        1,
        &msg(cortexpb::LabelPair::from_static("a", "1")),
        &mut series1,
    );
    vi(2, 1, &mut series1);
    let mut series2 = Vec::new();
    ld(
        1,
        &msg(cortexpb::LabelPair::from_static("a", "2")),
        &mut series2,
    );
    vi(2, 2, &mut series2);
    ld(3, &series1, &mut frame);
    ld(3, &series2, &mut frame);
    vi(4, 0, &mut frame);
    vi(4, 1, &mut frame);

    let expected = ingesterpb::QueryStreamResponse::decode(frame.as_slice()).unwrap();
    assert_eq!(expected.streaming_series.len(), 2);
    assert!(expected.is_end_of_series_stream);
    let raw = RawQueryStreamFrame::decode(Bytes::from(frame)).unwrap();
    assert_eq!(raw.parsed().streaming_series.len(), 2);
    assert!(raw.parsed().is_end_of_series_stream);
    assert_query_owned_matches_prost(raw, &expected);
}

#[test]
fn query_stream_empty_messages_and_invalid_utf8_behavior_matches_prost() {
    let empty = RawQueryStreamFrame::decode(Bytes::new()).unwrap();
    assert_eq!(empty.parsed(), &RawQueryStreamResponse::default());
    assert_eq!(empty.encoded_len(), 0);
    assert_eq!(
        empty.into_owned(),
        ingesterpb::QueryStreamResponse::default()
    );

    let mut empty_series = Vec::new();
    ld(3, &[], &mut empty_series);
    ld(5, &[], &mut empty_series);
    let expected = ingesterpb::QueryStreamResponse::decode(empty_series.as_slice()).unwrap();
    let raw = RawQueryStreamFrame::decode(Bytes::from(empty_series)).unwrap();
    assert_query_owned_matches_prost(raw, &expected);

    // QueryStream label pairs are bytes, so invalid UTF-8 is accepted by both
    // prost and the raw wire decoder; strict conversion is a separate API.
    let mut label = Vec::new();
    ld(1, &[0xff, 0xfe], &mut label);
    ld(2, b"value", &mut label);
    let mut series = Vec::new();
    ld(1, &label, &mut series);
    let mut bad_label_name = Vec::new();
    ld(3, &series, &mut bad_label_name);

    let expected = ingesterpb::QueryStreamResponse::decode(bad_label_name.as_slice()).unwrap();
    let raw = RawQueryStreamFrame::decode(Bytes::from(bad_label_name)).unwrap();
    assert!(raw.has_invalid_utf8_labels().unwrap());
    assert!(raw
        .decode_all_series_pairs(&mut Vec::new(), &mut Vec::new())
        .is_err());
    assert_query_owned_matches_prost(raw, &expected);
    assert_eq!(
        query_stream_dec::lossy_label_pairs(&series).unwrap(),
        vec![("\u{fffd}\u{fffd}".to_string(), "value".to_string())]
    );
    assert_eq!(
        query_stream_dec::invalid_utf8_error("label").to_string(),
        "invalid UTF-8 in label"
    );

    let mut bad_value_label = Vec::new();
    ld(1, b"name", &mut bad_value_label);
    ld(2, &[0xff], &mut bad_value_label);
    let mut series = Vec::new();
    ld(1, &bad_value_label, &mut series);
    let mut bad_value = Vec::new();
    ld(3, &series, &mut bad_value);
    let raw = RawQueryStreamFrame::decode(Bytes::from(bad_value.clone())).unwrap();
    assert!(raw.has_invalid_utf8_labels().unwrap());
    assert!(raw
        .decode_all_series_pairs(&mut Vec::new(), &mut Vec::new())
        .is_err());
    assert_query_owned_matches_prost(
        raw,
        &ingesterpb::QueryStreamResponse::decode(bad_value.as_slice()).unwrap(),
    );
}

#[test]
fn query_stream_truncated_and_overlong_varints_are_rejected_like_prost() {
    let cases: Vec<Vec<u8>> = vec![
        vec![0x80],
        vec![0x08, 0x80],
        vec![0x1a, 0x05, 0x01],
        vec![
            0x20, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02,
        ],
        vec![
            0x20, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00,
        ],
    ];
    for frame in cases {
        assert!(ingesterpb::QueryStreamResponse::decode(frame.as_slice()).is_err());
        assert!(RawQueryStreamFrame::decode(Bytes::from(frame)).is_err());
    }

    let mut truncated_series = Vec::new();
    ld(3, &[0x0a, 0x05, 0x01], &mut truncated_series);
    assert!(ingesterpb::QueryStreamResponse::decode(truncated_series.as_slice()).is_err());
    assert!(RawQueryStreamFrame::decode(Bytes::from(truncated_series)).is_err());

    let mut truncated_chunk = Vec::new();
    ld(5, &[0x12, 0x05, 0x01], &mut truncated_chunk);
    assert!(ingesterpb::QueryStreamResponse::decode(truncated_chunk.as_slice()).is_err());
    assert!(RawQueryStreamFrame::decode(Bytes::from(truncated_chunk)).is_err());
}

#[test]
fn store_repeated_oneof_messages_merge_nested_entries_like_prost() {
    let mut series_frame = Vec::new();
    let mut batch_one = Vec::new();
    ld(
        1,
        &msg(storepb::StreamingSeries {
            labels: vec![LabelAdapter::new("series", "one")],
        }),
        &mut batch_one,
    );
    ld(5, &batch_one, &mut series_frame);
    let mut batch_two = Vec::new();
    ld(
        1,
        &msg(storepb::StreamingSeries {
            labels: vec![LabelAdapter::new("series", "two")],
        }),
        &mut batch_two,
    );
    vi(2, 1, &mut batch_two);
    ld(5, &batch_two, &mut series_frame);
    let expected = storepb::SeriesResponse::decode(series_frame.as_slice()).unwrap();
    let raw = RawSeriesResponse::decode(Bytes::from(series_frame)).unwrap();
    assert_eq!(raw.encoded_len(), expected.encoded_len());
    assert_eq!(raw.series_len(), 2);
    assert_store_owned_matches_prost(raw, &expected);

    let mut chunks_frame = Vec::new();
    let mut chunks_one = Vec::new();
    ld(
        1,
        &msg(storepb::StreamingChunks {
            series_index: 1,
            chunks: vec![storepb::AggrChunk {
                min_time: 1,
                max_time: 2,
                raw: storepb::Chunk {
                    r#type: 1,
                    data: Bytes::from_static(b"one"),
                },
            }],
        }),
        &mut chunks_one,
    );
    ld(6, &chunks_one, &mut chunks_frame);
    let mut chunks_two = Vec::new();
    ld(
        1,
        &msg(storepb::StreamingChunks {
            series_index: 2,
            chunks: Vec::new(),
        }),
        &mut chunks_two,
    );
    ld(6, &chunks_two, &mut chunks_frame);
    let expected = storepb::SeriesResponse::decode(chunks_frame.as_slice()).unwrap();
    let raw = RawSeriesResponse::decode(Bytes::from(chunks_frame)).unwrap();
    assert_eq!(raw.encoded_len(), expected.encoded_len());
    assert_store_owned_matches_prost(raw, &expected);

    // Empty later occurrence of the same oneof message does not reset fields
    // that were already decoded from an earlier occurrence.
    let mut estimate_frame = Vec::new();
    ld(
        7,
        &msg(storepb::StreamingChunksEstimate {
            estimated_chunk_count: 9,
        }),
        &mut estimate_frame,
    );
    ld(7, &[], &mut estimate_frame);
    let expected = storepb::SeriesResponse::decode(estimate_frame.as_slice()).unwrap();
    let raw = RawSeriesResponse::decode(Bytes::from(estimate_frame)).unwrap();
    assert_eq!(raw.encoded_len(), expected.encoded_len());
    assert_eq!(
        raw.result(),
        Some(&RawSeriesResult::StreamingChunksEstimate(
            RawStreamingChunksEstimate {
                estimated_chunk_count: 9,
            }
        ))
    );
    assert_store_owned_matches_prost(raw, &expected);
}

#[test]
fn query_stream_nested_message_fields_merge_in_wire_order_like_prost() {
    let mut series = Vec::new();
    vi(2, 1, &mut series);
    ld(
        1,
        &msg(cortexpb::LabelPair::from_static("position", "first")),
        &mut series,
    );
    vi(2, 2, &mut series);
    ld(
        1,
        &msg(cortexpb::LabelPair::from_static("position", "second")),
        &mut series,
    );

    let mut chunk = Vec::new();
    vi(1, 10, &mut chunk);
    ld(4, b"first-data", &mut chunk);
    vi(2, 20, &mut chunk);
    vi(3, 1, &mut chunk);
    ld(4, b"last-data", &mut chunk);

    let mut chunks = Vec::new();
    vi(1, 1, &mut chunks);
    ld(2, &chunk, &mut chunks);
    vi(1, 2, &mut chunks);
    ld(2, &chunk, &mut chunks);

    let mut frame = Vec::new();
    ld(3, &series, &mut frame);
    ld(5, &chunks, &mut frame);
    vi(4, 1, &mut frame);

    let expected = ingesterpb::QueryStreamResponse::decode(frame.as_slice()).unwrap();
    assert_eq!(expected.streaming_series[0].chunk_count, 2);
    assert_eq!(expected.streaming_series[0].labels.len(), 2);
    assert_eq!(expected.streaming_series_chunks[0].series_index, 2);
    assert_eq!(expected.streaming_series_chunks[0].chunks.len(), 2);
    assert_eq!(
        expected.streaming_series_chunks[0].chunks[0].data,
        Bytes::from_static(b"last-data")
    );

    let raw = RawQueryStreamFrame::decode(Bytes::from(frame)).unwrap();
    assert_eq!(raw.encoded_len(), expected.encoded_len());
    assert_query_owned_matches_prost(raw, &expected);
}

#[test]
fn non_canonical_packed_and_unpacked_varints_match_prost() {
    // Known varint fields with legal non-canonical (overlong) encodings.
    let mut stats_payload = Vec::new();
    stats_payload.push(0x08);
    stats_payload.extend_from_slice(&[0x96, 0x81, 0x00]); // 150 in three bytes.
    let mut frame = Vec::new();
    ld(4, &stats_payload, &mut frame);
    // Unknown packed repeated varint field, interleaved with an unknown
    // unpacked varint field. Both decoders must skip these identically.
    let packed = [0x00, 0x01, 0x7f, 0x80, 0x01, 0xff, 0xff, 0xff, 0xff, 0x0f];
    ld(50, &packed, &mut frame);
    vi(51, 1, &mut frame);
    vi(51, u64::MAX, &mut frame);
    // Unknown packed field inside the stats message as well.
    let mut stats_with_unknown = Vec::new();
    stats_with_unknown.push(0x08);
    stats_with_unknown.extend_from_slice(&[0x80, 0x00]); // zero in two bytes.
    ld(50, &packed, &mut stats_with_unknown);
    let mut second_frame = Vec::new();
    ld(4, &stats_with_unknown, &mut second_frame);
    ld(50, &packed, &mut second_frame);

    let expected = storepb::SeriesResponse::decode(frame.as_slice()).unwrap();
    assert_eq!(
        expected,
        storepb::SeriesResponse {
            result: Some(storepb::series_response::Result::Stats(storepb::Stats {
                fetched_index_bytes: 150,
            })),
        }
    );
    let raw = RawSeriesResponse::decode(Bytes::from(frame)).unwrap();
    assert_eq!(raw.encoded_len(), expected.encoded_len());
    assert_eq!(
        raw.result(),
        Some(&RawSeriesResult::Stats(RawStats {
            fetched_index_bytes: 150,
        }))
    );
    assert_store_owned_matches_prost(raw, &expected);

    let expected = storepb::SeriesResponse::decode(second_frame.as_slice()).unwrap();
    assert_eq!(
        expected,
        storepb::SeriesResponse {
            result: Some(storepb::series_response::Result::Stats(storepb::Stats {
                fetched_index_bytes: 0,
            })),
        }
    );
    let raw = RawSeriesResponse::decode(Bytes::from(second_frame)).unwrap();
    assert_eq!(raw.encoded_len(), expected.encoded_len());
    assert_store_owned_matches_prost(raw, &expected);

    // QueryStream varints: non-canonical true for the end-of-stream bool and
    // non-canonical int64/uint64 values inside the known messages.
    let mut query_frame = Vec::new();
    let mut series = Vec::new();
    series.push(0x10);
    series.extend_from_slice(&[0x81, 0x80, 0x00]); // chunk_count = 1 in 3 bytes.
    ld(3, &series, &mut query_frame);
    query_frame.push(0x20);
    query_frame.extend_from_slice(&[0x81, 0x00]); // true in two bytes.
    let mut chunks = Vec::new();
    chunks.push(0x08);
    chunks.extend_from_slice(&[0x81, 0x80, 0x00]); // series_index = 1 in 3 bytes.
    let mut chunk = Vec::new();
    chunk.push(0x08);
    chunk.extend_from_slice(&[0x80, 0x00]); // start_timestamp_ms = 0 in 2 bytes.
    chunk.push(0x10);
    chunk.extend_from_slice(&[0x81, 0x80, 0x00]); // end_timestamp_ms = 1 in 3 bytes.
    ld(2, &chunk, &mut chunks);
    ld(5, &chunks, &mut query_frame);
    ld(50, &packed, &mut query_frame);
    vi(51, 0, &mut query_frame);

    let expected = ingesterpb::QueryStreamResponse::decode(query_frame.as_slice()).unwrap();
    assert!(expected.is_end_of_series_stream);
    assert_eq!(expected.streaming_series[0].chunk_count, 1);
    assert_eq!(expected.streaming_series_chunks[0].series_index, 1);
    assert_eq!(
        expected.streaming_series_chunks[0].chunks[0].end_timestamp_ms,
        1
    );
    let raw = RawQueryStreamFrame::decode(Bytes::from(query_frame)).unwrap();
    assert_eq!(raw.encoded_len(), expected.encoded_len());
    assert_query_owned_matches_prost(raw, &expected);
}

#[test]
fn raw_decoders_are_deterministic_across_repeated_decodes() {
    let store_frame = store_response_with(storepb::series_response::Result::ResponseHints(
        storepb::SeriesResponseHints {
            queried_blocks: vec![
                storepb::Block { id: "b".into() },
                storepb::Block { id: "a".into() },
            ],
        },
    ));
    let query_frame = query_response_with(sample_query_series(), sample_query_chunks(), true);

    for _ in 0..8 {
        let store_a = RawSeriesResponse::decode(store_frame.clone()).unwrap();
        let store_b = RawSeriesResponse::decode(store_frame.clone()).unwrap();
        assert_eq!(store_a.result(), store_b.result());
        assert_eq!(store_a.series_len(), store_b.series_len());

        let query_a = RawQueryStreamFrame::decode(query_frame.clone()).unwrap();
        let query_b = RawQueryStreamFrame::decode(query_frame.clone()).unwrap();
        assert_eq!(query_a.parsed(), query_b.parsed());
    }
}

#[test]
fn raw_decode_frame_round_trip() {
    let store_frame: Bytes = b"\x12\x03foo".to_vec().into();
    let raw = RawSeriesResponse::decode(store_frame.clone()).unwrap();
    assert_eq!(raw.frame(), &store_frame);
    assert_eq!(raw.into_frame(), store_frame);

    let query_frame: Bytes = b"\x20\x01".to_vec().into();
    let raw = RawQueryStreamFrame::decode(query_frame.clone()).unwrap();
    let (frame, parsed) = raw.into_parts();
    assert_eq!(frame, query_frame);
    assert!(parsed.is_end_of_series_stream);
}

fn wire_test_key(field: u32, wire_type: ProstWireType, out: &mut Vec<u8>) {
    encode_key(field, wire_type, out);
}

fn wire_test_wrong(field: u32, wire_type: ProstWireType) -> Vec<u8> {
    let mut out = Vec::new();
    wire_test_key(field, wire_type, &mut out);
    match wire_type {
        ProstWireType::Varint => encode_varint(1, &mut out),
        ProstWireType::SixtyFourBit => out.extend_from_slice(&1u64.to_le_bytes()),
        ProstWireType::ThirtyTwoBit => out.extend_from_slice(&1u32.to_le_bytes()),
        ProstWireType::LengthDelimited => encode_varint(0, &mut out),
        ProstWireType::StartGroup => {
            encode_key(field, ProstWireType::EndGroup, &mut out);
        }
        ProstWireType::EndGroup => {}
    }
    out
}

fn wire_test_assert_store_reject(frame: Vec<u8>) {
    assert!(
        storepb::SeriesResponse::decode(frame.as_slice()).is_err(),
        "prost must reject wrong wire type: {frame:02x?}"
    );
    assert!(
        RawSeriesResponse::decode(Bytes::from(frame.clone())).is_err(),
        "raw must reject wrong wire type: {frame:02x?}"
    );
}

fn wire_test_assert_query_reject(frame: Vec<u8>) {
    assert!(
        ingesterpb::QueryStreamResponse::decode(frame.as_slice()).is_err(),
        "prost must reject wrong wire type: {frame:02x?}"
    );
    assert!(
        RawQueryStreamFrame::decode(Bytes::from(frame.clone())).is_err(),
        "raw must reject wrong wire type: {frame:02x?}"
    );
}

#[test]
fn standalone_label_parsers_reject_length_delimited_tag_two() {
    let mut pairs = Vec::new();
    let mut ranges = Vec::new();
    let store_batch = wire_test_wrong(2, ProstWireType::LengthDelimited);
    assert!(
        RawSeriesResponse::decode_all_series_pairs_from_batch_payload(
            &store_batch,
            &mut pairs,
            &mut ranges,
        )
        .is_err()
    );

    let query_series = wire_test_wrong(2, ProstWireType::LengthDelimited);
    assert!(query_stream_dec::lossy_label_pairs(&query_series).is_err());
}

#[test]
fn known_fields_with_wrong_wire_types_are_rejected_at_all_levels() {
    for tag in [2, 4, 5, 6, 7, 8] {
        wire_test_assert_store_reject(wire_test_wrong(tag, ProstWireType::Varint));
        wire_test_assert_store_reject(wire_test_wrong(tag, ProstWireType::SixtyFourBit));
        wire_test_assert_store_reject(wire_test_wrong(tag, ProstWireType::ThirtyTwoBit));
    }
    wire_test_assert_query_reject(wire_test_wrong(3, ProstWireType::Varint));
    wire_test_assert_query_reject(wire_test_wrong(4, ProstWireType::LengthDelimited));
    wire_test_assert_query_reject(wire_test_wrong(5, ProstWireType::ThirtyTwoBit));

    // Unknown field numbers retain arbitrary wire types and must still be skipped.
    for frame in [
        wire_test_wrong(99, ProstWireType::Varint),
        wire_test_wrong(98, ProstWireType::SixtyFourBit),
        wire_test_wrong(97, ProstWireType::ThirtyTwoBit),
        wire_test_wrong(96, ProstWireType::LengthDelimited),
    ] {
        assert!(storepb::SeriesResponse::decode(frame.as_slice()).is_ok());
        assert!(RawSeriesResponse::decode(Bytes::from(frame.clone())).is_ok());
        assert!(ingesterpb::QueryStreamResponse::decode(frame.as_slice()).is_ok());
        assert!(RawQueryStreamFrame::decode(Bytes::from(frame)).is_ok());
    }

    // StreamingSeriesBatch.series and is_end_of_series_stream.
    wire_test_assert_store_reject({
        let mut batch = wire_test_wrong(1, ProstWireType::Varint);
        batch.extend(wire_test_wrong(2, ProstWireType::LengthDelimited));
        let mut frame = Vec::new();
        ld(5, &batch, &mut frame);
        frame
    });
    // StreamingChunksBatch.series.
    wire_test_assert_store_reject({
        let mut frame = Vec::new();
        ld(6, &wire_test_wrong(1, ProstWireType::Varint), &mut frame);
        frame
    });
    // StreamingChunks.series_index and chunks.
    wire_test_assert_store_reject({
        let mut entry = wire_test_wrong(1, ProstWireType::LengthDelimited);
        entry.extend(wire_test_wrong(2, ProstWireType::Varint));
        let mut batch = Vec::new();
        ld(1, &entry, &mut batch);
        let mut frame = Vec::new();
        ld(6, &batch, &mut frame);
        frame
    });
    // AggrChunk.min_time and raw.
    wire_test_assert_store_reject({
        let mut agg = wire_test_wrong(1, ProstWireType::LengthDelimited);
        agg.extend(wire_test_wrong(3, ProstWireType::Varint));
        let mut entry = Vec::new();
        ld(2, &agg, &mut entry);
        let mut batch = Vec::new();
        ld(1, &entry, &mut batch);
        let mut frame = Vec::new();
        ld(6, &batch, &mut frame);
        frame
    });
    // Chunk.type and data.
    wire_test_assert_store_reject({
        let mut chunk = wire_test_wrong(1, ProstWireType::LengthDelimited);
        chunk.extend(wire_test_wrong(2, ProstWireType::Varint));
        let mut agg = Vec::new();
        ld(3, &chunk, &mut agg);
        let mut entry = Vec::new();
        ld(2, &agg, &mut entry);
        let mut batch = Vec::new();
        ld(1, &entry, &mut batch);
        let mut frame = Vec::new();
        ld(6, &batch, &mut frame);
        frame
    });
    // ResponseHints.queried_blocks and Block.id.
    wire_test_assert_store_reject({
        let mut frame = Vec::new();
        ld(8, &wire_test_wrong(1, ProstWireType::Varint), &mut frame);
        frame
    });
    wire_test_assert_store_reject({
        let block = wire_test_wrong(1, ProstWireType::Varint);
        let mut hints = Vec::new();
        ld(1, &block, &mut hints);
        let mut frame = Vec::new();
        ld(8, &hints, &mut frame);
        frame
    });
    // Stats.fetched_index_bytes.
    wire_test_assert_store_reject({
        let mut frame = Vec::new();
        ld(
            4,
            &wire_test_wrong(1, ProstWireType::LengthDelimited),
            &mut frame,
        );
        frame
    });

    // QueryStreamSeries.labels and chunk_count.
    wire_test_assert_query_reject({
        let mut series = wire_test_wrong(1, ProstWireType::Varint);
        series.extend(wire_test_wrong(2, ProstWireType::LengthDelimited));
        let mut frame = Vec::new();
        ld(3, &series, &mut frame);
        frame
    });
    // LabelPair bytes fields.
    wire_test_assert_query_reject({
        let mut label = wire_test_wrong(1, ProstWireType::Varint);
        label.extend(wire_test_wrong(2, ProstWireType::SixtyFourBit));
        let mut series = Vec::new();
        ld(1, &label, &mut series);
        let mut frame = Vec::new();
        ld(3, &series, &mut frame);
        frame
    });
    // QueryStreamSeriesChunks.series_index and chunks.
    wire_test_assert_query_reject({
        let mut entry = wire_test_wrong(1, ProstWireType::LengthDelimited);
        entry.extend(wire_test_wrong(2, ProstWireType::Varint));
        let mut frame = Vec::new();
        ld(5, &entry, &mut frame);
        frame
    });
    // Query Chunk fields.
    wire_test_assert_query_reject({
        let mut chunk = wire_test_wrong(1, ProstWireType::LengthDelimited);
        chunk.extend(wire_test_wrong(4, ProstWireType::Varint));
        let mut entry = Vec::new();
        ld(2, &chunk, &mut entry);
        let mut frame = Vec::new();
        ld(5, &entry, &mut frame);
        frame
    });
}

fn wire_test_group(tag: u32, depth: usize) -> Vec<u8> {
    assert!(depth > 0);
    let mut out = Vec::new();
    encode_key(tag, ProstWireType::StartGroup, &mut out);
    if depth > 1 {
        out.extend_from_slice(&wire_test_group(tag, depth - 1));
    }
    encode_key(tag, ProstWireType::EndGroup, &mut out);
    out
}

#[test]
fn recursion_limit_100_passes_and_101_fails_top_and_nested() {
    // Top-level unknown groups: 100 nested groups pass, 101 fails.
    let frame = wire_test_group(99, 100);
    assert!(storepb::SeriesResponse::decode(frame.as_slice()).is_ok());
    assert!(RawSeriesResponse::decode(Bytes::from(frame.clone())).is_ok());
    assert!(ingesterpb::QueryStreamResponse::decode(frame.as_slice()).is_ok());
    assert!(RawQueryStreamFrame::decode(Bytes::from(frame)).is_ok());
    let frame = wire_test_group(99, 101);
    assert!(storepb::SeriesResponse::decode(frame.as_slice()).is_err());
    assert!(RawSeriesResponse::decode(Bytes::from(frame.clone())).is_err());
    assert!(ingesterpb::QueryStreamResponse::decode(frame.as_slice()).is_err());
    assert!(RawQueryStreamFrame::decode(Bytes::from(frame)).is_err());

    // The same budget is shared into Store LabelAdapter and QueryStream LabelPair.
    let mut label = Vec::new();
    ld(1, b"name", &mut label);
    ld(2, b"value", &mut label);
    label.extend(wire_test_group(99, 97));
    let mut series = Vec::new();
    ld(1, &label, &mut series);
    let mut batch = Vec::new();
    ld(1, &series, &mut batch);
    let mut frame = Vec::new();
    ld(5, &batch, &mut frame);
    assert!(storepb::SeriesResponse::decode(frame.as_slice()).is_ok());
    assert!(RawSeriesResponse::decode(Bytes::from(frame)).is_ok());

    let mut label = Vec::new();
    ld(1, b"name", &mut label);
    label.extend(wire_test_group(99, 98));
    let mut series = Vec::new();
    ld(1, &label, &mut series);
    let mut batch = Vec::new();
    ld(1, &series, &mut batch);
    let mut frame = Vec::new();
    ld(5, &batch, &mut frame);
    assert!(storepb::SeriesResponse::decode(frame.as_slice()).is_err());
    assert!(RawSeriesResponse::decode(Bytes::from(frame)).is_err());

    let mut label = Vec::new();
    ld(1, b"name", &mut label);
    ld(2, b"value", &mut label);
    label.extend(wire_test_group(99, 98));
    let mut series = Vec::new();
    ld(1, &label, &mut series);
    let mut frame = Vec::new();
    ld(3, &series, &mut frame);
    assert!(ingesterpb::QueryStreamResponse::decode(frame.as_slice()).is_ok());
    assert!(RawQueryStreamFrame::decode(Bytes::from(frame)).is_ok());

    let mut label = Vec::new();
    ld(1, b"name", &mut label);
    label.extend(wire_test_group(99, 99));
    let mut series = Vec::new();
    ld(1, &label, &mut series);
    let mut frame = Vec::new();
    ld(3, &series, &mut frame);
    assert!(ingesterpb::QueryStreamResponse::decode(frame.as_slice()).is_err());
    assert!(RawQueryStreamFrame::decode(Bytes::from(frame)).is_err());
}

#[test]
fn all_empty_series_decode_without_eager_label_pair_reserve() {
    let series = vec![storepb::StreamingSeries { labels: Vec::new() }; 100_000];
    let frame = store_response_with(storepb::series_response::Result::StreamingSeries(
        storepb::StreamingSeriesBatch {
            series,
            is_end_of_series_stream: true,
        },
    ));
    let raw = RawSeriesResponse::decode(frame).unwrap();
    let mut pairs = Vec::new();
    let mut ranges = Vec::new();
    raw.decode_all_series_pairs(&mut pairs, &mut ranges)
        .unwrap();
    assert_eq!(ranges.len(), 100_000);
    assert!(pairs.is_empty());
    assert!(
        pairs.capacity() < 100_000,
        "speculative pair reserve must stay bounded: {}",
        pairs.capacity()
    );
}
