//! Ported upstream tests for `pkg/storegateway/storepb` and `pkg/storegateway/storegatewaypb`.

use mimir_proto::storepb;
use mimir_proto::storepb::{
    new_hints_series_response, new_stats_response, new_streaming_chunks_estimate,
    new_streaming_chunks_response, new_streaming_series_response, AggrChunk, Block,
};

// Upstream: pkg/storegateway/storepb/custom_test.go::TestAggrChunk_GetChunkEncoding
#[test]
fn upstream_storepb_test_aggr_chunk_get_chunk_encoding() {
    let cases = [
        (
            "XOR",
            storepb::chunk::Encoding::Chunk_XOR as i32,
            Some(storepb::ChunkEncoding::PrometheusXorChunk),
        ),
        (
            "Histogram",
            storepb::chunk::Encoding::Chunk_Histogram as i32,
            Some(storepb::ChunkEncoding::PrometheusHistogramChunk),
        ),
        (
            "FloatHistogram",
            storepb::chunk::Encoding::Chunk_FloatHistogram as i32,
            Some(storepb::ChunkEncoding::PrometheusFloatHistogramChunk),
        ),
        (
            "XOR2",
            storepb::chunk::Encoding::Chunk_XOR2 as i32,
            Some(storepb::ChunkEncoding::PrometheusXor2Chunk),
        ),
        (
            "HistogramST",
            storepb::chunk::Encoding::Chunk_HistogramST as i32,
            Some(storepb::ChunkEncoding::PrometheusHistogramSTChunk),
        ),
        (
            "FloatHistogramST",
            storepb::chunk::Encoding::Chunk_FloatHistogramST as i32,
            Some(storepb::ChunkEncoding::PrometheusFloatHistogramSTChunk),
        ),
        ("unknown encoding returns false", 99, None),
    ];
    for (name, raw_type, expected) in cases {
        let chunk = AggrChunk {
            min_time: 0,
            max_time: 0,
            raw: storepb::Chunk {
                r#type: raw_type,
                data: Default::default(),
            },
        };
        assert_eq!(chunk.get_chunk_encoding(), expected, "case {name}");
    }
}

// Upstream: pkg/storegateway/storepb/custom.go::NewStatsResponse (custom helper coverage)
#[test]
fn upstream_storepb_custom_new_stats_response() {
    let response = new_stats_response(123);
    match response.result {
        Some(storepb::series_response::Result::Stats(stats)) => {
            assert_eq!(stats.fetched_index_bytes, 123);
        }
        other => panic!("unexpected result: {other:?}"),
    }
}

// Upstream: pkg/storegateway/storepb/custom.go::NewStreamingSeriesResponse (custom helper coverage)
#[test]
fn upstream_storepb_custom_new_streaming_series_response() {
    let batch = storepb::StreamingSeriesBatch {
        series: vec![storepb::StreamingSeries {
            labels: vec![mimir_proto::compat::LabelAdapter::new("job", "mimir")],
        }],
        is_end_of_series_stream: true,
    };
    match new_streaming_series_response(batch.clone()).result {
        Some(storepb::series_response::Result::StreamingSeries(got)) => assert_eq!(got, batch),
        other => panic!("unexpected result: {other:?}"),
    }
}

// Upstream: pkg/storegateway/storepb/custom.go::NewStreamingChunksResponse (custom helper coverage)
#[test]
fn upstream_storepb_custom_new_streaming_chunks_response() {
    let batch = storepb::StreamingChunksBatch {
        series: vec![storepb::StreamingChunks {
            series_index: 7,
            chunks: vec![AggrChunk {
                min_time: 1,
                max_time: 2,
                raw: storepb::Chunk {
                    r#type: 0,
                    data: bytes::Bytes::from_static(b"chunk"),
                },
            }],
        }],
    };
    match new_streaming_chunks_response(batch.clone()).result {
        Some(storepb::series_response::Result::StreamingChunks(got)) => assert_eq!(got, batch),
        other => panic!("unexpected result: {other:?}"),
    }
}

// Upstream: pkg/storegateway/storepb/custom.go::NewStreamingChunksEstimate (custom helper coverage)
#[test]
fn upstream_storepb_custom_new_streaming_chunks_estimate() {
    match new_streaming_chunks_estimate(42).result {
        Some(storepb::series_response::Result::StreamingChunksEstimate(est)) => {
            assert_eq!(est.estimated_chunk_count, 42);
        }
        other => panic!("unexpected result: {other:?}"),
    }
}

// Upstream: pkg/storegateway/storepb/custom.go::NewHintsSeriesResponse (custom helper coverage)
#[test]
fn upstream_storepb_custom_new_hints_series_response() {
    let mut hints = storepb::SeriesResponseHints::default();
    hints.add_queried_block("01ARZ3NDEKTSV4RRFFQ69G5FAV");
    hints.add_queried_block("01ARZ3NDEKTSV4RRFFQ69G5FAW");
    assert_eq!(
        hints.queried_blocks,
        vec![
            Block {
                id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string()
            },
            Block {
                id: "01ARZ3NDEKTSV4RRFFQ69G5FAW".to_string()
            }
        ]
    );
    match new_hints_series_response(hints.clone()).result {
        Some(storepb::series_response::Result::ResponseHints(got)) => assert_eq!(got, hints),
        other => panic!("unexpected result: {other:?}"),
    }

    let mut names = storepb::LabelNamesResponseHints::default();
    names.add_queried_block("block-a");
    assert_eq!(names.queried_blocks[0].id, "block-a");

    let mut values = storepb::LabelValuesResponseHints::default();
    values.add_queried_block("block-b");
    assert_eq!(values.queried_blocks[0].id, "block-b");

    let mut search = storepb::SearchResponseHints::default();
    search.add_queried_block("block-c");
    assert_eq!(search.queried_blocks[0].id, "block-c");
}

// Upstream: pkg/storegateway/storepb/custom.go::PromMatchersToMatchers (custom helper coverage)
#[test]
fn upstream_storepb_custom_prom_matchers_to_matchers() {
    use mimir_proto::client::compat::{PromLabelMatcher, PromMatchType};
    let matchers = vec![
        PromLabelMatcher::new(PromMatchType::MatchEqual, "__name__", "up").unwrap(),
        PromLabelMatcher::new(PromMatchType::MatchNotEqual, "job", "a").unwrap(),
        PromLabelMatcher::new(PromMatchType::MatchRegexp, "instance", "b.*").unwrap(),
        PromLabelMatcher::new(PromMatchType::MatchNotRegexp, "zone", "c.*").unwrap(),
    ];
    let converted = storepb::prom_matchers_to_matchers(&matchers).unwrap();
    assert_eq!(converted.len(), 4);
    assert_eq!(
        converted[0].r#type,
        storepb::label_matcher::Type::LabelMatcher_EQ as i32
    );
    assert_eq!(converted[0].name, "__name__");
    assert_eq!(converted[0].value, "up");
    assert_eq!(
        converted[1].r#type,
        storepb::label_matcher::Type::LabelMatcher_NEQ as i32
    );
    assert_eq!(
        converted[2].r#type,
        storepb::label_matcher::Type::LabelMatcher_RE as i32
    );
    assert_eq!(
        converted[3].r#type,
        storepb::label_matcher::Type::LabelMatcher_NRE as i32
    );
}

// Upstream: pkg/storegateway/storepb/custom.go::MatchersToPromMatchers (custom helper coverage)
#[test]
fn upstream_storepb_custom_matchers_to_prom_matchers() {
    use mimir_proto::client::compat::PromMatchType;
    let matchers = vec![
        storepb::LabelMatcher {
            r#type: storepb::label_matcher::Type::LabelMatcher_EQ as i32,
            name: "__name__".to_string(),
            value: "up".to_string(),
        },
        storepb::LabelMatcher {
            r#type: storepb::label_matcher::Type::LabelMatcher_RE as i32,
            name: "instance".to_string(),
            value: "b.*".to_string(),
        },
    ];
    let converted = storepb::matchers_to_prom_matchers(&matchers).unwrap();
    assert_eq!(converted.len(), 2);
    assert_eq!(converted[0].match_type, PromMatchType::MatchEqual);
    assert_eq!(converted[1].match_type, PromMatchType::MatchRegexp);
    assert!(storepb::matchers_to_prom_matchers(&[storepb::LabelMatcher {
        r#type: 99,
        name: "bad".to_string(),
        value: "bad".to_string(),
    }])
    .is_err());
}

// Upstream: pkg/storegateway/storepb/custom.go::EmptySeriesSet (custom helper coverage)
#[test]
fn upstream_storepb_custom_empty_series_set_shape() {
    // The Rust crate has no SeriesSet trait; verify the corresponding response
    // constructions stay empty.
    let batch = storepb::StreamingSeriesBatch::default();
    assert!(batch.series.is_empty());
    assert!(!batch.is_end_of_series_stream);
}
