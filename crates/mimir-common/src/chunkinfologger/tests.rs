use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

use super::debugheader::{
    chunk_info_logging_from_context, context_with_chunk_info_logging,
    is_chunk_info_logging_enabled, DebugHeaderExtractor, CHUNK_INFO_LOGGING_HEADER,
};
use super::{
    crc32_ieee, format_chunk, ChunkInfoLogger, IngesterChunk, LabelSet, StoreGatewayAggrChunk,
    MAX_SIZE,
};
use crate::logging::{LogLevel, Logger};
use crate::propagation::{Context, Extractor, HttpHeaderCarrier};

#[derive(Clone, Default)]
struct TestLogger {
    logs: Arc<Mutex<Vec<HashMap<String, String>>>>,
}

impl TestLogger {
    fn new() -> Self {
        Self::default()
    }

    fn logs(&self) -> Vec<HashMap<String, String>> {
        self.logs.lock().clone()
    }
}

impl Logger for TestLogger {
    fn log(&self, _level: LogLevel, kvs: &[(&str, &str)]) {
        let mut log = HashMap::new();
        for (key, value) in kvs {
            assert!(!log.contains_key(*key), "duplicate key {key}");
            log.insert((*key).to_string(), (*value).to_string());
        }
        self.logs.lock().push(log);
    }
}

fn series1_labels() -> LabelSet {
    LabelSet::from_pairs([("__name__", "test_series"), ("series_id", "series1")])
}

fn series2_labels() -> LabelSet {
    LabelSet::from_pairs([("__name__", "test_series"), ("series_id", "series2")])
}

fn ingester_chunks() -> Vec<IngesterChunk> {
    vec![
        IngesterChunk {
            start_timestamp_ms: 1000,
            end_timestamp_ms: 2000,
            data: b"data1".to_vec(),
        },
        IngesterChunk {
            start_timestamp_ms: 2000,
            end_timestamp_ms: 4000,
            data: b"data2".to_vec(),
        },
    ]
}

fn store_gateway_chunks() -> Vec<StoreGatewayAggrChunk> {
    vec![
        StoreGatewayAggrChunk {
            min_time: 1000,
            max_time: 2000,
            data: b"data1".to_vec(),
        },
        StoreGatewayAggrChunk {
            min_time: 2000,
            max_time: 4000,
            data: b"data2".to_vec(),
        },
    ]
}

fn assert_json_eq(expected: &str, actual: &str) {
    assert_eq!(expected, actual);
    let _: serde_json::Value = serde_json::from_str(actual).unwrap();
}

// Upstream: pkg/util/chunkinfologger/chunkinfologger_test.go::TestChunkFormatter_IngesterChunk
#[test]
fn test_chunk_formatter_ingester_chunk() {
    let logger = TestLogger::new();
    let mut formatter = ChunkInfoLogger::new(
        "test",
        "123",
        "456",
        Arc::new(logger.clone()),
        vec!["series_id".to_string()],
    );
    formatter.start_series(&series1_labels());
    formatter.format_ingester_chunk_info("source1", &ingester_chunks());
    formatter.end_series(false);
    formatter.start_series(&series2_labels());
    formatter.format_ingester_chunk_info("source1", &ingester_chunks()[..1]);
    formatter.format_ingester_chunk_info("source2", &ingester_chunks()[1..]);
    formatter.end_series(true);

    let expected = r#"{"series1":{"source1":["1:1:5:57ca2ca6","2:2:5:cec37d1c"]},"series2":{"source1":["1:1:5:57ca2ca6"],"source2":["2:2:5:cec37d1c"]}}"#;
    let logs = logger.logs();
    assert_eq!(1, logs.len());
    assert_eq!("test", logs[0]["msg"]);
    assert_eq!("true", logs[0]["chunkinfo"]);
    assert_eq!("123", logs[0]["traceId"]);
    assert_eq!("456", logs[0]["spanId"]);
    assert_json_eq(expected, &logs[0]["info"]);
}

// Upstream: pkg/util/chunkinfologger/chunkinfologger_test.go::TestChunkFormatter_StoreGatewayChunk
#[test]
fn test_chunk_formatter_store_gateway_chunk() {
    let logger = TestLogger::new();
    let mut formatter = ChunkInfoLogger::new(
        "test",
        "123",
        "456",
        Arc::new(logger.clone()),
        vec!["series_id".to_string()],
    );
    formatter.start_series(&series1_labels());
    formatter.format_store_gateway_chunk_info("source1", &store_gateway_chunks());
    formatter.end_series(false);
    formatter.start_series(&series2_labels());
    formatter.format_store_gateway_chunk_info("source1", &store_gateway_chunks()[..1]);
    formatter.format_store_gateway_chunk_info("source2", &store_gateway_chunks()[1..]);
    formatter.end_series(true);

    let expected = r#"{"series1":{"source1":["1:1:5:57ca2ca6","2:2:5:cec37d1c"]},"series2":{"source1":["1:1:5:57ca2ca6"],"source2":["2:2:5:cec37d1c"]}}"#;
    let logs = logger.logs();
    assert_json_eq(expected, &logs[0]["info"]);
}

// Upstream: pkg/util/chunkinfologger/chunkinfologger_test.go::TestChunkFormatter_NilChunks
#[test]
fn test_chunk_formatter_nil_chunks() {
    let logger = TestLogger::new();
    let mut formatter = ChunkInfoLogger::new(
        "test",
        "123",
        "456",
        Arc::new(logger.clone()),
        vec!["series_id".to_string()],
    );
    formatter.start_series(&series1_labels());
    formatter.format_ingester_chunk_info("source1", &[]);
    formatter.end_series(true);

    let expected = r#"{"series1":{"source1":[]}}"#;
    let logs = logger.logs();
    assert_json_eq(expected, &logs[0]["info"]);
}

// Upstream: pkg/util/chunkinfologger/chunkinfologger_test.go::TestChunkFormatter_MultipleLabels
#[test]
fn test_chunk_formatter_multiple_labels() {
    let logger = TestLogger::new();
    let mut formatter = ChunkInfoLogger::new(
        "test",
        "123",
        "456",
        Arc::new(logger.clone()),
        vec!["__name__".to_string(), "series_id".to_string()],
    );
    formatter.start_series(&series1_labels());
    formatter.format_ingester_chunk_info("source1", &ingester_chunks()[..1]);
    formatter.end_series(true);

    let expected = r#"{"test_series,series1":{"source1":["1:1:5:57ca2ca6"]}}"#;
    let logs = logger.logs();
    assert_json_eq(expected, &logs[0]["info"]);
}

// Upstream: pkg/util/chunkinfologger/chunkinfologger_test.go::TestChunkFormatter_MaxSize
#[test]
fn test_chunk_formatter_max_size() {
    let logger = TestLogger::new();
    let mut formatter = ChunkInfoLogger::new(
        "test",
        "123",
        "456",
        Arc::new(logger.clone()),
        vec!["series_id".to_string()],
    );
    for i in 0..MAX_SIZE as i64 {
        let labels = LabelSet::from_pairs([("series_id", format!("series{i}"))]);
        formatter.start_series(&labels);
        formatter.format_ingester_chunk_info(
            "source1",
            &[IngesterChunk {
                start_timestamp_ms: 2000 * i,
                end_timestamp_ms: 2000 * i + 1000,
                data: b"data1".to_vec(),
            }],
        );
        formatter.end_series(false);
        if logger.logs().len() > 1 {
            break;
        }
    }
    let logs = logger.logs();
    assert_eq!(2, logs.len());
    for log in logs {
        assert!(serde_json::from_str::<serde_json::Value>(&log["info"]).is_ok());
    }
}

// Upstream: pkg/util/chunkinfologger/chunkinfologger_test.go::TestChunkFormatter_LogSelect
#[test]
fn test_chunk_formatter_log_select() {
    let logger = TestLogger::new();
    let mut formatter = ChunkInfoLogger::new(
        "test",
        "123",
        "456",
        Arc::new(logger.clone()),
        vec!["series_id".to_string()],
    );
    formatter.log_select("test", 1000, 2000);

    let logs = logger.logs();
    assert_eq!(1, logs.len());
    assert_eq!("test", logs[0]["msg"]);
    assert_eq!("true", logs[0]["chunkinfo"]);
    assert_eq!("123", logs[0]["traceId"]);
    assert_eq!("456", logs[0]["spanId"]);
    assert_eq!("1000", logs[0]["minT"]);
    assert_eq!("2000", logs[0]["maxT"]);
}

// Upstream: pkg/util/chunkinfologger/debugheader_test.go::TestChunkInfoLoggerExtractor
#[test]
fn test_chunk_info_logger_extractor() {
    let test_cases = [
        ("no headers", vec![], false, vec![]),
        ("single value", vec!["foo"], true, vec!["foo"]),
        ("multiple values", vec!["foo,bar"], true, vec!["foo", "bar"]),
    ];

    for (name, header_values, expected_enabled, expected_labels) in test_cases {
        let mut headers = hyper::HeaderMap::new();
        for value in header_values {
            headers.append(
                CHUNK_INFO_LOGGING_HEADER,
                hyper::header::HeaderValue::from_str(value).unwrap(),
            );
        }
        let extractor = DebugHeaderExtractor;
        let ctx = extractor
            .extract_from_carrier(&Context::background(), &HttpHeaderCarrier(headers))
            .unwrap();
        assert_eq!(
            expected_enabled,
            is_chunk_info_logging_enabled(&ctx),
            "{name}"
        );
        assert_eq!(
            expected_labels
                .into_iter()
                .map(str::to_string)
                .collect::<Vec<_>>(),
            chunk_info_logging_from_context(&ctx),
            "{name}"
        );

        if expected_enabled {
            let stored = context_with_chunk_info_logging(&Context::background(), vec!["x".into()]);
            assert_eq!(
                vec!["x".to_string()],
                chunk_info_logging_from_context(&stored)
            );
        }
    }
}

#[test]
fn test_crc32_ieee_matches_go_vectors() {
    assert_eq!(0x57ca_2ca6, crc32_ieee(b"data1"));
    assert_eq!(0xcec3_7d1c, crc32_ieee(b"data2"));
    assert_eq!("1:1:5:57ca2ca6", format_chunk(1000, 2000, b"data1"));
}

#[test]
fn test_label_set_get_and_set() {
    let mut labels = LabelSet::new();
    assert_eq!("", labels.get("missing"));
    labels.set("a", "1");
    labels.set("b", "2");
    labels.set("a", "3");
    assert_eq!("3", labels.get("a"));
    assert_eq!("2", labels.get("b"));
    assert_eq!(2, labels.len());
    assert!(!labels.is_empty());
}
