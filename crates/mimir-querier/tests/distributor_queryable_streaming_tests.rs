#![allow(warnings)]

//! Tests for pkg/querier/distributor_queryable_streaming.go.

use std::sync::Arc;

use bytes::Bytes;
use mimir_proto::client::streaming::{
    MemoryConsumptionTracker, QueryLimiter, QueryMetrics, QueryStreamClient,
    SeriesChunksStreamReader, StreamError,
};
use mimir_proto::ingesterpb::{Chunk, QueryStreamResponse, QueryStreamSeriesChunks};
use mimir_querier::batch::new_chunk_merge_iterator;
use mimir_querier::distributor_queryable::{
    chunks_from_wire, StreamingChunkSeries, StreamingChunkSeriesContext,
};
use mimir_querier::stats::SafeStats;
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair};
use mimir_storage::series::{Labels, Series, SeriesIterator, ValueType};
use tokio::sync::{watch, Mutex};

struct MockQueryStreamClient {
    batches: Vec<Vec<QueryStreamSeriesChunks>>,
}

#[tonic::async_trait]
impl QueryStreamClient for MockQueryStreamClient {
    async fn recv(&mut self) -> Result<Option<QueryStreamResponse>, StreamError> {
        if self.batches.is_empty() {
            return Ok(None);
        }
        let batch = self.batches.remove(0);
        Ok(Some(QueryStreamResponse {
            streaming_series_chunks: batch,
            ..Default::default()
        }))
    }

    fn close_send(&mut self) {}
}

fn create_test_chunk(time: i64, value: f64) -> Chunk {
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
    data.add(SamplePair {
        timestamp: time,
        value,
    })
    .unwrap();
    Chunk {
        start_timestamp_ms: i64::MIN,
        end_timestamp_ms: i64::MAX,
        encoding: Encoding::PrometheusXorChunk as i32,
        data: Bytes::from(data.marshal().unwrap()),
    }
}

fn create_test_stream_reader(
    batches: Vec<Vec<QueryStreamSeriesChunks>>,
) -> Arc<Mutex<SeriesChunksStreamReader>> {
    let series_count = batches.iter().map(Vec::len).sum();
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let client = Box::new(MockQueryStreamClient { batches });
    let mut reader = SeriesChunksStreamReader::new(
        cancel_rx,
        client,
        "ingester",
        series_count,
        Arc::new(QueryLimiter::new(0, 0, 0, 0)),
        Arc::new(MemoryConsumptionTracker::unlimited()),
        Arc::new(|| {}),
    );
    reader.start_buffering();
    Arc::new(Mutex::new(reader))
}

fn test_context() -> Arc<StreamingChunkSeriesContext> {
    Arc::new(StreamingChunkSeriesContext {
        query_metrics: Arc::new(QueryMetrics::new(None)),
        query_stats: Arc::new(SafeStats::default()),
    })
}

fn values(iterator: &mut dyn SeriesIterator) -> Vec<(i64, f64)> {
    let mut out = Vec::new();
    loop {
        match iterator.next() {
            ValueType::None => break,
            ValueType::Float => out.push(iterator.at()),
            other => panic!("unexpected value type {other:?}"),
        }
    }
    out
}

// Upstream: pkg/querier/distributor_queryable_streaming_test.go::TestStreamingChunkSeries_HappyPath
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_streaming_chunk_series_happy_path() {
    let first = create_test_chunk(1500, 1.23);
    let second = create_test_chunk(2000, 4.56);
    let both = create_test_chunk(2500, 7.89);
    let context = test_context();
    let series = StreamingChunkSeries {
        labels: Labels::from_strings(&["the-name", "the-value"]),
        sources: vec![
            mimir_distributor::query::StreamingSeriesSource {
                series_index: 0,
                stream_reader: create_test_stream_reader(vec![vec![QueryStreamSeriesChunks {
                    series_index: 0,
                    chunks: vec![first.clone(), both.clone()],
                }]]),
            },
            mimir_distributor::query::StreamingSeriesSource {
                series_index: 0,
                stream_reader: create_test_stream_reader(vec![vec![QueryStreamSeriesChunks {
                    series_index: 0,
                    chunks: vec![second.clone(), both.clone()],
                }]]),
            },
        ],
        context: Arc::clone(&context),
        already_created: std::sync::atomic::AtomicBool::new(false),
        last_one: false,
    };

    let mut iterator = series.iterator();
    let mut actual_values = Vec::new();
    while iterator.next() != ValueType::None {
        actual_values.push(iterator.at());
    }
    assert!(iterator.err().is_none());

    let expected_chunks = chunks_from_wire(&labels(), &[first, second, both]).unwrap();
    let mut expected = new_chunk_merge_iterator(labels(), &expected_chunks);
    let mut expected_values = Vec::new();
    while expected.next() != ValueType::None {
        expected_values.push(expected.at());
    }
    assert_eq!(actual_values, expected_values);
    assert_eq!(
        actual_values,
        vec![(1500, 1.23), (2000, 4.56), (2500, 7.89)]
    );

    assert_eq!(context.query_stats.load_fetched_chunks(), 3);
    assert_eq!(context.query_stats.load_fetched_chunk_bytes(), 111);
    assert_eq!(context.query_metrics.ingester_chunks_total.get(), 4.0);
    assert_eq!(
        context.query_metrics.ingester_chunks_deduplicated.get(),
        1.0
    );
}

fn labels() -> Labels {
    Labels::from_strings(&["the-name", "the-value"])
}

// Upstream: pkg/querier/distributor_queryable_streaming_test.go::TestStreamingChunkSeries_StreamReaderReturnsError
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_streaming_chunk_series_stream_reader_returns_error() {
    let series = StreamingChunkSeries {
        labels: labels(),
        sources: vec![mimir_distributor::query::StreamingSeriesSource {
            series_index: 0,
            stream_reader: create_test_stream_reader(Vec::new()),
        }],
        context: test_context(),
        already_created: std::sync::atomic::AtomicBool::new(false),
        last_one: false,
    };
    let mut iterator = series.iterator();
    assert_eq!(
        iterator.err().map(|e| e.to_string()).as_deref(),
        Some("attempted to read series at index 0 from ingester chunks stream, but the stream has already been exhausted (was expecting 0 series)")
    );
    assert_eq!(iterator.next(), ValueType::None);
}

// Upstream: pkg/querier/distributor_queryable_streaming_test.go::TestStreamingChunkSeries_CreateIteratorTwice
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_streaming_chunk_series_create_iterator_twice() {
    let series = StreamingChunkSeries {
        labels: labels(),
        sources: vec![mimir_distributor::query::StreamingSeriesSource {
            series_index: 0,
            stream_reader: create_test_stream_reader(vec![vec![QueryStreamSeriesChunks {
                series_index: 0,
                chunks: vec![create_test_chunk(1500, 1.23)],
            }]]),
        }],
        context: test_context(),
        already_created: std::sync::atomic::AtomicBool::new(false),
        last_one: false,
    };

    let first = series.iterator();
    assert!(first.err().is_none());
    let second = series.iterator();
    assert_eq!(
        second.err().map(|e| e.to_string()).as_deref(),
        Some(
            r#"can't create iterator multiple times for the one streaming series ({"the-name"="the-value"})"#
        )
    );
}
