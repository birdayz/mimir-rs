#![allow(warnings)]

//! Tests for pkg/querier/block_streaming.go.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mimir_config::CompartmentsConfig;
use mimir_proto::client::streaming::{MemoryConsumptionTracker, QueryLimiter, QueryMetrics};
use mimir_proto::storepb::{
    new_streaming_chunks_estimate, new_streaming_chunks_response, AggrChunk, Chunk, SeriesResponse,
    StreamingChunks, StreamingChunksBatch,
};
use mimir_querier::block_streaming::{
    BlockStreamingQuerierSeriesSet, BlocksStoreQueryableMetrics, ChunkStreamReader,
    StoreGatewayStreamClient, StoreGatewayStreamReader, StreamContext, StreamError,
};
use mimir_querier::stats::SafeStats;
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair};
use mimir_storage::series::{Labels, SeriesIterator, SeriesSet};
use mimir_tsdb::chunkenc::ValueType;

#[derive(Clone, Debug, PartialEq)]
struct TestSample {
    t: i64,
    v: f64,
}

#[derive(Clone, Debug)]
struct TestSeries {
    lbls: Labels,
    values: Vec<TestSample>,
}

fn labels(value: &str) -> Labels {
    Labels::from_strings(&["foo", value])
}

fn create_chunk(time: i64, value: f64) -> AggrChunk {
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
    data.add(SamplePair {
        timestamp: time,
        value,
    })
    .unwrap();
    AggrChunk {
        min_time: time,
        max_time: time,
        raw: Chunk {
            r#type: mimir_proto::storepb::chunk::Encoding::Chunk_XOR as i32,
            data: data.marshal().unwrap().into(),
        },
    }
}

fn messages(estimated: u64, batches: &[StreamingChunksBatch]) -> Vec<SeriesResponse> {
    let mut out = vec![new_streaming_chunks_estimate(estimated)];
    for batch in batches {
        out.push(new_streaming_chunks_response(batch.clone()));
    }
    out
}

struct MockStoreGatewayClient {
    messages: Mutex<Vec<SeriesResponse>>,
    closed: Arc<AtomicBool>,
    context_cancelled: bool,
}

impl MockStoreGatewayClient {
    fn new(messages: Vec<SeriesResponse>, closed: Arc<AtomicBool>) -> Self {
        Self {
            messages: Mutex::new(messages),
            closed,
            context_cancelled: false,
        }
    }
}

impl StoreGatewayStreamClient for MockStoreGatewayClient {
    fn recv(&mut self) -> Result<Option<SeriesResponse>, StreamError> {
        if self.context_cancelled {
            return Err(StreamError::canceled("context canceled"));
        }
        let mut messages = self.messages.lock().unwrap();
        if messages.is_empty() {
            return Ok(None);
        }
        Ok(Some(messages.remove(0)))
    }
    fn close_send(&mut self) -> Result<(), StreamError> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

struct MockChunkStreamer {
    series: Vec<TestSeries>,
    next: Mutex<usize>,
    cause_error: bool,
}

fn new_reader(
    ctx: StreamContext,
    messages: Vec<SeriesResponse>,
    expected_series: usize,
    query_limiter: Arc<QueryLimiter>,
    memory_tracker: Arc<MemoryConsumptionTracker>,
    closed: Arc<AtomicBool>,
) -> Arc<StoreGatewayStreamReader> {
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(BlocksStoreQueryableMetrics::new(
        CompartmentsConfig::default(),
        Some(&registry),
    ));
    StoreGatewayStreamReader::new(
        ctx,
        Box::new(MockStoreGatewayClient::new(messages, closed)),
        expected_series,
        query_limiter,
        memory_tracker,
        Arc::new(SafeStats::default()),
        metrics,
        None,
    )
}

fn unlimited_limiter() -> Arc<QueryLimiter> {
    Arc::new(QueryLimiter::new(0, 0, 0, 0))
}
fn unlimited_memory() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn collect(iter: &mut Box<dyn SeriesIterator>) -> Vec<TestSample> {
    let mut out = Vec::new();
    while iter.next() != ValueType::None {
        let (t, v) = iter.at();
        out.push(TestSample { t, v });
    }
    out
}

fn test_series(value: &str, samples: &[(i64, f64)]) -> TestSeries {
    TestSeries {
        lbls: labels(value),
        values: samples.iter().map(|&(t, v)| TestSample { t, v }).collect(),
    }
}

fn wait_until(timeout: Duration, mut predicate: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    predicate()
}

// Upstream: pkg/querier/block_streaming_test.go::TestBlockStreamingQuerierSeriesSet
#[test]
fn test_block_streaming_querier_series_set() {
    let cases: Vec<(Vec<TestSeries>, Vec<TestSeries>, bool)> = vec![
        (
            vec![test_series("bar", &[(1, 1.0)])],
            vec![test_series("bar", &[(1, 1.0)])],
            false,
        ),
        (
            vec![
                test_series("bar1", &[(1, 1.0), (2, 1.0), (5, 10.0)]),
                test_series("bar2", &[(2, 2.0), (9, 2.0)]),
                test_series("bar3", &[(3, 3.0)]),
            ],
            vec![
                test_series("bar1", &[(1, 1.0), (2, 1.0), (5, 10.0)]),
                test_series("bar2", &[(2, 2.0), (9, 2.0)]),
                test_series("bar3", &[(3, 3.0)]),
            ],
            false,
        ),
        (
            vec![
                test_series("bar1", &[(1, 1.0), (2, 1.0), (5, 10.0)]),
                test_series("bar1", &[(6, 2.0), (9, 2.0)]),
                test_series("bar3", &[(3, 3.0)]),
            ],
            vec![
                test_series("bar1", &[(1, 1.0), (2, 1.0), (5, 10.0), (6, 2.0), (9, 2.0)]),
                test_series("bar3", &[(3, 3.0)]),
            ],
            false,
        ),
        (
            vec![
                test_series("bar1", &[(1, 1.0), (2, 1.0), (5, 10.0)]),
                test_series("bar1", &[(6, 2.0), (9, 2.0)]),
                test_series("bar3", &[(3, 3.0)]),
                test_series("bar3", &[(4, 3.0), (5, 3.0), (6, 3.0)]),
            ],
            vec![
                test_series("bar1", &[(1, 1.0), (2, 1.0), (5, 10.0), (6, 2.0), (9, 2.0)]),
                test_series("bar3", &[(3, 3.0), (4, 3.0), (5, 3.0), (6, 3.0)]),
            ],
            false,
        ),
        (
            vec![
                test_series("bar1", &[(1, 1.0), (2, 1.0), (5, 10.0)]),
                test_series("bar2", &[(2, 2.0), (9, 2.0)]),
                test_series("bar3", &[(3, 3.0)]),
            ],
            vec![
                test_series("bar1", &[]),
                test_series("bar2", &[]),
                test_series("bar3", &[]),
            ],
            true,
        ),
    ];

    for (input, expected, erroring) in cases {
        let series_labels = input.iter().map(|series| series.lbls.clone()).collect();
        let streamer = Arc::new(MockChunkStreamer {
            series: input,
            next: Mutex::new(0),
            cause_error: erroring,
        });
        let mut set = BlockStreamingQuerierSeriesSet::new(series_labels, streamer);
        let mut idx = 0;
        while set.next() {
            let series = set.at().unwrap();
            assert_eq!(series.labels(), expected[idx].lbls);
            let mut iter = series.iterator();
            if erroring {
                assert_eq!(
                    iter.err().map(|e| e.to_string()).as_deref(),
                    Some("mocked error")
                );
            } else {
                assert_eq!(collect(&mut iter), expected[idx].values);
                assert!(iter.err().is_none());
            }
            idx += 1;
        }
        assert!(set.err().is_none());
        assert_eq!(idx, expected.len());
    }
}

impl ChunkStreamReader for MockChunkStreamer {
    fn get_chunks(&self, series_index: u64) -> Result<Vec<AggrChunk>, StreamError> {
        if self.cause_error {
            return Err(StreamError::new("mocked error"));
        }
        let mut next = self.next.lock().unwrap();
        if *next >= self.series.len() {
            return Err(StreamError::new("out of chunks"));
        }
        if *next as u64 != series_index {
            return Err(StreamError::new(format!(
                "asked for the wrong series, exp: {}, got {}",
                *next, series_index
            )));
        }
        let values = self.series[*next].values.clone();
        *next += 1;
        let min = values
            .iter()
            .map(|sample| sample.t)
            .min()
            .unwrap_or(i64::MAX);
        let max = values
            .iter()
            .map(|sample| sample.t)
            .max()
            .unwrap_or(i64::MIN);
        let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
        for sample in &values {
            data.add(SamplePair {
                timestamp: sample.t,
                value: sample.v,
            })
            .unwrap();
        }
        Ok(vec![AggrChunk {
            min_time: min,
            max_time: max,
            raw: Chunk {
                r#type: mimir_proto::storepb::chunk::Encoding::Chunk_XOR as i32,
                data: data.marshal().unwrap().into(),
            },
        }])
    }
}

// Upstream: pkg/querier/block_streaming_test.go::TestStoreGatewayStreamReader_HappyPaths
#[test]
fn test_store_gateway_stream_reader_happy_paths() {
    let series: Vec<Vec<AggrChunk>> = (1..=5)
        .map(|n| vec![create_chunk(1000, n as f64)])
        .collect();
    let one_per_batch = StreamingChunksBatch {
        series: series
            .iter()
            .enumerate()
            .map(|(idx, chunks)| StreamingChunks {
                series_index: idx as u64,
                chunks: chunks.clone(),
            })
            .collect(),
    };
    let multi_batch = vec![
        StreamingChunksBatch {
            series: (0..3)
                .map(|idx| StreamingChunks {
                    series_index: idx,
                    chunks: series[idx as usize].clone(),
                })
                .collect(),
        },
        StreamingChunksBatch {
            series: (3..5)
                .map(|idx| StreamingChunks {
                    series_index: idx,
                    chunks: series[idx as usize].clone(),
                })
                .collect(),
        },
    ];
    let empty_batches = vec![
        multi_batch[0].clone(),
        StreamingChunksBatch::default(),
        multi_batch[1].clone(),
        StreamingChunksBatch::default(),
    ];

    for (batches, estimate) in [
        (vec![one_per_batch], 40),
        (multi_batch, 40),
        (empty_batches, 40),
    ] {
        let closed = Arc::new(AtomicBool::new(false));
        let reader = new_reader(
            StreamContext::background(),
            messages(estimate, &batches),
            5,
            unlimited_limiter(),
            unlimited_memory(),
            Arc::clone(&closed),
        );
        reader.start_buffering();
        assert_eq!(reader.estimate_chunk_count(), estimate as usize);
        for (idx, expected) in series.iter().enumerate() {
            let actual = reader.get_chunks(idx as u64).unwrap();
            assert_eq!(&actual, expected);
        }
        assert!(wait_until(Duration::from_secs(1), || closed.load(Ordering::SeqCst)));
    }
}

// Upstream: pkg/querier/block_streaming_test.go::TestStoreGatewayStreamReader_AbortsWhenParentContextCancelled
#[test]
fn test_store_gateway_stream_reader_aborts_when_parent_context_cancelled() {
    for estimate_only in [false, true] {
        let batches: Vec<StreamingChunksBatch> = (0..3)
            .map(|idx| StreamingChunksBatch {
                series: vec![StreamingChunks {
                    series_index: idx,
                    chunks: vec![create_chunk(1000, 1.23 + idx as f64)],
                }],
            })
            .collect();
        let closed = Arc::new(AtomicBool::new(false));
        let ctx = StreamContext::background();
        let reader = new_reader(
            ctx.clone(),
            messages(3, &batches),
            3,
            unlimited_limiter(),
            unlimited_memory(),
            Arc::clone(&closed),
        );
        ctx.cancel();
        reader.start_buffering();

        if estimate_only {
            let reader = Arc::clone(&reader);
            let handle = std::thread::spawn(move || reader.estimate_chunk_count());
            assert!(wait_until(Duration::from_secs(1), || handle.is_finished()));
            handle.join().unwrap();
        } else {
            for idx in 0..3 {
                match reader.get_chunks(idx) {
                    Err(err) if err.is_canceled() => break,
                    Ok(_) => {}
                    Err(err) => panic!("unexpected error: {err}"),
                }
                assert!(idx < 2, "expected GetChunks to report context cancellation error before reaching end of stream");
            }
        }
        assert!(wait_until(Duration::from_secs(1), || closed.load(Ordering::SeqCst)));
    }
}

// Upstream: pkg/querier/block_streaming_test.go::TestStoreGatewayStreamReader_DoesNotAbortWhenStreamContextCancelled
#[test]
fn test_store_gateway_stream_reader_does_not_abort_when_stream_context_cancelled() {
    let batches: Vec<StreamingChunksBatch> = (0..3)
        .map(|idx| StreamingChunksBatch {
            series: vec![StreamingChunks {
                series_index: idx,
                chunks: vec![create_chunk(1000, 1.23 + idx as f64)],
            }],
        })
        .collect();
    let closed = Arc::new(AtomicBool::new(false));
    let reader = new_reader(
        StreamContext::background(),
        messages(5, &batches),
        3,
        unlimited_limiter(),
        unlimited_memory(),
        Arc::clone(&closed),
    );
    reader.start_buffering();
    assert_eq!(reader.estimate_chunk_count(), 5);
    for idx in 0..3 {
        assert!(
            reader.get_chunks(idx).is_ok(),
            "expected GetChunks to not report context cancellation error from stream context"
        );
    }
    assert!(wait_until(Duration::from_secs(1), || closed.load(Ordering::SeqCst)));
}

// Upstream: pkg/querier/block_streaming_test.go::TestStoreGatewayStreamReader_ReadingSeriesOutOfOrder
#[test]
fn test_store_gateway_stream_reader_reading_series_out_of_order() {
    let batches = vec![StreamingChunksBatch {
        series: vec![StreamingChunks {
            series_index: 0,
            chunks: vec![create_chunk(1000, 1.23)],
        }],
    }];
    let closed = Arc::new(AtomicBool::new(false));
    let reader = new_reader(
        StreamContext::background(),
        messages(3, &batches),
        1,
        unlimited_limiter(),
        unlimited_memory(),
        closed,
    );
    reader.start_buffering();
    let err = reader.get_chunks(1).unwrap_err();
    assert_eq!(
        err.to_string(),
        "attempted to read series at index 1 from store-gateway chunks stream, but the stream has series with index 0"
    );
}

// Upstream: pkg/querier/block_streaming_test.go::TestStoreGatewayStreamReader_ReadingMoreSeriesThanAvailable
#[test]
fn test_store_gateway_stream_reader_reading_more_series_than_available() {
    let first = vec![create_chunk(1000, 1.23)];
    let batches = vec![StreamingChunksBatch {
        series: vec![StreamingChunks {
            series_index: 0,
            chunks: first.clone(),
        }],
    }];
    let closed = Arc::new(AtomicBool::new(false));
    let reader = new_reader(
        StreamContext::background(),
        messages(3, &batches),
        1,
        unlimited_limiter(),
        unlimited_memory(),
        closed,
    );
    reader.start_buffering();
    assert_eq!(reader.get_chunks(0).unwrap(), first);
    let expected = "attempted to read series at index 1 from store-gateway chunks stream, but the stream has already been exhausted (was expecting 1 series)";
    assert_eq!(reader.get_chunks(1).unwrap_err().to_string(), expected);
    for idx in 2..4 {
        assert_eq!(
            reader.get_chunks(idx).unwrap_err().to_string(),
            format!("attempted to read series at index {idx} from store-gateway chunks stream, but the stream previously failed and returned an error: {expected}")
        );
    }
}

// Upstream: pkg/querier/block_streaming_test.go::TestStoreGatewayStreamReader_ReceivedFewerSeriesThanExpected
#[test]
fn test_store_gateway_stream_reader_received_fewer_series_than_expected() {
    let first = vec![create_chunk(1000, 1.23)];
    let batches = vec![StreamingChunksBatch {
        series: vec![StreamingChunks {
            series_index: 0,
            chunks: first.clone(),
        }],
    }];
    let closed = Arc::new(AtomicBool::new(false));
    let reader = new_reader(
        StreamContext::background(),
        messages(3, &batches),
        3,
        unlimited_limiter(),
        unlimited_memory(),
        Arc::clone(&closed),
    );
    reader.start_buffering();
    assert_eq!(reader.get_chunks(0).unwrap(), first);
    let expected = "attempted to read series at index 1 from store-gateway chunks stream, but the stream has failed: expected to receive 3 series, but got EOF after receiving 1 series";
    assert_eq!(reader.get_chunks(1).unwrap_err().to_string(), expected);
    assert!(wait_until(Duration::from_secs(1), || closed.load(Ordering::SeqCst)));
    for idx in 2..4 {
        assert_eq!(
            reader.get_chunks(idx).unwrap_err().to_string(),
            format!("attempted to read series at index {idx} from store-gateway chunks stream, but the stream previously failed and returned an error: {expected}")
        );
    }
}

// Upstream: pkg/querier/block_streaming_test.go::TestStoreGatewayStreamReader_QueryAndChunksLimits
#[test]
fn test_store_gateway_stream_reader_query_and_chunks_limits() {
    struct Case {
        name: &'static str,
        max_chunks: usize,
        max_chunk_bytes: usize,
        max_estimated_memory: u64,
        expected_error: &'static str,
    }
    let cases = [
        Case {
            name: "query under both limits",
            max_chunks: 4,
            max_chunk_bytes: 200,
            max_estimated_memory: 400,
            expected_error: "",
        },
        Case {
            name: "query selects too many chunks",
            max_chunks: 2,
            max_chunk_bytes: 200,
            max_estimated_memory: 400,
            expected_error: "the query exceeded the maximum number of chunks (limit: 2 chunks) (err-mimir-max-chunks-per-query). Consider reducing the time range and/or number of series selected by the query. One way to reduce the number of selected series is to add more label matchers to the query. Otherwise, to adjust the related per-tenant limit, configure -querier.max-fetched-chunks-per-query, or contact your service administrator.",
        },
        Case {
            name: "query selects too many chunk bytes",
            max_chunks: 4,
            max_chunk_bytes: 50,
            max_estimated_memory: 400,
            expected_error: "the query exceeded the aggregated chunks size limit (limit: 50 bytes) (err-mimir-max-chunks-bytes-per-query). Consider reducing the time range and/or number of series selected by the query. One way to reduce the number of selected series is to add more label matchers to the query. Otherwise, to adjust the related per-tenant limit, configure -querier.max-fetched-chunk-bytes-per-query, or contact your service administrator.",
        },
        Case {
            name: "query uses too much estimated memory",
            max_chunks: 4,
            max_chunk_bytes: 200,
            max_estimated_memory: 50,
            expected_error: "the query exceeded the maximum allowed estimated amount of memory consumed by a single query (limit: 50 bytes) (err-mimir-max-estimated-memory-consumption-per-query). Consider reducing the time range and/or number of series selected by the query. One way to reduce the number of selected series is to add more label matchers to the query. Otherwise, to adjust the related per-tenant limit, configure -querier.max-estimated-memory-consumption-per-query, or contact your service administrator.",
        },
    ];

    for case in cases {
        let batches = vec![StreamingChunksBatch {
            series: vec![StreamingChunks {
                series_index: 0,
                chunks: vec![
                    create_chunk(1000, 1.23),
                    create_chunk(1100, 1.23),
                    create_chunk(1200, 1.23),
                ],
            }],
        }];
        let closed = Arc::new(AtomicBool::new(false));
        let registry = prometheus::Registry::new();
        let rejection_count = prometheus::Counter::new("rejections", "test").unwrap();
        registry
            .register(Box::new(rejection_count.clone()))
            .unwrap();
        let query_metrics = Arc::new(QueryMetrics::new(Some(&registry)));
        let query_limiter = Arc::new(QueryLimiter::with_metrics(
            0,
            case.max_chunk_bytes,
            case.max_chunks,
            0,
            Some(query_metrics),
        ));
        let memory_tracker = Arc::new(MemoryConsumptionTracker::new_with_details(
            case.max_estimated_memory,
            Some(rejection_count),
            "",
            None,
        ));
        let reader = new_reader(
            StreamContext::background(),
            messages(3, &batches),
            1,
            query_limiter,
            Arc::clone(&memory_tracker),
            Arc::clone(&closed),
        );
        reader.start_buffering();

        let result = reader.get_chunks(0);
        if case.expected_error.is_empty() {
            assert!(result.is_ok(), "{}: {result:?}", case.name);
        } else {
            assert_eq!(
                result.unwrap_err().to_string(),
                case.expected_error,
                "{}",
                case.name
            );
        }
        assert!(
            wait_until(Duration::from_secs(1), || closed.load(Ordering::SeqCst)),
            "{}: expected gRPC client to be closed",
            case.name
        );
        if !case.expected_error.is_empty() {
            for idx in 1..3 {
                assert_eq!(
                    reader.get_chunks(idx).unwrap_err().to_string(),
                    format!(
                        "attempted to read series at index {idx} from store-gateway chunks stream, but the stream previously failed and returned an error: {}",
                        case.expected_error
                    ),
                    "{}",
                    case.name
                );
            }
        }
        reader.free_buffer();
        assert_eq!(
            memory_tracker.current_estimated_memory_consumption_bytes(),
            0,
            "{}",
            case.name
        );
    }
}

// Upstream: pkg/querier/block_streaming_test.go::TestStoreGatewayStreamReader_ReceivedMoreSeriesThanExpected
#[test]
fn test_store_gateway_stream_reader_received_more_series_than_expected() {
    let batches_sets = vec![
        vec![StreamingChunksBatch {
            series: vec![
                StreamingChunks {
                    series_index: 0,
                    chunks: vec![create_chunk(1000, 1.23)],
                },
                StreamingChunks {
                    series_index: 1,
                    chunks: vec![create_chunk(1000, 4.56)],
                },
                StreamingChunks {
                    series_index: 2,
                    chunks: vec![create_chunk(1000, 7.89)],
                },
            ],
        }],
        vec![
            StreamingChunksBatch {
                series: vec![StreamingChunks {
                    series_index: 0,
                    chunks: vec![create_chunk(1000, 1.23)],
                }],
            },
            StreamingChunksBatch {
                series: vec![
                    StreamingChunks {
                        series_index: 1,
                        chunks: vec![create_chunk(1000, 4.56)],
                    },
                    StreamingChunks {
                        series_index: 2,
                        chunks: vec![create_chunk(1000, 7.89)],
                    },
                ],
            },
        ],
    ];
    for batches in batches_sets {
        let closed = Arc::new(AtomicBool::new(false));
        let reader = new_reader(
            StreamContext::background(),
            messages(3, &batches),
            1,
            unlimited_limiter(),
            unlimited_memory(),
            Arc::clone(&closed),
        );
        reader.start_buffering();
        let expected = "attempted to read series at index 0 from store-gateway chunks stream, but the stream has failed: expected to receive only 1 series, but received at least 3 series";
        assert_eq!(reader.get_chunks(0).unwrap_err().to_string(), expected);
        assert!(wait_until(Duration::from_secs(1), || closed.load(Ordering::SeqCst)));
        for idx in 1..3 {
            assert_eq!(
                reader.get_chunks(idx).unwrap_err().to_string(),
                format!("attempted to read series at index {idx} from store-gateway chunks stream, but the stream previously failed and returned an error: {expected}")
            );
        }
    }
}

#[test]
fn test_store_gateway_stream_reader_start_buffering_is_idempotent() {
    use std::collections::HashSet;
    use std::sync::atomic::AtomicUsize;
    use std::thread::ThreadId;

    struct SingleThreadCheckingClient {
        messages: Vec<SeriesResponse>,
        in_flight: Arc<AtomicUsize>,
        seen_threads: Arc<Mutex<HashSet<ThreadId>>>,
        closed: Arc<AtomicBool>,
    }

    impl StoreGatewayStreamClient for SingleThreadCheckingClient {
        fn recv(&mut self) -> Result<Option<SeriesResponse>, StreamError> {
            let prev = self.in_flight.fetch_add(1, Ordering::SeqCst);
            assert_eq!(
                prev, 0,
                "concurrent recv detected from duplicate reader thread"
            );
            self.seen_threads
                .lock()
                .unwrap()
                .insert(std::thread::current().id());
            std::thread::sleep(Duration::from_millis(5));
            let next = if self.messages.is_empty() {
                None
            } else {
                Some(self.messages.remove(0))
            };
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok(next)
        }

        fn close_send(&mut self) -> Result<(), StreamError> {
            self.closed.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    let batches: Vec<StreamingChunksBatch> = (0..3)
        .map(|idx| StreamingChunksBatch {
            series: vec![StreamingChunks {
                series_index: idx,
                chunks: vec![create_chunk(1000 + idx as i64, idx as f64)],
            }],
        })
        .collect();
    let in_flight = Arc::new(AtomicUsize::new(0));
    let seen_threads = Arc::new(Mutex::new(HashSet::new()));
    let closed = Arc::new(AtomicBool::new(false));
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(BlocksStoreQueryableMetrics::new(
        CompartmentsConfig::default(),
        Some(&registry),
    ));
    let reader = StoreGatewayStreamReader::new(
        StreamContext::background(),
        Box::new(SingleThreadCheckingClient {
            messages: messages(3, &batches),
            in_flight: Arc::clone(&in_flight),
            seen_threads: Arc::clone(&seen_threads),
            closed: Arc::clone(&closed),
        }),
        3,
        unlimited_limiter(),
        unlimited_memory(),
        Arc::new(SafeStats::default()),
        metrics,
        None,
    );

    reader.start_buffering();
    reader.start_buffering();
    reader.start_buffering();

    assert_eq!(reader.estimate_chunk_count(), 3);
    for idx in 0..3 {
        assert_eq!(reader.get_chunks(idx).unwrap().len(), 1);
    }
    assert!(wait_until(Duration::from_secs(2), || closed.load(Ordering::SeqCst)));
    assert_eq!(
        seen_threads.lock().unwrap().len(),
        1,
        "reader must spawn at most one background thread"
    );
}

#[test]
fn test_store_gateway_stream_reader_abort_exits_thread_promptly() {
    struct DropNotifyingClient {
        messages: Vec<SeriesResponse>,
        dropped: Option<std::sync::mpsc::Sender<()>>,
        closed: Arc<AtomicBool>,
    }

    impl Drop for DropNotifyingClient {
        fn drop(&mut self) {
            if let Some(tx) = self.dropped.take() {
                let _ = tx.send(());
            }
        }
    }

    impl StoreGatewayStreamClient for DropNotifyingClient {
        fn recv(&mut self) -> Result<Option<SeriesResponse>, StreamError> {
            if self.messages.is_empty() {
                Ok(None)
            } else {
                Ok(Some(self.messages.remove(0)))
            }
        }

        fn close_send(&mut self) -> Result<(), StreamError> {
            self.closed.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    let batches: Vec<StreamingChunksBatch> = (0..5)
        .map(|idx| StreamingChunksBatch {
            series: vec![StreamingChunks {
                series_index: idx,
                chunks: vec![create_chunk(1000 + idx as i64, idx as f64)],
            }],
        })
        .collect();
    let (drop_tx, drop_rx) = std::sync::mpsc::channel();
    let closed = Arc::new(AtomicBool::new(false));
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(BlocksStoreQueryableMetrics::new(
        CompartmentsConfig::default(),
        Some(&registry),
    ));
    let reader = StoreGatewayStreamReader::new(
        StreamContext::background(),
        Box::new(DropNotifyingClient {
            messages: messages(5, &batches),
            dropped: Some(drop_tx),
            closed: Arc::clone(&closed),
        }),
        5,
        unlimited_limiter(),
        unlimited_memory(),
        Arc::new(SafeStats::default()),
        metrics,
        None,
    );

    reader.start_buffering();
    assert_eq!(reader.estimate_chunk_count(), 5);
    // Give the background thread a moment to fill the capacity-1 channel and park in send_with_cancel.
    std::thread::sleep(Duration::from_millis(20));

    let weak = Arc::downgrade(&reader);
    reader.abort();
    drop(reader);

    drop_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("stream client must be dropped promptly on abort");
    assert!(
        wait_until(Duration::from_secs(2), || weak.strong_count() == 0),
        "background reader thread must exit and release Arc<StoreGatewayStreamReader>"
    );
    assert!(closed.load(Ordering::SeqCst));
}

#[test]
fn test_store_gateway_stream_reader_streams_many_batches_without_polling_stalls() {
    const BATCHES: usize = 20;
    const CHUNKS_PER_SERIES: usize = 3;
    let batches: Vec<StreamingChunksBatch> = (0..BATCHES)
        .map(|idx| StreamingChunksBatch {
            series: vec![StreamingChunks {
                series_index: idx as u64,
                chunks: (0..CHUNKS_PER_SERIES)
                    .map(|c| create_chunk((idx * 100 + c) as i64, (idx * 100 + c) as f64))
                    .collect(),
            }],
        })
        .collect();
    let memory = unlimited_memory();
    let closed = Arc::new(AtomicBool::new(false));
    let reader = new_reader(
        StreamContext::background(),
        messages(BATCHES as u64 * CHUNKS_PER_SERIES as u64, &batches),
        BATCHES,
        unlimited_limiter(),
        Arc::clone(&memory),
        closed,
    );

    let start = Instant::now();
    reader.start_buffering();
    assert_eq!(reader.estimate_chunk_count(), BATCHES * CHUNKS_PER_SERIES);
    for idx in 0..BATCHES {
        let chunks = reader.get_chunks(idx as u64).unwrap();
        assert_eq!(chunks.len(), CHUNKS_PER_SERIES);
        for (c, chunk) in chunks.iter().enumerate() {
            assert_eq!(chunk.min_time, (idx * 100 + c) as i64);
        }
    }
    let elapsed = start.elapsed();
    reader.free_buffer();
    assert_eq!(memory.current_estimated_memory_consumption_bytes(), 0);
    assert!(
        elapsed < Duration::from_millis(50),
        "streaming {BATCHES} batches took {elapsed:?}"
    );
}

struct StuckStoreGatewayClient {
    release: std::sync::mpsc::Receiver<()>,
}

impl StoreGatewayStreamClient for StuckStoreGatewayClient {
    fn recv(&mut self) -> Result<Option<SeriesResponse>, StreamError> {
        let _ = self.release.recv();
        Ok(None)
    }
}

fn stuck_reader(
    ctx: StreamContext,
) -> (Arc<StoreGatewayStreamReader>, std::sync::mpsc::Sender<()>) {
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(BlocksStoreQueryableMetrics::new(
        CompartmentsConfig::default(),
        Some(&registry),
    ));
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let reader = StoreGatewayStreamReader::new(
        ctx,
        Box::new(StuckStoreGatewayClient {
            release: release_rx,
        }),
        3,
        unlimited_limiter(),
        unlimited_memory(),
        Arc::new(SafeStats::default()),
        metrics,
        None,
    );
    (reader, release_tx)
}

// A store-gateway that stops answering must not pin a cancelled query in the reader.
#[test]
fn test_store_gateway_stream_reader_estimate_unblocks_on_cancellation_with_a_stuck_stream() {
    let ctx = StreamContext::background();
    let (reader, _release) = stuck_reader(ctx.clone());
    reader.start_buffering();
    let blocked = Arc::clone(&reader);
    let handle = std::thread::spawn(move || blocked.estimate_chunk_count());
    std::thread::sleep(Duration::from_millis(50));
    assert!(!handle.is_finished());
    ctx.cancel();
    assert!(wait_until(Duration::from_secs(2), || handle.is_finished()));
    assert_eq!(0, handle.join().unwrap());
}

#[test]
fn test_store_gateway_stream_reader_get_chunks_unblocks_on_cancellation_with_a_stuck_stream() {
    let ctx = StreamContext::background();
    let (reader, _release) = stuck_reader(ctx.clone());
    reader.start_buffering();
    let blocked = Arc::clone(&reader);
    let handle = std::thread::spawn(move || blocked.get_chunks(0));
    std::thread::sleep(Duration::from_millis(50));
    assert!(!handle.is_finished());
    ctx.cancel_with("context deadline exceeded");
    assert!(wait_until(Duration::from_secs(2), || handle.is_finished()));
    let err = handle
        .join()
        .unwrap()
        .expect_err("cancelled read must fail");
    assert!(err.is_canceled(), "{err}");
    assert!(
        err.to_string().contains("context deadline exceeded"),
        "{err}"
    );
}

fn chunks_message(first_series: u64, count: u64) -> SeriesResponse {
    new_streaming_chunks_response(StreamingChunksBatch {
        series: (first_series..first_series + count)
            .map(|idx| StreamingChunks {
                series_index: idx,
                chunks: vec![create_chunk(1000 + idx as i64, idx as f64)],
            })
            .collect(),
    })
}

#[test]
fn test_store_gateway_stream_reader_abort_releases_message_charge_and_rejects_reads() {
    let message = chunks_message(0, 3);
    let message_bytes = prost::Message::encoded_len(&message) as u64;
    assert!(message_bytes > 0);
    let tracker = unlimited_memory();
    let reader = new_reader(
        StreamContext::background(),
        vec![new_streaming_chunks_estimate(3), message],
        3,
        unlimited_limiter(),
        Arc::clone(&tracker),
        Arc::new(AtomicBool::new(false)),
    );
    reader.start_buffering();
    assert_eq!(3, reader.estimate_chunk_count());

    reader.get_chunks(0).unwrap();
    assert_eq!(
        message_bytes,
        tracker.current_estimated_memory_consumption_bytes()
    );

    reader.abort();
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
    let err = reader.get_chunks(1).unwrap_err();
    assert!(err.is_canceled(), "unexpected error: {err}");
    reader.free_buffer();
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
}

#[test]
fn test_store_gateway_stream_reader_drop_releases_message_charge() {
    let message = chunks_message(0, 2);
    let message_bytes = prost::Message::encoded_len(&message) as u64;
    let tracker = unlimited_memory();
    let reader = new_reader(
        StreamContext::background(),
        vec![new_streaming_chunks_estimate(2), message],
        2,
        unlimited_limiter(),
        Arc::clone(&tracker),
        Arc::new(AtomicBool::new(false)),
    );
    reader.start_buffering();
    reader.get_chunks(0).unwrap();
    assert_eq!(
        message_bytes,
        tracker.current_estimated_memory_consumption_bytes()
    );

    drop(reader);
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
}

#[test]
fn test_store_gateway_stream_reader_next_message_replaces_previous_charge() {
    let first = chunks_message(0, 1);
    let second = chunks_message(1, 1);
    let second_bytes = prost::Message::encoded_len(&second) as u64;
    let tracker = unlimited_memory();
    let reader = new_reader(
        StreamContext::background(),
        vec![new_streaming_chunks_estimate(2), first, second],
        2,
        unlimited_limiter(),
        Arc::clone(&tracker),
        Arc::new(AtomicBool::new(false)),
    );
    reader.start_buffering();
    reader.get_chunks(0).unwrap();
    reader.get_chunks(1).unwrap();
    assert_eq!(
        second_bytes,
        tracker.current_estimated_memory_consumption_bytes()
    );

    reader.free_buffer();
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
}

#[test]
fn test_store_gateway_stream_reader_aborted_before_read_never_charges() {
    let tracker = unlimited_memory();
    let reader = new_reader(
        StreamContext::background(),
        vec![new_streaming_chunks_estimate(2), chunks_message(0, 2)],
        2,
        unlimited_limiter(),
        Arc::clone(&tracker),
        Arc::new(AtomicBool::new(false)),
    );
    reader.abort();
    reader.start_buffering();
    let err = reader.get_chunks(0).unwrap_err();
    assert!(err.is_canceled(), "unexpected error: {err}");
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
}

#[test]
fn test_store_gateway_stream_reader_concurrent_get_chunks_never_drops_an_unread_series() {
    for round in 0..100 {
        let reader = new_reader(
            StreamContext::background(),
            vec![
                new_streaming_chunks_estimate(2),
                chunks_message(0, 1),
                chunks_message(1, 1),
            ],
            2,
            unlimited_limiter(),
            unlimited_memory(),
            Arc::new(AtomicBool::new(false)),
        );
        reader.start_buffering();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let handles: Vec<_> = (0..2)
            .map(|_| {
                let reader = Arc::clone(&reader);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    reader.get_chunks(0)
                })
            })
            .collect();
        let results: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        let delivered: Vec<_> = results
            .iter()
            .filter_map(|result| result.as_ref().ok())
            .collect();
        assert_eq!(1, delivered.len(), "round {round}: {results:?}");
        assert_eq!(
            vec![1000],
            delivered[0]
                .iter()
                .map(|chunk| chunk.min_time)
                .collect::<Vec<_>>(),
            "round {round}: series 0 must be delivered exactly once: {results:?}"
        );
        assert!(
            results.iter().any(|result| result.is_err()),
            "round {round}: {results:?}"
        );
    }
}

#[test]
fn test_store_gateway_stream_reader_get_chunks_moves_the_received_chunks() {
    let chunks = vec![create_chunk(1000, 1.0), create_chunk(2000, 2.0)];
    let ptr = chunks.as_ptr();
    let message = new_streaming_chunks_response(StreamingChunksBatch {
        series: vec![StreamingChunks {
            series_index: 0,
            chunks,
        }],
    });
    let reader = new_reader(
        StreamContext::background(),
        vec![new_streaming_chunks_estimate(2), message],
        1,
        unlimited_limiter(),
        unlimited_memory(),
        Arc::new(AtomicBool::new(false)),
    );
    reader.start_buffering();
    assert_eq!(2, reader.estimate_chunk_count());
    let received = reader.get_chunks(0).unwrap();
    assert_eq!(2, received.len());
    assert_eq!(
        ptr,
        received.as_ptr(),
        "get_chunks must hand out the received buffer without cloning it"
    );
}
