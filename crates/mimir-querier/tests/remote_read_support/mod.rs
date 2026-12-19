use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[path = "../../src/remote_read.rs"]
mod remote_read;
mod api {
    pub use mimir_querier::api::*;
}
mod stats {
    pub use mimir_querier::stats::*;
}

use mimir_common::http_util::{
    parse_proto_reader, serialize_proto_response, CompressionType, HttpResponse,
};
use mimir_proto::compat::{
    from_float_histogram_to_histogram_proto, from_histogram_to_histogram_proto, PromFloatHistogram,
    PromHistogram, PromSpan,
};
use mimir_proto::cortexpb::{Histogram, LabelPair, Sample, TimeSeries};
use mimir_storage::series::{
    new_concrete_series, new_concrete_series_set_from_sorted_series,
    new_concrete_series_set_from_unsorted_series, Annotations, Series, SeriesSet,
};
use mimir_tsdb::chunkenc::{
    EncodedChunk, Encoding, FloatHistogram, FloatHistogramChunk, HistogramChunk, XorChunk,
    XorChunk as Xor,
};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;
use prost::Message;
use remote_read::{
    build_chunk_frame, handle_remote_read, initialized_frame_bytes_remaining, labels_to_prompb,
    negotiate_response_type, query_from_remote_read_query, read_chunked_frames,
    remote_read_error_status_code, sample_counts_for_chunk, series_set_to_query_result,
    write_chunked_frame, ChunkedReadResponse, Query, ReadHints, ReadRequest, ReadResponseType,
    RemoteChunk, RemoteChunkMeta, RemoteChunkSeries, RemoteChunkSeriesSet, RemoteLabelMatcher,
    RemoteReadChunkQuerier, RemoteReadQuerier, RemoteReadQueryable, MAX_REMOTE_READ_FRAME_BYTES,
};
use stats::SafeStats;

const ALL_TIMES: i64 = i64::MIN;
const ALL_TIMES_END: i64 = i64::MAX;

fn float_chunk(timestamps: &[i64], values: &[f64]) -> EncodedChunk {
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        for (&t, &v) in timestamps.iter().zip(values) {
            app.append(0, t, v).unwrap();
        }
    }
    EncodedChunk::Xor(chunk)
}

fn test_histogram(i: i64) -> mimir_tsdb::chunkenc::Histogram {
    mimir_tsdb::chunkenc::Histogram {
        count: 12 + (i as u64) * 9,
        zero_count: 2 + i as u64,
        zero_threshold: 0.001,
        sum: 18.4 * (i + 1) as f64,
        schema: 1,
        positive_spans: vec![
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            },
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_buckets: vec![i + 1, 1, -1, 0],
        negative_spans: vec![
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            },
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_buckets: vec![i + 1, 1, -1, 0],
        ..Default::default()
    }
}

fn test_float_histogram(i: i64) -> FloatHistogram {
    test_histogram(i).to_float()
}

fn test_histogram_weight(i: i64) -> u64 {
    let histogram = test_float_histogram(i);
    (histogram.size() as u64 + 8) / 16
}

fn prom_test_histogram(i: i64) -> PromHistogram {
    PromHistogram {
        count: 12 + (i as u64) * 9,
        zero_count: 2 + i as u64,
        zero_threshold: 0.001,
        sum: 18.4 * (i + 1) as f64,
        schema: 1,
        positive_spans: vec![
            PromSpan {
                offset: 0,
                length: 2,
            },
            PromSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_buckets: vec![i + 1, 1, -1, 0],
        negative_spans: vec![
            PromSpan {
                offset: 0,
                length: 2,
            },
            PromSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_buckets: vec![i + 1, 1, -1, 0],
        custom_values: vec![],
        counter_reset_hint: 0,
    }
}

fn prom_test_float_histogram(i: i64) -> PromFloatHistogram {
    mimir_common::test_util::histogram::histogram_to_float(&prom_test_histogram(i))
}

fn prom_to_tsdb_float_histogram(h: &PromFloatHistogram) -> FloatHistogram {
    FloatHistogram {
        count: h.count,
        zero_count: h.zero_count,
        zero_threshold: h.zero_threshold,
        sum: h.sum,
        schema: h.schema,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| mimir_tsdb::chunkenc::HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| mimir_tsdb::chunkenc::HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
        ..Default::default()
    }
}

fn prom_to_tsdb_histogram(h: &PromHistogram) -> mimir_tsdb::chunkenc::Histogram {
    mimir_tsdb::chunkenc::Histogram {
        count: h.count,
        zero_count: h.zero_count,
        zero_threshold: h.zero_threshold,
        sum: h.sum,
        schema: h.schema,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| mimir_tsdb::chunkenc::HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| mimir_tsdb::chunkenc::HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
        ..Default::default()
    }
}

fn histogram_chunk(count: usize, float: bool) -> EncodedChunk {
    if float {
        let mut chunk = FloatHistogramChunk::new();
        {
            let mut app = chunk.appender().unwrap();
            for i in 0..count {
                let _ = app
                    .append_float_histogram(
                        None,
                        0,
                        i as i64,
                        &test_float_histogram(i as i64),
                        false,
                    )
                    .unwrap();
            }
        }
        EncodedChunk::FloatHistogram(chunk)
    } else {
        let mut chunk = HistogramChunk::new();
        {
            let mut app = chunk.appender().unwrap();
            for i in 0..count {
                let _ = app
                    .append_histogram(None, 0, i as i64, &test_histogram(i as i64), false)
                    .unwrap();
            }
        }
        EncodedChunk::Histogram(chunk)
    }
}

fn float_chunk_with(samples: &[(i64, f64)]) -> EncodedChunk {
    let timestamps = samples.iter().map(|sample| sample.0).collect::<Vec<_>>();
    let values = samples.iter().map(|sample| sample.1).collect::<Vec<_>>();
    float_chunk(&timestamps, &values)
}

fn n_float_samples(n: i64) -> Vec<(i64, f64)> {
    (0..n).map(|i| (i, i as f64)).collect()
}

fn concrete_series(
    labels: &[&str],
    samples: &[(i64, f64)],
    histograms: Vec<Histogram>,
) -> Arc<dyn Series> {
    Arc::new(new_concrete_series(
        Labels::from_strings(labels),
        samples
            .iter()
            .map(|(timestamp, value)| mimir_storage::series::SamplePair::new(*timestamp, *value))
            .collect(),
        histograms,
    ))
}

#[derive(Clone)]
struct MockQueryable {
    querier: Arc<dyn Fn(i64, i64) -> Result<Box<dyn RemoteReadQuerier>, String> + Send + Sync>,
    chunk_querier:
        Arc<dyn Fn(i64, i64) -> Result<Box<dyn RemoteReadChunkQuerier>, String> + Send + Sync>,
}

impl RemoteReadQueryable for MockQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn RemoteReadQuerier>, String> {
        (self.querier)(mint, maxt)
    }

    fn chunk_querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn RemoteReadChunkQuerier>, String> {
        (self.chunk_querier)(mint, maxt)
    }
}

struct MockQuerier {
    select_fn: Arc<
        dyn Fn(bool, &mimir_storage::lazyquery::SelectHints, &[LabelMatcher]) -> Box<dyn SeriesSet>
            + Send
            + Sync,
    >,
    closed: Arc<AtomicUsize>,
}

impl RemoteReadQuerier for MockQuerier {
    fn select(
        &self,
        sort_series: bool,
        hints: &mimir_storage::lazyquery::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        (self.select_fn)(sort_series, hints, matchers)
    }

    fn close(&self) -> Result<(), String> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Clone)]
struct MockChunkSeries {
    labels: Labels,
    chunks: Vec<RemoteChunkMeta>,
    fail: bool,
}

impl RemoteChunkSeries for MockChunkSeries {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }

    fn chunks(&self) -> Result<Vec<RemoteChunkMeta>, String> {
        if self.fail {
            Err("chunk failure".to_string())
        } else {
            Ok(self.chunks.clone())
        }
    }
}

#[derive(Clone)]
struct MockChunkSet {
    series: Vec<Arc<dyn RemoteChunkSeries>>,
    index: isize,
    err: Option<String>,
}

impl RemoteChunkSeriesSet for MockChunkSet {
    fn next(&mut self) -> bool {
        self.index += 1;
        self.index < self.series.len() as isize
    }

    fn at(&mut self) -> Option<Arc<dyn RemoteChunkSeries>> {
        self.series.get(self.index.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }
}

struct MockChunkQuerier {
    select_fn: Arc<
        dyn Fn(
                bool,
                &mimir_storage::lazyquery::SelectHints,
                &[LabelMatcher],
            ) -> Box<dyn RemoteChunkSeriesSet>
            + Send
            + Sync,
    >,
    closed: Arc<AtomicUsize>,
}

impl RemoteReadChunkQuerier for MockChunkQuerier {
    fn select(
        &self,
        sort_series: bool,
        hints: &mimir_storage::lazyquery::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn RemoteChunkSeriesSet> {
        (self.select_fn)(sort_series, hints, matchers)
    }

    fn close(&self) -> Result<(), String> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct FailingSeriesSet {
    series: Vec<Arc<dyn Series>>,
    index: isize,
    fail_after: usize,
    err: String,
}

impl SeriesSet for FailingSeriesSet {
    fn next(&mut self) -> bool {
        if self.fail_after == 0 {
            return false;
        }
        self.fail_after -= 1;
        self.index += 1;
        self.index < self.series.len() as isize
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.series.get(self.index.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        if self.fail_after == 0 {
            Some(self.err.clone().into())
        } else {
            None
        }
    }

    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

fn boxed_queryable(
    sample: Arc<dyn Fn() -> Result<Box<dyn RemoteReadQuerier>, String> + Send + Sync>,
    chunk: Arc<dyn Fn() -> Result<Box<dyn RemoteReadChunkQuerier>, String> + Send + Sync>,
) -> MockQueryable {
    MockQueryable {
        querier: Arc::new(move |_, _| sample()),
        chunk_querier: Arc::new(move |_, _| chunk()),
    }
}

fn remote_chunk(min: i64, max: i64, chunk: EncodedChunk) -> RemoteChunkMeta {
    RemoteChunkMeta {
        min_time: min,
        max_time: max,
        chunk,
    }
}

fn request_body(queries: Vec<Query>, accepted: Vec<ReadResponseType>) -> Vec<u8> {
    let request = ReadRequest {
        queries,
        accepted_response_types: accepted.into_iter().map(|value| value as i32).collect(),
    };
    let mut response = HttpResponse::new();
    serialize_proto_response(&mut response, &request, CompressionType::RawSnappy).unwrap();
    response.body
}

fn decode_samples(body: &[u8]) -> remote_read::ReadResponse {
    let (_, response) = parse_proto_reader(
        &mut &body[..],
        body.len(),
        remote_read::MAX_REMOTE_READ_QUERY_SIZE,
        CompressionType::RawSnappy,
    )
    .unwrap();
    response
}

fn decode_chunks(body: &[u8]) -> Vec<ChunkedReadResponse> {
    read_chunked_frames(body, MAX_REMOTE_READ_FRAME_BYTES)
        .unwrap()
        .into_iter()
        .map(|frame| ChunkedReadResponse::decode(frame.as_slice()).unwrap())
        .collect()
}

fn make_chunk_series(
    labels: &[&str],
    samples: &[(i64, f64)],
    histograms: Vec<Histogram>,
    float_histogram: bool,
    chunk_limit: usize,
) -> Arc<dyn RemoteChunkSeries> {
    let mut chunks = Vec::new();
    if !samples.is_empty() {
        for group in samples.chunks(chunk_limit) {
            let ts = group.iter().map(|sample| sample.0).collect::<Vec<_>>();
            let vals = group.iter().map(|sample| sample.1).collect::<Vec<_>>();
            chunks.push(RemoteChunkMeta {
                min_time: *ts.first().unwrap(),
                max_time: *ts.last().unwrap(),
                chunk: float_chunk(&ts, &vals),
            });
        }
    }
    if !histograms.is_empty() {
        for group in histograms.chunks(chunk_limit) {
            let chunk = if float_histogram {
                let native = group
                    .iter()
                    .map(mimir_proto::compat::from_float_histogram_proto_to_float_histogram)
                    .map(|h| prom_to_tsdb_float_histogram(&h))
                    .collect::<Vec<_>>();
                let mut c = FloatHistogramChunk::new();
                let mut app = c.appender().unwrap();
                for (index, fh) in native.iter().enumerate() {
                    let t = group[index].timestamp;
                    let _ = app.append_float_histogram(None, 0, t, fh, false).unwrap();
                }
                EncodedChunk::FloatHistogram(c)
            } else {
                let mut c = HistogramChunk::new();
                let mut app = c.appender().unwrap();
                for hist in group {
                    let h = prom_to_tsdb_histogram(
                        &mimir_proto::compat::from_histogram_proto_to_histogram(hist),
                    );
                    let _ = app
                        .append_histogram(None, 0, hist.timestamp, &h, false)
                        .unwrap();
                }
                EncodedChunk::Histogram(c)
            };
            chunks.push(RemoteChunkMeta {
                min_time: group.first().unwrap().timestamp,
                max_time: group.last().unwrap().timestamp,
                chunk,
            });
        }
    }
    Arc::new(MockChunkSeries {
        labels: Labels::from_strings(labels),
        chunks,
        fail: false,
    })
}
