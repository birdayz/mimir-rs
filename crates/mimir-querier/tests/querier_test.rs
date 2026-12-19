#![allow(warnings)]

//! Tests for pkg/querier/querier_test.go.

mod support;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use mimir_distributor::query::{
    CombinedQueryStreamResponse, QueryError, StreamingSeries, StreamingSeriesSource,
};
use mimir_promql::engine::storage::{
    ChunkIterator, Querier as EngineQuerier, Queryable as EngineQueryable, Sample,
    SeriesSet as EngineSeriesSet,
};
use mimir_promql::engine::{Engine, EngineOpts, Series as EngineSeries, Value};
use mimir_proto::client::compat::PromLabelMatcher;
use mimir_proto::client::streaming::{
    MemoryConsumptionTracker, QueryLimiter, QueryMetrics, QueryStreamClient,
    SeriesChunksStreamReader, StreamError,
};
use mimir_proto::compat::PromLabels;
use mimir_proto::ingesterpb::{Chunk, QueryStreamResponse, QueryStreamSeriesChunks};
use mimir_querier::distributor_queryable::{
    Distributor, DistributorConfigProvider, DistributorQueryable,
};
use mimir_querier::stats::SafeStats;
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair};
use mimir_storage::lazyquery::{
    Context, LabelHints, Querier as LazyQuerier, Queryable as LazyQueryable, SelectHints,
};
use mimir_storage::series::{Labels, SeriesSet, ValueType};
use mimir_tsdb::head::{Head, HeadOptions};
use mimir_tsdb::matcher::LabelMatcher;
use mimir_tsdb::querier::TsdbQuerier;
use tokio::sync::{watch, Mutex as AsyncMutex};

use mimir_proto::compat::{PromFloatHistogram, PromHistogram};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, Histogram};
use mimir_tsdb::compact::SampleValue;
use tempfile::TempDir;

const CHUNK_OFFSET_MS: i64 = 3_600_000;
const CHUNK_LENGTH_MS: i64 = 3 * CHUNK_OFFSET_MS;
const SAMPLE_RATE_MS: i64 = 15_000;
const SAMPLES_PER_CHUNK: usize = (CHUNK_LENGTH_MS / SAMPLE_RATE_MS) as usize;
const SECOND_CHUNK_START_MS: i64 = CHUNK_OFFSET_MS;
const EPSILON: f64 = 0.000001;

fn prom_labels(pairs: &[(&str, &str)]) -> PromLabels {
    PromLabels::from_strings(
        &pairs
            .iter()
            .flat_map(|(name, value)| [*name, *value])
            .collect::<Vec<_>>(),
    )
}

fn float_chunk(samples: &[(i64, f64)]) -> Chunk {
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
    for &(timestamp, value) in samples {
        data.add(SamplePair { timestamp, value }).unwrap();
    }
    Chunk {
        start_timestamp_ms: samples.first().map(|sample| sample.0).unwrap_or(0),
        end_timestamp_ms: samples.last().map(|sample| sample.0).unwrap_or(0),
        encoding: Encoding::PrometheusXorChunk as i32,
        data: Bytes::from(data.marshal().unwrap()),
    }
}

fn histogram_chunk(samples: &[(i64, &Histogram)]) -> Chunk {
    let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).unwrap();
    for &(timestamp, histogram) in samples {
        data.add_histogram(timestamp, histogram).unwrap();
    }
    Chunk {
        start_timestamp_ms: samples.first().map(|sample| sample.0).unwrap_or(0),
        end_timestamp_ms: samples.last().map(|sample| sample.0).unwrap_or(0),
        encoding: Encoding::PrometheusHistogramChunk as i32,
        data: Bytes::from(data.marshal().unwrap()),
    }
}

fn float_histogram_chunk(samples: &[(i64, &FloatHistogram)]) -> Chunk {
    let mut data = new_for_encoding(Encoding::PrometheusFloatHistogramChunk).unwrap();
    for &(timestamp, histogram) in samples {
        data.add_float_histogram(timestamp, histogram).unwrap();
    }
    Chunk {
        start_timestamp_ms: samples.first().map(|sample| sample.0).unwrap_or(0),
        end_timestamp_ms: samples.last().map(|sample| sample.0).unwrap_or(0),
        encoding: Encoding::PrometheusFloatHistogramChunk as i32,
        data: Bytes::from(data.marshal().unwrap()),
    }
}

struct MockQueryStreamClient {
    batches: Vec<Vec<QueryStreamSeriesChunks>>,
}

#[tonic::async_trait]
impl QueryStreamClient for MockQueryStreamClient {
    async fn recv(&mut self) -> Result<Option<QueryStreamResponse>, StreamError> {
        if self.batches.is_empty() {
            return Ok(None);
        }
        Ok(Some(QueryStreamResponse {
            streaming_series_chunks: self.batches.remove(0),
            ..Default::default()
        }))
    }

    fn close_send(&mut self) {}
}

fn stream_reader(
    batches: Vec<Vec<QueryStreamSeriesChunks>>,
) -> Arc<AsyncMutex<SeriesChunksStreamReader>> {
    let series_count = batches.iter().map(Vec::len).sum();
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let mut reader = SeriesChunksStreamReader::new(
        cancel_rx,
        Box::new(MockQueryStreamClient { batches }),
        "ingester",
        series_count,
        Arc::new(QueryLimiter::new(0, 0, 0, 0)),
        Arc::new(MemoryConsumptionTracker::unlimited()),
        Arc::new(|| {}),
    );
    reader.start_buffering();
    Arc::new(AsyncMutex::new(reader))
}

fn stream_series(labels: &[(&str, &str)], chunks: Vec<Chunk>) -> StreamingSeries {
    StreamingSeries {
        labels: prom_labels(labels),
        sources: vec![StreamingSeriesSource {
            series_index: 0,
            stream_reader: stream_reader(vec![vec![QueryStreamSeriesChunks {
                series_index: 0,
                chunks,
            }]]),
        }],
    }
}

#[derive(Clone)]
struct StreamingSeriesSpec {
    labels: Vec<(String, String)>,
    chunks: Vec<Chunk>,
}

#[derive(Default)]
struct MockDistributor {
    series: Vec<StreamingSeriesSpec>,
}

fn response_from_specs(specs: &[StreamingSeriesSpec]) -> CombinedQueryStreamResponse {
    CombinedQueryStreamResponse {
        streaming_series: specs
            .iter()
            .map(|spec| {
                let labels: Vec<(&str, &str)> = spec
                    .labels
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str()))
                    .collect();
                stream_series(&labels, spec.chunks.clone())
            })
            .collect(),
        stream_readers: Vec::new(),
    }
}

impl Distributor for MockDistributor {
    fn query_stream(
        &self,
        _ctx: &Context,
        _query_metrics: &QueryMetrics,
        _from: i64,
        _to: i64,
        _matchers: &[PromLabelMatcher],
    ) -> Result<CombinedQueryStreamResponse, QueryError> {
        Ok(response_from_specs(&self.series))
    }

    fn metrics_for_label_matchers(
        &self,
        _ctx: &Context,
        _from: i64,
        _through: i64,
        _hints: Option<&SelectHints>,
        _matchers: &[PromLabelMatcher],
    ) -> Result<Vec<PromLabels>, QueryError> {
        Ok(Vec::new())
    }

    fn label_values(
        &self,
        _ctx: &Context,
        _from: i64,
        _to: i64,
        _label_name: &str,
        _hints: Option<&LabelHints>,
        _matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        Ok(Vec::new())
    }

    fn label_names(
        &self,
        _ctx: &Context,
        _from: i64,
        _to: i64,
        _hints: Option<&LabelHints>,
        _matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        Ok(Vec::new())
    }
}

struct ZeroWithin;

impl DistributorConfigProvider for ZeroWithin {
    fn query_ingesters_within(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
}

fn distributor_queryable(
    series: Vec<StreamingSeriesSpec>,
) -> Arc<DistributorQueryable<MockDistributor>> {
    Arc::new(DistributorQueryable::new(
        MockDistributor { series },
        Arc::new(ZeroWithin),
        Arc::new(QueryMetrics::new(None)),
        Arc::new(SafeStats::default()),
    ))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FixtureValueKind {
    Float,
    Histogram,
    FloatHistogram,
}

fn prom_histogram(h: &Histogram) -> PromHistogram {
    PromHistogram {
        counter_reset_hint: h.counter_reset_hint as i32,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|span| mimir_proto::compat::PromSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|span| mimir_proto::compat::PromSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

fn prom_float_histogram(h: &FloatHistogram) -> PromFloatHistogram {
    PromFloatHistogram {
        counter_reset_hint: h.counter_reset_hint as i32,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|span| mimir_proto::compat::PromSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|span| mimir_proto::compat::PromSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

struct HeadQueryable {
    _dir: TempDir,
    head: Arc<Head>,
}

impl HeadQueryable {
    fn new(value_type: fn(i64) -> FixtureValueKind) -> (Self, i64) {
        let dir = tempfile::tempdir().unwrap();
        let head = Arc::new(Head::open(dir.path(), HeadOptions::default(), i64::MIN).unwrap());
        let labels = [("__name__", "foo")];
        let mut appender = head.appender();
        for i in 0..(24 * SAMPLES_PER_CHUNK) {
            let chunk_index = (i / SAMPLES_PER_CHUNK) as i64;
            let sample_index = (i % SAMPLES_PER_CHUNK) as i64;
            let ts = chunk_index * CHUNK_OFFSET_MS + sample_index * SAMPLE_RATE_MS;
            match value_type(ts) {
                FixtureValueKind::Float => {
                    appender.append_float(None, &labels, ts, ts as f64).unwrap();
                }
                FixtureValueKind::Histogram => {
                    appender
                        .append_histogram(None, &labels, 0, ts, support::test_histogram(ts))
                        .unwrap();
                }
                FixtureValueKind::FloatHistogram => {
                    appender
                        .append_float_histogram(
                            None,
                            &labels,
                            0,
                            ts,
                            support::test_float_histogram(ts),
                        )
                        .unwrap();
                }
            }
        }
        appender.commit().unwrap();
        let through = 24 * CHUNK_OFFSET_MS;
        (Self { _dir: dir, head }, through)
    }
}

struct TsdbEngineQuerier {
    head: Arc<Head>,
    mint: i64,
    maxt: i64,
}

impl TsdbEngineQuerier {
    fn series_for(
        &self,
        sort_series: bool,
        matchers: &[LabelMatcher],
    ) -> Vec<Arc<dyn mimir_promql::engine::storage::Series>> {
        let querier = TsdbQuerier::new(Some(self.head.as_ref()), Vec::new(), self.mint, self.maxt);
        let selected = querier.select(sort_series, matchers).unwrap();
        let mut out: Vec<Arc<dyn mimir_promql::engine::storage::Series>> = Vec::new();
        for series in selected {
            let mut samples = Vec::new();
            for sample in series.samples {
                match sample.value {
                    SampleValue::Float(value) => samples.push(Sample {
                        t: sample.t,
                        f: value,
                        ..Sample::default()
                    }),
                    SampleValue::Histogram(histogram) => samples.push(Sample {
                        t: sample.t,
                        fh: Some(histogram.to_float()),
                        ..Sample::default()
                    }),
                    SampleValue::FloatHistogram(histogram) => samples.push(Sample {
                        t: sample.t,
                        fh: Some(*histogram),
                        ..Sample::default()
                    }),
                }
            }
            out.push(Arc::new(EngineSeriesAdapter {
                labels: series.labels,
                samples,
            }));
        }
        out
    }
}

impl EngineQuerier for TsdbEngineQuerier {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn EngineSeriesSet> {
        Box::new(EngineSeriesSetAdapter {
            series: self.series_for(sort_series, matchers),
            index: -1,
        })
    }
}

struct TsdbEngineQueryable {
    head: Arc<Head>,
}

impl EngineQueryable for TsdbEngineQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn EngineQuerier>, String> {
        Ok(Box::new(TsdbEngineQuerier {
            head: Arc::clone(&self.head),
            mint,
            maxt,
        }))
    }
}

struct EngineSeriesAdapter {
    labels: Labels,
    samples: Vec<Sample>,
}

impl mimir_promql::engine::storage::Series for EngineSeriesAdapter {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        Box::new(mimir_promql::engine::storage::VecSampleIterator::new(
            self.samples.clone(),
        ))
    }
}

struct EngineSeriesSetAdapter {
    series: Vec<Arc<dyn mimir_promql::engine::storage::Series>>,
    index: isize,
}

impl EngineSeriesSet for EngineSeriesSetAdapter {
    fn next(&mut self) -> bool {
        self.index += 1;
        self.index < self.series.len() as isize
    }

    fn at(&self) -> &dyn mimir_promql::engine::storage::Series {
        self.series[self.index.max(0) as usize].as_ref()
    }

    fn at_arc(&self) -> Option<Arc<dyn mimir_promql::engine::storage::Series>> {
        self.series.get(self.index.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<String> {
        None
    }
}

struct LazyEngineQuerier {
    inner: Box<dyn LazyQuerier>,
    tenant_id: String,
}

impl LazyEngineQuerier {
    fn adapt(&self, set: &mut dyn SeriesSet) -> Box<dyn EngineSeriesSet> {
        let mut series: Vec<Arc<dyn mimir_promql::engine::storage::Series>> = Vec::new();
        while set.next() {
            let Some(lazy) = set.at() else {
                continue;
            };
            let mut samples = Vec::new();
            let mut iterator = lazy.iterator();
            loop {
                match iterator.next() {
                    ValueType::None => break,
                    ValueType::Float => {
                        let (t, f) = iterator.at();
                        samples.push(Sample {
                            t,
                            f,
                            ..Sample::default()
                        });
                    }
                    ValueType::Histogram | ValueType::FloatHistogram => {
                        let (t, histogram) = iterator.at_float_histogram();
                        samples.push(Sample {
                            t,
                            fh: Some(support::tsdb_float_histogram(&histogram)),
                            ..Sample::default()
                        });
                    }
                }
            }
            series.push(Arc::new(EngineSeriesAdapter {
                labels: lazy.labels(),
                samples,
            }));
        }
        if let Some(err) = set.err() {
            let err = err.to_string();
            return Box::new(ErrorEngineSeriesSet { err });
        }
        Box::new(EngineSeriesSetAdapter { series, index: -1 })
    }
}

struct ErrorEngineSeriesSet {
    err: String,
}

impl EngineSeriesSet for ErrorEngineSeriesSet {
    fn next(&mut self) -> bool {
        false
    }

    fn at(&self) -> &dyn mimir_promql::engine::storage::Series {
        panic!("error series set has no series")
    }

    fn err(&self) -> Option<String> {
        Some(self.err.clone())
    }
}

impl EngineQuerier for LazyEngineQuerier {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn EngineSeriesSet> {
        self.select_with_hints(
            sort_series,
            &mimir_promql::engine::storage::SelectHints::default(),
            matchers,
        )
    }

    fn select_with_hints(
        &self,
        sort_series: bool,
        hints: &mimir_promql::engine::storage::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn EngineSeriesSet> {
        let hints = SelectHints {
            start: hints.start,
            end: hints.end,
            step: hints.step,
            range: hints.range,
            func: hints.func.clone(),
            grouping: hints.grouping.clone(),
            by: hints.by,
            ..SelectHints::default()
        };
        let ctx = Context {
            tenant_id: Some(self.tenant_id.clone()),
            ..Default::default()
        };
        let mut set = self.inner.select(&ctx, sort_series, Some(&hints), matchers);
        self.adapt(set.as_mut())
    }
}

struct LazyEngineQueryable {
    inner: Arc<dyn LazyQueryable>,
    tenant_id: String,
}

impl EngineQueryable for LazyEngineQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn EngineQuerier>, String> {
        Ok(Box::new(LazyEngineQuerier {
            inner: self
                .inner
                .querier(mint, maxt)
                .map_err(|e| e.to_string())?,
            tenant_id: self.tenant_id.clone(),
        }))
    }
}

struct CombinedEngineQueryable {
    inner: Vec<Arc<dyn EngineQueryable>>,
}

impl EngineQueryable for CombinedEngineQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn EngineQuerier>, String> {
        let mut queriers = Vec::new();
        for queryable in &self.inner {
            queriers.push(queryable.querier(mint, maxt)?);
        }
        Ok(Box::new(CombinedEngineQuerier { queriers }))
    }
}

struct CombinedEngineQuerier {
    queriers: Vec<Box<dyn EngineQuerier>>,
}

impl EngineQuerier for CombinedEngineQuerier {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn EngineSeriesSet> {
        let mut series = Vec::new();
        for querier in &self.queriers {
            let mut set = querier.select(sort_series, matchers);
            while let Some(item) = set.next_arc() {
                series.push(item);
            }
            if let Some(err) = set.err() {
            let err = err.to_string();
                return Box::new(ErrorEngineSeriesSet { err });
            }
        }
        Box::new(EngineSeriesSetAdapter { series, index: -1 })
    }

    fn select_with_hints(
        &self,
        sort_series: bool,
        hints: &mimir_promql::engine::storage::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn EngineSeriesSet> {
        let mut series = Vec::new();
        for querier in &self.queriers {
            let mut set = querier.select_with_hints(sort_series, hints, matchers);
            while let Some(item) = set.next_arc() {
                series.push(item);
            }
            if let Some(err) = set.err() {
            let err = err.to_string();
                return Box::new(ErrorEngineSeriesSet { err });
            }
        }
        Box::new(EngineSeriesSetAdapter { series, index: -1 })
    }
}

fn almost_equal(left: f64, right: f64) -> bool {
    if left == right {
        return true;
    }
    let abs_sum = left.abs() + right.abs();
    let diff = (left - right).abs();
    if left == 0.0 || right == 0.0 || abs_sum < f64::MIN_POSITIVE {
        return diff < EPSILON * f64::MIN_POSITIVE;
    }
    diff / abs_sum.min(f64::MAX) < EPSILON
}

fn normalize_histogram(histogram: &mut FloatHistogram) {
    histogram.counter_reset_hint = CounterResetHint::UnknownCounterReset;
}

fn assert_histogram_eq(expected: &FloatHistogram, actual: &mut FloatHistogram) {
    let mut expected = expected.clone();
    normalize_histogram(&mut expected);
    normalize_histogram(actual);
    assert_eq!(&expected, actual);
}

fn assert_histogram_almost_eq(expected: &FloatHistogram, actual: &FloatHistogram) {
    let mut expected = expected.clone();
    let mut actual = actual.clone();
    normalize_histogram(&mut expected);
    normalize_histogram(&mut actual);
    assert_eq!(expected.schema, actual.schema);
    assert!(
        almost_equal(expected.count, actual.count),
        "count: expected {}, got {}",
        expected.count,
        actual.count
    );
    assert!(
        almost_equal(expected.sum, actual.sum),
        "sum: expected {}, got {}",
        expected.sum,
        actual.sum
    );
    assert!(almost_equal(expected.zero_threshold, actual.zero_threshold));
    assert!(almost_equal(expected.zero_count, actual.zero_count));
    assert_eq!(expected.positive_spans, actual.positive_spans);
    assert_eq!(expected.negative_spans, actual.negative_spans);
    assert_eq!(
        expected.positive_buckets.len(),
        actual.positive_buckets.len()
    );
    for (e, a) in expected
        .positive_buckets
        .iter()
        .zip(&actual.positive_buckets)
    {
        assert!(
            almost_equal(*e, *a),
            "positive bucket: expected {e}, got {a}"
        );
    }
    assert_eq!(
        expected.negative_buckets.len(),
        actual.negative_buckets.len()
    );
    for (e, a) in expected
        .negative_buckets
        .iter()
        .zip(&actual.negative_buckets)
    {
        assert!(
            almost_equal(*e, *a),
            "negative bucket: expected {e}, got {a}"
        );
    }
}

fn execute_range_query(
    queryable: Arc<dyn EngineQueryable>,
    query: &str,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
) -> Result<Vec<EngineSeries>, String> {
    let engine = Engine::new(EngineOpts {
        max_samples: 1_000_000,
        timeout: Duration::from_secs(60),
        ..EngineOpts::default()
    });
    let query = engine
        .new_range_query(queryable, None, query, start_ms, end_ms, step_ms)
        .map_err(|err| err.to_string())?;
    let result = query.exec();
    if let Some(err) = result.error {
        return Err(err.to_string());
    }
    match result.value {
        Some(Value::Matrix(matrix)) => Ok(matrix),
        other => Err(format!("expected matrix, got {other:?}")),
    }
}

fn value_type_name(kind: FixtureValueKind) -> &'static str {
    match kind {
        FixtureValueKind::Float => "float",
        FixtureValueKind::Histogram => "integer histogram",
        FixtureValueKind::FloatHistogram => "float histogram",
    }
}

fn assert_float_points(
    points: &[mimir_promql::engine::value::FPoint],
    step_ms: i64,
    expected_count: usize,
    value_type: FixtureValueKind,
    query: &str,
) {
    let kind = value_type_name(value_type);
    assert_eq!(points.len(), expected_count, "{kind}: {query}");
    let mut ts = 0;
    for (index, point) in points.iter().enumerate() {
        let expected_t = if query == "rate(foo[1m])" {
            (index as i64 + 1) * step_ms
        } else {
            ts
        };
        assert_eq!(point.t, expected_t, "{kind}: {query}");
        let expected_value = if query == "rate(foo[1m])" {
            1000.0
        } else {
            ts as f64
        };
        assert!(
            almost_equal(expected_value, point.f),
            "{}: {query}: timestamp {ts}: expected {expected_value}, got {}",
            value_type_name(value_type),
            point.f
        );
        ts += step_ms;
    }
}

// Upstream: pkg/querier/querier_test.go::TestQuerier
#[test]
fn test_querier() {
    let cases = [
        (
            "float: windowed rates with small step",
            "rate(foo[1m])",
            SAMPLE_RATE_MS * 4,
            Labels::empty(),
            FixtureValueKind::Float,
            (|from: i64, through: i64, step: i64| (through - from) / step)
                as fn(i64, i64, i64) -> i64,
        ),
        (
            "float: single point gets with low step",
            "foo",
            SAMPLE_RATE_MS * 4,
            Labels::from_strings(&["__name__", "foo"]),
            FixtureValueKind::Float,
            (|from: i64, through: i64, step: i64| (through - from) / step + 1)
                as fn(i64, i64, i64) -> i64,
        ),
        (
            "float: rate with large step",
            "rate(foo[1m])",
            SAMPLE_RATE_MS * 4 * 10,
            Labels::empty(),
            FixtureValueKind::Float,
            (|from: i64, through: i64, step: i64| (through - from) / step)
                as fn(i64, i64, i64) -> i64,
        ),
        (
            "float: single point gets with large step",
            "foo",
            SAMPLE_RATE_MS * 4 * 10,
            Labels::from_strings(&["__name__", "foo"]),
            FixtureValueKind::Float,
            (|from: i64, through: i64, step: i64| (through - from) / step + 1)
                as fn(i64, i64, i64) -> i64,
        ),
        (
            "integer histogram: single point gets with low step",
            "foo",
            SAMPLE_RATE_MS * 4,
            Labels::from_strings(&["__name__", "foo"]),
            FixtureValueKind::Histogram,
            (|from: i64, through: i64, step: i64| (through - from) / step + 1)
                as fn(i64, i64, i64) -> i64,
        ),
        (
            "float histogram: single point gets with low step",
            "foo",
            SAMPLE_RATE_MS * 4,
            Labels::from_strings(&["__name__", "foo"]),
            FixtureValueKind::FloatHistogram,
            (|from: i64, through: i64, step: i64| (through - from) / step + 1)
                as fn(i64, i64, i64) -> i64,
        ),
        (
            "float histogram: with large step",
            "foo",
            SAMPLE_RATE_MS * 4 * 10,
            Labels::from_strings(&["__name__", "foo"]),
            FixtureValueKind::FloatHistogram,
            (|from: i64, through: i64, step: i64| (through - from) / step + 1)
                as fn(i64, i64, i64) -> i64,
        ),
        (
            "float to histogram: check transition with low steps",
            "foo",
            SAMPLE_RATE_MS * 4,
            Labels::from_strings(&["__name__", "foo"]),
            FixtureValueKind::Float,
            (|from: i64, through: i64, step: i64| (through - from) / step + 1)
                as fn(i64, i64, i64) -> i64,
        ),
    ];

    for (name, query, step, expected_labels, kind, sample_count) in cases {
        let actual_kind = if name.starts_with("float to histogram") {
            FixtureValueKind::FloatHistogram
        } else {
            kind
        };
        let transition = name.starts_with("float to histogram");
        let value_type: fn(i64) -> FixtureValueKind = match actual_kind {
            FixtureValueKind::Float => |_| FixtureValueKind::Float,
            FixtureValueKind::Histogram => |_| FixtureValueKind::Histogram,
            FixtureValueKind::FloatHistogram if transition => |ts| {
                if ts <= SECOND_CHUNK_START_MS {
                    FixtureValueKind::Float
                } else {
                    FixtureValueKind::FloatHistogram
                }
            },
            FixtureValueKind::FloatHistogram => |_| FixtureValueKind::FloatHistogram,
        };
        let (head, through) = HeadQueryable::new(value_type);
        let distributor = distributor_queryable(Vec::new());
        let queryable = Arc::new(CombinedEngineQueryable {
            inner: vec![
                Arc::new(LazyEngineQueryable {
                    inner: distributor as Arc<dyn LazyQueryable>,
                    tenant_id: "0".to_string(),
                }),
                Arc::new(TsdbEngineQueryable {
                    head: Arc::clone(&head.head),
                }),
            ],
        });
        let matrix = execute_range_query(queryable, query, 0, through, step)
            .unwrap_or_else(|err| panic!("{name}: {err}"));
        assert_eq!(matrix.len(), 1, "{name}");
        let series = &matrix[0];
        assert_eq!(series.metric, expected_labels, "{name}");
        let expected_samples = sample_count(0, through, step) as usize;
        assert_eq!(
            series.floats.len() + series.histograms.len(),
            expected_samples,
            "{name}"
        );
        if name.starts_with("float to histogram") {
            let mut ts = 0;
            for point in &series.floats {
                assert!(ts <= SECOND_CHUNK_START_MS, "{name}");
                assert_eq!(point.t, ts, "{name}");
                assert!(almost_equal(ts as f64, point.f), "{name}");
                ts += step;
            }
            for point in &series.histograms {
                assert!(ts > SECOND_CHUNK_START_MS, "{name}");
                assert_eq!(point.t, ts, "{name}");
                let mut actual = point.h.clone();
                let expected = support::test_float_histogram(ts);
                assert_histogram_eq(&expected, &mut actual);
                ts += step;
            }
        } else if actual_kind == FixtureValueKind::Float {
            assert_float_points(&series.floats, step, expected_samples, actual_kind, query);
            assert!(series.histograms.is_empty(), "{name}");
        } else {
            assert!(series.floats.is_empty(), "{name}");
            let mut ts = 0;
            for point in &series.histograms {
                assert_eq!(point.t, ts, "{name}");
                let mut expected = if actual_kind == FixtureValueKind::Histogram {
                    support::test_histogram(ts).to_float()
                } else {
                    support::test_float_histogram(ts)
                };
                normalize_histogram(&mut expected);
                let mut actual = point.h.clone();
                normalize_histogram(&mut actual);
                assert_histogram_almost_eq(&expected, &actual);
                ts += step;
            }
            assert_eq!(series.histograms.len(), expected_samples, "{name}");
        }
    }
}

// Upstream: pkg/querier/querier_test.go::TestQuerier_QueryableReturnsChunksOutsideQueriedRange
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_querier_queryable_returns_chunks_outside_queried_range() {
    let query_start = 1_635_746_400_000;
    let query_end = 1_635_746_700_000;
    let query_step = 60_000;
    let first = float_chunk(&[
        (query_start - 9 * 60_000, 1.0),
        (query_start - 8 * 60_000, 1.0),
        (query_start - 7 * 60_000, 1.0),
    ]);
    let second = float_chunk(&[
        (query_start - 9 * 60_000, 1.0),
        (query_start - 8 * 60_000, 3.0),
        (query_start - 7 * 60_000, 5.0),
        (query_start - 6 * 60_000, 7.0),
        (query_start - 5 * 60_000, 11.0),
        (query_start - 4 * 60_000, 13.0),
        (query_start - 3 * 60_000, 17.0),
        (query_start - 2 * 60_000, 19.0),
        (query_start - 1 * 60_000, 23.0),
        (query_start, 29.0),
        (query_start + 60_000, 31.0),
        (query_start + 2 * 60_000, 37.0),
    ]);
    let third = float_chunk(&[
        (query_start + 4 * 60_000, 41.0),
        (query_start + 5 * 60_000, 43.0),
        (query_start + 6 * 60_000, 47.0),
        (query_start + 7 * 60_000, 53.0),
    ]);
    let distributor = distributor_queryable(vec![
        StreamingSeriesSpec {
            labels: vec![("__name__".to_string(), "one".to_string())],
            chunks: vec![first],
        },
        StreamingSeriesSpec {
            labels: vec![("__name__".to_string(), "one".to_string())],
            chunks: vec![second],
        },
        StreamingSeriesSpec {
            labels: vec![("__name__".to_string(), "one".to_string())],
            chunks: vec![third],
        },
    ]);
    let queryable = Arc::new(LazyEngineQueryable {
        inner: distributor,
        tenant_id: "user-1".to_string(),
    });
    let matrix = execute_range_query(
        queryable,
        r#"sum({__name__=~".+"})"#,
        query_start,
        query_end,
        query_step,
    )
    .unwrap();
    assert_eq!(matrix.len(), 1);
    let points: Vec<(i64, f64)> = matrix[0]
        .floats
        .iter()
        .map(|point| (point.t, point.f))
        .collect();
    assert_eq!(
        points,
        vec![
            (1_635_746_400_000, 29.0),
            (1_635_746_460_000, 31.0),
            (1_635_746_520_000, 37.0),
            (1_635_746_580_000, 37.0),
            (1_635_746_640_000, 78.0),
            (1_635_746_700_000, 80.0),
        ]
    );
}

// Upstream: pkg/querier/querier_test.go::TestBatchMergeChunks
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_batch_merge_chunks() {
    let query_start = 1_635_746_400_000;
    let query_end = 1_635_746_460_000;
    let query_step = 1_000;
    let mut s1 = Vec::new();
    let mut s2 = Vec::new();
    for i in 0..12_i64 {
        let timestamp = query_start + i * query_step;
        s1.push((timestamp, (i * 15_000) as f64));
        if i != 9 {
            s2.push((timestamp, (i * 15_000) as f64));
        }
    }
    let c1 = float_chunk(&s1);
    let c2 = float_chunk(&s2);
    let chunks12 = vec![c1.clone(), c2.clone()];
    let chunks21 = vec![c2, c1];
    let distributor = distributor_queryable(vec![
        StreamingSeriesSpec {
            labels: vec![
                ("__name__".to_string(), "one".to_string()),
                ("instance".to_string(), "foo".to_string()),
            ],
            chunks: chunks12,
        },
        StreamingSeriesSpec {
            labels: vec![
                ("__name__".to_string(), "one".to_string()),
                ("instance".to_string(), "bar".to_string()),
            ],
            chunks: chunks21,
        },
    ]);
    let queryable = Arc::new(LazyEngineQueryable {
        inner: distributor,
        tenant_id: "user-1".to_string(),
    });
    let matrix = execute_range_query(
        queryable,
        r#"rate({__name__=~".+"}[10s])"#,
        query_start,
        query_end,
        query_step,
    )
    .unwrap();
    assert_eq!(matrix.len(), 2);
    let floats = |series: &EngineSeries| {
        let mut points: Vec<(i64, f64)> = series
            .floats
            .iter()
            .map(|point| (point.t, point.f))
            .collect();
        points.sort_by_key(|point| point.0);
        points
    };
    assert_eq!(floats(&matrix[0]), floats(&matrix[1]));
    assert_eq!(matrix[0].histograms, matrix[1].histograms);
}
