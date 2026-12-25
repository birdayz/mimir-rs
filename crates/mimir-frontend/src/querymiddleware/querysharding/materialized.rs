//! Ported from pkg/frontend/querymiddleware/{sharded_queryable,querysharding}.go.

use std::collections::HashMap;
use std::sync::Arc;

use super::super::engine::promql_result_to_samples;
use super::super::roundtrip::{
    APIError, APIErrorType, EngineOptions, HandlerResult, MetricsQueryRequest, MiddlewareError,
    Response,
};
use super::super::sharded_queryable::new_series_set_from_embedded_queries_results;
use mimir_promql::engine::{
    engine::{EngineError, QueryOpts},
    storage::{SelectHints, SeriesSet, VecSeriesSet},
    Engine, EngineOpts, Querier, Queryable, StorageSample, StorageSeries, StorageSeriesTrait,
    Value,
};
use mimir_promql::Expr;
use mimir_proto::{
    compat::LabelAdapter,
    cortexpb::{self, FloatHistogramPair, FloatSample},
    queryrangepb::{PrometheusData, PrometheusResponse, SampleStream},
};
use mimir_streamingpromql::operators::selectors as mqe;
use mimir_streamingpromql::types::{FPoint, HPoint, MimirQueryOpts};
use mimir_tsdb::{
    chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan},
    labels::{Label, Labels},
    matcher::LabelMatcher,
};

type SelectorKey = Vec<(String, String, String)>;
fn selector_key(matchers: &[LabelMatcher]) -> SelectorKey {
    let mut key: Vec<_> = matchers
        .iter()
        .map(|m| (m.name.clone(), m.match_type.to_string(), m.value.clone()))
        .collect();
    key.sort_unstable();
    key
}

/// The engine evaluating the outer query over the results of the embedded queries
/// (`ExecuteQueryOnQueryable` in querysharding.go).
pub(crate) struct MaterializedEngine {
    kind: EngineKind,
    max_samples: usize,
}

enum EngineKind {
    Prometheus(Box<Engine>),
    Mimir(Result<Box<mimir_streamingpromql::Engine>, String>),
}

impl MaterializedEngine {
    pub(crate) fn new(options: &EngineOptions) -> Self {
        let interval = options.default_evaluation_interval.as_millis() as i64;
        if options.mimir_query_engine {
            let engine = mimir_streamingpromql::Engine::new(
                mimir_streamingpromql::EngineOptions {
                    no_step_subquery_interval_fn:
                        mimir_streamingpromql::expression::NoStepSubqueryIntervalFn(Arc::new(
                            move |_| interval,
                        )),
                    ..Default::default()
                },
                mimir_streamingpromql::QueryLimits::default(),
            )
            .map(|mut engine| {
                engine.set_timeout(Some(options.timeout));
                Box::new(engine)
            });
            return Self {
                kind: EngineKind::Mimir(engine),
                max_samples: usize::MAX,
            };
        }
        Self {
            kind: EngineKind::Prometheus(Box::new(Engine::new(EngineOpts {
                enable_experimental_functions: true,
                enable_binop_fill_modifiers: true,
                enable_unquoted_utf8_names: true,
                enable_delayed_name_removal: options.enable_delayed_name_removal,
                max_samples: options.max_samples,
                timeout: options.timeout,
                no_step_subquery_interval_fn: Arc::new(move |_| interval),
                ..Default::default()
            }))),
            max_samples: options.max_samples,
        }
    }
}

/// The results of the embedded queries, or the error of one that failed. Go only returns that error
/// if the engine reads the series: `sum(empty) + sum(broken)` is empty.
pub(crate) type EmbeddedResults = Vec<(
    Vec<LabelMatcher>,
    Result<Vec<SampleStream>, MiddlewareError>,
)>;

#[derive(Clone)]
struct Materialized {
    results: Arc<HashMap<SelectorKey, Result<Vec<SampleStream>, MiddlewareError>>>,
    read_error: Arc<parking_lot::Mutex<Option<MiddlewareError>>>,
}

enum Point {
    Float(i64, f64),
    Histogram(i64, FloatHistogram),
}

impl Materialized {
    /// The series of `shardedQuerier.Select`, in the sample order of `concreteSeriesIterator`
    /// (pkg/storage/series/series_set.go): at equal timestamps the histogram comes first.
    fn select(
        &self,
        matchers: &[LabelMatcher],
        step: i64,
    ) -> Result<Vec<(Labels, Vec<Point>)>, String> {
        let streams = match self.results.get(&selector_key(matchers)) {
            Some(Ok(streams)) => streams,
            Some(Err(err)) => {
                self.read_error.lock().get_or_insert_with(|| err.clone());
                return Err(err.to_string());
            }
            None => return Err(NO_EMBEDDED_QUERIES.to_string()),
        };
        let set = new_series_set_from_embedded_queries_results(std::slice::from_ref(streams), step);
        let series = set.series.into_iter().map(|s| {
            let labels = Labels::from_labels(
                s.labels
                    .into_iter()
                    .map(|l| Label::new(l.name, l.value))
                    .collect(),
            );
            let mut points = Vec::with_capacity(s.samples.len() + s.histograms.len());
            let mut floats = s.samples.into_iter().peekable();
            for h in s.histograms {
                while let Some(f) = floats.next_if(|f| f.timestamp_ms < h.timestamp_ms) {
                    points.push(Point::Float(f.timestamp_ms, f.value));
                }
                let histogram = h.histogram.map_or_else(
                    || FloatHistogram {
                        sum: mimir_promql::engine::storage::STALE_NAN,
                        ..Default::default()
                    },
                    from_proto,
                );
                points.push(Point::Histogram(h.timestamp_ms, histogram));
            }
            points.extend(floats.map(|f| Point::Float(f.timestamp_ms, f.value)));
            (labels, points)
        });
        Ok(series.collect())
    }
}

const NO_EMBEDDED_QUERIES: &str = "no materialized data for selector";

impl Queryable for Materialized {
    fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(self.clone()))
    }
}

impl Querier for Materialized {
    fn select(&self, sort: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        self.select_with_hints(sort, &SelectHints::default(), matchers)
    }

    fn select_with_hints(
        &self,
        _sort: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        let series = match Materialized::select(self, matchers, hints.step) {
            Ok(series) => series,
            Err(err) => return Box::new(VecSeriesSet::new(Vec::new()).with_error(err)),
        };
        let series = series.into_iter().map(|(labels, points)| {
            let samples = points
                .into_iter()
                .map(|p| match p {
                    Point::Float(t, f) => StorageSample {
                        t,
                        f,
                        ..Default::default()
                    },
                    Point::Histogram(t, h) => StorageSample {
                        t,
                        fh: Some(h),
                        ..Default::default()
                    },
                })
                .collect();
            Box::new(StorageSeries::new(labels, samples)) as Box<dyn StorageSeriesTrait>
        });
        Box::new(VecSeriesSet::new(series.collect()))
    }
}

impl mqe::Storage for Materialized {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn mqe::StorageQuerier>, mimir_streamingpromql::types::Error> {
        Ok(Box::new(self.clone()))
    }
}

impl mqe::StorageQuerier for Materialized {
    fn select(
        &mut self,
        hints: &mqe::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Result<Box<dyn mqe::StorageSeriesSet>, mimir_streamingpromql::types::Error> {
        let series = Materialized::select(self, matchers, hints.step)
            .map_err(mimir_streamingpromql::types::Error::Message)?;
        let series = series.into_iter().map(|(labels, points)| {
            let samples = points
                .into_iter()
                .map(|p| match p {
                    Point::Float(t, f) => mqe::StorageSample::Float(FPoint { t, f }),
                    Point::Histogram(t, h) => mqe::StorageSample::Histogram(HPoint {
                        t,
                        h: Some(Arc::new(h)),
                    }),
                })
                .collect();
            Arc::new(mqe::MemorySeries { labels, samples }) as Arc<dyn mqe::StorageSeries>
        });
        Ok(Box::new(MaterializedSeriesSet {
            series: series.collect(),
            next: 0,
        }))
    }
}

struct MaterializedSeriesSet {
    series: Vec<Arc<dyn mqe::StorageSeries>>,
    next: usize,
}

impl mqe::StorageSeriesSet for MaterializedSeriesSet {
    fn next(&mut self) -> bool {
        self.next += 1;
        self.next <= self.series.len()
    }

    fn at(&self) -> Option<Arc<dyn mqe::StorageSeries>> {
        self.series.get(self.next.checked_sub(1)?).cloned()
    }
}

#[cfg(test)]
pub(crate) fn evaluate_materialized(
    req: &MetricsQueryRequest,
    entries: Vec<(Vec<LabelMatcher>, Vec<SampleStream>)>,
    engine: &MaterializedEngine,
) -> HandlerResult {
    evaluate_materialized_with_expr(req, None, entries, engine)
}

pub(crate) fn evaluate_materialized_with_expr(
    req: &MetricsQueryRequest,
    parsed_expr: Option<&Expr>,
    entries: Vec<(Vec<LabelMatcher>, Vec<SampleStream>)>,
    engine: &MaterializedEngine,
) -> HandlerResult {
    match parsed_expr {
        Some(expr) => match fast::try_evaluate(req, expr, entries, engine.max_samples) {
            fast::Outcome::Done(response) => Ok(response),
            fast::Outcome::Fallback(entries) => {
                let req = req.with_expr(expr.clone())?;
                evaluate_with_engine(&req, entries, engine)
            }
        },
        None => evaluate_with_engine(req, entries, engine),
    }
}

/// Like [`evaluate_materialized_with_expr`] for embedded queries of which some may have failed.
pub(crate) fn evaluate_embedded_results(
    req: &MetricsQueryRequest,
    parsed_expr: Option<&Expr>,
    results: EmbeddedResults,
    engine: &MaterializedEngine,
) -> HandlerResult {
    if results.iter().all(|(_, result)| result.is_ok()) {
        let entries = results
            .into_iter()
            .filter_map(|(matchers, result)| Some((matchers, result.ok()?)))
            .collect();
        return evaluate_materialized_with_expr(req, parsed_expr, entries, engine);
    }
    match parsed_expr {
        Some(expr) => evaluate_results_with_engine(&req.with_expr(expr.clone())?, results, engine),
        None => evaluate_results_with_engine(req, results, engine),
    }
}

fn evaluate_with_engine(
    req: &MetricsQueryRequest,
    entries: Vec<(Vec<LabelMatcher>, Vec<SampleStream>)>,
    engine: &MaterializedEngine,
) -> HandlerResult {
    let results = entries.into_iter().map(|(m, streams)| (m, Ok(streams)));
    evaluate_results_with_engine(req, results.collect(), engine)
}

fn evaluate_results_with_engine(
    req: &MetricsQueryRequest,
    results: EmbeddedResults,
    engine: &MaterializedEngine,
) -> HandlerResult {
    let read_error = Arc::default();
    let storage = Materialized {
        results: Arc::new(
            results
                .into_iter()
                .map(|(matchers, result)| (selector_key(&matchers), result))
                .collect(),
        ),
        read_error: Arc::clone(&read_error),
    };
    let evaluated = match &engine.kind {
        EngineKind::Prometheus(engine) => evaluate_with_prometheus_engine(req, storage, engine),
        EngineKind::Mimir(Ok(engine)) => evaluate_with_mimir_engine(req, storage, engine),
        EngineKind::Mimir(Err(err)) => Err(MiddlewareError::internal(err.clone())),
    };
    let (result_type, result, warnings, infos) =
        evaluated.map_err(|err| read_error.lock().take().unwrap_or(err))?;
    Ok(Response::Prometheus(PrometheusResponse {
        status: "success".into(),
        data: Some(PrometheusData {
            result_type,
            result,
        }),
        warnings,
        infos,
        ..Default::default()
    }))
}

type Evaluated = (String, Vec<SampleStream>, Vec<String>, Vec<String>);

fn evaluate_with_mimir_engine(
    req: &MetricsQueryRequest,
    storage: Materialized,
    engine: &mimir_streamingpromql::Engine,
) -> Result<Evaluated, MiddlewareError> {
    let lookback = i64::try_from(req.get_lookback_delta().as_millis()).unwrap_or(i64::MAX);
    let opts = MimirQueryOpts::new(false, lookback, None, Vec::new());
    let text = req.get_query();
    let mut query = match req {
        MetricsQueryRequest::Instant(r) => {
            engine.new_instant_query_with_options(Arc::new(storage), &text, r.time, Some(&opts))
        }
        MetricsQueryRequest::Range(r) => engine.new_range_query_with_options(
            Arc::new(storage),
            &text,
            r.start,
            r.end,
            r.step,
            Some(&opts),
        ),
        MetricsQueryRequest::RemoteRead(_) => {
            return Err(MiddlewareError::internal("unsupported query type"))
        }
    }
    .map_err(MiddlewareError::bad_data)?;
    let result = query.exec();
    query.close();
    if let Some(err) = result.error {
        let error_type = match result.error_kind {
            mimir_streamingpromql::QueryErrorKind::Timeout => APIErrorType::Timeout,
            mimir_streamingpromql::QueryErrorKind::Canceled => APIErrorType::Canceled,
            mimir_streamingpromql::QueryErrorKind::Other => APIErrorType::Exec,
        };
        return Err(MiddlewareError::from_api(APIError::new(error_type, err)));
    }
    let (result_type, streams) = promql_result_to_samples(&result.value);
    Ok((
        result_type.to_string(),
        streams,
        super::remove_all_annotation_position_information(&result.warnings),
        super::remove_all_annotation_position_information(&result.infos),
    ))
}

fn evaluate_with_prometheus_engine(
    req: &MetricsQueryRequest,
    storage: Materialized,
    engine: &Engine,
) -> Result<Evaluated, MiddlewareError> {
    let opts = Some(QueryOpts {
        lookback_delta: req.get_lookback_delta(),
        ..Default::default()
    });
    let text = req.get_query();
    let query = match req {
        MetricsQueryRequest::Instant(r) => {
            engine.new_instant_query(Arc::new(storage), opts, &text, r.time)
        }
        MetricsQueryRequest::Range(r) => {
            engine.new_range_query(Arc::new(storage), opts, &text, r.start, r.end, r.step)
        }
        MetricsQueryRequest::RemoteRead(_) => {
            return Err(MiddlewareError::internal("unsupported query type"))
        }
    }
    .map_err(|e| MiddlewareError::bad_data(e.to_string()))?;
    let mut result = query.exec();
    query.close();
    if let Some(err) = result.error {
        // `apierror.TypeForError` with the fallback of `mapEngineError`.
        let error_type = match err {
            EngineError::QueryTimeout => APIErrorType::Timeout,
            EngineError::QueryCanceled => APIErrorType::Canceled,
            _ => APIErrorType::Exec,
        };
        return Err(MiddlewareError::from_api(APIError::new(
            error_type,
            err.to_string(),
        )));
    }
    let value = result
        .value
        .ok_or_else(|| MiddlewareError::internal("missing query result"))?;
    let result_type = value.value_type().to_string();
    let streams = match value {
        Value::Vector(v) => v
            .into_iter()
            .map(|s| {
                let mut stream = SampleStream {
                    labels: labels_to_proto(s.metric),
                    ..Default::default()
                };
                if let Some(h) = s.h {
                    stream.histograms.push(histogram_pair(s.t, h));
                } else {
                    stream.samples.push(float(s.t, s.f));
                }
                stream
            })
            .collect(),
        Value::Matrix(m) => m
            .into_iter()
            .map(|s| SampleStream {
                labels: labels_to_proto(s.metric),
                samples: s.floats.into_iter().map(|p| float(p.t, p.f)).collect(),
                histograms: s
                    .histograms
                    .into_iter()
                    .map(|p| histogram_pair(p.t, p.h))
                    .collect(),
            })
            .collect(),
        Value::Scalar(s) => vec![SampleStream {
            samples: vec![float(s.t, s.v)],
            ..Default::default()
        }],
        Value::String(s) => vec![SampleStream {
            labels: vec![LabelAdapter::new("value", s.v)],
            samples: vec![float(s.t, 0.)],
            ..Default::default()
        }],
    };
    let (warnings, infos) = result.warnings.as_strings("", 0, 0);
    Ok((result_type, streams, warnings, infos))
}

fn labels_to_proto(labels: Labels) -> Vec<LabelAdapter> {
    labels
        .to_vec()
        .into_iter()
        .map(|l| LabelAdapter::new(l.name, l.value))
        .collect()
}
fn float(timestamp_ms: i64, value: f64) -> FloatSample {
    FloatSample {
        timestamp_ms,
        value,
    }
}

fn from_proto(h: cortexpb::FloatHistogram) -> FloatHistogram {
    let span = |s: cortexpb::BucketSpan| HistogramSpan {
        offset: s.offset,
        length: s.length,
    };
    FloatHistogram {
        counter_reset_hint: CounterResetHint::from_u8(
            u8::try_from(h.counter_reset_hint).unwrap_or(0),
        ),
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h.positive_spans.into_iter().map(span).collect(),
        negative_spans: h.negative_spans.into_iter().map(span).collect(),
        positive_buckets: h.positive_buckets,
        negative_buckets: h.negative_buckets,
        custom_values: h.custom_values,
    }
}
fn histogram_pair(timestamp_ms: i64, h: FloatHistogram) -> FloatHistogramPair {
    let span = |s: HistogramSpan| cortexpb::BucketSpan {
        offset: s.offset,
        length: s.length,
    };
    FloatHistogramPair {
        timestamp_ms,
        histogram: Some(cortexpb::FloatHistogram {
            counter_reset_hint: h.counter_reset_hint as u32,
            schema: h.schema,
            zero_threshold: h.zero_threshold,
            zero_count: h.zero_count,
            count: h.count,
            sum: h.sum,
            positive_spans: h.positive_spans.into_iter().map(span).collect(),
            negative_spans: h.negative_spans.into_iter().map(span).collect(),
            positive_buckets: h.positive_buckets,
            negative_buckets: h.negative_buckets,
            custom_values: h.custom_values,
        }),
    }
}

mod fast {
    use super::*;
    use mimir_promql::ItemType;
    use mimir_proto::compat::compare_label_adapters;
    use std::hash::Hasher;
    use xxhash_rust::xxh3::Xxh3;

    const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

    type Entries = Vec<(Vec<LabelMatcher>, Vec<SampleStream>)>;

    pub(super) enum Outcome {
        Done(Response),
        Fallback(Entries),
    }

    struct Grid {
        start: i64,
        end: i64,
        step: i64,
    }

    impl Grid {
        #[inline]
        fn contains(&self, t: i64) -> bool {
            if t < self.start || t > self.end {
                return false;
            }
            self.step <= 1 || (i128::from(t) - i128::from(self.start)) % i128::from(self.step) == 0
        }

        #[inline]
        fn valid(&self, s: &FloatSample) -> bool {
            s.value.to_bits() != STALE_NAN_BITS && self.contains(s.timestamp_ms)
        }
    }

    fn plain_selector(vs: &mimir_promql::ast::VectorSelector) -> bool {
        vs.timestamp.is_none()
            && matches!(vs.start_or_end, ItemType::Eof | ItemType::Invalid)
            && vs.offset_ns == 0
            && vs.original_offset_ns == 0
            && vs.original_offset_expr.is_none()
            && !vs.anchored
            && !vs.smoothed
    }

    fn strip_paren(mut expr: &Expr) -> &Expr {
        while let Expr::Paren(p) = expr {
            expr = &p.expr;
        }
        expr
    }

    fn eligible(streams: &[SampleStream]) -> bool {
        streams.iter().all(|s| {
            s.histograms.is_empty()
                && s.labels.windows(2).all(|w| w[0].name < w[1].name)
                && s.samples
                    .windows(2)
                    .all(|w| w[0].timestamp_ms < w[1].timestamp_ms)
        })
    }

    fn sort_streams(streams: &mut [SampleStream]) {
        streams.sort_by(|a, b| compare_label_adapters(&a.labels, &b.labels).cmp(&0));
    }

    fn has_duplicate_labels(sorted: &[SampleStream]) -> bool {
        sorted.windows(2).any(|w| w[0].labels == w[1].labels)
    }

    pub(super) fn try_evaluate(
        req: &MetricsQueryRequest,
        expr: &Expr,
        mut entries: Entries,
        max_samples: usize,
    ) -> Outcome {
        let (grid, instant) = match req {
            MetricsQueryRequest::Instant(r) => (
                Grid {
                    start: r.time,
                    end: r.time,
                    step: 0,
                },
                true,
            ),
            MetricsQueryRequest::Range(r) if r.step > 0 && r.end >= r.start => (
                Grid {
                    start: r.start,
                    end: r.end,
                    step: r.step,
                },
                false,
            ),
            _ => return Outcome::Fallback(entries),
        };
        if entries.len() != 1
            || !eligible(&entries[0].1)
            || !entries[0]
                .1
                .iter()
                .all(|s| s.samples.iter().all(|s| grid.contains(s.timestamp_ms)))
        {
            return Outcome::Fallback(entries);
        }
        let key = selector_key(&entries[0].0);
        let aggregate = match strip_paren(expr) {
            Expr::VectorSelector(vs)
                if plain_selector(vs) && selector_key(&vs.label_matchers) == key =>
            {
                None
            }
            Expr::Aggregate(agg)
                if agg.param.is_none()
                    && matches!(
                        agg.op,
                        ItemType::Sum | ItemType::Min | ItemType::Max | ItemType::Group
                    )
                    && matches!(
                        agg.expr.as_deref().map(strip_paren),
                        Some(Expr::VectorSelector(vs))
                            if plain_selector(vs) && selector_key(&vs.label_matchers) == key
                    ) =>
            {
                Some(agg)
            }
            _ => return Outcome::Fallback(entries),
        };
        let mut streams = std::mem::take(&mut entries[0].1);
        sort_streams(&mut streams);
        if has_duplicate_labels(&streams) {
            entries[0].1 = streams;
            return Outcome::Fallback(entries);
        }
        for stream in &mut streams {
            stream.samples.retain(|s| grid.valid(s));
        }
        streams.retain(|s| !s.samples.is_empty());
        // The engine charges every selected point, plus the aggregated output on top of it.
        let selected: usize = streams.iter().map(|s| s.samples.len()).sum();
        if selected > max_samples {
            entries[0].1 = streams;
            return Outcome::Fallback(entries);
        }
        let result = match aggregate {
            None => streams,
            Some(agg) => {
                let backup = (selected > max_samples / 2).then(|| streams.clone());
                let mut out = aggregate_streams(agg.op, &agg.grouping, agg.without, streams);
                if !instant {
                    sort_streams(&mut out);
                }
                let produced: usize = out.iter().map(|s| s.samples.len()).sum();
                if let Some(backup) = backup {
                    if selected + produced > max_samples {
                        entries[0].1 = backup;
                        return Outcome::Fallback(entries);
                    }
                }
                out
            }
        };
        let result_type = if instant { "vector" } else { "matrix" };
        Outcome::Done(Response::Prometheus(PrometheusResponse {
            status: "success".into(),
            data: Some(PrometheusData {
                result_type: result_type.into(),
                result,
            }),
            ..Default::default()
        }))
    }

    fn kahan_inc(inc: f64, sum: f64, c: f64) -> (f64, f64) {
        let t = sum + inc;
        let c = if t.is_infinite() {
            0.0
        } else if sum.abs() >= inc.abs() {
            c + ((sum - t) + inc)
        } else {
            c + ((inc - t) + sum)
        };
        (t, c)
    }

    struct Acc {
        op: ItemType,
        value: f64,
        c: f64,
    }

    impl Acc {
        #[inline]
        fn new(op: ItemType, f: f64) -> Self {
            Self {
                op,
                value: if op == ItemType::Group { 1.0 } else { f },
                c: 0.0,
            }
        }

        #[inline]
        fn add(&mut self, f: f64) {
            match self.op {
                ItemType::Sum => {
                    let (sum, c) = kahan_inc(f, self.value, self.c);
                    self.value = sum;
                    self.c = c;
                }
                ItemType::Max if self.value < f || self.value.is_nan() => self.value = f,
                ItemType::Min if self.value > f || self.value.is_nan() => self.value = f,
                _ => {}
            }
        }

        #[inline]
        fn finish(&self) -> f64 {
            if self.op == ItemType::Sum {
                self.value + self.c
            } else {
                self.value
            }
        }
    }

    fn is_dropped(name: &str, grouping: &[String], without: bool) -> bool {
        let listed = grouping.iter().any(|g| g == name);
        if without {
            listed || matches!(name, "__name__" | "__type__" | "__unit__")
        } else {
            !listed
        }
    }

    fn group_labels<'a>(
        labels: &'a [LabelAdapter],
        grouping: &'a [String],
        without: bool,
    ) -> impl Iterator<Item = &'a LabelAdapter> {
        labels
            .iter()
            .filter(move |l| !is_dropped(&l.name, grouping, without))
    }

    fn group_hash<'a>(labels: impl Iterator<Item = &'a LabelAdapter>) -> u64 {
        let mut hasher = Xxh3::new();
        for l in labels {
            hasher.write(l.name.as_bytes());
            hasher.write(&[0xff]);
            hasher.write(l.value.as_bytes());
            hasher.write(&[0xfe]);
        }
        hasher.finish()
    }

    struct Group {
        labels: Vec<LabelAdapter>,
        members: Vec<SampleStream>,
        next_same_hash: Option<usize>,
    }

    fn aggregate_streams(
        op: ItemType,
        grouping: &[String],
        without: bool,
        streams: Vec<SampleStream>,
    ) -> Vec<SampleStream> {
        let mut groups: Vec<Group> = Vec::new();
        let mut heads: hashbrown::HashMap<u64, usize> = hashbrown::HashMap::new();
        for stream in streams {
            let hash = group_hash(group_labels(&stream.labels, grouping, without));
            let mut found = None;
            let mut cursor = heads.get(&hash).copied();
            while let Some(i) = cursor {
                let same =
                    groups[i]
                        .labels
                        .iter()
                        .eq(group_labels(&stream.labels, grouping, without));
                if same {
                    found = Some(i);
                    break;
                }
                cursor = groups[i].next_same_hash;
            }
            let index = match found {
                Some(i) => i,
                None => {
                    groups.push(Group {
                        labels: group_labels(&stream.labels, grouping, without)
                            .cloned()
                            .collect(),
                        members: Vec::new(),
                        next_same_hash: heads.get(&hash).copied(),
                    });
                    heads.insert(hash, groups.len() - 1);
                    groups.len() - 1
                }
            };
            groups[index].members.push(stream);
        }
        groups
            .into_iter()
            .map(|group| aggregate_group(op, group))
            .collect()
    }

    fn aggregate_group(op: ItemType, group: Group) -> SampleStream {
        let Group {
            labels,
            mut members,
            ..
        } = group;
        if members.len() == 1 {
            let mut samples = std::mem::take(&mut members[0].samples);
            for s in &mut samples {
                s.value = Acc::new(op, s.value).finish();
            }
            return SampleStream {
                labels,
                samples,
                histograms: Vec::new(),
            };
        }
        let capacity = members.iter().map(|m| m.samples.len()).max().unwrap_or(0);
        let mut samples = Vec::with_capacity(capacity);
        let mut positions = vec![0usize; members.len()];
        loop {
            let mut next_t: Option<i64> = None;
            for (member, &pos) in members.iter().zip(&positions) {
                if let Some(s) = member.samples.get(pos) {
                    next_t = Some(next_t.map_or(s.timestamp_ms, |t| t.min(s.timestamp_ms)));
                }
            }
            let Some(t) = next_t else { break };
            let mut acc: Option<Acc> = None;
            for (member, pos) in members.iter().zip(positions.iter_mut()) {
                let Some(s) = member.samples.get(*pos) else {
                    continue;
                };
                if s.timestamp_ms != t {
                    continue;
                }
                *pos += 1;
                match acc.as_mut() {
                    Some(acc) => acc.add(s.value),
                    None => acc = Some(Acc::new(op, s.value)),
                }
            }
            if let Some(acc) = acc {
                samples.push(float(t, acc.finish()));
            }
        }
        SampleStream {
            labels,
            samples,
            histograms: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::querymiddleware::model_extra::{
        PrometheusInstantQueryRequest, PrometheusRangeQueryRequest,
    };
    use std::time::Duration;

    const STALE: f64 = f64::from_bits(0x7ff0_0000_0000_0002);

    fn stream(labels: &[(&str, &str)], samples: &[(i64, f64)]) -> SampleStream {
        SampleStream {
            labels: labels
                .iter()
                .map(|(n, v)| LabelAdapter::new(*n, *v))
                .collect(),
            samples: samples.iter().map(|(t, v)| float(*t, *v)).collect(),
            histograms: Vec::new(),
        }
    }

    fn dataset() -> Vec<SampleStream> {
        let full = |base: f64| -> Vec<(i64, f64)> {
            (0..=4).map(|i| (i * 15_000, base + i as f64)).collect()
        };
        vec![
            stream(
                &[("__name__", "foo"), ("cluster", "a"), ("pod", "p1")],
                &full(1.0),
            ),
            stream(
                &[("__name__", "foo"), ("cluster", "a"), ("pod", "p2")],
                &[
                    (0, 0.5),
                    (15_000, f64::NAN),
                    (30_000, -0.0),
                    (45_000, STALE),
                    (60_000, 2.25),
                ],
            ),
            stream(
                &[("__name__", "foo"), ("cluster", "b"), ("pod", "p3")],
                &[
                    (0, -0.0),
                    (7_000, 100.0),
                    (30_000, f64::INFINITY),
                    (60_000, f64::NEG_INFINITY),
                ],
            ),
            stream(
                &[("__name__", "foo"), ("cluster", "b"), ("pod", "p4")],
                &[
                    (30_000, f64::NEG_INFINITY),
                    (45_000, 1e308),
                    (60_000, 1e308),
                ],
            ),
            stream(
                &[("__name__", "foo"), ("cluster", "c"), ("pod", "p5")],
                &[(0, STALE), (15_000, STALE)],
            ),
            stream(&[("__name__", "foo"), ("cluster", "d"), ("pod", "p6")], &[]),
            stream(
                &[("__name__", "foo"), ("pod", "p7")],
                &[
                    (0, 0.1),
                    (15_000, 0.2),
                    (30_000, 0.3),
                    (45_000, 0.4),
                    (60_000, 0.7),
                ],
            ),
            stream(
                &[("__name__", "foo"), ("cluster", "e"), ("pod", "p8")],
                &[(30_000, 1e16), (45_000, 1.0)],
            ),
            stream(
                &[("__name__", "foo"), ("cluster", "e"), ("pod", "p9")],
                &[(30_000, 1.0), (45_000, 1e16)],
            ),
            stream(
                &[("__name__", "foo"), ("cluster", "e"), ("pod", "p10")],
                &[(30_000, -1e16), (45_000, -1e16)],
            ),
        ]
    }

    fn requests(expr: &Expr) -> Vec<MetricsQueryRequest> {
        let instant = |time| {
            MetricsQueryRequest::Instant(PrometheusInstantQueryRequest::new(
                "/api/v1/query".into(),
                vec![],
                time,
                Duration::from_secs(300),
                Some(expr.clone()),
                Default::default(),
                None,
                String::new(),
                vec![],
            ))
        };
        let range = |start, end, step| {
            MetricsQueryRequest::Range(PrometheusRangeQueryRequest::new(
                "/api/v1/query_range".into(),
                vec![],
                start,
                end,
                step,
                Duration::from_secs(300),
                Some(expr.clone()),
                Default::default(),
                None,
                String::new(),
                vec![],
            ))
        };
        vec![
            instant(0),
            instant(30_000),
            instant(60_000),
            instant(7_000),
            instant(999_999),
            range(0, 60_000, 15_000),
            range(0, 60_000, 30_000),
            range(0, 60_000, 7_000),
            range(15_000, 45_000, 15_000),
            range(100_000, 200_000, 15_000),
            range(30_000, 30_000, 1_000),
        ]
    }

    fn prometheus_engine(max_samples: usize) -> MaterializedEngine {
        MaterializedEngine::new(&EngineOptions {
            mimir_query_engine: false,
            max_samples,
            ..Default::default()
        })
    }

    fn on_grid(req: &MetricsQueryRequest, streams: &[SampleStream]) -> bool {
        let (start, end, step) = match req {
            MetricsQueryRequest::Range(r) => (r.start, r.end, r.step),
            _ => (req.get_start(), req.get_start(), 1),
        };
        streams.iter().flat_map(|s| &s.samples).all(|s| {
            (start..=end).contains(&s.timestamp_ms) && (s.timestamp_ms - start) % step == 0
        })
    }

    type Normalized = (String, Vec<(Vec<(String, String)>, Vec<(i64, u64)>)>);

    fn normalize(response: Response) -> Normalized {
        let Response::Prometheus(p) = response else {
            panic!("not prometheus")
        };
        assert_eq!(p.status, "success");
        let data = p.data.expect("data");
        (
            data.result_type,
            data.result
                .into_iter()
                .map(|s| {
                    assert!(s.histograms.is_empty());
                    (
                        s.labels.into_iter().map(|l| (l.name, l.value)).collect(),
                        s.samples
                            .into_iter()
                            .map(|x| (x.timestamp_ms, x.value.to_bits()))
                            .collect(),
                    )
                })
                .collect(),
        )
    }

    fn check(query: &str, streams: Vec<SampleStream>, expect_fast: bool) {
        let (expr, parsed) = mimir_promql::promqlext::parse_expr(query);
        parsed.expect("parse");
        let expr = expr.expect("expr");
        let matchers = mimir_promql::extract_selectors(&expr)
            .into_iter()
            .next()
            .expect("selector");
        for req in requests(&expr) {
            let entries = vec![(matchers.clone(), streams.clone())];
            let expected = normalize(
                evaluate_materialized(&req, entries.clone(), &prometheus_engine(50_000_000))
                    .expect("engine"),
            );
            match fast::try_evaluate(&req, &expr, entries, usize::MAX) {
                fast::Outcome::Done(response) => {
                    assert!(expect_fast, "{query}: unexpectedly took the fast path");
                    assert_eq!(normalize(response), expected, "{query} {req:?}");
                }
                fast::Outcome::Fallback(_) => {
                    assert!(
                        !expect_fast || !on_grid(&req, &streams),
                        "{query}: fast path not taken for {req:?}"
                    );
                }
            }
            let via_public = evaluate_materialized_with_expr(
                &req,
                Some(&expr),
                vec![(matchers.clone(), streams.clone())],
                &prometheus_engine(50_000_000),
            )
            .expect("public");
            assert_eq!(normalize(via_public), expected, "{query} {req:?}");
        }
    }

    #[test]
    fn fast_path_matches_engine_for_supported_shapes() {
        for query in [
            "foo",
            "sum(foo)",
            "min(foo)",
            "max(foo)",
            "group(foo)",
            "sum by (cluster) (foo)",
            "min by (cluster) (foo)",
            "max by (cluster) (foo)",
            "group by (cluster) (foo)",
            "sum by (cluster, pod) (foo)",
            "sum by (pod, cluster) (foo)",
            "sum by (missing) (foo)",
            "sum by () (foo)",
            "sum without (pod) (foo)",
            "sum without (cluster, pod) (foo)",
            "max without () (foo)",
            "min without (__name__) (foo)",
            "group without (pod) (foo)",
            "sum by (__name__) (foo)",
        ] {
            check(query, dataset(), true);
        }
    }

    #[test]
    fn fast_path_matches_engine_for_empty_and_single_streams() {
        for query in [
            "foo",
            "sum(foo)",
            "sum by (cluster) (foo)",
            "max without (pod) (foo)",
        ] {
            check(query, Vec::new(), true);
            check(query, vec![dataset().remove(5)], true);
            check(query, vec![dataset().remove(0)], true);
            check(query, vec![dataset().remove(4)], true);
        }
    }

    #[test]
    fn fast_path_matches_engine_for_unsorted_input_order() {
        let mut streams = dataset();
        streams.reverse();
        for query in ["foo", "sum by (cluster) (foo)", "sum(foo)"] {
            check(query, streams.clone(), true);
        }
    }

    #[test]
    fn unsupported_shapes_fall_back_to_engine() {
        for query in [
            "avg(foo)",
            "count(foo)",
            "topk(1, foo)",
            "foo offset 1m",
            "sum(foo) + sum(foo)",
            "sum(rate(foo[1m]))",
            "sum(sum by (cluster) (foo))",
        ] {
            let (expr, _) = mimir_promql::promqlext::parse_expr(query);
            let expr = expr.expect("expr");
            let matchers = mimir_promql::extract_selectors(&expr)
                .into_iter()
                .next()
                .expect("selector");
            for req in requests(&expr) {
                let entries = vec![(matchers.clone(), dataset())];
                assert!(
                    matches!(
                        fast::try_evaluate(&req, &expr, entries, usize::MAX),
                        fast::Outcome::Fallback(_)
                    ),
                    "{query} must fall back"
                );
            }
        }
    }

    struct TestLimits;
    impl crate::querymiddleware::querysharding::ShardingLimits for TestLimits {
        fn query_sharding_total_shards(&self, _: &str) -> usize {
            16
        }
        fn query_sharding_max_regexp_size_bytes(&self, _: &str) -> usize {
            0
        }
        fn query_sharding_max_sharded_queries(&self, _: &str) -> usize {
            128
        }
        fn max_query_parallelism(&self, _: &str) -> usize {
            14
        }
    }

    #[test]
    fn real_sharded_ast_takes_fast_path() {
        use crate::querymiddleware::querysharding::QuerySharder;
        use crate::querymiddleware::roundtrip::Context;

        let (expr, parsed) = mimir_promql::promqlext::parse_expr(
            r#"sum by (pod, namespace, cluster) (rate(http_requests_total{job="api"}[5m]))"#,
        );
        parsed.expect("parse");
        let expr = expr.expect("expr");
        let sharder = QuerySharder::new(Arc::new(TestLimits), 0, Default::default());
        let ctx = Context::background().with_tenant("tenant");
        let sharded = sharder
            .shard(&ctx, &["tenant".to_string()], &expr, 16, None, 1)
            .expect("shard")
            .expect("sharded");
        let matchers = mimir_promql::extract_selectors(&sharded).remove(0);
        let streams: Vec<SampleStream> = (0..6)
            .map(|i| {
                stream(
                    &[
                        ("cluster", "c"),
                        ("namespace", "n"),
                        ("pod", &format!("p{i}")),
                    ],
                    &[(0, i as f64), (15_000, 1.5 * i as f64), (30_000, 0.1)],
                )
            })
            .collect();
        let mut done = 0;
        for req in requests(&sharded) {
            let sharded_req = req.with_expr(sharded.clone()).expect("with_expr");
            let entries = vec![(matchers.clone(), streams.clone())];
            let expected = normalize(
                evaluate_with_engine(
                    &sharded_req,
                    entries.clone(),
                    &prometheus_engine(50_000_000),
                )
                .expect("engine"),
            );
            match fast::try_evaluate(&req, &sharded, entries, usize::MAX) {
                fast::Outcome::Done(response) => {
                    done += 1;
                    assert_eq!(normalize(response), expected, "{req:?}");
                }
                fast::Outcome::Fallback(_) => assert!(
                    !on_grid(&req, &streams),
                    "real sharded AST fell back: {req:?}"
                ),
            }
        }
        assert!(done > 0);
    }

    #[test]
    fn histograms_fall_back_to_engine() {
        let mut streams = dataset();
        streams[0].histograms.push(FloatHistogramPair {
            timestamp_ms: 0,
            histogram: Some(cortexpb::FloatHistogram::default()),
        });
        let (expr, _) = mimir_promql::promqlext::parse_expr("sum(foo)");
        let expr = expr.expect("expr");
        let matchers = mimir_promql::extract_selectors(&expr).remove(0);
        let req = requests(&expr).remove(0);
        assert!(matches!(
            fast::try_evaluate(&req, &expr, vec![(matchers, streams)], usize::MAX),
            fast::Outcome::Fallback(_)
        ));
    }

    #[test]
    fn duplicate_label_sets_fall_back_to_engine() {
        let mut streams = dataset();
        streams.push(streams[0].clone());
        let (expr, _) = mimir_promql::promqlext::parse_expr("foo");
        let expr = expr.expect("expr");
        let matchers = mimir_promql::extract_selectors(&expr).remove(0);
        let req = requests(&expr).remove(1);
        assert!(matches!(
            fast::try_evaluate(&req, &expr, vec![(matchers, streams)], usize::MAX),
            fast::Outcome::Fallback(_)
        ));
    }

    #[test]
    fn fast_path_enforces_engine_sample_limit() {
        let dense = |n: usize| -> Vec<SampleStream> {
            (0..n)
                .map(|i| stream(&[("__name__", "foo"), ("i", &i.to_string())], &[(0, 1.0)]))
                .collect()
        };
        let max = 50_000;
        let options = prometheus_engine(max);
        let run = |query: &str, streams: Vec<SampleStream>, fast_path: bool| {
            let (expr, _) = mimir_promql::promqlext::parse_expr(query);
            let expr = expr.expect("expr");
            let matchers = mimir_promql::extract_selectors(&expr).remove(0);
            let req = requests(&expr).remove(0);
            let entries = vec![(matchers, streams)];
            let out = if fast_path {
                evaluate_materialized_with_expr(&req, Some(&expr), entries, &options)
            } else {
                evaluate_materialized(&req, entries, &options)
            };
            out.map(normalize).map_err(|e| e.to_string())
        };
        let mut errors = 0;
        for (query, n) in [
            ("foo", max),
            ("foo", max + 1),
            ("sum(foo)", max - 1),
            ("sum(foo)", max),
            ("sum(foo)", max + 1),
            ("sum by (i) (foo)", max / 2),
            ("sum by (i) (foo)", max / 2 + 1),
            ("max by (i) (foo)", max),
        ] {
            let fast = run(query, dense(n), true);
            let engine = run(query, dense(n), false);
            assert_eq!(fast, engine, "{query} with {n} series");
            errors += usize::from(fast.is_err());
        }
        assert_eq!(errors, 5);
        assert!(run("foo", dense(max + 1), true)
            .unwrap_err()
            .contains("too many samples"));
    }
}
