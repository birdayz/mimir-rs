//! Ported from github.com/prometheus/prometheus/promql/engine.go
//!
//! Query construction, preprocessing, range/instant execution, selector and
//! subquery evaluation, binary operations, aggregations, and result assembly.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_tsdb::chunkenc::CounterResetHint;
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::chunkenc::HistogramErrorKind;
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use crate::ast::{
    go_quote_bytes, AggregateExpr, BinaryExpr, Call, EvalStmt, Expr, MatrixSelector, SubqueryExpr,
    UnaryExpr, VectorMatchCardinality, VectorSelector,
};
use crate::lex::ItemType;
use crate::parse::{new_parser, Options, Parser};
use crate::posrange::PositionRange;
use crate::value::{documented_type, ValueType};

use super::annotations::{self, Annotations, HistogramOperation};
use super::functions::{
    create_labels_for_absent_function, function_call, get_metric_name, pick_or_interpolate_left,
    pick_or_interpolate_right, string_from_arg, EvalNodeHelper,
};
use super::histogram_stats::HistogramStatsIterator;
use super::quantile::quantile;
use super::query_logger::ActiveQueryTracker;
use super::storage::{
    is_stale_nan, ChunkIterator, Querier, Queryable, Sample as StorageSample,
    Series as StorageSeriesTrait, StorageSeries,
};
use super::value::{
    format_float, total_samples, vector_contains_same_label_set, FPoint, HPoint, Matrix,
    QueryResult, Sample, Scalar, Series, StringValue, Value, Vector,
};

pub const DEFAULT_LOOKBACK_DELTA: Duration = Duration::from_secs(5 * 60);
pub const DEFAULT_MAX_SAMPLES: usize = 50_000;
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);

type TestQueryFn = Arc<dyn Fn(&TestQueryContext) -> Result<(), EngineError> + Send + Sync>;
type MatrixIterSliceResult = Result<
    (
        Vec<FPoint>,
        Vec<HPoint>,
        Option<super::storage::StartTimestamps>,
    ),
    EngineError,
>;

#[derive(Clone, Copy, Debug)]
struct InfoReference {
    timestamp: Option<i64>,
    offset_ms: i64,
}

impl InfoReference {
    fn same_lookup(&self, other: &Self) -> bool {
        match (self.timestamp, other.timestamp) {
            (None, None) => self.offset_ms == other.offset_ms,
            (Some(a), Some(b)) => a - self.offset_ms == b - other.offset_ms,
            _ => false,
        }
    }
}

fn info_reference_uniform(
    expr: &Expr,
    path: &mut Vec<InfoReference>,
    found: &mut bool,
    first: &mut InfoReference,
    uniform: &mut bool,
    reference_free: &mut bool,
) -> bool {
    if !matches!(expr.value_type(), ValueType::Vector | ValueType::Matrix) {
        return false;
    }
    match expr {
        Expr::VectorSelector(vs) => {
            let mut reference = InfoReference {
                timestamp: vs.timestamp,
                offset_ms: vs.original_offset_ns / 1_000_000,
            };
            for ancestor in path.iter().rev() {
                if reference.timestamp.is_some() {
                    break;
                }
                reference.offset_ms += ancestor.offset_ms;
                reference.timestamp = ancestor.timestamp;
            }
            if !*found {
                *first = reference;
                *found = true;
            } else if !first.same_lookup(&reference) {
                *uniform = false;
            }
            true
        }
        Expr::MatrixSelector(m) => info_reference_uniform(
            &m.vector_selector,
            path,
            found,
            first,
            uniform,
            reference_free,
        ),
        Expr::Subquery(s) => {
            path.push(InfoReference {
                timestamp: s.timestamp,
                offset_ms: s.original_offset_ns / 1_000_000,
            });
            let has = info_reference_uniform(&s.expr, path, found, first, uniform, reference_free);
            path.pop();
            has
        }
        Expr::Paren(p) => {
            info_reference_uniform(&p.expr, path, found, first, uniform, reference_free)
        }
        Expr::Unary(u) => {
            info_reference_uniform(&u.expr, path, found, first, uniform, reference_free)
        }
        Expr::Binary(b) => {
            let l = info_reference_uniform(&b.lhs, path, found, first, uniform, reference_free);
            let r = info_reference_uniform(&b.rhs, path, found, first, uniform, reference_free);
            l || r
        }
        Expr::Aggregate(a) => {
            let mut has = false;
            if let Some(e) = &a.expr {
                has |= info_reference_uniform(e, path, found, first, uniform, reference_free);
            }
            if let Some(p) = &a.param {
                info_reference_uniform(p, path, found, first, uniform, reference_free);
            }
            has
        }
        Expr::Call(c) => {
            let mut has = false;
            for (i, arg) in c.args.0.iter().enumerate() {
                if c.func.name == "info" && i == 1 {
                    continue;
                }
                has |= info_reference_uniform(arg, path, found, first, uniform, reference_free);
            }
            if !has {
                *reference_free = true;
            }
            has
        }
        Expr::StepInvariant(s) => {
            info_reference_uniform(&s.expr, path, found, first, uniform, reference_free)
        }
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::Duration(_) => false,
    }
}

fn info_select_reference(expr: &Expr) -> (Option<i64>, i64) {
    let mut found = false;
    let mut first = InfoReference {
        timestamp: None,
        offset_ms: 0,
    };
    let mut uniform = true;
    let mut reference_free = false;
    info_reference_uniform(
        expr,
        &mut Vec::new(),
        &mut found,
        &mut first,
        &mut uniform,
        &mut reference_free,
    );
    if !found || !uniform || reference_free {
        (None, 0)
    } else {
        (first.timestamp, first.offset_ms)
    }
}

fn info_reference_is_uniform(expr: &Expr) -> bool {
    let mut found = false;
    let mut first = InfoReference {
        timestamp: None,
        offset_ms: 0,
    };
    let mut uniform = true;
    let mut reference_free = false;
    info_reference_uniform(
        expr,
        &mut Vec::new(),
        &mut found,
        &mut first,
        &mut uniform,
        &mut reference_free,
    );
    found && uniform && !reference_free
}

fn info_ident_signature(metric: &Labels, name: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(name.as_bytes());
    buf.push(0);
    buf.extend_from_slice(metric.get("instance").as_bytes());
    buf.push(0);
    buf.extend_from_slice(metric.get("job").as_bytes());
    buf
}

fn info_effective_name_matchers(
    matchers: &[LabelMatcher],
) -> Result<Vec<LabelMatcher>, EngineError> {
    if matchers.is_empty() {
        return Ok(vec![LabelMatcher::new(
            MatchType::Equal,
            METRIC_NAME,
            "target_info",
        )
        .map_err(|e| EngineError::InvalidQuery(e.to_string()))?]);
    }
    if matchers
        .iter()
        .any(|m| matches!(m.match_type, MatchType::Equal | MatchType::RegexMatch))
    {
        return Ok(matchers.to_vec());
    }
    let mut out = vec![
        LabelMatcher::new(MatchType::RegexMatch, METRIC_NAME, ".+_info")
            .map_err(|e| EngineError::InvalidQuery(e.to_string()))?,
    ];
    out.extend_from_slice(matchers);
    Ok(out)
}

fn info_identifying_matchers(
    matrix: &[Series],
    ignore: &HashSet<u64>,
) -> Result<Vec<Vec<LabelMatcher>>, EngineError> {
    let mut groups: BTreeMap<u8, [BTreeMap<String, ()>; 2]> = BTreeMap::new();
    for series in matrix {
        if ignore.contains(&series.metric.hash()) {
            continue;
        }
        let instance = series.metric.get("instance");
        let job = series.metric.get("job");
        let mut presence = 0u8;
        if !instance.is_empty() {
            presence |= 1;
        }
        if !job.is_empty() {
            presence |= 2;
        }
        if presence == 0 {
            continue;
        }
        let entry = groups.entry(presence).or_default();
        if !instance.is_empty() {
            entry[0].insert(instance.to_string(), ());
        }
        if !job.is_empty() {
            entry[1].insert(job.to_string(), ());
        }
    }
    let mut out = Vec::new();
    for (presence, values) in groups {
        let mut matchers = Vec::new();
        for (idx, name) in ["instance", "job"].into_iter().enumerate() {
            let present = presence & (1 << idx) != 0;
            if !present {
                if let Ok(m) = LabelMatcher::new(MatchType::Equal, name, "") {
                    matchers.push(m);
                }
                continue;
            }
            let mut values: Vec<String> = values[idx].keys().cloned().collect();
            values.sort();
            let pattern = values
                .iter()
                .map(|v| regex::escape(v))
                .collect::<Vec<_>>()
                .join("|");
            if let Ok(m) = LabelMatcher::new(MatchType::RegexMatch, name, &pattern) {
                matchers.push(m);
            }
        }
        out.push(matchers);
    }
    Ok(out)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EngineError {
    QueryTimeout,
    QueryCanceled,
    TooManySamples,
    TooManySeries,
    TooManySamplesRead,
    Storage(String),
    Parse(String),
    InvalidQuery(String),
    Other(String),
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::QueryTimeout => write!(f, "query timed out"),
            Self::QueryCanceled => write!(f, "query was canceled"),
            Self::TooManySamples => write!(
                f,
                "query processing would load too many samples into memory"
            ),
            Self::TooManySeries => write!(f, "query processing would create too many series"),
            Self::TooManySamplesRead => {
                write!(f, "query processing would read too many samples")
            }
            Self::Storage(e) => write!(f, "{e}"),
            Self::Parse(e) => write!(f, "{e}"),
            Self::InvalidQuery(e) => write!(f, "{e}"),
            Self::Other(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for EngineError {}

#[derive(Clone, Debug, Default)]
pub struct QueryStats {
    pub total_samples: i64,
    pub samples_read: i64,
    pub peak_samples: i64,
    pub total_series: i64,
    pub execution_time_ns: u64,
    pub enable_per_step_stats: bool,
    pub start_timestamp: i64,
    pub interval: i64,
    pub total_samples_per_step: Vec<i64>,
    pub samples_read_per_step: Vec<i64>,
}

impl QueryStats {
    pub fn init_step_tracking(&mut self, start_ms: i64, end_ms: i64, interval_ms: i64) {
        if !self.enable_per_step_stats {
            return;
        }
        let steps = if interval_ms > 0 {
            ((end_ms - start_ms) / interval_ms + 1).max(0) as usize
        } else {
            1
        };
        self.start_timestamp = start_ms;
        self.interval = interval_ms;
        self.total_samples_per_step = vec![0; steps];
        self.samples_read_per_step = vec![0; steps];
    }

    pub fn step_index(&self, timestamp_ms: i64) -> usize {
        if self.interval <= 0 {
            return 0;
        }
        ((timestamp_ms - self.start_timestamp) / self.interval).max(0) as usize
    }

    pub fn add_samples_at_step(&mut self, step: usize, n: i64) {
        self.total_samples += n;
        if let Some(slot) = self.total_samples_per_step.get_mut(step) {
            *slot += n;
        }
    }

    pub fn add_samples_read_at_step(&mut self, step: usize, n: i64) {
        self.samples_read += n;
        if let Some(slot) = self.samples_read_per_step.get_mut(step) {
            *slot += n;
        }
    }

    pub fn update_peak(&mut self, current: i64) {
        self.peak_samples = self.peak_samples.max(current);
    }

    pub fn add_samples_at_timestamp(&mut self, t: i64, n: i64) {
        let step = self.step_index(t);
        self.add_samples_at_step(step, n);
    }

    pub fn add_samples_read_at_timestamp(&mut self, t: i64, n: i64) {
        let step = self.step_index(t);
        self.add_samples_read_at_step(step, n);
    }
}

#[derive(Clone, Debug, Default)]
struct SubqueryConsumer {
    start: i64,
    interval: i64,
    num_steps: usize,
    offset: i64,
    range: i64,
    at_timestamp: Option<i64>,
}

impl SubqueryConsumer {
    fn step_timestamp(&self, step: usize) -> i64 {
        self.start + step as i64 * self.interval
    }

    fn consuming_step(&self, tk: i64) -> Option<usize> {
        let mut step = 0usize;
        if self.interval > 0 && tk > self.start {
            step = ((tk - self.start + self.interval - 1) / self.interval) as usize;
        }
        if self.range <= 0 {
            return Some(step.min(self.num_steps.saturating_sub(1)));
        }
        if step >= self.num_steps || tk <= self.step_timestamp(step) - self.range {
            return None;
        }
        Some(step)
    }

    fn sum_in_window(&self, child: &QueryStats, per_step: &[i64], mint: i64, maxt: i64) -> i64 {
        let mut sum = 0;
        for (k, n) in per_step.iter().enumerate() {
            let tk = child.step_index_timestamp(k) + self.offset;
            if tk > mint && tk <= maxt {
                sum += n;
            }
        }
        sum
    }
}

fn histogram_weight(h: &FloatHistogram) -> i64 {
    ((h.size() + 8) / 16) as i64
}

fn total_histogram_size(histograms: &[HPoint]) -> i64 {
    histograms.iter().map(|h| histogram_weight(&h.h)).sum()
}

fn matrix_sample_count_at(value: &Value, ts: i64) -> i64 {
    match value {
        Value::Matrix(matrix) => matrix
            .iter()
            .filter(|s| {
                s.floats.iter().any(|f| f.t == ts) || s.histograms.iter().any(|h| h.t == ts)
            })
            .count() as i64,
        _ => 0,
    }
}

fn matrix_total_samples(matrix: &Matrix) -> i64 {
    matrix
        .iter()
        .map(|s| s.floats.len() as i64 + total_histogram_size(&s.histograms))
        .sum()
}

fn count_samples_after(floats: &[FPoint], histograms: &[HPoint], t: i64) -> i64 {
    let mut count = floats.iter().filter(|p| p.t > t).count() as i64;
    count += histograms
        .iter()
        .filter(|p| p.t > t)
        .map(|p| histogram_weight(&p.h))
        .sum::<i64>();
    count
}

impl QueryStats {
    fn new_child_with_step_tracking(start: i64, end: i64, interval: i64) -> Self {
        let mut child = Self {
            enable_per_step_stats: true,
            ..Self::default()
        };
        child.init_step_tracking(start, end, interval.max(1));
        child
    }

    fn merge_steps_once(
        &mut self,
        child: &Self,
        per_step: &[i64],
        consumer: &SubqueryConsumer,
        increment: fn(&mut Self, usize, i64),
    ) {
        for (k, n) in per_step.iter().copied().enumerate() {
            if n == 0 {
                continue;
            }
            let tk = child.step_index_timestamp(k) + consumer.offset;
            if let Some(step) = consumer.consuming_step(tk) {
                increment(self, step, n);
            }
        }
    }

    fn step_index_timestamp(&self, step: usize) -> i64 {
        self.start_timestamp + step as i64 * self.interval
    }

    fn merge_total_samples_from_subquery(&mut self, child: &Self, c: &SubqueryConsumer) {
        if c.num_steps <= 1 {
            self.add_samples_at_step(0, child.total_samples);
        } else if c.range <= 0 {
            self.merge_steps_once(
                child,
                &child.total_samples_per_step,
                c,
                Self::add_samples_at_step,
            );
        } else if let Some(at) = c.at_timestamp {
            let n = c.sum_in_window(child, &child.total_samples_per_step, at - c.range, at);
            for step in 0..c.num_steps {
                self.add_samples_at_step(step, n);
            }
        } else {
            let per_step = &child.total_samples_per_step;
            let mut sum = 0i64;
            let (mut lo, mut hi) = (0usize, 0usize);
            for step in 0..c.num_steps {
                let maxt = c.step_timestamp(step);
                while hi < per_step.len() && child.step_index_timestamp(hi) + c.offset <= maxt {
                    sum += per_step[hi];
                    hi += 1;
                }
                while lo < hi && child.step_index_timestamp(lo) + c.offset <= maxt - c.range {
                    sum -= per_step[lo];
                    lo += 1;
                }
                self.add_samples_at_step(step, sum);
            }
        }
    }

    fn merge_samples_read_from_subquery(&mut self, child: &Self, c: &SubqueryConsumer) {
        if c.num_steps <= 1 {
            self.add_samples_read_at_step(0, child.samples_read);
        } else if let (Some(at), true) = (c.at_timestamp, c.range > 0) {
            let n = c.sum_in_window(child, &child.samples_read_per_step, at - c.range, at);
            self.add_samples_read_at_step(0, n);
        } else {
            self.merge_steps_once(
                child,
                &child.samples_read_per_step,
                c,
                Self::add_samples_read_at_step,
            );
        }
    }
}

pub trait QueryLogger: Send + Sync {
    fn log_query(&self, query: &str, stats: &QueryStats, error: Option<&EngineError>);

    fn close(&self) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct QueryOpts {
    pub enable_per_step_stats: bool,
    pub lookback_delta: Duration,
    pub use_start_timestamps: Option<bool>,
    pub max_series: u64,
    pub max_samples_read: u64,
    pub max_query_duration: Duration,
}

impl Default for QueryOpts {
    fn default() -> Self {
        Self {
            enable_per_step_stats: false,
            lookback_delta: Duration::ZERO,
            use_start_timestamps: None,
            max_series: 0,
            max_samples_read: 0,
            max_query_duration: Duration::ZERO,
        }
    }
}

pub struct EngineOpts {
    pub max_samples: usize,
    pub timeout: Duration,
    pub enable_native_histograms_as_classic: bool,
    pub lookback_delta: Duration,
    pub enable_at_modifier: bool,
    pub enable_negative_offset: bool,
    pub enable_per_step_stats: bool,
    pub enable_delayed_name_removal: bool,
    pub enable_type_and_unit_labels: bool,
    pub use_start_timestamps: bool,
    pub enable_experimental_functions: bool,
    pub enable_binop_fill_modifiers: bool,
    pub enable_unquoted_utf8_names: bool,
    pub no_step_subquery_interval_fn: Arc<dyn Fn(i64) -> i64 + Send + Sync>,
    pub max_series: u64,
    pub max_samples_read: u64,
    pub max_query_duration: Duration,
    pub active_query_tracker: Option<Arc<ActiveQueryTracker>>,
    pub parser: Option<Arc<dyn Parser + Send + Sync>>,
    pub logger: Option<Arc<dyn QueryLogger>>,
    pub registry: Option<prometheus::Registry>,
}

impl Default for EngineOpts {
    fn default() -> Self {
        Self {
            max_samples: DEFAULT_MAX_SAMPLES,
            timeout: DEFAULT_TIMEOUT,
            enable_native_histograms_as_classic: false,
            lookback_delta: DEFAULT_LOOKBACK_DELTA,
            enable_at_modifier: true,
            enable_negative_offset: true,
            enable_per_step_stats: false,
            enable_delayed_name_removal: true,
            enable_type_and_unit_labels: false,
            use_start_timestamps: false,
            enable_experimental_functions: false,
            enable_binop_fill_modifiers: false,
            enable_unquoted_utf8_names: false,
            no_step_subquery_interval_fn: Arc::new(|_| 60_000),
            max_series: 0,
            max_samples_read: 0,
            max_query_duration: Duration::ZERO,
            active_query_tracker: None,
            parser: None,
            logger: None,
            registry: None,
        }
    }
}

pub struct Engine {
    opts: EngineOpts,
    parser: Arc<dyn Parser + Send + Sync>,
    active_tracker: Option<Arc<ActiveQueryTracker>>,
    closed: Arc<AtomicBool>,
    query_logger: Arc<Mutex<Option<Arc<dyn QueryLogger>>>>,
    metrics: Arc<super::metrics::EngineMetrics>,
}

impl Engine {
    pub fn new(mut opts: EngineOpts) -> Self {
        if opts.lookback_delta.is_zero() {
            opts.lookback_delta = DEFAULT_LOOKBACK_DELTA;
        }
        let parser: Arc<dyn Parser + Send + Sync> = opts.parser.clone().unwrap_or_else(|| {
            Arc::new(new_parser(Options {
                enable_experimental_functions: opts.enable_experimental_functions,
                enable_binop_fill_modifiers: opts.enable_binop_fill_modifiers,
                enable_unquoted_utf8_names: opts.enable_unquoted_utf8_names,
                functions: Some(crate::promqlext::extend_promql()),
            }))
        });
        let active_tracker = opts.active_query_tracker.clone();
        let metrics = super::metrics::EngineMetrics::new();
        match &active_tracker {
            Some(tracker) => metrics
                .max_concurrent_queries
                .set(tracker.get_max_concurrent() as f64),
            None => metrics.max_concurrent_queries.set(-1.0),
        }
        if opts.logger.is_some() {
            metrics.query_log_enabled.set(1.0);
        }
        if let Some(registry) = &opts.registry {
            if let Err(err) = metrics.register(registry) {
                panic!("registering PromQL engine metrics: {err}");
            }
        }
        Self {
            query_logger: Arc::new(Mutex::new(opts.logger.clone())),
            opts,
            parser,
            active_tracker,
            closed: Arc::new(AtomicBool::new(false)),
            metrics: Arc::new(metrics),
        }
    }

    pub fn metrics(&self) -> &super::metrics::EngineMetrics {
        &self.metrics
    }

    pub fn set_query_logger(&self, logger: Option<Arc<dyn QueryLogger>>) {
        let mut current = self.query_logger.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(old) = current.take() {
            let _ = old.close();
        }
        self.metrics
            .query_log_enabled
            .set(if logger.is_some() { 1.0 } else { 0.0 });
        *current = logger;
    }

    #[allow(dead_code)]
    pub(crate) fn current_query_logger(&self) -> Option<Arc<dyn QueryLogger>> {
        self.query_logger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn new_test_query(&self, f: TestQueryFn) -> Query {
        Query {
            query: "test statement".to_string(),
            statement: EvalStmt {
                expr: Expr::NumberLiteral(crate::ast::NumberLiteral {
                    val: 0.0,
                    duration: false,
                    pos_range: PositionRange::default(),
                }),
                start_ms: 0,
                end_ms: 0,
                interval_ms: 0,
                lookback_delta_ms: self.opts.lookback_delta.as_millis() as i64,
            },
            start_ms: 0,
            end_ms: 0,
            step_ms: 0,
            lookback_delta_ms: self.opts.lookback_delta.as_millis() as i64,
            max_samples: self.opts.max_samples,
            max_series: self.opts.max_series,
            max_samples_read: self.opts.max_samples_read,
            enable_delayed_name_removal: self.opts.enable_delayed_name_removal,
            enable_type_and_unit_labels: self.opts.enable_type_and_unit_labels,
            use_start_timestamps: self.opts.use_start_timestamps,
            no_step_subquery_interval_fn: self.opts.no_step_subquery_interval_fn.clone(),
            queryable: Arc::new(super::storage::StaticSeries::new(Vec::new())),
            cancel: Arc::new(AtomicBool::new(false)),
            closed: AtomicBool::new(false),
            tracker: self.active_tracker.clone(),
            tracker_id: Mutex::new(None),
            running: AtomicBool::new(false),
            stats: Mutex::new(QueryStats {
                enable_per_step_stats: self.opts.enable_per_step_stats,
                ..QueryStats::default()
            }),
            started: Mutex::new(None),
            engine_closed: self.closed.clone(),
            logger: self.query_logger.clone(),
            timeout: self.opts.timeout,
            started_at: Mutex::new(None),
            test_fn: Some(f),
            metrics: self.metrics.clone(),
            last_error_source: Arc::new(Mutex::new(None)),
        }
    }

    pub fn opts(&self) -> &EngineOpts {
        &self.opts
    }

    pub fn close(&self) -> Result<(), EngineError> {
        self.closed.store(true, AtomicOrdering::Release);
        if let Some(tracker) = &self.active_tracker {
            tracker.cancel_all();
            return tracker.close().map_err(EngineError::Other);
        }
        Ok(())
    }

    pub fn new_instant_query(
        &self,
        queryable: Arc<dyn Queryable>,
        opts: Option<QueryOpts>,
        query: &str,
        ts_ms: i64,
    ) -> Result<Query, EngineError> {
        self.new_query(queryable, opts, query, ts_ms, ts_ms, 0)
    }

    pub fn new_range_query(
        &self,
        queryable: Arc<dyn Queryable>,
        opts: Option<QueryOpts>,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
    ) -> Result<Query, EngineError> {
        if step_ms <= 0 {
            return Err(EngineError::InvalidQuery(
                "step must be greater than 0".to_string(),
            ));
        }
        self.new_query(queryable, opts, query, start_ms, end_ms, step_ms)
    }

    fn new_query(
        &self,
        queryable: Arc<dyn Queryable>,
        opts: Option<QueryOpts>,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
    ) -> Result<Query, EngineError> {
        if self.closed.load(AtomicOrdering::Acquire) {
            return Err(EngineError::Other("query engine is closed".to_string()));
        }
        let opts = opts.unwrap_or_default();
        let lookback_delta = if opts.lookback_delta.is_zero() {
            self.opts.lookback_delta
        } else {
            opts.lookback_delta
        };
        let use_start_timestamps = opts
            .use_start_timestamps
            .unwrap_or(self.opts.use_start_timestamps);
        let (expr, err) = self.parser.parse_expr(query);
        if let Err(e) = err {
            return Err(EngineError::Parse(e.error_string()));
        }
        let mut expr = expr.ok_or_else(|| EngineError::Parse("no expression found".to_string()))?;
        self.validate_opts(&expr)?;
        if step_ms > 0 {
            let t = expr.value_type();
            if t != ValueType::Vector && t != ValueType::Scalar {
                return Err(EngineError::InvalidQuery(format!(
                    "invalid expression type {:?} for range query, must be Scalar or instant Vector",
                    documented_type(t)
                )));
            }
        }
        let start = ms_to_system_time(start_ms);
        let end = ms_to_system_time(end_ms);
        expr = preprocess_expr(
            expr,
            start,
            end,
            Duration::from_millis(step_ms.max(0) as u64),
            self.opts.enable_at_modifier,
            self.opts.enable_negative_offset,
        )?;
        let tracker = self.active_tracker.clone();
        let cancel = Arc::new(AtomicBool::new(false));
        let queryable: Arc<dyn Queryable> = if self.opts.enable_native_histograms_as_classic {
            Arc::new(super::nhcb_classic::NativeHistogramsAsClassicQueryable::new(queryable))
        } else {
            queryable
        };
        Ok(Query {
            query: query.to_string(),
            statement: EvalStmt {
                expr,
                start_ms,
                end_ms,
                interval_ms: step_ms,
                lookback_delta_ms: lookback_delta.as_millis() as i64,
            },
            start_ms,
            end_ms,
            step_ms,
            lookback_delta_ms: lookback_delta.as_millis() as i64,
            max_samples: self.opts.max_samples,
            max_series: self.opts.max_series,
            max_samples_read: self.opts.max_samples_read,
            enable_delayed_name_removal: self.opts.enable_delayed_name_removal,
            enable_type_and_unit_labels: self.opts.enable_type_and_unit_labels,
            use_start_timestamps,
            no_step_subquery_interval_fn: self.opts.no_step_subquery_interval_fn.clone(),
            queryable,
            cancel,
            closed: AtomicBool::new(false),
            tracker,
            tracker_id: Mutex::new(None),
            running: AtomicBool::new(false),
            stats: Mutex::new(QueryStats {
                enable_per_step_stats: self.opts.enable_per_step_stats
                    && opts.enable_per_step_stats,
                ..QueryStats::default()
            }),
            started: Mutex::new(None),
            engine_closed: self.closed.clone(),
            logger: self.query_logger.clone(),
            timeout: self.opts.timeout,
            started_at: Mutex::new(None),
            test_fn: None,
            metrics: self.metrics.clone(),
            last_error_source: Arc::new(Mutex::new(None)),
        })
    }

    fn validate_opts(&self, expr: &Expr) -> Result<(), EngineError> {
        if !self.opts.enable_at_modifier && has_at_modifier(expr) {
            return Err(EngineError::InvalidQuery(
                "@ modifier is not enabled".to_string(),
            ));
        }
        if !self.opts.enable_negative_offset && has_negative_offset(expr) {
            return Err(EngineError::InvalidQuery(
                "negative offset is not enabled".to_string(),
            ));
        }
        Ok(())
    }
}

fn ms_to_system_time(ms: i64) -> SystemTime {
    if ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(ms as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(ms.unsigned_abs())
    }
}

fn has_at_modifier(expr: &Expr) -> bool {
    match expr {
        Expr::VectorSelector(v) => v.timestamp.is_some() || v.start_or_end != ItemType::Eof,
        Expr::MatrixSelector(m) => has_at_modifier(&m.vector_selector),
        Expr::Subquery(s) => {
            s.timestamp.is_some() || s.start_or_end != ItemType::Eof || has_at_modifier(&s.expr)
        }
        Expr::Paren(p) => has_at_modifier(&p.expr),
        Expr::Unary(u) => has_at_modifier(&u.expr),
        Expr::Binary(b) => has_at_modifier(&b.lhs) || has_at_modifier(&b.rhs),
        Expr::Aggregate(a) => {
            a.expr.as_deref().is_some_and(has_at_modifier)
                || a.param.as_deref().is_some_and(has_at_modifier)
        }
        Expr::Call(c) => c.args.0.iter().any(has_at_modifier),
        _ => false,
    }
}

fn has_negative_offset(expr: &Expr) -> bool {
    match expr {
        Expr::VectorSelector(v) => v.original_offset_ns < 0,
        Expr::MatrixSelector(m) => has_negative_offset(&m.vector_selector),
        Expr::Subquery(s) => s.original_offset_ns < 0 || has_negative_offset(&s.expr),
        Expr::Paren(p) => has_negative_offset(&p.expr),
        Expr::Unary(u) => has_negative_offset(&u.expr),
        Expr::Binary(b) => has_negative_offset(&b.lhs) || has_negative_offset(&b.rhs),
        Expr::Aggregate(a) => {
            a.expr.as_deref().is_some_and(has_negative_offset)
                || a.param.as_deref().is_some_and(has_negative_offset)
        }
        Expr::Call(c) => c.args.0.iter().any(has_negative_offset),
        _ => false,
    }
}

pub struct Query {
    pub query: String,
    pub statement: EvalStmt,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
    lookback_delta_ms: i64,
    max_samples: usize,
    max_series: u64,
    max_samples_read: u64,
    enable_delayed_name_removal: bool,
    enable_type_and_unit_labels: bool,
    use_start_timestamps: bool,
    no_step_subquery_interval_fn: Arc<dyn Fn(i64) -> i64 + Send + Sync>,
    queryable: Arc<dyn Queryable>,
    cancel: Arc<AtomicBool>,
    closed: AtomicBool,
    tracker: Option<Arc<ActiveQueryTracker>>,
    tracker_id: Mutex<Option<usize>>,
    running: AtomicBool,
    stats: Mutex<QueryStats>,
    started: Mutex<Option<std::time::Instant>>,
    engine_closed: Arc<AtomicBool>,
    logger: Arc<Mutex<Option<Arc<dyn QueryLogger>>>>,
    timeout: Duration,
    started_at: Mutex<Option<std::time::Instant>>,
    test_fn: Option<TestQueryFn>,
    metrics: Arc<super::metrics::EngineMetrics>,
    last_error_source: Arc<Mutex<Option<Arc<dyn std::error::Error + Send + Sync>>>>,
}

pub struct TestQueryContext {
    cancel: Arc<AtomicBool>,
    engine_closed: Arc<AtomicBool>,
    timeout: Duration,
    started_at: std::time::Instant,
}

impl TestQueryContext {
    pub fn error(&self) -> Option<EngineError> {
        if self.engine_closed.load(AtomicOrdering::Acquire)
            || self.cancel.load(AtomicOrdering::Acquire)
        {
            return Some(EngineError::QueryCanceled);
        }
        if !self.timeout.is_zero() && self.started_at.elapsed() >= self.timeout {
            return Some(EngineError::QueryTimeout);
        }
        None
    }
}

impl Query {
    pub fn exec(&self) -> QueryResult {
        let start = std::time::Instant::now();
        if let Ok(mut started) = self.started.lock() {
            *started = Some(start);
        }
        if let Ok(mut started_at) = self.started_at.lock() {
            if started_at.is_none() {
                *started_at = Some(start);
            }
        }
        if let Ok(mut slot) = self.last_error_source.lock() {
            *slot = None;
        }
        if self.closed.load(AtomicOrdering::Acquire) {
            return QueryResult {
                value: None,
                warnings: Annotations::new(),
                error: Some(EngineError::Other("query is closed".to_string())),
                error_source: None,
            };
        }
        if self.engine_closed.load(AtomicOrdering::Acquire)
            && self.timeout.is_zero()
            && self.test_fn.is_none()
        {
            self.running.store(true, AtomicOrdering::Release);
            return QueryResult {
                value: None,
                warnings: Annotations::new(),
                error: Some(EngineError::QueryCanceled),
                error_source: None,
            };
        }
        if self.test_fn.is_some() {
            self.running.store(true, AtomicOrdering::Release);
        } else if self.running.swap(true, AtomicOrdering::AcqRel) {
            return QueryResult {
                value: None,
                warnings: Annotations::new(),
                error: Some(EngineError::Other("query already executed".to_string())),
                error_source: None,
            };
        }
        self.metrics.current_queries.inc();
        let mut warnings = Annotations::new();
        let result = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.exec_inner(&mut warnings)
        })) {
            Ok(result) => result,
            Err(payload) => {
                let err = if let Some(err) = payload.downcast_ref::<EngineError>() {
                    err.clone()
                } else if let Some(err) = payload.downcast_ref::<String>() {
                    EngineError::Other(err.clone())
                } else if let Some(err) = payload.downcast_ref::<&str>() {
                    EngineError::Other((*err).to_string())
                } else {
                    EngineError::Other("non-string panic".to_string())
                };
                Err(err)
            }
        };
        let mut stats = self.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.execution_time_ns = start.elapsed().as_nanos() as u64;
        if let Some(logger) = self
            .logger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            let err = result.as_ref().err();
            logger.log_query(&self.query, &stats, err);
        }
        self.metrics.current_queries.dec();
        self.metrics
            .query_samples
            .inc_by(stats.total_samples.max(0) as f64);
        self.metrics
            .query_samples_read
            .inc_by(stats.samples_read.max(0) as f64);
        drop(stats);
        self.finish_tracker();
        let error_source = self
            .last_error_source
            .lock()
            .ok()
            .and_then(|mut slot| slot.take());
        match result {
            Ok(value) => QueryResult {
                value: Some(value),
                warnings,
                error: None,
                error_source: None,
            },
            Err(err) => QueryResult {
                value: None,
                warnings,
                error: Some(err),
                error_source,
            },
        }
    }

    fn finish_tracker(&self) {
        let id = self
            .tracker_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let (Some(tracker), Some(id)) = (&self.tracker, id) {
            tracker.delete(id);
        }
        self.running.store(false, AtomicOrdering::Release);
    }

    fn start_tracker(&self) -> Result<(), EngineError> {
        let Some(tracker) = &self.tracker else {
            return Ok(());
        };
        let queue_start = std::time::Instant::now();
        let inserted = tracker.insert_with_cancel_flag(&self.query, self.cancel.clone());
        self.metrics.query_queue_time.observe(queue_start.elapsed());
        let id = inserted.map_err(EngineError::Other)?;
        *self.tracker_id.lock().unwrap_or_else(|e| e.into_inner()) = Some(id);
        Ok(())
    }

    fn execute_test_fn(&self, test_fn: &TestQueryFn) -> Result<(), EngineError> {
        self.start_tracker()?;
        let ctx = TestQueryContext {
            cancel: self.cancel.clone(),
            engine_closed: self.engine_closed.clone(),
            timeout: self.timeout,
            started_at: std::time::Instant::now(),
        };
        let result = test_fn(&ctx);
        self.finish_tracker();
        result
    }

    fn deadline(&self) -> Option<std::time::Instant> {
        if self.timeout.is_zero() {
            return None;
        }
        self.started_at
            .lock()
            .ok()
            .and_then(|started_at| *started_at)
            .map(|started_at| started_at + self.timeout)
    }

    fn check_deadline(&self) -> Result<(), EngineError> {
        if self.engine_closed.load(AtomicOrdering::Acquire) {
            return Err(EngineError::QueryCanceled);
        }
        if self.cancel.load(AtomicOrdering::Acquire) {
            return Err(EngineError::QueryCanceled);
        }
        if self.timeout.is_zero() {
            return Ok(());
        }
        if let Ok(started_at) = self.started_at.lock() {
            if let Some(started_at) = *started_at {
                if started_at.elapsed() >= self.timeout {
                    return Err(EngineError::QueryTimeout);
                }
            }
        }
        Ok(())
    }

    fn cancel_check(&self) -> super::cancel_scope::CancelCheck {
        let cancel = self.cancel.clone();
        let engine_closed = self.engine_closed.clone();
        let deadline = self.deadline();
        Arc::new(move || {
            if engine_closed.load(AtomicOrdering::Acquire) || cancel.load(AtomicOrdering::Acquire) {
                return Some(EngineError::QueryCanceled);
            }
            deadline
                .is_some_and(|deadline| std::time::Instant::now() >= deadline)
                .then_some(EngineError::QueryTimeout)
        })
    }

    fn exec_inner(&self, warnings: &mut Annotations) -> Result<Value, EngineError> {
        if self.engine_closed.load(AtomicOrdering::Acquire) {
            return Err(EngineError::QueryCanceled);
        }
        if let Some(test_fn) = &self.test_fn {
            if self.cancel.load(AtomicOrdering::Acquire) {
                return Ok(Value::Vector(Vec::new()));
            }
            return self
                .execute_test_fn(test_fn)
                .map(|()| Value::Vector(Vec::new()));
        }
        self.check_deadline()?;
        self.start_tracker()?;
        let _cancel_scope = super::cancel_scope::enter(self.cancel_check());
        let prepare_start = std::time::Instant::now();
        let (mint, maxt) = find_min_max_time(&self.statement);
        let querier = match self.queryable.querier_typed(mint, maxt) {
            Ok(querier) => querier,
            Err((err, src)) => {
                if let Ok(mut slot) = self.last_error_source.lock() {
                    *slot = src;
                }
                self.metrics
                    .query_prepare_time
                    .observe(prepare_start.elapsed());
                return Err(EngineError::Storage(err));
            }
        };
        let mut expr = self.statement.expr.clone();
        let mut selector_store: SelectorStore = HashMap::new();
        let populated = populate_series(self, querier.as_ref(), &expr, &mut selector_store);
        self.metrics
            .query_prepare_time
            .observe(prepare_start.elapsed());
        populated?;
        set_offset_for_at_modifier(self.start_ms, &mut expr);
        let is_instant = self.start_ms == self.end_ms && self.step_ms == 0;
        let mut eval = Evaluator {
            start_timestamp: self.start_ms,
            end_timestamp: self.end_ms,
            interval: if is_instant { 1 } else { self.step_ms },
            max_samples: self.max_samples,
            max_series: self.max_series,
            max_samples_read: self.max_samples_read,
            current_samples: 0,
            current_series: 0,
            lookback_delta_ms: self.lookback_delta_ms,
            no_step_subquery_interval_fn: self.no_step_subquery_interval_fn.clone(),
            enable_delayed_name_removal: self.enable_delayed_name_removal,
            enable_type_and_unit_labels: self.enable_type_and_unit_labels,
            use_start_timestamps: self.use_start_timestamps,
            querier: Some(querier),
            selector_store,
            cancel: self.cancel.clone(),
            deadline: self.deadline(),
            stats: self.stats.lock().unwrap_or_else(|e| e.into_inner()).clone(),
            last_error_source: Arc::clone(&self.last_error_source),
        };
        if is_instant {
            eval.stats
                .init_step_tracking(self.start_ms, self.start_ms, 1);
        } else {
            eval.stats
                .init_step_tracking(self.start_ms, self.end_ms, self.step_ms);
        }
        let eval_start = std::time::Instant::now();
        let evaluated = match eval.eval(&mut expr) {
            Ok((value, ws)) => {
                warnings.merge(&ws);
                if self.enable_delayed_name_removal {
                    eval.cleanup_metric_labels(value)
                } else {
                    Ok(value)
                }
            }
            Err(err) => Err(err),
        };
        self.metrics.query_inner_eval.observe(eval_start.elapsed());
        let value = evaluated?;
        let mut stats = self.stats.lock().unwrap_or_else(|e| e.into_inner());
        *stats = eval.stats.clone();
        if is_instant {
            return match value {
                Value::String(_) => Ok(value),
                Value::Matrix(mut mat) => {
                    if self.statement.expr.value_type() == ValueType::Matrix {
                        let sort_start = std::time::Instant::now();
                        sort_matrix(&mut mat);
                        self.metrics.query_result_sort.observe(sort_start.elapsed());
                        return Ok(Value::Matrix(mat));
                    }
                    let mut vector = Vec::with_capacity(mat.len());
                    for s in &mut mat {
                        if let Some(h) = s.histograms.first() {
                            vector.push(Sample {
                                metric: s.metric.clone(),
                                t: self.start_ms,
                                f: 0.0,
                                h: Some(h.h.clone()),
                                drop_name: s.drop_name,
                            });
                        } else if let Some(f) = s.floats.first() {
                            vector.push(Sample {
                                metric: s.metric.clone(),
                                t: self.start_ms,
                                f: f.f,
                                h: None,
                                drop_name: s.drop_name,
                            });
                        }
                    }
                    match self.statement.expr.value_type() {
                        ValueType::Vector => Ok(Value::Vector(vector)),
                        ValueType::Scalar => {
                            let v = if vector.is_empty() {
                                f64::NAN
                            } else {
                                vector[0].f
                            };
                            Ok(Value::Scalar(Scalar {
                                t: self.start_ms,
                                v,
                            }))
                        }
                        other => Err(EngineError::InvalidQuery(format!(
                            "unexpected expression type {:?}",
                            documented_type(other)
                        ))),
                    }
                }
                Value::Vector(v) => Ok(Value::Vector(v)),
                Value::Scalar(s) => Ok(Value::Scalar(s)),
            };
        }
        match value {
            Value::Matrix(mut mat) => {
                let sort_start = std::time::Instant::now();
                sort_matrix(&mut mat);
                self.metrics.query_result_sort.observe(sort_start.elapsed());
                Ok(Value::Matrix(mat))
            }
            _ => Err(EngineError::InvalidQuery(
                "invalid expression type for range query".to_string(),
            )),
        }
    }

    /// The flag `cancel` raises, usable before and during `exec`; unlike `cancel` it also
    /// cancels a query that has not started running yet.
    pub fn cancel_token(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancel)
    }

    pub fn cancel(&self) {
        if self.running.load(AtomicOrdering::Acquire) {
            self.cancel.store(true, AtomicOrdering::Release);
        }
    }

    pub fn close(&self) {
        if !self.closed.swap(true, AtomicOrdering::AcqRel) {
            self.cancel.store(true, AtomicOrdering::Release);
            self.finish_tracker();
        }
    }

    pub fn stats(&self) -> QueryStats {
        self.stats.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn statement(&self) -> &EvalStmt {
        &self.statement
    }
}

impl Drop for Query {
    fn drop(&mut self) {
        self.finish_tracker();
    }
}

impl QueryResult {
    pub fn error(&self) -> Option<EngineError> {
        self.error.clone()
    }
}

fn sort_matrix(matrix: &mut Matrix) {
    matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
}

fn find_min_max_time(stmt: &EvalStmt) -> (i64, i64) {
    let mut mint = i64::MAX;
    let mut maxt = i64::MIN;
    let mut eval_range = 0i64;
    find_expr_time(
        &stmt.expr,
        stmt,
        &mut mint,
        &mut maxt,
        &mut eval_range,
        &mut Vec::new(),
    );
    if maxt == i64::MIN {
        (0, 0)
    } else {
        (mint, maxt)
    }
}

fn subquery_times(path: &[Expr]) -> (i64, i64, Option<i64>) {
    let mut offset = 0i64;
    let mut range = 0i64;
    let mut timestamp = None;
    for node in path {
        if let Expr::Subquery(s) = node {
            offset += s.original_offset_ns / 1_000_000;
            range += s.range_ns / 1_000_000;
            if let Some(ts) = s.timestamp {
                offset = s.original_offset_ns / 1_000_000;
                range = s.range_ns / 1_000_000;
                timestamp = Some(ts);
            }
        }
    }
    (offset, range, timestamp)
}

fn time_ranges_for_selector(
    stmt: &EvalStmt,
    vs: &VectorSelector,
    path: &[Expr],
    eval_range_ms: i64,
) -> (i64, i64) {
    let mut start = stmt.start_ms;
    let mut end = stmt.end_ms;
    let (subq_offset, subq_range, subq_ts) = subquery_times(path);
    if let Some(ts) = subq_ts {
        start = ts;
        end = ts;
    }
    if let Some(ts) = vs.timestamp {
        start = ts;
        end = ts;
    } else {
        start = start - subq_offset - subq_range;
        end -= subq_offset;
    }
    if eval_range_ms == 0 {
        start -= stmt.lookback_delta_ms - 1;
        if vs.smoothed {
            end += stmt.lookback_delta_ms;
        }
    } else if vs.anchored {
        start -= stmt.lookback_delta_ms + eval_range_ms - 1;
    } else if vs.smoothed {
        start -= stmt.lookback_delta_ms + eval_range_ms - 1;
        end += stmt.lookback_delta_ms;
    } else {
        start -= eval_range_ms - 1;
    }
    let offset = vs.original_offset_ns / 1_000_000;
    (start - offset, end - offset)
}

fn is_info_data_label_selector(vs: &VectorSelector, path: &[Expr]) -> bool {
    match path.last() {
        Some(Expr::Call(call)) if call.func.name == "info" && call.args.0.len() > 1 => {
            matches!(&call.args.0[1], Expr::VectorSelector(inner) if inner.pos_range == vs.pos_range && inner.name == vs.name)
        }
        _ => false,
    }
}

fn info_select_hints_start(
    start: i64,
    lookback_delta_ms: i64,
    at_timestamp: Option<i64>,
    offset_ms: i64,
) -> i64 {
    let start = at_timestamp.unwrap_or(start);
    start - (lookback_delta_ms - 1) - offset_ms
}

fn info_select_hints_end(
    end: i64,
    _lookback_delta_ms: i64,
    at_timestamp: Option<i64>,
    offset_ms: i64,
) -> i64 {
    at_timestamp.unwrap_or(end) - offset_ms
}

fn find_expr_time(
    expr: &Expr,
    stmt: &EvalStmt,
    mint: &mut i64,
    maxt: &mut i64,
    eval_range: &mut i64,
    path: &mut Vec<Expr>,
) {
    match expr {
        Expr::VectorSelector(v) => {
            if is_info_data_label_selector(v, path) {
                return;
            }
            let (start, end) = time_ranges_for_selector(stmt, v, path, *eval_range);
            *mint = (*mint).min(start);
            *maxt = (*maxt).max(end);
            *eval_range = 0;
        }
        Expr::MatrixSelector(m) => {
            *eval_range = m.range_ns / 1_000_000;
            path.push(expr.clone());
            find_expr_time(&m.vector_selector, stmt, mint, maxt, eval_range, path);
            path.pop();
        }
        Expr::Subquery(s) => {
            path.push(expr.clone());
            find_expr_time(&s.expr, stmt, mint, maxt, eval_range, path);
            path.pop();
        }
        Expr::Call(c) => {
            path.push(expr.clone());
            if c.func.name == "info" {
                let (ts, offset) = info_select_reference(&c.args.0[0]);
                let vs = VectorSelector {
                    unquoted_utf8_names: false,
                    name: String::new(),
                    original_offset_ns: offset * 1_000_000,
                    original_offset_expr: None,
                    offset_ns: offset * 1_000_000,
                    timestamp: ts,
                    skip_histogram_buckets: false,
                    start_or_end: ItemType::Eof,
                    label_matchers: Vec::new(),
                    bypass_empty_matcher_check: false,
                    anchored: false,
                    smoothed: false,
                    pos_range: PositionRange::default(),
                };
                let (start, end) = time_ranges_for_selector(stmt, &vs, path, 0);
                *mint = (*mint).min(start);
                *maxt = (*maxt).max(end);
            }
            for arg in &c.args.0 {
                find_expr_time(arg, stmt, mint, maxt, eval_range, path);
            }
            path.pop();
        }
        Expr::Paren(p) => {
            path.push(expr.clone());
            find_expr_time(&p.expr, stmt, mint, maxt, eval_range, path);
            path.pop();
        }
        Expr::Unary(u) => {
            path.push(expr.clone());
            find_expr_time(&u.expr, stmt, mint, maxt, eval_range, path);
            path.pop();
        }
        Expr::Binary(b) => {
            path.push(expr.clone());
            find_expr_time(&b.lhs, stmt, mint, maxt, eval_range, path);
            find_expr_time(&b.rhs, stmt, mint, maxt, eval_range, path);
            path.pop();
        }
        Expr::Aggregate(a) => {
            path.push(expr.clone());
            if let Some(e) = &a.expr {
                find_expr_time(e, stmt, mint, maxt, eval_range, path);
            }
            if let Some(p) = &a.param {
                find_expr_time(p, stmt, mint, maxt, eval_range, path);
            }
            path.pop();
        }
        Expr::StepInvariant(s) => {
            path.push(expr.clone());
            find_expr_time(&s.expr, stmt, mint, maxt, eval_range, path);
            path.pop();
        }
        _ => {}
    }
}

type SelectorStore = HashMap<usize, Vec<Arc<dyn StorageSeriesTrait>>>;

fn selector_ptr_key(vs: &VectorSelector) -> usize {
    std::ptr::from_ref(vs) as usize
}

fn populate_series(
    query: &Query,
    querier: &dyn Querier,
    expr: &Expr,
    store: &mut SelectorStore,
) -> Result<(), EngineError> {
    let mut eval_range = 0i64;
    let mut path = Vec::new();
    populate_expr_series(query, querier, expr, &mut eval_range, &mut path, store)
}

fn populate_expr_series(
    query: &Query,
    querier: &dyn Querier,
    expr: &Expr,
    eval_range: &mut i64,
    path: &mut Vec<Expr>,
    store: &mut SelectorStore,
) -> Result<(), EngineError> {
    match expr {
        Expr::VectorSelector(vs) => {
            if is_info_data_label_selector(vs, path) {
                return Ok(());
            }
            let (start, end) = time_ranges_for_selector(&query.statement, vs, path, *eval_range);
            let interval = path
                .iter()
                .rev()
                .find_map(|node| match node {
                    Expr::Subquery(s) if s.step_ns != 0 => Some(s.step_ns / 1_000_000),
                    Expr::Subquery(s) => {
                        Some((query.no_step_subquery_interval_fn)(s.range_ns / 1_000_000))
                    }
                    _ => None,
                })
                .unwrap_or(query.statement.interval_ms);
            let hints = super::storage::SelectHints {
                start,
                end,
                step: interval,
                range: *eval_range,
                func: extract_func_from_path(path),
                grouping: extract_groups_from_path(path).1,
                by: extract_groups_from_path(path).0,
            };
            *eval_range = 0;
            let mut set = querier.select_with_hints(false, &hints, &vs.label_matchers);
            let mut series: Vec<Box<dyn StorageSeriesTrait>> = Vec::new();
            while let Some(s) = set.next_arc() {
                query.check_deadline()?;
                let labels = s.labels().clone();
                let samples = if vs.skip_histogram_buckets {
                    read_all_samples(Box::new(HistogramStatsIterator::new(s.iterator()))).map_err(
                        |(err, src)| {
                            if let Ok(mut slot) = query.last_error_source.lock() {
                                *slot = src;
                            }
                            err
                        },
                    )?
                } else {
                    read_all_samples(s.iterator()).map_err(|(err, src)| {
                        if let Ok(mut slot) = query.last_error_source.lock() {
                            *slot = src;
                        }
                        err
                    })?
                };
                series.push(Box::new(StorageSeries::new(labels, samples)));
            }
            if let Some(err) = set.err() {
                query.check_deadline()?;
                if let Ok(mut slot) = query.last_error_source.lock() {
                    *slot = set.err_source();
                }
                return Err(EngineError::Storage(err));
            }
            let series: Vec<Arc<dyn StorageSeriesTrait>> =
                series.into_iter().map(Arc::from).collect();
            store.insert(selector_ptr_key(vs.as_ref()), series);
            Ok(())
        }
        Expr::MatrixSelector(m) => {
            *eval_range = m.range_ns / 1_000_000;
            path.push(expr.clone());
            populate_expr_series(query, querier, &m.vector_selector, eval_range, path, store)?;
            path.pop();
            Ok(())
        }
        Expr::Paren(p) => {
            path.push(expr.clone());
            populate_expr_series(query, querier, &p.expr, eval_range, path, store)?;
            path.pop();
            Ok(())
        }
        Expr::Unary(u) => {
            path.push(expr.clone());
            populate_expr_series(query, querier, &u.expr, eval_range, path, store)?;
            path.pop();
            Ok(())
        }
        Expr::Binary(b) => {
            path.push(expr.clone());
            populate_expr_series(query, querier, &b.lhs, eval_range, path, store)?;
            populate_expr_series(query, querier, &b.rhs, eval_range, path, store)?;
            path.pop();
            Ok(())
        }
        Expr::Aggregate(a) => {
            path.push(expr.clone());
            if let Some(e) = &a.expr {
                populate_expr_series(query, querier, e, eval_range, path, store)?;
            }
            if let Some(p) = &a.param {
                populate_expr_series(query, querier, p, eval_range, path, store)?;
            }
            path.pop();
            Ok(())
        }
        Expr::Call(c) => {
            path.push(expr.clone());
            for arg in &c.args.0 {
                populate_expr_series(query, querier, arg, eval_range, path, store)?;
            }
            path.pop();
            Ok(())
        }
        Expr::Subquery(s) => {
            path.push(expr.clone());
            populate_expr_series(query, querier, &s.expr, eval_range, path, store)?;
            path.pop();
            Ok(())
        }
        Expr::StepInvariant(s) => {
            path.push(expr.clone());
            populate_expr_series(query, querier, &s.expr, eval_range, path, store)?;
            path.pop();
            Ok(())
        }
        _ => Ok(()),
    }
}

fn extract_func_from_path(path: &[Expr]) -> String {
    match path.last() {
        Some(Expr::Aggregate(a)) => a.op.to_string(),
        Some(Expr::Call(c)) => c.func.name.clone(),
        Some(Expr::Binary(_)) | None => String::new(),
        Some(_) => extract_func_from_path(&path[..path.len() - 1]),
    }
}

fn extract_groups_from_path(path: &[Expr]) -> (bool, Vec<String>) {
    match path.last() {
        Some(Expr::Aggregate(a)) => (!a.without, a.grouping.clone()),
        _ => (false, Vec::new()),
    }
}

type ReadSamplesError = (
    EngineError,
    Option<Arc<dyn std::error::Error + Send + Sync>>,
);

fn read_all_samples(
    mut it: Box<dyn ChunkIterator + '_>,
) -> Result<Vec<StorageSample>, ReadSamplesError> {
    let mut out = Vec::new();
    loop {
        super::cancel_scope::check_every(out.len()).map_err(|err| (err, None))?;
        let kind = it.next();
        match kind {
            super::storage::SampleValueKind::None => break,
            super::storage::SampleValueKind::Float => {
                out.push(it.at());
            }
            super::storage::SampleValueKind::Histogram
            | super::storage::SampleValueKind::FloatHistogram => {
                let mut s = it.at();
                let h = it
                    .at_float_histogram()
                    .or_else(|| s.h.as_ref().map(|h| h.to_float()));
                if let Some(h) = h {
                    // Keep stale histogram samples so the lookback can observe
                    // the stale marker instead of resurrecting an older sample.
                    s.fh = Some(h);
                    s.h = None;
                    out.push(s);
                }
            }
        }
    }
    if let Some(err) = it.err() {
        return Err((EngineError::Storage(err), it.err_source()));
    }
    Ok(out)
}

struct Evaluator {
    start_timestamp: i64,
    end_timestamp: i64,
    interval: i64,
    max_samples: usize,
    max_series: u64,
    max_samples_read: u64,
    current_samples: i64,
    current_series: i64,
    lookback_delta_ms: i64,
    no_step_subquery_interval_fn: Arc<dyn Fn(i64) -> i64 + Send + Sync>,
    enable_delayed_name_removal: bool,
    enable_type_and_unit_labels: bool,
    use_start_timestamps: bool,
    querier: Option<Box<dyn Querier>>,
    selector_store: SelectorStore,
    cancel: Arc<AtomicBool>,
    deadline: Option<std::time::Instant>,
    stats: QueryStats,
    last_error_source: Arc<Mutex<Option<Arc<dyn std::error::Error + Send + Sync>>>>,
}

impl Evaluator {
    fn populate_selector_storage(
        &mut self,
        vs: &VectorSelector,
        series: Vec<Box<dyn StorageSeriesTrait>>,
    ) {
        let series = series.into_iter().map(Arc::from).collect();
        self.selector_store.insert(selector_ptr_key(vs), series);
    }

    fn selector_storage(&self, vs: &VectorSelector) -> Vec<Arc<dyn StorageSeriesTrait>> {
        self.selector_store
            .get(&selector_ptr_key(vs))
            .cloned()
            .unwrap_or_default()
    }
    fn check_context(&self) -> Result<(), EngineError> {
        if self.cancel.load(AtomicOrdering::Acquire) {
            return Err(EngineError::QueryCanceled);
        }
        if self
            .deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(EngineError::QueryTimeout);
        }
        Ok(())
    }

    fn consume_samples(&mut self, n: i64) -> Result<(), EngineError> {
        self.current_samples += n;
        if self.current_samples > self.max_samples as i64 {
            return Err(EngineError::TooManySamples);
        }
        self.stats.update_peak(self.current_samples);
        Ok(())
    }

    fn gather_accounted(&mut self, samples: &[Sample], ts: i64) -> Result<Vector, EngineError> {
        let mut out = Vec::new();
        for sample in samples {
            if sample.t == ts {
                out.push(sample.clone());
                self.current_samples += 1;
            }
        }
        if self.current_samples > self.max_samples as i64 {
            return Err(EngineError::TooManySamples);
        }
        self.stats.update_peak(self.current_samples);
        Ok(out)
    }

    fn account_result_samples(
        &mut self,
        n: i64,
        temp_num_samples: &mut i64,
    ) -> Result<(), EngineError> {
        self.current_samples += n;
        *temp_num_samples += n;
        self.stats.update_peak(self.current_samples);
        if self.current_samples > self.max_samples as i64 {
            return Err(EngineError::TooManySamples);
        }
        Ok(())
    }

    fn account_gather_count(&mut self, n: i64) -> Result<(), EngineError> {
        self.current_samples += n;
        self.stats.update_peak(self.current_samples);
        if self.current_samples > self.max_samples as i64 {
            return Err(EngineError::TooManySamples);
        }
        Ok(())
    }

    fn finish_range_eval(&mut self, original_num_samples: i64, matrix: &Matrix) {
        self.current_samples = original_num_samples + matrix_total_samples(matrix);
        self.stats.update_peak(self.current_samples);
    }

    fn num_steps(&self) -> usize {
        if self.interval <= 0 {
            1
        } else {
            ((self.end_timestamp - self.start_timestamp) / self.interval + 1).max(0) as usize
        }
    }

    fn eval(&mut self, expr: &mut Expr) -> Result<(Value, Annotations), EngineError> {
        self.check_context()?;
        if self.end_timestamp < self.start_timestamp {
            return Ok((Value::Matrix(Vec::new()), Annotations::new()));
        }
        match expr {
            Expr::Aggregate(a) => self.eval_aggregate(a),
            Expr::Call(c) => self.eval_call(c),
            Expr::Paren(p) => self.eval(&mut p.expr),
            Expr::Unary(u) => self.eval_unary(u),
            Expr::Binary(b) => self.eval_binary(b),
            Expr::NumberLiteral(n) => {
                let original_num_samples = self.current_samples;
                let mut temp_num_samples = self.current_samples;
                let mut mat = Vec::new();
                let mut floats = Vec::with_capacity(self.num_steps());
                let mut ts = self.start_timestamp;
                while ts <= self.end_timestamp {
                    self.current_samples = temp_num_samples;
                    floats.push(FPoint { t: ts, f: n.val });
                    self.account_result_samples(1, &mut temp_num_samples)?;
                    ts += self.interval.max(1);
                }
                mat.push(Series {
                    metric: Labels::empty(),
                    floats,
                    histograms: Vec::new(),
                    drop_name: false,
                });
                self.finish_range_eval(original_num_samples, &mat);
                Ok((Value::Matrix(mat), Annotations::new()))
            }
            Expr::StringLiteral(s) => Ok((
                Value::String(StringValue {
                    t: self.start_timestamp,
                    v: s.val.clone(),
                }),
                Annotations::new(),
            )),
            Expr::VectorSelector(vs) => {
                if vs.smoothed {
                    self.smooth_series(vs)
                } else {
                    Ok((
                        Value::Matrix(self.eval_series(vs, None)?),
                        Annotations::new(),
                    ))
                }
            }
            Expr::MatrixSelector(ms) => {
                if self.start_timestamp != self.end_timestamp {
                    return Err(EngineError::InvalidQuery(
                        "cannot do range evaluation of matrix selector".to_string(),
                    ));
                }
                let mut annos = Annotations::new();
                Ok((Value::Matrix(self.matrix_selector(ms, &mut annos)?), annos))
            }
            Expr::Subquery(sq) => {
                let (value, child_stats, annos) = self.run_subquery(sq)?;
                self.stats.update_peak(child_stats.peak_samples);
                self.stats.total_series += child_stats.total_series;
                let consumer = SubqueryConsumer {
                    start: self.start_timestamp,
                    interval: self.interval,
                    num_steps: self.num_steps(),
                    ..SubqueryConsumer::default()
                };
                self.stats
                    .merge_total_samples_from_subquery(&child_stats, &consumer);
                self.stats
                    .merge_samples_read_from_subquery(&child_stats, &consumer);
                Ok((value, annos))
            }
            Expr::StepInvariant(s) => {
                let mut child = Evaluator {
                    start_timestamp: self.start_timestamp,
                    end_timestamp: self.start_timestamp,
                    interval: self.interval,
                    max_samples: self.max_samples,
                    max_series: self.max_series,
                    max_samples_read: self.max_samples_read,
                    current_samples: self.current_samples,
                    current_series: self.current_series,
                    lookback_delta_ms: self.lookback_delta_ms,
                    no_step_subquery_interval_fn: self.no_step_subquery_interval_fn.clone(),
                    enable_delayed_name_removal: self.enable_delayed_name_removal,
                    enable_type_and_unit_labels: self.enable_type_and_unit_labels,
                    use_start_timestamps: self.use_start_timestamps,
                    querier: self.querier.take(),
                    selector_store: std::mem::take(&mut self.selector_store),
                    cancel: self.cancel.clone(),
                    deadline: self.deadline,
                    stats: QueryStats::default(),
                    last_error_source: Arc::clone(&self.last_error_source),
                };
                let eval_res = child.eval(&mut s.expr);
                self.querier = child.querier.take();
                self.selector_store = child.selector_store;
                let (res, annos) = eval_res?;
                self.current_samples = child.current_samples;
                self.stats.update_peak(child.stats.peak_samples);
                self.stats.total_series += child.stats.total_series;
                let mut step = 0usize;
                let mut ts = self.start_timestamp;
                while ts <= self.end_timestamp {
                    self.stats
                        .add_samples_at_step(step, child.stats.total_samples);
                    ts += self.interval.max(1);
                    step += 1;
                }
                self.stats
                    .add_samples_read_at_step(0, child.stats.samples_read);
                let mut mat = match res {
                    Value::Matrix(m) => m,
                    _ => {
                        return Err(EngineError::InvalidQuery(
                            "unexpected result in StepInvariantExpr evaluation".to_string(),
                        ))
                    }
                };
                match s.expr.as_ref() {
                    Expr::MatrixSelector(_) | Expr::Subquery(_) => {
                        return Ok((Value::Matrix(mat), annos))
                    }
                    _ => {}
                }
                for series in &mut mat {
                    if series.floats.len() + series.histograms.len() != 1 {
                        return Err(EngineError::InvalidQuery(
                            "unexpected number of samples in StepInvariantExpr".to_string(),
                        ));
                    }
                    let mut ts = self.start_timestamp + self.interval;
                    while ts <= self.end_timestamp {
                        if let Some(f) = series.floats.first().copied() {
                            series.floats.push(FPoint { t: ts, f: f.f });
                            self.current_samples += 1;
                        } else if let Some(h) = series.histograms.first().cloned() {
                            let size = HPoint {
                                t: ts,
                                h: h.h.clone(),
                            }
                            .size() as i64;
                            series.histograms.push(HPoint { t: ts, h: h.h });
                            self.current_samples += size;
                        }
                        if self.current_samples > self.max_samples as i64 {
                            return Err(EngineError::TooManySamples);
                        }
                        ts += self.interval;
                    }
                }
                self.stats.update_peak(self.current_samples);
                Ok((Value::Matrix(mat), annos))
            }
            Expr::Duration(_) => Err(EngineError::InvalidQuery(
                "duration expression cannot be evaluated directly".to_string(),
            )),
        }
    }

    fn eval_unary(&mut self, u: &mut UnaryExpr) -> Result<(Value, Annotations), EngineError> {
        let (value, annos) = self.eval(&mut u.expr)?;
        if u.op != ItemType::Sub {
            return Ok((value, annos));
        }
        let mut mat = match value {
            Value::Matrix(m) => m,
            _ => {
                return Err(EngineError::InvalidQuery(
                    "unary expression must be scalar or instant vector".to_string(),
                ))
            }
        };
        for s in &mut mat {
            if !self.enable_delayed_name_removal {
                s.metric = drop_metadata_labels(&s.metric);
            }
            s.drop_name = true;
            for f in &mut s.floats {
                f.f = -f.f;
            }
            for h in &mut s.histograms {
                h.h.mul(-1.0);
            }
        }
        if !self.enable_delayed_name_removal {
            mat = merge_series_with_same_labelset(mat)?;
        }
        Ok((Value::Matrix(mat), annos))
    }

    fn eval_binary(&mut self, b: &mut BinaryExpr) -> Result<(Value, Annotations), EngineError> {
        let lt = b.lhs.value_type();
        let rt = b.rhs.value_type();
        let mut warnings = Annotations::new();
        let original_num_samples = self.current_samples;
        if lt == ValueType::Scalar && rt == ValueType::Scalar {
            let (mut left, la) = self.eval(&mut b.lhs)?;
            let (mut right, ra) = self.eval(&mut b.rhs)?;
            warnings.merge(&la);
            warnings.merge(&ra);
            let l = first_scalar(&mut left)?;
            let r = first_scalar(&mut right)?;
            let mut temp_num_samples = self.current_samples;
            let mut mat = Vec::new();
            let mut floats = Vec::new();
            let mut ts = self.start_timestamp;
            let mut idx = 0usize;
            while ts <= self.end_timestamp {
                self.current_samples = temp_num_samples;
                self.account_gather_count(
                    matrix_sample_count_at(&left, ts) + matrix_sample_count_at(&right, ts),
                )?;
                let lv = l.get(idx).copied().unwrap_or(f64::NAN);
                let rv = r.get(idx).copied().unwrap_or(f64::NAN);
                floats.push(FPoint {
                    t: ts,
                    f: scalar_binop(b.op, lv, rv),
                });
                self.account_result_samples(1, &mut temp_num_samples)?;
                idx += 1;
                ts += self.interval.max(1);
            }
            mat.push(Series {
                metric: Labels::empty(),
                floats,
                histograms: Vec::new(),
                drop_name: false,
            });
            self.finish_range_eval(original_num_samples, &mat);
            return Ok((Value::Matrix(mat), warnings));
        }
        if lt == ValueType::Vector && rt == ValueType::Vector {
            return self.eval_vector_vector_binary(b, warnings, original_num_samples);
        }
        if lt == ValueType::Vector && rt == ValueType::Scalar {
            let (mut vec, va) = self.eval(&mut b.lhs)?;
            let (mut scalar, sa) = self.eval(&mut b.rhs)?;
            warnings.merge(&va);
            warnings.merge(&sa);
            return self.eval_vector_scalar(
                &mut vec,
                &mut scalar,
                b.op,
                false,
                b.return_bool,
                warnings,
                original_num_samples,
                b.position_range(),
            );
        }
        if lt == ValueType::Scalar && rt == ValueType::Vector {
            let (mut scalar, sa) = self.eval(&mut b.lhs)?;
            let (mut vec, va) = self.eval(&mut b.rhs)?;
            warnings.merge(&sa);
            warnings.merge(&va);
            return self.eval_vector_scalar(
                &mut vec,
                &mut scalar,
                b.op,
                true,
                b.return_bool,
                warnings,
                original_num_samples,
                b.position_range(),
            );
        }
        Err(EngineError::InvalidQuery(
            "invalid binary expression operand types".to_string(),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_vector_scalar(
        &mut self,
        vec: &mut Value,
        scalar: &mut Value,
        op: ItemType,
        swap: bool,
        return_bool: bool,
        mut warnings: Annotations,
        original_num_samples: i64,
        pos: PositionRange,
    ) -> Result<(Value, Annotations), EngineError> {
        let matrix = match vec {
            Value::Matrix(m) => m,
            _ => {
                return Err(EngineError::InvalidQuery(
                    "expected matrix for vector/scalar operation".to_string(),
                ))
            }
        };
        let scalar_values = scalar_vector(scalar)?;
        let mut temp_num_samples = self.current_samples;
        let mut step = 0usize;
        let mut ts = self.start_timestamp;
        while ts <= self.end_timestamp {
            self.current_samples = temp_num_samples;
            let scalar_value = scalar_values.get(step).copied().unwrap_or(f64::NAN);
            if scalar_values.get(step).is_some() {
                self.account_gather_count(1)?;
            }
            for s in matrix.iter_mut() {
                if s.floats.iter().any(|f| f.t == ts) || s.histograms.iter().any(|h| h.t == ts) {
                    self.account_gather_count(1)?;
                }
                let float_sample = s.floats.iter().find(|f| f.t == ts).map(|f| Sample {
                    metric: s.metric.clone(),
                    t: ts,
                    f: f.f,
                    h: None,
                    drop_name: s.drop_name,
                });
                let hist_sample = s.histograms.iter().find(|h| h.t == ts).map(|h| Sample {
                    metric: s.metric.clone(),
                    t: ts,
                    f: 0.0,
                    h: Some(h.h.clone()),
                    drop_name: s.drop_name,
                });
                for sample in [float_sample, hist_sample].into_iter().flatten() {
                    let scalar_sample = Sample {
                        metric: Labels::empty(),
                        t: ts,
                        f: scalar_value,
                        h: None,
                        drop_name: false,
                    };
                    let (lhs, rhs) = if swap {
                        (&scalar_sample, &sample)
                    } else {
                        (&sample, &scalar_sample)
                    };
                    let mut annos = Annotations::new();
                    let result = vector_elem_binop(op, lhs, rhs, return_bool, &mut annos, pos)?;
                    warnings.merge(&annos);
                    if let ElemBinop::Keep(mut result) = result {
                        if op.is_comparison_operator() && swap && !return_bool {
                            result.f = sample.f;
                            result.h = sample.h.clone();
                        }
                        result.metric = sample.metric.clone();
                        result.drop_name = sample.drop_name;
                        if changes_metric_schema(op) || return_bool {
                            if !self.enable_delayed_name_removal {
                                result.metric = drop_metadata_labels(&result.metric);
                            }
                            result.drop_name = true;
                        }
                        s.metric = result.metric.clone();
                        s.drop_name = result.drop_name;
                        if let Some(h) = result.h {
                            if let Some(slot) = s.histograms.iter_mut().find(|h| h.t == ts) {
                                slot.h = h;
                            }
                        } else if let Some(slot) = s.floats.iter_mut().find(|f| f.t == ts) {
                            slot.f = result.f;
                        }
                    } else if let Some(slot) = s.floats.iter_mut().find(|f| f.t == ts) {
                        slot.f = f64::NAN;
                        slot.t = i64::MIN;
                    } else if let Some(slot) = s.histograms.iter_mut().find(|h| h.t == ts) {
                        slot.h = FloatHistogram::default();
                        slot.t = i64::MIN;
                    }
                }
                s.floats.retain(|f| f.t != i64::MIN);
                s.histograms.retain(|h| h.t != i64::MIN);
            }
            let result_count = matrix
                .iter()
                .map(|s| {
                    i64::from(s.floats.iter().any(|f| f.t == ts))
                        + i64::from(s.histograms.iter().any(|h| h.t == ts))
                })
                .sum();
            self.account_result_samples(result_count, &mut temp_num_samples)?;
            step += 1;
            ts += self.interval.max(1);
        }
        let mut out = Vec::new();
        for s in matrix.drain(..) {
            if !s.floats.is_empty() || !s.histograms.is_empty() {
                out.push(s);
            }
        }
        if self.start_timestamp != self.end_timestamp || !self.enable_delayed_name_removal {
            out = merge_series_with_same_labelset(out)?;
        }
        self.finish_range_eval(original_num_samples, &out);
        Ok((Value::Matrix(out), warnings))
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_vector_vector_binary(
        &mut self,
        b: &mut BinaryExpr,
        mut warnings: Annotations,
        original_num_samples: i64,
    ) -> Result<(Value, Annotations), EngineError> {
        let matching = b
            .vector_matching
            .clone()
            .unwrap_or(crate::ast::VectorMatching {
                card: VectorMatchCardinality::OneToOne,
                matching_labels: Vec::new(),
                on: false,
                include: Vec::new(),
                fill_values: Default::default(),
            });
        let (left, la) = self.eval(&mut b.lhs)?;
        let (right, ra) = self.eval(&mut b.rhs)?;
        warnings.merge(&la);
        warnings.merge(&ra);
        let lhs_matrix = into_matrix(left)?;
        let rhs_matrix = into_matrix(right)?;
        let mut temp_num_samples = self.current_samples;
        let steps = self.num_steps();
        let mut result: Matrix = Vec::new();
        let mut result_index: HashMap<u64, usize> = HashMap::new();
        let mut sig_ordinals: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut lhs_helpers = vec![0usize; lhs_matrix.len()];
        let mut rhs_helpers = vec![0usize; rhs_matrix.len()];
        let signature = |metric: &Labels| -> Vec<u8> {
            let mut buf = Vec::new();
            let mut names: Vec<&str> = matching
                .matching_labels
                .iter()
                .map(String::as_str)
                .collect();
            if matching.on {
                names.sort_unstable();
                metric.bytes_with_labels(&mut buf, &names);
            } else {
                names.extend([METRIC_NAME, "__type__", "__unit__"]);
                names.sort_unstable();
                metric.bytes_without_labels(&mut buf, &names);
            }
            buf
        };
        let mut next_ordinal = 0usize;
        for (i, s) in lhs_matrix.iter().enumerate() {
            let sig = signature(&s.metric);
            let ord = *sig_ordinals.entry(sig).or_insert_with(|| {
                let n = next_ordinal;
                next_ordinal += 1;
                n
            });
            lhs_helpers[i] = ord;
        }
        for (i, s) in rhs_matrix.iter().enumerate() {
            let sig = signature(&s.metric);
            let ord = *sig_ordinals.entry(sig).or_insert_with(|| {
                let n = next_ordinal;
                next_ordinal += 1;
                n
            });
            rhs_helpers[i] = ord;
        }
        let mut ts = self.start_timestamp;
        for _step in 0..steps {
            self.current_samples = temp_num_samples;
            let (mut lhs_vec, lhs_step_helpers) = gather_vector(&lhs_matrix, ts, &lhs_helpers);
            let (mut rhs_vec, rhs_step_helpers) = gather_vector(&rhs_matrix, ts, &rhs_helpers);
            self.account_gather_count((lhs_vec.len() + rhs_vec.len()) as i64)?;
            let out = match b.op {
                ItemType::Land => {
                    let right: HashSet<usize> = rhs_step_helpers.iter().copied().collect();
                    lhs_vec
                        .iter()
                        .zip(&lhs_step_helpers)
                        .filter(|(_, h)| right.contains(h))
                        .map(|(s, _)| s.clone())
                        .collect()
                }
                ItemType::Lor => {
                    let left: HashSet<usize> = lhs_step_helpers.iter().copied().collect();
                    let mut out = lhs_vec.clone();
                    out.extend(
                        rhs_vec
                            .iter()
                            .zip(&rhs_step_helpers)
                            .filter(|(_, h)| !left.contains(h))
                            .map(|(s, _)| s.clone()),
                    );
                    out
                }
                ItemType::Lunless => {
                    let right: HashSet<usize> = rhs_step_helpers.iter().copied().collect();
                    lhs_vec
                        .iter()
                        .zip(&lhs_step_helpers)
                        .filter(|(_, h)| !right.contains(h))
                        .map(|(s, _)| s.clone())
                        .collect()
                }
                _ => self.vector_binop(
                    b.op,
                    &lhs_vec,
                    &rhs_vec,
                    &matching,
                    b.return_bool,
                    &mut warnings,
                    b.position_range(),
                )?,
            };
            let mut seen_at_step: HashSet<u64> = HashSet::new();
            for sample in out {
                let raw_hash = sample.metric.hash();
                if !seen_at_step.insert(raw_hash) {
                    return Err(EngineError::InvalidQuery(
                        "vector cannot contain metrics with the same labelset".to_string(),
                    ));
                }
                let output_metric = sample.metric.clone();
                let hash = output_metric.hash();
                let idx = *result_index.entry(hash).or_insert_with(|| {
                    result.push(Series {
                        metric: output_metric.clone(),
                        floats: Vec::new(),
                        histograms: Vec::new(),
                        drop_name: sample.drop_name,
                    });
                    result.len() - 1
                });
                if let Some(h) = sample.h {
                    result[idx].histograms.push(HPoint { t: ts, h });
                } else {
                    result[idx].floats.push(FPoint { t: ts, f: sample.f });
                }
            }
            lhs_vec.clear();
            rhs_vec.clear();
            let result_count = result
                .iter()
                .map(|s| {
                    i64::from(s.floats.iter().any(|f| f.t == ts))
                        + i64::from(s.histograms.iter().any(|h| h.t == ts))
                })
                .sum();
            self.account_result_samples(result_count, &mut temp_num_samples)?;
            ts += self.interval.max(1);
        }
        self.finish_range_eval(original_num_samples, &result);
        Ok((Value::Matrix(result), warnings))
    }

    #[allow(clippy::too_many_arguments)]
    fn vector_binop(
        &mut self,
        op: ItemType,
        lhs: &[Sample],
        rhs: &[Sample],
        matching: &crate::ast::VectorMatching,
        return_bool: bool,
        warnings: &mut Annotations,
        pos: PositionRange,
    ) -> Result<Vec<Sample>, EngineError> {
        let swapped = matching.card == VectorMatchCardinality::OneToMany;
        let (lhs, rhs) = if swapped { (rhs, lhs) } else { (lhs, rhs) };
        let mut fill_lhs = matching.fill_values.lhs;
        let mut fill_rhs = matching.fill_values.rhs;
        if swapped {
            std::mem::swap(&mut fill_lhs, &mut fill_rhs);
        }
        if (lhs.is_empty() && rhs.is_empty())
            || ((lhs.is_empty() || rhs.is_empty()) && fill_lhs.is_none() && fill_rhs.is_none())
        {
            return Ok(Vec::new());
        }
        let signature = |metric: &Labels| -> Vec<u8> {
            let mut buf = Vec::new();
            let mut names: Vec<&str> = matching
                .matching_labels
                .iter()
                .map(String::as_str)
                .collect();
            if matching.on {
                names.sort_unstable();
                metric.bytes_with_labels(&mut buf, &names);
            } else {
                names.extend([METRIC_NAME, "__type__", "__unit__"]);
                names.sort_unstable();
                metric.bytes_without_labels(&mut buf, &names);
            }
            buf
        };
        let mut sig_to_ord: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut rhs_ords: Vec<usize> = Vec::with_capacity(rhs.len());
        let mut right_sigs: Vec<Option<usize>> = Vec::new();
        for (i, rs) in rhs.iter().enumerate() {
            let sig = signature(&rs.metric);
            let ord = if let Some(&existing) = sig_to_ord.get(&sig) {
                existing
            } else {
                let ord = right_sigs.len();
                sig_to_ord.insert(sig, ord);
                right_sigs.push(None);
                ord
            };
            if let Some(prev) = right_sigs[ord] {
                let one_side = if swapped { "left" } else { "right" };
                let mut dupl1 = rs.metric.to_string();
                let mut dupl2 = rhs[prev].metric.to_string();
                if dupl1 > dupl2 {
                    std::mem::swap(&mut dupl1, &mut dupl2);
                }
                let matched_labels =
                    match_labels(&rs.metric, matching.on, &matching.matching_labels);
                return Err(EngineError::InvalidQuery(format!(
                    "found duplicate series for the match group {matched_labels} on the {one_side} hand-side of the operation: [{dupl1}, {dupl2}];many-to-many matching not allowed: matching labels must be unique on one side"
                )));
            }
            right_sigs[ord] = Some(i);
            rhs_ords.push(ord);
        }
        let mut lhs_ords: Vec<usize> = Vec::with_capacity(lhs.len());
        for ls in lhs {
            let sig = signature(&ls.metric);
            let ord = if let Some(&existing) = sig_to_ord.get(&sig) {
                existing
            } else {
                let ord = right_sigs.len();
                sig_to_ord.insert(sig, ord);
                right_sigs.push(None);
                ord
            };
            lhs_ords.push(ord);
        }
        let num_sigs = right_sigs.len();
        let one_to_one = matching.card == VectorMatchCardinality::OneToOne;
        let mut matched_sigs_present = vec![false; num_sigs];
        let mut matched_sigs: Vec<HashSet<u64>> = vec![HashSet::new(); num_sigs];
        let mut out = Vec::new();
        let mut last_err: Option<Result<Annotations, EngineError>> = None;
        let drop_metric_name = !self.enable_delayed_name_removal && return_bool;

        let do_bin_op = |ls: &Sample,
                         rs: &Sample,
                         sig_ord: usize,
                         matched_sigs_present: &mut [bool],
                         matched_sigs: &mut [HashSet<u64>],
                         out: &mut Vec<Sample>,
                         last_err: &mut Option<Result<Annotations, EngineError>>|
         -> Result<(), EngineError> {
            let (lhs_value, rhs_value) = if swapped { (rs, ls) } else { (ls, rs) };
            let mut annos = Annotations::new();
            let result =
                match vector_elem_binop(op, lhs_value, rhs_value, return_bool, &mut annos, pos) {
                    Err(err) => {
                        *last_err = Some(Err(err));
                        return Ok(());
                    }
                    Ok(ElemBinop::Failed(_)) => {
                        *last_err = Some(Ok(annos));
                        return Ok(());
                    }
                    Ok(result) => result,
                };
            if !annos.is_empty() {
                *last_err = Some(Ok(annos));
            }
            let metric = result_metric(&ls.metric, &rs.metric, op, matching, drop_metric_name);
            if one_to_one {
                if matched_sigs_present[sig_ord] {
                    return Err(EngineError::InvalidQuery(
                        "multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)"
                            .to_string(),
                    ));
                }
                matched_sigs_present[sig_ord] = true;
            } else if !matched_sigs[sig_ord].insert(metric.hash()) {
                return Err(EngineError::InvalidQuery(
                    "multiple matches for labels: grouping labels must ensure unique matches"
                        .to_string(),
                ));
            }
            let ElemBinop::Keep(mut sample) = result else {
                return Ok(());
            };
            sample.metric = metric;
            sample.drop_name = return_bool;
            out.push(sample);
            Ok(())
        };

        for (i, ls) in lhs.iter().enumerate() {
            let sig_ord = lhs_ords[i];
            if let Some(r_idx) = right_sigs[sig_ord] {
                do_bin_op(
                    ls,
                    &rhs[r_idx],
                    sig_ord,
                    &mut matched_sigs_present,
                    &mut matched_sigs,
                    &mut out,
                    &mut last_err,
                )?;
            } else if let Some(fill) = fill_rhs {
                let rs = Sample {
                    metric: match_labels(&ls.metric, matching.on, &matching.matching_labels),
                    t: ls.t,
                    f: fill,
                    h: None,
                    drop_name: false,
                };
                do_bin_op(
                    ls,
                    &rs,
                    sig_ord,
                    &mut matched_sigs_present,
                    &mut matched_sigs,
                    &mut out,
                    &mut last_err,
                )?;
            }
        }
        if let Some(fill) = fill_lhs {
            for (i, rs) in rhs.iter().enumerate() {
                let sig_ord = rhs_ords[i];
                if (one_to_one && matched_sigs_present[sig_ord])
                    || (!one_to_one && !matched_sigs[sig_ord].is_empty())
                {
                    continue;
                }
                let ls = Sample {
                    metric: match_labels(&rs.metric, matching.on, &matching.matching_labels),
                    t: rs.t,
                    f: fill,
                    h: None,
                    drop_name: false,
                };
                do_bin_op(
                    &ls,
                    rs,
                    sig_ord,
                    &mut matched_sigs_present,
                    &mut matched_sigs,
                    &mut out,
                    &mut last_err,
                )?;
            }
        }
        match last_err {
            Some(Err(err)) => return Err(err),
            Some(Ok(annos)) => warnings.merge(&annos),
            None => {}
        }
        Ok(out)
    }

    fn eval_aggregate(
        &mut self,
        a: &mut AggregateExpr,
    ) -> Result<(Value, Annotations), EngineError> {
        let mut warnings = Annotations::new();
        let op = a.op;
        let original_num_samples = self.current_samples;
        if op == ItemType::CountValues {
            let (value_label, value_label_raw) = match a.param.as_deref() {
                Some(Expr::StringLiteral(s)) => (s.val.clone(), s.raw.clone()),
                _ => {
                    return Err(EngineError::InvalidQuery(
                        "count_values requires a string parameter".to_string(),
                    ))
                }
            };
            if !valid_label_name(&value_label) || std::str::from_utf8(&value_label_raw).is_err() {
                return Err(EngineError::InvalidQuery(format!(
                    "invalid label name {}",
                    go_quote_bytes(&value_label_raw)
                )));
            }
            let mut grouping = a.grouping.clone();
            if a.without {
                grouping.push(METRIC_NAME.to_string());
                grouping.push("__type__".to_string());
                grouping.push("__unit__".to_string());
            }
            grouping.sort();
            if !a.without {
                grouping.push(value_label.clone());
                grouping.sort();
            }
            let input = self.eval(a.expr.as_mut().ok_or_else(|| {
                EngineError::InvalidQuery("missing aggregation expression".to_string())
            })?)?;
            let iw = input.1;
            let input = into_matrix(input.0)?;
            warnings.merge(&iw);
            let mut result: Matrix = Vec::new();
            let mut index: HashMap<u64, usize> = HashMap::new();
            let mut temp_num_samples = self.current_samples;
            let mut ts = self.start_timestamp;
            while ts <= self.end_timestamp {
                self.check_context()?;
                self.current_samples = temp_num_samples;
                let (vec, _) = gather_vector(&input, ts, &vec![0; input.len()]);
                let mut counts: BTreeMap<Vec<u8>, (Labels, u64)> = BTreeMap::new();
                for sample in vec {
                    let label_val = if let Some(h) = &sample.h {
                        h.to_string()
                    } else {
                        format_float(sample.f)
                    };
                    let mut b = LabelsBuilder::new(sample.metric.clone());
                    b.set(&value_label, &label_val);
                    let with_value = b.labels();
                    let metric = generate_grouping_labels(&with_value, a.without, &grouping);
                    let entry = counts
                        .entry(metric.as_bytes().to_vec())
                        .or_insert((metric, 0));
                    entry.1 += 1;
                }
                let emitted = counts.len() as i64;
                for (_, (metric, count)) in counts {
                    let h = metric.hash();
                    let idx = *index.entry(h).or_insert_with(|| {
                        result.push(Series::new(metric.clone()));
                        result.len() - 1
                    });
                    result[idx].floats.push(FPoint {
                        t: ts,
                        f: count as f64,
                    });
                }
                self.account_result_samples(emitted, &mut temp_num_samples)?;
                ts += self.interval.max(1);
            }
            self.current_samples = original_num_samples + matrix_total_samples(&result);
            self.stats.update_peak(self.current_samples);
            return Ok((Value::Matrix(result), warnings));
        }
        let param = a.param.as_deref_mut();
        let mut fp = FParams::new(self, param, &mut warnings)?;
        let (input, iw) = self.eval(a.expr.as_mut().ok_or_else(|| {
            EngineError::InvalidQuery("missing aggregation expression".to_string())
        })?)?;
        warnings.merge(&iw);
        let input = into_matrix(input)?;
        match op {
            ItemType::TopK | ItemType::BottomK | ItemType::LimitK => {
                if fp.has_any_nan {
                    return Err(EngineError::InvalidQuery(
                        "Parameter value is NaN".to_string(),
                    ));
                }
                if fp.min_value <= MIN_INT64_F64 {
                    return Err(EngineError::InvalidQuery(format!(
                        "Scalar value {} underflows int64",
                        super::value::format_go_float(fp.min_value)
                    )));
                }
                if fp.max_value >= MAX_INT64_F64 {
                    return Err(EngineError::InvalidQuery(format!(
                        "Scalar value {} overflows int64",
                        super::value::format_go_float(fp.max_value)
                    )));
                }
                if fp.max_value < 1.0 {
                    return Ok((Value::Matrix(Vec::new()), warnings));
                }
            }
            ItemType::LimitRatio => {
                if fp.has_any_nan {
                    return Err(EngineError::InvalidQuery("Ratio value is NaN".to_string()));
                }
                if fp.max_value == 0.0 && fp.min_value == 0.0 {
                    return Ok((Value::Matrix(Vec::new()), warnings));
                }
            }
            ItemType::Quantile => {
                let pos = a
                    .param
                    .as_deref()
                    .map(|p| p.position_range())
                    .unwrap_or_default();
                if fp.has_any_nan {
                    warnings.add(annotations::invalid_quantile_warning(f64::NAN, pos));
                }
                if fp.max_value > 1.0 {
                    warnings.add(annotations::invalid_quantile_warning(fp.max_value, pos));
                }
                if fp.min_value < 0.0 {
                    warnings.add(annotations::invalid_quantile_warning(fp.min_value, pos));
                }
            }
            _ => {}
        }
        let mut temp_num_samples = self.current_samples;
        let mut grouping = a.grouping.clone();
        if a.without {
            grouping.push(METRIC_NAME.to_string());
            grouping.push("__type__".to_string());
            grouping.push("__unit__".to_string());
        }
        grouping.sort();
        let mut groups: HashMap<u64, usize> = HashMap::new();
        let mut series_to_result = Vec::with_capacity(input.len());
        let mut result: Matrix = Vec::new();
        let is_k = matches!(
            op,
            ItemType::TopK | ItemType::BottomK | ItemType::LimitK | ItemType::LimitRatio
        );
        let mut group_count = 0usize;
        for s in &input {
            let key = grouping_key(&s.metric, &grouping, a.without);
            let idx = if let Some(idx) = groups.get(&key) {
                *idx
            } else {
                let idx = if is_k {
                    let idx = group_count;
                    group_count += 1;
                    idx
                } else {
                    result.push(Series::new(generate_grouping_labels(
                        &s.metric, a.without, &grouping,
                    )));
                    result.len() - 1
                };
                groups.insert(key, idx);
                idx
            };
            series_to_result.push(idx);
        }
        let mut k_series: HashMap<usize, usize> = HashMap::new();
        let mut ts = self.start_timestamp;
        let mut step = 0usize;
        while ts <= self.end_timestamp {
            self.current_samples = temp_num_samples;
            let f_param = fp.next();
            self.check_context()?;
            let prev_samples = matrix_total_samples(&result);
            match op {
                ItemType::TopK | ItemType::BottomK | ItemType::LimitK | ItemType::LimitRatio => {
                    self.aggregation_k(
                        op,
                        f_param,
                        &input,
                        &mut result,
                        &series_to_result,
                        &mut k_series,
                        ts,
                        &mut warnings,
                        a.param.as_deref(),
                        a.pos_range,
                    )?;
                    let added = matrix_total_samples(&result) - prev_samples;
                    self.account_result_samples(added, &mut temp_num_samples)?;
                    if self.start_timestamp == self.end_timestamp {
                        self.current_samples = original_num_samples + matrix_total_samples(&result);
                        self.stats.update_peak(self.current_samples);
                        return Ok((Value::Matrix(result.clone()), warnings));
                    }
                }
                _ => {
                    self.aggregation(
                        op,
                        f_param,
                        &input,
                        &mut result,
                        &series_to_result,
                        ts,
                        step,
                        a.expr
                            .as_deref()
                            .map(|e| e.position_range())
                            .unwrap_or_default(),
                        &mut warnings,
                    )?;
                    let added = matrix_total_samples(&result) - prev_samples;
                    self.account_result_samples(added, &mut temp_num_samples)?;
                }
            }
            ts += self.interval.max(1);
            step += 1;
        }
        self.current_samples = original_num_samples + matrix_total_samples(&result);
        self.stats.update_peak(self.current_samples);
        match op {
            ItemType::TopK | ItemType::BottomK | ItemType::LimitK | ItemType::LimitRatio => {
                Ok((Value::Matrix(result), warnings))
            }
            _ => {
                result.retain(|s| !s.floats.is_empty() || !s.histograms.is_empty());
                Ok((Value::Matrix(result), warnings))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn aggregation(
        &mut self,
        op: ItemType,
        q: f64,
        input: &[Series],
        result: &mut [Series],
        series_to_result: &[usize],
        ts: i64,
        _step: usize,
        pos: PositionRange,
        warnings: &mut Annotations,
    ) -> Result<(), EngineError> {
        let mut groups: Vec<GroupedAggregation> = Vec::new();
        groups.resize_with(result.len(), GroupedAggregation::default);
        for (i, s) in input.iter().enumerate() {
            let float_at_ts = s.floats.iter().find(|f| f.t == ts);
            let hist_at_ts = s.histograms.iter().find(|h| h.t == ts);
            if float_at_ts.is_none() && hist_at_ts.is_none() {
                continue;
            }
            let group = &mut groups[series_to_result[i]];
            let f = float_at_ts.map_or(0.0, |p| p.f);
            let h = hist_at_ts.map(|p| &p.h);
            if !group.seen {
                group.init(f, h, op, s.drop_name, pos, warnings);
                continue;
            }
            if group.incompatible_histograms {
                continue;
            }
            if s.drop_name {
                group.drop_name = true;
            }
            match op {
                ItemType::Sum => {
                    if let Some(h) = h {
                        group.has_histogram = true;
                        grouped_aggregation_note_reset(group, h);
                        if let Some(acc) = group.histogram.as_mut() {
                            match acc.kahan_add(h, group.histogram_kahan_c.take()) {
                                Ok((c, _, nhcb)) => {
                                    group.histogram_kahan_c = Some(c);
                                    if nhcb {
                                        warnings.add(
                                            annotations::mismatched_custom_buckets_histograms_info(
                                                pos,
                                                HistogramOperation::Aggregation,
                                            ),
                                        );
                                    }
                                }
                                Err(_) => {
                                    group.incompatible_histograms = true;
                                    warnings.add(
                                        annotations::mixed_exponential_custom_histograms_warning(
                                            &get_metric_name(&s.metric),
                                            pos,
                                        ),
                                    );
                                }
                            }
                        }
                    } else {
                        group.has_float = true;
                        group.add_sum_sample(f);
                    }
                }
                ItemType::Avg => {
                    group.float_count += 1;
                    if let Some(h) = h {
                        group.has_histogram = true;
                        grouped_aggregation_note_reset(group, h);
                        if let Some(acc) = group.histogram.as_mut() {
                            if !group.histogram_incremental_mean {
                                let mut v = acc.copy();
                                let c = group.histogram_kahan_c.as_ref().map(|c| c.copy());
                                match v.kahan_add(h, c) {
                                    Ok((c, _, nhcb)) => {
                                        if nhcb {
                                            warnings.add(
                                                annotations::mismatched_custom_buckets_histograms_info(
                                                    pos,
                                                    HistogramOperation::Aggregation,
                                                ),
                                            );
                                        }
                                        if !v.has_overflow() {
                                            group.histogram = Some(v);
                                            group.histogram_kahan_c = Some(c);
                                            continue;
                                        }
                                        group.histogram_incremental_mean = true;
                                        let mut mean = acc.copy();
                                        mean.div((group.float_count - 1) as f64);
                                        group.histogram_mean = Some(mean);
                                        if let Some(mut kc) = group.histogram_kahan_c.take() {
                                            kc.div((group.float_count - 1) as f64);
                                            group.histogram_kahan_c = Some(kc);
                                        }
                                    }
                                    Err(_) => {
                                        group.incompatible_histograms = true;
                                        warnings.add(
                                            annotations::mixed_exponential_custom_histograms_warning(
                                                &get_metric_name(&s.metric),
                                                pos,
                                            ),
                                        );
                                        continue;
                                    }
                                }
                            }
                            let count = group.float_count as f64;
                            let q = (count - 1.0) / count;
                            if let Some(mut kc) = group.histogram_kahan_c.take() {
                                kc.mul(q);
                                group.histogram_kahan_c = Some(kc);
                            }
                            let mut to_add = h.copy();
                            to_add.div(count);
                            let mut mean = group.histogram_mean.take().unwrap_or_default();
                            mean.mul(q);
                            match mean.kahan_add(&to_add, group.histogram_kahan_c.take()) {
                                Ok((c, _, nhcb)) => {
                                    group.histogram_kahan_c = Some(c);
                                    if nhcb {
                                        warnings.add(
                                            annotations::mismatched_custom_buckets_histograms_info(
                                                pos,
                                                HistogramOperation::Aggregation,
                                            ),
                                        );
                                    }
                                }
                                Err(_) => {
                                    group.incompatible_histograms = true;
                                    warnings.add(
                                        annotations::mixed_exponential_custom_histograms_warning(
                                            &get_metric_name(&s.metric),
                                            pos,
                                        ),
                                    );
                                    continue;
                                }
                            }
                            group.histogram_mean = Some(mean);
                        }
                    } else {
                        group.has_float = true;
                        if !group.float_incremental_mean {
                            let (new_v, new_c) =
                                kahan_inc(f, group.float_value, group.float_kahan_c);
                            if !new_v.is_infinite() {
                                group.float_value = new_v;
                                group.float_kahan_c = new_c;
                                continue;
                            }
                            group.float_incremental_mean = true;
                            group.float_mean = group.float_value / (group.float_count - 1) as f64;
                            group.float_kahan_c /= (group.float_count - 1) as f64;
                        }
                        let count = group.float_count as f64;
                        let q = (count - 1.0) / count;
                        let (mean, c) =
                            kahan_inc(f / count, q * group.float_mean, q * group.float_kahan_c);
                        group.float_mean = mean;
                        group.float_kahan_c = c;
                    }
                }
                ItemType::Group => {}
                ItemType::Max => {
                    if h.is_some() {
                        warnings.add(annotations::histogram_ignored_in_aggregation_info(
                            "max", pos,
                        ));
                        continue;
                    }
                    if group.float_value < f || group.float_value.is_nan() {
                        group.float_value = f;
                    }
                }
                ItemType::Min => {
                    if h.is_some() {
                        warnings.add(annotations::histogram_ignored_in_aggregation_info(
                            "min", pos,
                        ));
                        continue;
                    }
                    if group.float_value > f || group.float_value.is_nan() {
                        group.float_value = f;
                    }
                }
                ItemType::Count => {
                    group.float_count += 1;
                }
                ItemType::Stddev | ItemType::Stdvar => {
                    if h.is_none() {
                        group.float_count += 1;
                        let delta = f - group.float_mean;
                        group.float_mean += delta / group.float_count as f64;
                        group.float_value += delta * (f - group.float_mean);
                    } else {
                        let name = if op == ItemType::Stdvar {
                            "stdvar"
                        } else {
                            "stddev"
                        };
                        warnings.add(annotations::histogram_ignored_in_aggregation_info(
                            name, pos,
                        ));
                    }
                }
                ItemType::Quantile => {
                    if h.is_some() {
                        warnings.add(annotations::histogram_ignored_in_aggregation_info(
                            "quantile", pos,
                        ));
                        continue;
                    }
                    group.values.push(f);
                }
                _ => {}
            }
        }
        for (i, group) in groups.iter_mut().enumerate() {
            if !group.seen {
                continue;
            }
            match op {
                ItemType::Avg => {
                    if group.has_float && group.has_histogram {
                        warnings.add(annotations::mixed_floats_histograms_agg_warning(pos));
                        continue;
                    }
                    if group.incompatible_histograms {
                        continue;
                    }
                    if group.has_histogram {
                        if group.counter_reset_seen && group.not_counter_reset_seen {
                            warnings.add(annotations::histogram_counter_reset_collision_warning(
                                pos,
                                HistogramOperation::Aggregation,
                            ));
                        }
                        let mut h = if group.histogram_incremental_mean {
                            group.histogram_mean.take().unwrap_or_default()
                        } else {
                            let mut h = group.histogram.take().unwrap_or_default();
                            h.div(group.float_count as f64);
                            h
                        };
                        if let Some(mut kc) = group.histogram_kahan_c.take() {
                            kc.div(group.float_count as f64);
                            let _ = h.add(&kc);
                        }
                        h.compact(0);
                        result[i].histograms.push(HPoint { t: ts, h });
                        continue;
                    }
                    let value = if group.float_incremental_mean {
                        group.float_mean + group.float_kahan_c
                    } else {
                        group.float_value / group.float_count as f64
                            + group.float_kahan_c / group.float_count as f64
                    };
                    result[i].floats.push(FPoint { t: ts, f: value });
                }
                ItemType::Count => {
                    result[i].floats.push(FPoint {
                        t: ts,
                        f: group.float_count as f64,
                    });
                }
                ItemType::Stdvar => {
                    result[i].floats.push(FPoint {
                        t: ts,
                        f: group.float_value / group.float_count as f64,
                    });
                }
                ItemType::Stddev => {
                    result[i].floats.push(FPoint {
                        t: ts,
                        f: (group.float_value / group.float_count as f64).sqrt(),
                    });
                }
                ItemType::Quantile => {
                    let value = quantile(q, &mut group.values);
                    result[i].floats.push(FPoint { t: ts, f: value });
                }
                ItemType::Sum => {
                    if group.has_float && group.has_histogram {
                        warnings.add(annotations::mixed_floats_histograms_agg_warning(pos));
                        continue;
                    }
                    if group.incompatible_histograms {
                        continue;
                    }
                    if group.has_histogram {
                        if group.counter_reset_seen && group.not_counter_reset_seen {
                            warnings.add(annotations::histogram_counter_reset_collision_warning(
                                pos,
                                HistogramOperation::Aggregation,
                            ));
                        }
                        let mut h = group.histogram.take().unwrap_or_default();
                        if let Some(kc) = group.histogram_kahan_c.take() {
                            let _ = h.add(&kc);
                        }
                        h.compact(0);
                        result[i].histograms.push(HPoint { t: ts, h });
                        continue;
                    }
                    let value = group.float_value + group.float_kahan_c;
                    result[i].floats.push(FPoint { t: ts, f: value });
                }
                _ => {
                    if let Some(h) = group.histogram.take() {
                        result[i].histograms.push(HPoint { t: ts, h });
                    } else {
                        result[i].floats.push(FPoint {
                            t: ts,
                            f: group.float_value,
                        });
                    }
                }
            }
            if group.counter_reset_seen && group.not_counter_reset_seen {
                warnings.add(annotations::histogram_counter_reset_collision_warning(
                    pos,
                    HistogramOperation::Aggregation,
                ));
            }
        }
        for (series, group) in result.iter_mut().zip(&groups) {
            if series.floats.last().is_some_and(|p| p.t == ts)
                || series.histograms.last().is_some_and(|p| p.t == ts)
            {
                series.drop_name = group.drop_name;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn aggregation_k(
        &mut self,
        op: ItemType,
        param: f64,
        input: &[Series],
        result: &mut Vec<Series>,
        series_to_result: &[usize],
        k_series: &mut HashMap<usize, usize>,
        ts: i64,
        warnings: &mut Annotations,
        param_expr: Option<&Expr>,
        agg_pos: PositionRange,
    ) -> Result<(), EngineError> {
        if matches!(op, ItemType::TopK | ItemType::BottomK | ItemType::LimitK) {
            if param.is_nan() {
                return Err(EngineError::InvalidQuery(
                    "Parameter value is NaN".to_string(),
                ));
            }
            if param <= MIN_INT64_F64 {
                return Err(EngineError::InvalidQuery(format!(
                    "Scalar value {} underflows int64",
                    super::value::format_go_float(param)
                )));
            }
            if param >= MAX_INT64_F64 {
                return Err(EngineError::InvalidQuery(format!(
                    "Scalar value {} overflows int64",
                    super::value::format_go_float(param)
                )));
            }
            if param < 1.0 {
                return Ok(());
            }
        }
        if op == ItemType::LimitRatio {
            if param.is_nan() {
                return Err(EngineError::InvalidQuery("Ratio value is NaN".to_string()));
            }
            if param > 1.0 {
                if let Some(pos) = param_expr.map(|e| e.position_range()) {
                    warnings.add(annotations::invalid_ratio_warning(param, 1.0, pos));
                }
            }
            if param < -1.0 {
                if let Some(pos) = param_expr.map(|e| e.position_range()) {
                    warnings.add(annotations::invalid_ratio_warning(param, -1.0, pos));
                }
            }
        }
        let ratio = param.clamp(-1.0, 1.0);
        if op == ItemType::LimitRatio && param == 0.0 {
            return Ok(());
        }
        let group_count = series_to_result.iter().copied().max().map_or(0, |m| m + 1);
        let mut groups: Vec<KGroup> = (0..group_count).map(|_| KGroup::default()).collect();
        for (si, s) in input.iter().enumerate() {
            let f_at = s.floats.iter().find(|p| p.t == ts);
            let h_at = s.histograms.iter().find(|p| p.t == ts);
            let (f, is_hist) = match (f_at, h_at) {
                (_, Some(_)) => (0.0, true),
                (Some(p), None) => (p.f, false),
                (None, None) => continue,
            };
            let k = (param as i64).min(input.len() as i64);
            if matches!(op, ItemType::TopK | ItemType::BottomK | ItemType::LimitK) && k < 1 {
                return Ok(());
            }
            let elem = KElem { idx: si, f };
            let group = &mut groups[series_to_result[si]];
            if !group.seen {
                group.seen = true;
                group.heap.clear();
                match op {
                    ItemType::LimitRatio => {
                        if hash_ratio_keep(ratio, &s.metric) {
                            heap_push(&mut group.heap, elem, &k_less_by_value);
                        }
                    }
                    ItemType::LimitK => group.heap.push(elem),
                    ItemType::TopK | ItemType::BottomK => {
                        if is_hist {
                            group.seen = false;
                            let name = if op == ItemType::TopK {
                                "topk"
                            } else {
                                "bottomk"
                            };
                            warnings.add(annotations::histogram_ignored_in_aggregation_info(
                                name, agg_pos,
                            ));
                        } else if op == ItemType::TopK {
                            heap_push(&mut group.heap, elem, &k_less_by_value);
                        } else {
                            heap_push(&mut group.heap, elem, &k_less_by_reverse_value);
                        }
                    }
                    _ => {}
                }
                continue;
            }
            match op {
                ItemType::TopK => {
                    if is_hist {
                        warnings.add(annotations::histogram_ignored_in_aggregation_info(
                            "topk", agg_pos,
                        ));
                    } else if (group.heap.len() as i64) < k {
                        heap_push(&mut group.heap, elem, &k_less_by_value);
                    } else if group.heap[0].f < f || (group.heap[0].f.is_nan() && !f.is_nan()) {
                        group.heap[0] = elem;
                        if k > 1 {
                            heap_fix(&mut group.heap, 0, &k_less_by_value);
                        }
                    }
                }
                ItemType::BottomK => {
                    if is_hist {
                        warnings.add(annotations::histogram_ignored_in_aggregation_info(
                            "bottomk", agg_pos,
                        ));
                    } else if (group.heap.len() as i64) < k {
                        heap_push(&mut group.heap, elem, &k_less_by_reverse_value);
                    } else if group.heap[0].f > f || (group.heap[0].f.is_nan() && !f.is_nan()) {
                        group.heap[0] = elem;
                        if k > 1 {
                            heap_fix(&mut group.heap, 0, &k_less_by_reverse_value);
                        }
                    }
                }
                ItemType::LimitK => {
                    if (group.heap.len() as i64) < k {
                        heap_push(&mut group.heap, elem, &k_less_by_value);
                    }
                }
                ItemType::LimitRatio if hash_ratio_keep(ratio, &s.metric) => {
                    heap_push(&mut group.heap, elem, &k_less_by_value);
                }
                _ => {}
            }
        }
        let mut groups_selected: Vec<Vec<usize>> = Vec::new();
        for group in &mut groups {
            if !group.seen {
                continue;
            }
            match op {
                ItemType::TopK if group.heap.len() > 1 => {
                    mimir_common::gosort::sort_by(&mut group.heap, |a, b| k_less_by_value(b, a));
                }
                ItemType::BottomK if group.heap.len() > 1 => {
                    mimir_common::gosort::sort_by(&mut group.heap, |a, b| {
                        k_less_by_reverse_value(b, a)
                    });
                }
                _ => {}
            }
            groups_selected.push(group.heap.iter().map(|e| e.idx).collect());
        }
        for selected in groups_selected {
            for idx in selected {
                let out_idx = *k_series.entry(idx).or_insert_with(|| {
                    result.push(Series {
                        metric: input[idx].metric.clone(),
                        floats: Vec::new(),
                        histograms: Vec::new(),
                        drop_name: input[idx].drop_name,
                    });
                    result.len() - 1
                });
                if let Some(f) = input[idx].floats.iter().find(|f| f.t == ts) {
                    result[out_idx].floats.push(*f);
                }
                if let Some(h) = input[idx].histograms.iter().find(|h| h.t == ts) {
                    result[out_idx].histograms.push(h.clone());
                }
            }
        }
        Ok(())
    }

    fn eval_call(&mut self, c: &mut Call) -> Result<(Value, Annotations), EngineError> {
        let name = c.func.name.as_str();
        if name == "timestamp" || name == "start_timestamp" {
            if let Some(Expr::VectorSelector(vs)) = c.args.0.first() {
                return self.range_eval_timestamp_function(vs.as_ref(), c);
            }
        }
        if name == "label_replace" {
            return self.eval_label_replace(c);
        }
        if name == "label_join" {
            return self.eval_label_join(c);
        }
        if name == "info" {
            return self.eval_info(c);
        }
        let call = function_call(name).ok_or_else(|| {
            EngineError::InvalidQuery(format!(
                "unexpected nil implementation for function {name:?}"
            ))
        })?;
        let mut matrix_arg_index = None;
        let mut matrix_from_subquery = false;
        for (i, arg) in c.args.0.iter_mut().enumerate() {
            if matches!(arg, Expr::MatrixSelector(_)) {
                matrix_arg_index = Some(i);
                break;
            }
            if let Expr::Subquery(_) = arg {
                matrix_arg_index = Some(i);
                matrix_from_subquery = true;
                break;
            }
        }
        let mut warnings = Annotations::new();
        let mut subquery_samples = 0i64;
        if let Some(idx) = matrix_arg_index {
            if let Expr::Subquery(sq) = &mut c.args.0[idx] {
                let (ms, total, ws) = self.eval_subquery(sq)?;
                warnings.merge(&ws);
                c.args.0[idx] = Expr::MatrixSelector(Box::new(ms));
                subquery_samples = total;
            }
        }
        if matrix_arg_index.is_none() {
            let mut vectors: Vec<Vector> = Vec::with_capacity(c.args.0.len());
            for arg in &mut c.args.0 {
                let (v, ws) = self.eval(arg)?;
                warnings.merge(&ws);
                vectors.push(value_to_samples(v));
            }
            if matches!(
                name,
                "sort" | "sort_desc" | "sort_by_label" | "sort_by_label_desc"
            ) && self.start_timestamp != self.end_timestamp
            {
                warnings.add(annotations::sort_in_range_query_warning(c.pos_range));
            }
            let original_num_samples = self.current_samples;
            let mut temp_num_samples = self.current_samples;
            let mut out_matrix: Matrix = Vec::new();
            let mut index: HashMap<u64, (usize, i64)> = HashMap::new();
            let mut ts = self.start_timestamp;
            let mut step = 0usize;
            while ts <= self.end_timestamp {
                self.check_context()?;
                self.current_samples = temp_num_samples;
                let mut enh = EvalNodeHelper {
                    ts,
                    out: Vec::new(),
                    lookback_delta_ms: self.lookback_delta_ms,
                    enable_delayed_name_removal: self.enable_delayed_name_removal,
                    ..EvalNodeHelper::default()
                };
                let mut step_vecs: Vec<Vector> = Vec::with_capacity(vectors.len());
                for v in &vectors {
                    step_vecs.push(self.gather_accounted(v, ts)?);
                }
                let (result, annos) = call(&step_vecs, &[], &c.args, &mut enh);
                warnings.merge(&annos);
                self.account_result_samples(total_samples(&result), &mut temp_num_samples)?;
                if self.start_timestamp == self.end_timestamp {
                    if !self.enable_delayed_name_removal && vector_contains_same_label_set(&result)
                    {
                        return Err(EngineError::InvalidQuery(
                            "vector cannot contain metrics with the same labelset".to_string(),
                        ));
                    }
                    for s in &result {
                        let mut series = Series {
                            metric: s.metric.clone(),
                            floats: Vec::new(),
                            histograms: Vec::new(),
                            drop_name: s.drop_name,
                        };
                        if let Some(h) = &s.h {
                            series.histograms.push(HPoint {
                                t: ts,
                                h: h.clone(),
                            });
                        } else {
                            series.floats.push(FPoint { t: ts, f: s.f });
                        }
                        out_matrix.push(series);
                    }
                } else {
                    for s in result {
                        let hash = s.metric.hash();
                        let idx = if let Some((idx, last_ts)) = index.get_mut(&hash) {
                            if *last_ts == ts {
                                return Err(EngineError::InvalidQuery(
                                    "vector cannot contain metrics with the same labelset"
                                        .to_string(),
                                ));
                            }
                            *last_ts = ts;
                            *idx
                        } else {
                            let idx = out_matrix.len();
                            out_matrix.push(Series {
                                metric: s.metric.clone(),
                                floats: Vec::new(),
                                histograms: Vec::new(),
                                drop_name: s.drop_name,
                            });
                            index.insert(hash, (idx, ts));
                            idx
                        };
                        if let Some(h) = s.h {
                            out_matrix[idx].histograms.push(HPoint { t: ts, h });
                        } else {
                            out_matrix[idx].floats.push(FPoint { t: ts, f: s.f });
                        }
                    }
                }
                ts += self.interval.max(1);
                step += 1;
            }
            let _ = step;
            self.finish_range_eval(original_num_samples, &out_matrix);
            self.current_samples = self.current_samples.saturating_sub(subquery_samples);
            return Ok((Value::Matrix(out_matrix), warnings));
        }
        let idx = matrix_arg_index.unwrap_or(0);
        let (sel_range_ns, vs_anchored, vs_smoothed, vs_offset_ns, vs_timestamp, series_list) =
            match &c.args.0[idx] {
                Expr::MatrixSelector(ms) => match ms.vector_selector.as_ref() {
                    Expr::VectorSelector(vs) => (
                        ms.range_ns,
                        vs.anchored,
                        vs.smoothed,
                        vs.offset_ns,
                        vs.timestamp,
                        self.selector_storage(vs.as_ref()),
                    ),
                    _ => {
                        return Err(EngineError::InvalidQuery(
                            "matrix selector's child is not a vector selector".to_string(),
                        ))
                    }
                },
                _ => {
                    return Err(EngineError::InvalidQuery(
                        "expected matrix selector argument".to_string(),
                    ))
                }
            };
        if vs_anchored {
            let safe = matches!(name, "changes" | "delta" | "increase" | "rate" | "resets");
            if !safe {
                return Err(EngineError::InvalidQuery(format!(
                    "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with {name}"
                )));
            }
        }
        if vs_smoothed {
            let safe = matches!(name, "delta" | "increase" | "rate");
            if !safe {
                return Err(EngineError::InvalidQuery(format!(
                    "smoothed modifier can only be used with: delta, increase, rate - not with {name}"
                )));
            }
        }
        let mut eval_vals: Vec<Matrix> = Vec::with_capacity(c.args.0.len());
        for (i, arg) in c.args.0.iter_mut().enumerate() {
            if i != idx {
                let (v, ws) = self.eval(arg)?;
                warnings.merge(&ws);
                eval_vals.push(into_matrix(v)?);
            } else {
                eval_vals.push(Vec::new());
            }
        }
        let mut out_matrix: Matrix = Vec::new();
        let offset_ms = vs_offset_ns / 1_000_000;
        let buffer_extra = if vs_anchored {
            self.lookback_delta_ms
        } else if vs_smoothed {
            2 * self.lookback_delta_ms
        } else {
            0
        };
        let _ = buffer_extra;
        let mut start_timestamps = if self.use_start_timestamps
            && matches!(name, "rate" | "irate" | "increase" | "resets")
        {
            Some(super::storage::StartTimestamps::default())
        } else {
            None
        };
        let mut vector_vals: Vec<Vector> = vec![Vec::new(); c.args.0.len().saturating_sub(1)];
        let mut floats: Vec<FPoint> = Vec::new();
        let mut histograms: Vec<HPoint> = Vec::new();
        for s in &series_list {
            self.current_samples = self
                .current_samples
                .saturating_sub(floats.len() as i64 + total_histogram_size(&histograms));
            floats.clear();
            histograms.clear();
            if let Some(sts) = start_timestamps.as_mut() {
                sts.floats.clear();
                sts.histograms.clear();
            }
            let mut it = super::storage::ForwardChunkIterator::new(s.iterator());
            let input_drop_name = s.drop_name();
            let series_drop_name =
                (name != "last_over_time" && name != "first_over_time") || input_drop_name;
            let metric = if !self.enable_delayed_name_removal && series_drop_name {
                drop_metadata_labels(s.labels())
            } else {
                s.labels().clone()
            };
            let mut ss = Series {
                metric,
                floats: Vec::new(),
                histograms: Vec::new(),
                drop_name: series_drop_name,
            };
            let mut ts = self.start_timestamp;
            let mut step = 0usize;
            while ts <= self.end_timestamp {
                for (counter, j) in (0..c.args.0.len()).filter(|j| *j != idx).enumerate() {
                    let value = eval_vals[j]
                        .first()
                        .and_then(|series| series.floats.get(step))
                        .map(|p| p.f)
                        .unwrap_or(f64::NAN);
                    if vector_vals[counter].is_empty() {
                        vector_vals[counter].push(Sample::float(Labels::empty(), ts, value));
                    } else {
                        vector_vals[counter][0] = Sample::float(Labels::empty(), ts, value);
                    }
                }
                let refetch = ts == self.start_timestamp || vs_timestamp.is_none();
                let maxt = ts - offset_ms;
                if refetch {
                    let mut mint = maxt - sel_range_ns / 1_000_000;
                    let mut maxt_eff = maxt;
                    if vs_anchored {
                        mint -= self.lookback_delta_ms;
                    } else if vs_smoothed {
                        mint -= self.lookback_delta_ms;
                        maxt_eff += self.lookback_delta_ms;
                    }
                    let read = matrix_iter_slice(
                        self,
                        &mut it,
                        mint,
                        maxt_eff,
                        &mut floats,
                        &mut histograms,
                        start_timestamps.as_mut(),
                    )?;
                    floats = read.0;
                    histograms = read.1;
                }
                let full_window_count = floats.len() as i64 + total_histogram_size(&histograms);
                if !floats.is_empty() || !histograms.is_empty() {
                    let mut samples_read_count = 0i64;
                    if refetch && !matrix_from_subquery {
                        samples_read_count = if step == 0 {
                            full_window_count
                        } else {
                            count_samples_after(&floats, &histograms, maxt - self.interval)
                        };
                    }
                    if !matrix_from_subquery {
                        self.stats.add_samples_at_step(step, full_window_count);
                    }
                    if samples_read_count > 0 {
                        self.stats
                            .add_samples_read_at_step(step, samples_read_count);
                    }
                }
                if floats.is_empty() && histograms.is_empty() {
                    ts += self.interval.max(1);
                    step += 1;
                    continue;
                }
                let in_matrix = vec![Series {
                    metric: s.labels().clone(),
                    floats: floats.clone(),
                    histograms: histograms.clone(),
                    drop_name: ss.drop_name,
                }];
                let mut enh = EvalNodeHelper {
                    ts,
                    out: Vec::new(),
                    lookback_delta_ms: self.lookback_delta_ms,
                    enable_delayed_name_removal: self.enable_delayed_name_removal,
                    start_timestamps: start_timestamps.clone(),
                    ..EvalNodeHelper::default()
                };
                if matches!(name, "double_exponential_smoothing" | "holt_winters")
                    && vector_vals.len() >= 2
                    && !vector_vals[0].is_empty()
                    && !vector_vals[1].is_empty()
                {
                    let sf = vector_vals[0][0].f;
                    let tf = vector_vals[1][0].f;
                    if sf <= 0.0 || sf >= 1.0 {
                        return Err(EngineError::InvalidQuery(format!(
                            "invalid smoothing factor. Expected: 0 < sf < 1, got: {}",
                            go_fmt_f(sf)
                        )));
                    }
                    if tf <= 0.0 || tf >= 1.0 {
                        return Err(EngineError::InvalidQuery(format!(
                            "invalid trend factor. Expected: 0 < tf < 1, got: {}",
                            go_fmt_f(tf)
                        )));
                    }
                }
                let (out_vec, annos) = call(&vector_vals, &in_matrix, &c.args, &mut enh);
                warnings.merge(&annos);
                if let Some(sample) = out_vec.first() {
                    if let Some(h) = &sample.h {
                        ss.histograms.push(HPoint {
                            t: ts,
                            h: h.clone(),
                        });
                    } else {
                        ss.floats.push(FPoint { t: ts, f: sample.f });
                    }
                }
                ts += self.interval.max(1);
                step += 1;
            }
            let has_points = !ss.floats.is_empty() || !ss.histograms.is_empty();
            let has_floats = !ss.floats.is_empty();
            if has_points {
                self.current_samples +=
                    ss.floats.len() as i64 + total_histogram_size(&ss.histograms);
                if self.current_samples > self.max_samples as i64 {
                    return Err(EngineError::TooManySamples);
                }
                self.stats.update_peak(self.current_samples);
                out_matrix.push(ss);
            }
            if matches!(name, "rate" | "increase") {
                let metric_name = get_metric_name(s.labels());
                if !metric_name.is_empty() && has_floats {
                    if self.enable_type_and_unit_labels {
                        let type_label = s.labels().get("__type__");
                        if type_label != "counter" && type_label != "histogram" {
                            warnings.add(annotations::possible_non_counter_label_info(
                                &metric_name,
                                type_label,
                                c.args.0[0].position_range(),
                            ));
                        }
                    } else if !metric_name.ends_with("_total")
                        && !metric_name.ends_with("_sum")
                        && !metric_name.ends_with("_count")
                        && !metric_name.ends_with("_bucket")
                    {
                        warnings.add(annotations::possible_non_counter_info(
                            &metric_name,
                            c.args.0[0].position_range(),
                        ));
                    }
                }
            }
        }
        self.current_samples = self
            .current_samples
            .saturating_sub(floats.len() as i64 + total_histogram_size(&histograms));
        self.stats.update_peak(self.current_samples);
        if name == "absent_over_time" {
            let steps =
                ((self.end_timestamp - self.start_timestamp) / self.interval.max(1) + 1) as usize;
            let mut found = HashSet::new();
            for s in &out_matrix {
                for p in &s.floats {
                    found.insert(p.t);
                }
                for p in &s.histograms {
                    found.insert(p.t);
                }
                if found.len() == steps {
                    self.current_samples = self.current_samples.saturating_sub(subquery_samples);
                    return Ok((Value::Matrix(Vec::new()), warnings));
                }
            }
            let mut floats = Vec::new();
            let mut ts = self.start_timestamp;
            while ts <= self.end_timestamp {
                if !found.contains(&ts) {
                    floats.push(FPoint { t: ts, f: 1.0 });
                }
                ts += self.interval.max(1);
            }
            self.current_samples = self.current_samples.saturating_sub(subquery_samples);
            return Ok((
                Value::Matrix(vec![Series {
                    metric: create_labels_for_absent_function(&c.args.0[0]),
                    floats,
                    histograms: Vec::new(),
                    drop_name: true,
                }]),
                warnings,
            ));
        }
        if !self.enable_delayed_name_removal {
            out_matrix = merge_series_with_same_labelset(out_matrix)?;
        }
        self.current_samples = self.current_samples.saturating_sub(subquery_samples);
        Ok((Value::Matrix(out_matrix), warnings))
    }

    fn range_eval_timestamp_function(
        &mut self,
        vs: &VectorSelector,
        c: &Call,
    ) -> Result<(Value, Annotations), EngineError> {
        let series_list = self.selector_storage(vs);
        let mut iterators: Vec<super::storage::LookbackChunkIterator> = Vec::new();
        for s in &series_list {
            iterators.push(super::storage::LookbackChunkIterator::new(s.iterator()));
        }
        let is_start_ts = c.func.name == "start_timestamp";
        let emit_samples = !is_start_ts || self.use_start_timestamps;
        let need_st = is_start_ts && self.use_start_timestamps;
        let original_num_samples = self.current_samples;
        let mut temp_num_samples = self.current_samples;
        let mut out_matrix: Matrix = Vec::new();
        let mut warnings = Annotations::new();
        let mut ts = self.start_timestamp;
        let mut step = 0usize;
        while ts <= self.end_timestamp {
            self.current_samples = temp_num_samples;
            let mut vector = Vec::new();
            let mut sts = Vec::new();
            let offset_ns = if let Some(at) = vs.timestamp {
                (ts - at) * 1_000_000
            } else {
                vs.offset_ns
            };
            for (i, s) in series_list.iter().enumerate() {
                let (st, orig_t, _f, _h, ok) = vector_selector_single(
                    &mut iterators[i],
                    offset_ns / 1_000_000,
                    ts,
                    self.lookback_delta_ms,
                )?;
                if ok {
                    self.stats.add_samples_at_step(step, 1);
                    self.stats.add_samples_read_at_step(step, 1);
                    self.current_samples += 1;
                    if self.current_samples > self.max_samples as i64 {
                        return Err(EngineError::TooManySamples);
                    }
                    if !emit_samples {
                        continue;
                    }
                    vector.push(Sample {
                        metric: s.labels().clone(),
                        t: orig_t,
                        f: 0.0,
                        h: None,
                        drop_name: true,
                    });
                    if need_st {
                        sts.push(st);
                    }
                }
            }
            let mut enh = EvalNodeHelper {
                ts,
                out: Vec::new(),
                lookback_delta_ms: self.lookback_delta_ms,
                enable_delayed_name_removal: self.enable_delayed_name_removal,
                start_timestamps: if need_st {
                    Some(super::storage::StartTimestamps {
                        floats: sts,
                        histograms: Vec::new(),
                    })
                } else {
                    None
                },
                ..EvalNodeHelper::default()
            };
            let call = function_call(&c.func.name).ok_or_else(|| {
                EngineError::InvalidQuery(format!("unknown function {}", c.func.name))
            })?;
            let (result, annos) = call(&[vector], &[], &c.args, &mut enh);
            warnings.merge(&annos);
            self.account_result_samples(total_samples(&result), &mut temp_num_samples)?;
            for s in result {
                let mut found = false;
                for series in &mut out_matrix {
                    if series.metric == s.metric {
                        if let Some(h) = s.h.clone() {
                            series.histograms.push(HPoint { t: ts, h });
                        } else {
                            series.floats.push(FPoint { t: ts, f: s.f });
                        }
                        found = true;
                        break;
                    }
                }
                if !found {
                    let mut series = Series::new(s.metric.clone());
                    series.drop_name = s.drop_name;
                    if let Some(h) = s.h {
                        series.histograms.push(HPoint { t: ts, h });
                    } else {
                        series.floats.push(FPoint { t: ts, f: s.f });
                    }
                    out_matrix.push(series);
                }
            }
            ts += self.interval.max(1);
            step += 1;
        }
        self.finish_range_eval(original_num_samples, &out_matrix);
        Ok((Value::Matrix(out_matrix), warnings))
    }

    fn eval_label_replace(&mut self, c: &mut Call) -> Result<(Value, Annotations), EngineError> {
        let dst = string_from_arg(&c.args.0[1]);
        let repl = string_from_arg(&c.args.0[2]);
        let src = string_from_arg(&c.args.0[3]);
        let regex_str = string_from_arg(&c.args.0[4]);
        let translated =
            mimir_tsdb::go_regexp_syntax::translate_to_rust(&regex_str).map_err(|_| {
                EngineError::InvalidQuery(format!(
                    "invalid regular expression in label_replace(): {regex_str}"
                ))
            })?;
        let regex =
            regex::Regex::new(&format!(r"\A(?s:{})\z", translated.pattern)).map_err(|_| {
                EngineError::InvalidQuery(format!(
                    "invalid regular expression in label_replace(): {regex_str}"
                ))
            })?;
        let raw_dst = match &c.args.0[1] {
            crate::ast::Expr::StringLiteral(s) => s.raw.clone(),
            _ => dst.as_bytes().to_vec(),
        };
        if !valid_label_name_bytes(&raw_dst) {
            return Err(EngineError::InvalidQuery(format!(
                "invalid destination label name in label_replace(): {dst}"
            )));
        }
        let (value, warnings) = self.eval(&mut c.args.0[0])?;
        let mut matrix = into_matrix(value)?;
        for series in &mut matrix {
            let src_val = series.metric.get(&src).to_string();
            if let Some(captures) = regex.captures(&src_val) {
                let mut result = String::new();
                captures.expand(&repl, &mut result);
                let mut builder = LabelsBuilder::new(series.metric.clone());
                builder.set(&dst, &result);
                series.metric = builder.labels();
                if dst == METRIC_NAME {
                    series.drop_name = false;
                }
            }
        }
        Ok((
            Value::Matrix(merge_series_with_same_labelset(matrix)?),
            warnings,
        ))
    }

    fn eval_label_join(&mut self, c: &mut Call) -> Result<(Value, Annotations), EngineError> {
        let dst = string_from_arg(&c.args.0[1]);
        let sep = string_from_arg(&c.args.0[2]);
        let mut src_labels = Vec::new();
        for arg in &c.args.0[3..] {
            let src = string_from_arg(arg);
            let raw_src = match arg {
                crate::ast::Expr::StringLiteral(s) => s.raw.as_slice(),
                _ => src.as_bytes(),
            };
            if !valid_label_name_bytes(raw_src) {
                return Err(EngineError::InvalidQuery(format!(
                    "invalid source label name in label_join(): {src}"
                )));
            }
            src_labels.push(src);
        }
        let raw_dst = match &c.args.0[1] {
            crate::ast::Expr::StringLiteral(s) => s.raw.as_slice(),
            _ => dst.as_bytes(),
        };
        if !valid_label_name_bytes(raw_dst) {
            return Err(EngineError::InvalidQuery(format!(
                "invalid destination label name in label_join(): {dst}"
            )));
        }
        let (value, warnings) = self.eval(&mut c.args.0[0])?;
        let mut matrix = into_matrix(value)?;
        for series in &mut matrix {
            let values: Vec<String> = src_labels
                .iter()
                .map(|s| series.metric.get(s).to_string())
                .collect();
            let mut builder = LabelsBuilder::new(series.metric.clone());
            builder.set(&dst, &values.join(&sep));
            series.metric = builder.labels();
            if dst == METRIC_NAME {
                series.drop_name = false;
            }
        }
        Ok((
            Value::Matrix(merge_series_with_same_labelset(matrix)?),
            warnings,
        ))
    }

    fn eval_info(&mut self, c: &mut Call) -> Result<(Value, Annotations), EngineError> {
        let (at_timestamp, offset_ms) = info_select_reference(&c.args.0[0]);
        let (value, warnings) = self.eval(&mut c.args.0[0])?;
        let matrix = into_matrix(value)?;
        if matrix.is_empty() {
            return Ok((Value::Matrix(matrix), warnings));
        }
        let data_labels_filter: Vec<LabelMatcher> = match c.args.0.get(1) {
            Some(Expr::VectorSelector(vs)) => vs.label_matchers.clone(),
            Some(Expr::Paren(p)) => match p.expr.as_ref() {
                Expr::VectorSelector(vs) => vs.label_matchers.clone(),
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        let mut name_matchers = Vec::new();
        let mut data_matchers = Vec::new();
        for matcher in &data_labels_filter {
            if matcher.name == METRIC_NAME {
                name_matchers.push(matcher.clone());
            } else {
                data_matchers.push(matcher.clone());
            }
        }
        let effective_name_matchers = info_effective_name_matchers(&name_matchers)?;

        let mut ignore = HashSet::new();
        for series in &matrix {
            let name = get_metric_name(&series.metric);
            if effective_name_matchers.iter().all(|m| m.matches(&name)) {
                ignore.insert(series.metric.hash());
            }
        }

        let mut fetched: Vec<Series> = Vec::new();
        if !ignore.is_empty() || !matrix.is_empty() {
            for identifying in info_identifying_matchers(&matrix, &ignore)? {
                let mut matchers = identifying;
                matchers.extend(data_matchers.iter().cloned());
                matchers.extend(effective_name_matchers.iter().cloned());
                let mut set = self
                    .querier
                    .as_ref()
                    .ok_or_else(|| EngineError::Storage("no querier".to_string()))?
                    .select_with_hints(
                        false,
                        &super::storage::SelectHints {
                            start: info_select_hints_start(
                                self.start_timestamp,
                                self.lookback_delta_ms,
                                at_timestamp,
                                offset_ms,
                            ),
                            end: info_select_hints_end(
                                self.end_timestamp,
                                self.lookback_delta_ms,
                                at_timestamp,
                                offset_ms,
                            ),
                            step: self.interval,
                            func: "info".to_string(),
                            ..Default::default()
                        },
                        &matchers,
                    );
                if let Some(err) = set.err() {
                    if let Ok(mut slot) = self.last_error_source.lock() {
                        *slot = set.err_source();
                    }
                    return Err(EngineError::Storage(err));
                }
                while let Some(series) = set.next_arc() {
                    let labels = series.labels().clone();
                    let samples = read_all_samples(series.iterator()).map_err(|(err, src)| {
                        if let Ok(mut slot) = self.last_error_source.lock() {
                            *slot = src;
                        }
                        err
                    })?;
                    if samples.is_empty() {
                        continue;
                    }
                    let mut floats = Vec::new();
                    let mut histograms = Vec::new();
                    for sample in samples {
                        match sample.kind() {
                            super::storage::SampleValueKind::Float => {
                                floats.push(FPoint {
                                    t: sample.t,
                                    f: sample.f,
                                });
                            }
                            _ => {
                                return Err(EngineError::InvalidQuery(format!(
                                    "info sample should be float: {labels}"
                                )));
                            }
                        }
                    }
                    let _ = &mut histograms;
                    fetched.push(Series {
                        metric: labels,
                        floats,
                        histograms,
                        drop_name: false,
                    });
                }
                if let Some(err) = set.err() {
                    if let Ok(mut slot) = self.last_error_source.lock() {
                        *slot = set.err_source();
                    }
                    return Err(EngineError::Storage(err));
                }
            }
        }

        let mut info_by_step: Vec<Vec<Sample>> = Vec::new();
        let mut ts = self.start_timestamp;
        while ts <= self.end_timestamp {
            let lookup_ts = at_timestamp.unwrap_or(ts) - offset_ms;
            let mut vector = Vec::new();
            for series in &fetched {
                let mut found: Option<&FPoint> = None;
                for point in &series.floats {
                    if point.t > lookup_ts {
                        break;
                    }
                    found = Some(point);
                }
                if let Some(point) = found {
                    if is_stale_nan(point.f) {
                        continue;
                    }
                    if point.t > lookup_ts - self.lookback_delta_ms {
                        vector.push(Sample {
                            metric: series.metric.clone(),
                            t: point.t,
                            f: point.t as f64,
                            h: None,
                            drop_name: false,
                        });
                    }
                }
            }
            info_by_step.push(vector);
            ts += self.interval.max(1);
        }

        let mut base_by_step = Vec::new();
        let mut ts = self.start_timestamp;
        while ts <= self.end_timestamp {
            let mut vector = Vec::new();
            for series in &matrix {
                for point in &series.floats {
                    if point.t == ts {
                        vector.push(Sample {
                            metric: series.metric.clone(),
                            t: ts,
                            f: point.f,
                            h: None,
                            drop_name: series.drop_name,
                        });
                    }
                }
                for point in &series.histograms {
                    if point.t == ts {
                        vector.push(Sample::histogram(
                            series.metric.clone(),
                            ts,
                            point.h.clone(),
                        ));
                        if let Some(last) = vector.last_mut() {
                            last.drop_name = series.drop_name;
                        }
                    }
                }
            }
            base_by_step.push(vector);
            ts += self.interval.max(1);
        }

        let mut out_matrix: Matrix = Vec::new();
        for (step, base_vector) in base_by_step.iter().enumerate() {
            let info_vector = &info_by_step[step];
            let mut info_sigs: HashMap<Vec<u8>, Sample> = HashMap::new();
            for sample in info_vector {
                let name = get_metric_name(&sample.metric);
                let sig = info_ident_signature(&sample.metric, &name);
                match info_sigs.get(&sig) {
                    Some(existing) if (existing.f as i64) > (sample.f as i64) => {}
                    Some(existing) if (existing.f as i64) < (sample.f as i64) => {
                        info_sigs.insert(sig, sample.clone());
                    }
                    Some(_) => {
                        return Err(EngineError::InvalidQuery(format!(
                            "found duplicate series for info metric: existing {} @ {}, new {} @ {}",
                            sample.metric, sample.f, sample.metric, sample.f
                        )));
                    }
                    None => {
                        info_sigs.insert(sig, sample.clone());
                    }
                }
            }
            for base in base_vector {
                if ignore.contains(&base.metric.hash()) {
                    out_matrix.push(Series {
                        metric: base.metric.clone(),
                        floats: if base.h.is_none() {
                            vec![FPoint {
                                t: base.t,
                                f: base.f,
                            }]
                        } else {
                            Vec::new()
                        },
                        histograms: base
                            .h
                            .clone()
                            .map(|h| vec![HPoint { t: base.t, h }])
                            .unwrap_or_default(),
                        drop_name: base.drop_name,
                    });
                    continue;
                }
                let mut builder = LabelsBuilder::new(base.metric.clone());
                let mut matched = false;
                let mut extra_labels: Vec<(String, String)> = Vec::new();
                let mut seen_names = HashSet::new();
                for info in info_vector.iter() {
                    let info_name = get_metric_name(&info.metric);
                    if !seen_names.insert(info_name.clone()) {
                        continue;
                    }
                    let sig = info_ident_signature(&base.metric, &info_name);
                    let Some(info) = info_sigs.get(&sig) else {
                        continue;
                    };
                    matched = true;
                    for (name, value) in info.metric.iter() {
                        if name == METRIC_NAME
                            || name == "instance"
                            || name == "job"
                            || name == "__type__"
                            || name == "__unit__"
                        {
                            continue;
                        }
                        if !data_matchers.is_empty()
                            && !data_matchers.iter().any(|m| m.name == name)
                        {
                            continue;
                        }
                        if let Some(base_value) = base.metric.iter().find(|(n, _)| *n == name) {
                            if name == "data" {
                                continue;
                            }
                            if !base_value.1.is_empty() && base_value.1 != value {
                                return Err(EngineError::InvalidQuery(format!(
                                    "conflicting label: {name}"
                                )));
                            }
                            continue;
                        }
                        if let Some(existing) = extra_labels.iter().find(|(n, _)| n == name) {
                            if existing.1 != value {
                                return Err(EngineError::InvalidQuery(format!(
                                    "conflicting label: {name}"
                                )));
                            }
                            continue;
                        }
                        extra_labels.push((name.to_string(), value.to_string()));
                    }
                }
                for (name, value) in &extra_labels {
                    builder.set(name, value);
                }
                if !matched {
                    let all_match_empty = data_matchers.iter().all(|m| m.matches(""));
                    if !all_match_empty {
                        continue;
                    }
                }
                let metric = builder.labels();
                let mut out = Series::new(metric);
                out.drop_name = base.drop_name;
                if let Some(h) = &base.h {
                    out.histograms.push(HPoint {
                        t: base.t,
                        h: h.clone(),
                    });
                } else {
                    out.floats.push(FPoint {
                        t: base.t,
                        f: base.f,
                    });
                }
                out_matrix.push(out);
            }
        }
        if !self.enable_delayed_name_removal {
            out_matrix = merge_series_with_same_labelset(out_matrix)?;
        }
        Ok((Value::Matrix(out_matrix), warnings))
    }

    fn eval_series(
        &mut self,
        vs: &mut VectorSelector,
        at_timestamp: Option<i64>,
    ) -> Result<Matrix, EngineError> {
        let series_list = self.selector_storage(vs);
        let mut mat = Vec::new();
        let offset_ms = vs.offset_ns / 1_000_000;
        for s in &series_list {
            let mut lookback_it = super::storage::LookbackChunkIterator::new(s.iterator());
            let mut ss = Series::new(s.labels().clone());
            let mut ts = self.start_timestamp;
            let mut step = 0usize;
            while ts <= self.end_timestamp {
                self.check_context()?;
                let lookup = at_timestamp.unwrap_or(ts);
                let (_st, orig_t, f, h, ok) = vector_selector_single(
                    &mut lookback_it,
                    offset_ms,
                    lookup,
                    self.lookback_delta_ms,
                )?;
                if ok {
                    if let Some(h) = h {
                        let point = HPoint { t: ts, h };
                        let size = point.size() as i64;
                        self.stats.add_samples_at_step(step, size);
                        self.stats.add_samples_read_at_step(step, size);
                        self.consume_samples(size)?;
                        ss.histograms.push(point);
                    } else {
                        let value = if false { orig_t as f64 } else { f };
                        self.stats.add_samples_at_step(step, 1);
                        self.stats.add_samples_read_at_step(step, 1);
                        self.consume_samples(1)?;
                        ss.floats.push(FPoint { t: ts, f: value });
                    }
                }
                ts += self.interval.max(1);
                step += 1;
            }
            if !ss.floats.is_empty() || !ss.histograms.is_empty() {
                mat.push(ss);
            }
        }
        Ok(mat)
    }

    fn matrix_selector(
        &mut self,
        node: &mut MatrixSelector,
        _annos: &mut Annotations,
    ) -> Result<Matrix, EngineError> {
        let vs = match node.vector_selector.as_mut() {
            Expr::VectorSelector(v) => v,
            _ => {
                return Err(EngineError::InvalidQuery(
                    "matrix selector child is not a vector selector".to_string(),
                ))
            }
        };
        let series_list = self.selector_storage(vs.as_ref());
        let offset = vs.offset_ns / 1_000_000;
        let maxt = self.start_timestamp - offset;
        let mint = maxt - node.range_ns / 1_000_000;
        let mut matrix_mint = mint;
        let mut matrix_maxt = maxt;
        let mut mint_eff = mint;
        let mut maxt_eff = maxt;
        let mut retrieve_start_timestamps = false;
        if vs.anchored {
            mint_eff -= self.lookback_delta_ms;
            retrieve_start_timestamps = true;
        } else if vs.smoothed {
            mint_eff -= self.lookback_delta_ms;
            maxt_eff += self.lookback_delta_ms;
            retrieve_start_timestamps = true;
        }
        let _ = &mut matrix_mint;
        let _ = &mut matrix_maxt;
        let _ = retrieve_start_timestamps;
        let mut matrix = Vec::new();
        for s in &series_list {
            let mut it = s.iterator();
            let mut floats = Vec::new();
            let mut histograms = Vec::new();
            let mut sts = if retrieve_start_timestamps {
                Some(super::storage::StartTimestamps::default())
            } else {
                None
            };
            let (f, h, _st) = matrix_iter_slice(
                self,
                &mut *it,
                mint_eff,
                maxt_eff,
                &mut floats,
                &mut histograms,
                sts.as_mut(),
            )?;
            let mut ss = Series {
                metric: s.labels().clone(),
                floats: f,
                histograms: h,
                drop_name: false,
            };
            if vs.anchored {
                if !ss.histograms.is_empty() {
                    return Err(EngineError::InvalidQuery(
                        "anchored modifier is not supported with histograms".to_string(),
                    ));
                }
                ss.floats = extend_floats(
                    &ss.floats,
                    sts.as_ref().map(|s| s.floats.as_slice()).unwrap_or(&[]),
                    matrix_mint,
                    matrix_maxt,
                    mint_eff,
                    false,
                );
            } else if vs.smoothed {
                if !ss.histograms.is_empty() {
                    return Err(EngineError::InvalidQuery(
                        "smoothed modifier is not supported with histograms".to_string(),
                    ));
                }
                ss.floats = extend_floats(
                    &ss.floats,
                    sts.as_ref().map(|s| s.floats.as_slice()).unwrap_or(&[]),
                    matrix_mint,
                    matrix_maxt,
                    mint_eff,
                    true,
                );
            }
            let total_size = ss.floats.len() as i64 + total_histogram_size(&ss.histograms);
            let step = self.stats.step_index(self.start_timestamp);
            self.stats.add_samples_at_step(step, total_size);
            self.stats.add_samples_read_at_step(step, total_size);
            if !ss.floats.is_empty() || !ss.histograms.is_empty() {
                matrix.push(ss);
            }
        }
        Ok(matrix)
    }

    fn smooth_series(
        &mut self,
        vs: &mut VectorSelector,
    ) -> Result<(Value, Annotations), EngineError> {
        let series_list = self.selector_storage(vs);
        let mut annos = Annotations::new();
        let offset_ms = vs.offset_ns / 1_000_000;
        let mut matrix = Vec::new();
        for s in &series_list {
            let mut it = s.iterator();
            let mut ss = Series::new(s.labels().clone());
            let mut ts = self.start_timestamp;
            while ts <= self.end_timestamp {
                let data_ts = ts - offset_ms;
                let mint = data_ts - self.lookback_delta_ms;
                let maxt = data_ts + self.lookback_delta_ms;
                let mut floats = Vec::new();
                let mut histograms = Vec::new();
                let (f, h, _) = matrix_iter_slice(
                    self,
                    &mut *it,
                    mint,
                    maxt,
                    &mut floats,
                    &mut histograms,
                    None,
                )?;
                if !f.is_empty() && !h.is_empty() {
                    annos.add(annotations::mixed_floats_histograms_warning(
                        &get_metric_name(s.labels()),
                        vs.pos_range,
                    ));
                    ts += self.interval.max(1);
                    continue;
                }
                if !h.is_empty() {
                    let i = h.partition_point(|p| p.t < data_ts);
                    if i < h.len() && h[i].t == data_ts {
                        ss.histograms.push(HPoint {
                            t: ts,
                            h: h[i].h.copy(),
                        });
                    } else if i > 0 && i < h.len() {
                        let prev = &h[i - 1];
                        let next = &h[i];
                        if prev.h.uses_custom_buckets() != next.h.uses_custom_buckets() {
                            annos.add(annotations::mixed_exponential_custom_histograms_warning(
                                &get_metric_name(s.labels()),
                                vs.pos_range,
                            ));
                            ts += self.interval.max(1);
                            continue;
                        }
                        let is_counter = prev.h.counter_reset_hint != CounterResetHint::GaugeType
                            || next.h.counter_reset_hint != CounterResetHint::GaugeType;
                        match interpolate_histograms_engine(
                            &prev.h, prev.t, &next.h, next.t, data_ts, is_counter, &mut annos,
                        ) {
                            Ok(h) => ss.histograms.push(HPoint { t: ts, h }),
                            Err(e) if e.contains("mix of exponential and custom") => {}
                            Err(e) => std::panic::panic_any(EngineError::InvalidQuery(e)),
                        }
                    } else if i > 0 {
                        let mut hist = h[i - 1].h.copy();
                        hist.counter_reset_hint = CounterResetHint::UnknownCounterReset;
                        ss.histograms.push(HPoint { t: ts, h: hist });
                    }
                } else if !f.is_empty() {
                    let i = f.partition_point(|p| p.t < data_ts);
                    if i < f.len() && f[i].t == data_ts {
                        ss.floats.push(FPoint { t: ts, f: f[i].f });
                    } else if i > 0 && i < f.len() {
                        ss.floats.push(FPoint {
                            t: ts,
                            f: interpolate_float(f[i - 1], f[i], data_ts),
                        });
                    } else if i > 0 {
                        ss.floats.push(FPoint {
                            t: ts,
                            f: f[i - 1].f,
                        });
                    }
                }
                ts += self.interval.max(1);
            }
            if !ss.floats.is_empty() || !ss.histograms.is_empty() {
                matrix.push(ss);
            }
        }
        Ok((Value::Matrix(matrix), annos))
    }

    fn eval_subquery(
        &mut self,
        subq: &mut SubqueryExpr,
    ) -> Result<(MatrixSelector, i64, Annotations), EngineError> {
        let (value, child_stats, warnings) = self.run_subquery(subq)?;
        self.stats.update_peak(child_stats.peak_samples);
        self.stats.total_series += child_stats.total_series;
        let consumer = SubqueryConsumer {
            start: self.start_timestamp,
            interval: self.interval,
            num_steps: self.num_steps(),
            offset: subq.original_offset_ns / 1_000_000,
            range: subq.range_ns / 1_000_000,
            at_timestamp: subq.timestamp,
        };
        self.stats
            .merge_total_samples_from_subquery(&child_stats, &consumer);
        self.stats
            .merge_samples_read_from_subquery(&child_stats, &consumer);
        let mut mat = match value {
            Value::Matrix(m) => m,
            _ => {
                return Err(EngineError::InvalidQuery(
                    "subquery did not produce a matrix".to_string(),
                ))
            }
        };
        let total_samples = matrix_total_samples(&mat);
        let mut vs = VectorSelector {
            unquoted_utf8_names: false,
            name: String::new(),
            original_offset_ns: subq.original_offset_ns,
            original_offset_expr: subq.original_offset_expr.clone(),
            offset_ns: subq.offset_ns,
            timestamp: subq.timestamp,
            skip_histogram_buckets: false,
            start_or_end: subq.start_or_end,
            label_matchers: Vec::new(),
            bypass_empty_matcher_check: false,
            anchored: false,
            smoothed: false,
            pos_range: PositionRange::default(),
        };
        if subq.timestamp.is_some() {
            vs.offset_ns = subq.original_offset_ns
                + (self.start_timestamp - subq.timestamp.unwrap_or(self.start_timestamp))
                    * 1_000_000;
        }
        let mut series: Vec<Box<dyn StorageSeriesTrait>> = Vec::new();
        for s in mat.drain(..) {
            let mut samples = Vec::new();
            for f in &s.floats {
                samples.push(StorageSample {
                    t: f.t,
                    st: 0,
                    f: f.f,
                    h: None,
                    fh: None,
                });
            }
            for h in &s.histograms {
                let mut hist = h.h.clone();
                if matches!(
                    hist.counter_reset_hint,
                    CounterResetHint::CounterReset | CounterResetHint::NotCounterReset
                ) {
                    hist.counter_reset_hint = CounterResetHint::UnknownCounterReset;
                }
                samples.push(StorageSample {
                    t: h.t,
                    st: 0,
                    f: 0.0,
                    h: None,
                    fh: Some(hist),
                });
            }
            samples.sort_by_key(|s| s.t);
            series.push(Box::new(
                StorageSeries::new(s.metric.clone(), samples).with_drop_name(s.drop_name),
            ));
        }
        let vs = Box::new(vs);
        self.populate_selector_storage(vs.as_ref(), series);
        let ms = MatrixSelector {
            vector_selector: Box::new(Expr::VectorSelector(vs)),
            range_ns: subq.range_ns,
            range_expr: subq.range_expr.clone(),
            end_pos: subq.end_pos,
        };
        Ok((ms, total_samples, warnings))
    }

    fn run_subquery(
        &mut self,
        e: &mut SubqueryExpr,
    ) -> Result<(Value, QueryStats, Annotations), EngineError> {
        let offset_ms = e.offset_ns / 1_000_000;
        let range_ms = e.range_ns / 1_000_000;
        let interval = if e.step_ns != 0 {
            e.step_ns / 1_000_000
        } else {
            (self.no_step_subquery_interval_fn)(range_ms)
        };
        let (mut subq_start, subq_end) = if e.timestamp.is_some() {
            (self.start_timestamp, self.start_timestamp)
        } else if self.interval > 0 {
            (
                self.start_timestamp,
                self.start_timestamp
                    + ((self.end_timestamp - self.start_timestamp) / self.interval) * self.interval,
            )
        } else {
            (self.start_timestamp, self.end_timestamp)
        };
        let mut subq_start_aligned = interval * ((subq_start - offset_ms - range_ms) / interval);
        if subq_start_aligned <= subq_start - offset_ms - range_ms {
            subq_start_aligned += interval;
        }
        subq_start = subq_start_aligned;
        let subq_end = subq_end - offset_ms;
        let mut child = Evaluator {
            start_timestamp: subq_start,
            end_timestamp: subq_end,
            interval,
            max_samples: self.max_samples,
            max_series: self.max_series,
            max_samples_read: self.max_samples_read,
            current_samples: self.current_samples,
            current_series: self.current_series,
            lookback_delta_ms: self.lookback_delta_ms,
            no_step_subquery_interval_fn: self.no_step_subquery_interval_fn.clone(),
            enable_delayed_name_removal: self.enable_delayed_name_removal,
            enable_type_and_unit_labels: self.enable_type_and_unit_labels,
            use_start_timestamps: self.use_start_timestamps,
            querier: self.querier.take(),
            selector_store: std::mem::take(&mut self.selector_store),
            cancel: self.cancel.clone(),
            deadline: self.deadline,
            stats: QueryStats::new_child_with_step_tracking(subq_start, subq_end, interval),
            last_error_source: Arc::clone(&self.last_error_source),
        };
        if subq_start != self.start_timestamp {
            set_offset_for_at_modifier(subq_start, e.expr.as_mut());
        }
        let eval_res = child.eval(&mut e.expr);
        self.querier = child.querier.take();
        self.selector_store = child.selector_store;
        let (value, annos) = eval_res?;
        self.current_samples = child.current_samples;
        self.stats.peak_samples = self.stats.peak_samples.max(child.stats.peak_samples);
        self.stats.total_series += child.stats.total_series;
        Ok((value, child.stats, annos))
    }

    fn cleanup_metric_labels(&self, value: Value) -> Result<Value, EngineError> {
        match value {
            Value::Matrix(mut mat) => {
                for s in &mut mat {
                    if s.drop_name {
                        s.metric = drop_metadata_labels(&s.metric);
                    }
                }
                let mut merged: Matrix = Vec::with_capacity(mat.len());
                let mut index: HashMap<u64, usize> = HashMap::new();
                for mut s in mat.drain(..) {
                    let h = s.metric.hash();
                    if let Some(&i) = index.get(&h) {
                        let existing = &mut merged[i];
                        if existing
                            .floats
                            .iter()
                            .any(|p| s.floats.iter().any(|q| q.t == p.t))
                            || existing
                                .histograms
                                .iter()
                                .any(|p| s.histograms.iter().any(|q| q.t == p.t))
                            || existing
                                .floats
                                .iter()
                                .any(|p| s.histograms.iter().any(|q| q.t == p.t))
                        {
                            return Err(EngineError::InvalidQuery(
                                "vector cannot contain metrics with the same labelset".to_string(),
                            ));
                        }
                        existing.floats.append(&mut s.floats);
                        existing.histograms.append(&mut s.histograms);
                        existing.floats.sort_by_key(|p| p.t);
                        existing.histograms.sort_by_key(|p| p.t);
                    } else {
                        index.insert(h, merged.len());
                        merged.push(s);
                    }
                }
                Ok(Value::Matrix(merged))
            }
            Value::Vector(mut vec) => {
                for s in &mut vec {
                    if s.drop_name {
                        s.metric = drop_metadata_labels(&s.metric);
                    }
                }
                if vector_contains_same_label_set(&vec) {
                    return Err(EngineError::InvalidQuery(
                        "vector cannot contain metrics with the same labelset".to_string(),
                    ));
                }
                Ok(Value::Vector(vec))
            }
            other => Ok(other),
        }
    }
}

fn into_matrix(value: Value) -> Result<Matrix, EngineError> {
    match value {
        Value::Matrix(m) => Ok(m),
        _ => Err(EngineError::InvalidQuery("expected matrix".to_string())),
    }
}

fn first_scalar(value: &mut Value) -> Result<Vec<f64>, EngineError> {
    match value {
        Value::Matrix(m) => Ok(m
            .first()
            .map(|s| s.floats.iter().map(|f| f.f).collect())
            .unwrap_or_default()),
        Value::Scalar(s) => Ok(vec![s.v]),
        _ => Err(EngineError::InvalidQuery("expected scalar".to_string())),
    }
}

fn scalar_vector(value: &Value) -> Result<Vec<f64>, EngineError> {
    match value {
        Value::Matrix(m) => Ok(m
            .first()
            .map(|s| s.floats.iter().map(|f| f.f).collect())
            .unwrap_or_default()),
        Value::Scalar(s) => Ok(vec![s.v]),
        _ => Err(EngineError::InvalidQuery("expected scalar".to_string())),
    }
}

#[allow(dead_code)]
fn scalar_value_for_warn(value: &Value) -> Result<f64, EngineError> {
    match value {
        Value::Matrix(m) => Ok(m
            .first()
            .and_then(|s| s.floats.first())
            .map(|f| f.f)
            .unwrap_or(f64::NAN)),
        Value::Scalar(s) => Ok(s.v),
        _ => Ok(f64::NAN),
    }
}

fn value_to_samples(value: Value) -> Vector {
    match value {
        Value::Vector(v) => v,
        Value::Matrix(m) => {
            let mut out = Vec::new();
            for s in m {
                for f in s.floats {
                    out.push(Sample {
                        metric: s.metric.clone(),
                        t: f.t,
                        f: f.f,
                        h: None,
                        drop_name: s.drop_name,
                    });
                }
                for h in s.histograms {
                    out.push(Sample {
                        metric: s.metric.clone(),
                        t: h.t,
                        f: 0.0,
                        h: Some(h.h),
                        drop_name: s.drop_name,
                    });
                }
            }
            out
        }
        Value::Scalar(s) => vec![Sample::float(Labels::empty(), s.t, s.v)],
        Value::String(_) => Vec::new(),
    }
}

#[allow(dead_code)]
fn value_to_vector(value: Value) -> Matrix {
    match value {
        Value::Matrix(m) => m,
        Value::Vector(v) => v
            .into_iter()
            .map(|s| Series {
                metric: s.metric,
                floats: if s.h.is_none() {
                    vec![FPoint { t: s.t, f: s.f }]
                } else {
                    Vec::new()
                },
                histograms: s.h.map(|h| vec![HPoint { t: s.t, h }]).unwrap_or_default(),
                drop_name: s.drop_name,
            })
            .collect(),
        Value::Scalar(s) => vec![Series {
            metric: Labels::empty(),
            floats: vec![FPoint { t: s.t, f: s.v }],
            histograms: Vec::new(),
            drop_name: false,
        }],
        Value::String(_) => Vec::new(),
    }
}

fn gather_vector(matrix: &[Series], ts: i64, helpers: &[usize]) -> (Vector, Vec<usize>) {
    let mut out = Vec::new();
    let mut out_helpers = Vec::new();
    for (i, s) in matrix.iter().enumerate() {
        if let Some(f) = s.floats.iter().find(|f| f.t == ts) {
            out.push(Sample {
                metric: s.metric.clone(),
                t: ts,
                f: f.f,
                h: None,
                drop_name: s.drop_name,
            });
            out_helpers.push(helpers.get(i).copied().unwrap_or(0));
        } else if let Some(h) = s.histograms.iter().find(|h| h.t == ts) {
            out.push(Sample {
                metric: s.metric.clone(),
                t: ts,
                f: 0.0,
                h: Some(h.h.clone()),
                drop_name: s.drop_name,
            });
            out_helpers.push(helpers.get(i).copied().unwrap_or(0));
        }
    }
    (out, out_helpers)
}

fn compare(op: ItemType, lhs: f64, rhs: f64) -> bool {
    match op {
        ItemType::Eqlc => lhs == rhs,
        ItemType::Neq => lhs != rhs,
        ItemType::Gtr => lhs > rhs,
        ItemType::Lss => lhs < rhs,
        ItemType::Gte => lhs >= rhs,
        ItemType::Lte => lhs <= rhs,
        _ => false,
    }
}

fn bool_to_float(b: bool) -> f64 {
    if b {
        1.0
    } else {
        0.0
    }
}

fn changes_metric_schema(op: ItemType) -> bool {
    matches!(
        op,
        ItemType::Add
            | ItemType::Sub
            | ItemType::Mul
            | ItemType::Div
            | ItemType::Mod
            | ItemType::Pow
            | ItemType::Atan2
            | ItemType::BitAnd
            | ItemType::BitOr
            | ItemType::BitXor
    )
}

fn drop_metadata_labels(metric: &Labels) -> Labels {
    metric.drop_reserved(|name| name == METRIC_NAME || name == "__type__" || name == "__unit__")
}

fn result_metric(
    lhs: &Labels,
    rhs: &Labels,
    op: ItemType,
    matching: &crate::ast::VectorMatching,
    drop_metric_name: bool,
) -> Labels {
    if op.is_set_operator() {
        return lhs.clone();
    }
    let mut builder = LabelsBuilder::new(lhs.clone());
    if drop_metric_name || changes_metric_schema(op) {
        builder.del(&[METRIC_NAME, "__type__", "__unit__"]);
    }
    if matching.card == VectorMatchCardinality::OneToOne {
        if matching.on {
            let keep_refs: Vec<&str> = matching
                .matching_labels
                .iter()
                .map(String::as_str)
                .collect();
            builder.keep(&keep_refs);
        } else {
            let del_refs: Vec<&str> = matching
                .matching_labels
                .iter()
                .map(String::as_str)
                .collect();
            builder.del(&del_refs);
        }
    }
    for name in &matching.include {
        if let Some(value) = rhs
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.to_string())
        {
            builder.set(name, &value);
        } else {
            builder.del(&[name.as_str()]);
        }
    }
    builder.labels()
}

fn match_labels(metric: &Labels, on: bool, names: &[String]) -> Labels {
    if on {
        let mut refs: Vec<&str> = names.iter().map(String::as_str).collect();
        refs.sort_unstable();
        metric.match_labels(true, &refs)
    } else {
        let mut refs: Vec<&str> = names.iter().map(String::as_str).collect();
        refs.extend([METRIC_NAME, "__type__", "__unit__"]);
        metric.match_labels(false, &refs)
    }
}

fn scalar_binop(op: ItemType, lhs: f64, rhs: f64) -> f64 {
    match op {
        ItemType::Add => lhs + rhs,
        ItemType::Sub => lhs - rhs,
        ItemType::Mul => lhs * rhs,
        ItemType::Div => lhs / rhs,
        ItemType::Mod => {
            if rhs == 0.0 {
                f64::NAN
            } else {
                lhs % rhs
            }
        }
        ItemType::Pow => mimir_common::math_util::pow(lhs, rhs),
        ItemType::Atan2 => mimir_common::math_util::atan2(lhs, rhs),
        ItemType::BitAnd | ItemType::BitOr | ItemType::BitXor => bitwise_binop(op, lhs, rhs),
        ItemType::Eqlc => bool_to_float(lhs == rhs),
        ItemType::Neq => bool_to_float(lhs != rhs),
        ItemType::Gtr => bool_to_float(lhs > rhs),
        ItemType::Lss => bool_to_float(lhs < rhs),
        ItemType::Gte => bool_to_float(lhs >= rhs),
        ItemType::Lte => bool_to_float(lhs <= rhs),
        _ => f64::NAN,
    }
}

fn bitwise_binop(op: ItemType, lhs: f64, rhs: f64) -> f64 {
    const MAX_SAFE_INTEGER: f64 = (1u64 << 53) as f64 - 1.0;
    if lhs < 0.0
        || rhs < 0.0
        || lhs > MAX_SAFE_INTEGER
        || rhs > MAX_SAFE_INTEGER
        || lhs.is_nan()
        || rhs.is_nan()
        || lhs.trunc() != lhs
        || rhs.trunc() != rhs
    {
        return f64::NAN;
    }
    let lhs = lhs as u64;
    let rhs = rhs as u64;
    match op {
        ItemType::BitAnd => (lhs & rhs) as f64,
        ItemType::BitOr => (lhs | rhs) as f64,
        ItemType::BitXor => (lhs ^ rhs) as f64,
        _ => f64::NAN,
    }
}

const MAX_INT64_F64: f64 = 9223372036854774784.0;
const MIN_INT64_F64: f64 = -9223372036854775808.0;

fn go_fmt_f(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v.is_infinite() {
        if v.is_sign_negative() {
            "-Inf".to_string()
        } else {
            "+Inf".to_string()
        }
    } else {
        format!("{v:.6}")
    }
}

/// The result of Go's `vectorElemBinop`: `Failed` has a non-nil `err`, and still carries a result
/// if that is only a warning. `Drop` is `keep == false`.
enum ElemBinop {
    Keep(Sample),
    Drop,
    Failed(Option<Sample>),
}

fn vector_elem_binop(
    op: ItemType,
    lhs: &Sample,
    rhs: &Sample,
    return_bool: bool,
    warnings: &mut Annotations,
    pos: PositionRange,
) -> Result<ElemBinop, EngineError> {
    if lhs.h.is_some() && rhs.h.is_some() {
        let default_hist = FloatHistogram::default();
        let lh = lhs.h.as_ref().unwrap_or(&default_hist);
        let rh = rhs.h.as_ref().unwrap_or(&default_hist);
        match op {
            ItemType::Add | ItemType::Sub => {
                let mut result = lh.copy();
                let res = if op == ItemType::Add {
                    result.add(rh)
                } else {
                    result.sub(rh)
                };
                match res {
                    Ok((collision, nhcb)) => {
                        if collision {
                            warnings.add(annotations::histogram_counter_reset_collision_warning(
                                pos,
                                if op == ItemType::Add {
                                    HistogramOperation::Addition
                                } else {
                                    HistogramOperation::Subtraction
                                },
                            ));
                        }
                        if nhcb && !collision {
                            warnings.add(annotations::mismatched_custom_buckets_histograms_info(
                                pos,
                                if op == ItemType::Add {
                                    HistogramOperation::Addition
                                } else {
                                    HistogramOperation::Subtraction
                                },
                            ));
                        }
                        let mut result = result;
                        if op == ItemType::Sub {
                            result.counter_reset_hint = CounterResetHint::GaugeType;
                        }
                        result.compact(0);
                        let sample = Sample {
                            metric: lhs.metric.clone(),
                            t: lhs.t,
                            f: 0.0,
                            h: Some(result),
                            drop_name: lhs.drop_name,
                        };
                        Ok(if collision {
                            ElemBinop::Failed(Some(sample))
                        } else {
                            ElemBinop::Keep(sample)
                        })
                    }
                    Err(err) if err.kind == HistogramErrorKind::IncompatibleSchema => {
                        warnings.add(annotations::incompatible_bucket_layout_in_binop_warning(
                            &op.to_string(),
                            pos,
                        ));
                        Ok(ElemBinop::Failed(None))
                    }
                    Err(err) => Err(EngineError::InvalidQuery(err.to_string())),
                }
            }
            ItemType::Mul
            | ItemType::Div
            | ItemType::Pow
            | ItemType::Mod
            | ItemType::Atan2
            | ItemType::BitAnd
            | ItemType::BitOr
            | ItemType::BitXor
            | ItemType::TrimUpper
            | ItemType::TrimLower => {
                warnings.add(annotations::incompatible_types_in_binop_info(
                    "histogram",
                    &op.to_string(),
                    "histogram",
                    pos,
                ));
                Ok(ElemBinop::Failed(None))
            }
            ItemType::Eqlc | ItemType::Neq => {
                let eq = lh.prom_equals(rh);
                let keep = if op == ItemType::Eqlc { eq } else { !eq };
                if return_bool {
                    Ok(ElemBinop::Keep(Sample {
                        metric: lhs.metric.clone(),
                        t: lhs.t,
                        f: bool_to_float(keep),
                        h: None,
                        drop_name: false,
                    }))
                } else if keep {
                    Ok(ElemBinop::Keep(lhs.clone()))
                } else {
                    Ok(ElemBinop::Drop)
                }
            }
            ItemType::Gtr | ItemType::Lss | ItemType::Gte | ItemType::Lte => {
                warnings.add(annotations::incompatible_types_in_binop_info(
                    "histogram",
                    &op.to_string(),
                    "histogram",
                    pos,
                ));
                Ok(ElemBinop::Failed(None))
            }
            _ => Err(EngineError::InvalidQuery(
                "binary operator not supported for native histograms".to_string(),
            )),
        }
    } else if lhs.h.is_some() || rhs.h.is_some() {
        if op.is_comparison_operator() {
            warnings.add(annotations::incompatible_types_in_binop_info(
                if lhs.h.is_some() {
                    "histogram"
                } else {
                    "float"
                },
                &op.to_string(),
                if rhs.h.is_some() {
                    "histogram"
                } else {
                    "float"
                },
                pos,
            ));
            return Ok(ElemBinop::Failed(None));
        }
        let histogram_lhs = lhs.h.is_some();
        let (hist, scalar) = if histogram_lhs {
            (lhs.h.as_ref(), rhs.f)
        } else {
            (rhs.h.as_ref(), lhs.f)
        };
        let scaled = match (histogram_lhs, op, hist) {
            (true, ItemType::Mul, Some(hist)) | (false, ItemType::Mul, Some(hist)) => {
                let mut h = hist.copy();
                h.mul(scalar);
                h.compact(0);
                Some(h)
            }
            (true, ItemType::Div, Some(hist)) => {
                let mut h = hist.copy();
                h.div(scalar);
                h.compact(0);
                Some(h)
            }
            (true, ItemType::TrimUpper, Some(hist)) => {
                let mut h = hist.copy();
                h.trim_buckets(scalar, true);
                Some(h)
            }
            (true, ItemType::TrimLower, Some(hist)) => {
                let mut h = hist.copy();
                h.trim_buckets(scalar, false);
                Some(h)
            }
            _ => None,
        };
        if let Some(h) = scaled {
            let mut result = if histogram_lhs {
                lhs.clone()
            } else {
                rhs.clone()
            };
            result.h = Some(h);
            result.f = 0.0;
            return Ok(ElemBinop::Keep(result));
        }
        warnings.add(annotations::incompatible_types_in_binop_info(
            if histogram_lhs { "histogram" } else { "float" },
            &op.to_string(),
            if histogram_lhs { "float" } else { "histogram" },
            pos,
        ));
        Ok(ElemBinop::Failed(None))
    } else {
        if matches!(op, ItemType::TrimUpper | ItemType::TrimLower) {
            warnings.add(annotations::incompatible_types_in_binop_info(
                "float",
                &op.to_string(),
                "float",
                pos,
            ));
            return Ok(ElemBinop::Failed(None));
        }
        let l = lhs.f;
        let r = rhs.f;
        if op.is_comparison_operator() {
            let keep = compare(op, l, r);
            if return_bool {
                Ok(ElemBinop::Keep(Sample {
                    metric: lhs.metric.clone(),
                    t: lhs.t,
                    f: bool_to_float(keep),
                    h: None,
                    drop_name: false,
                }))
            } else if keep {
                Ok(ElemBinop::Keep(lhs.clone()))
            } else {
                Ok(ElemBinop::Drop)
            }
        } else {
            Ok(ElemBinop::Keep(Sample {
                metric: lhs.metric.clone(),
                t: lhs.t,
                f: scalar_binop(op, l, r),
                h: None,
                drop_name: false,
            }))
        }
    }
}

#[allow(dead_code)]
fn annotations_for_vector_scalar(_op: ItemType, _scalar: f64) -> Annotations {
    Annotations::new()
}

#[derive(Clone, Debug)]
struct GroupedAggregation {
    drop_name: bool,
    seen: bool,
    float_value: f64,
    float_count: u64,
    histogram: Option<FloatHistogram>,
    has_float: bool,
    has_histogram: bool,
    incompatible_histograms: bool,
    histogram_kahan_c: Option<FloatHistogram>,
    histogram_mean: Option<FloatHistogram>,
    histogram_incremental_mean: bool,
    counter_reset_seen: bool,
    not_counter_reset_seen: bool,
    float_mean: f64,
    float_incremental_mean: bool,
    float_kahan_c: f64,
    values: Vec<f64>,
}

impl Default for GroupedAggregation {
    fn default() -> Self {
        Self {
            drop_name: false,
            seen: false,
            float_value: 0.0,
            float_count: 0,
            histogram: None,
            has_float: false,
            has_histogram: false,
            incompatible_histograms: false,
            histogram_kahan_c: None,
            histogram_mean: None,
            histogram_incremental_mean: false,
            counter_reset_seen: false,
            not_counter_reset_seen: false,
            float_mean: 0.0,
            float_incremental_mean: false,
            float_kahan_c: 0.0,
            values: Vec::new(),
        }
    }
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

fn grouped_aggregation_note_reset(group: &mut GroupedAggregation, h: &FloatHistogram) {
    match h.counter_reset_hint {
        CounterResetHint::CounterReset => group.counter_reset_seen = true,
        CounterResetHint::NotCounterReset => group.not_counter_reset_seen = true,
        _ => {}
    }
}

impl GroupedAggregation {
    fn init(
        &mut self,
        f: f64,
        h: Option<&FloatHistogram>,
        op: ItemType,
        drop_name: bool,
        pos: PositionRange,
        annos: &mut Annotations,
    ) {
        self.seen = true;
        self.float_value = f;
        self.float_mean = f;
        self.float_count = 1;
        self.drop_name = drop_name;
        match op {
            ItemType::Avg | ItemType::Sum => {
                if let Some(h) = h {
                    self.histogram = Some(h.copy());
                    self.has_histogram = true;
                    grouped_aggregation_note_reset(self, h);
                } else {
                    self.has_float = true;
                }
            }
            ItemType::Stddev | ItemType::Stdvar => {
                if h.is_some() {
                    self.seen = false;
                    let name = if op == ItemType::Stdvar {
                        "stdvar"
                    } else {
                        "stddev"
                    };
                    annos.add(annotations::histogram_ignored_in_aggregation_info(
                        name, pos,
                    ));
                } else if f.is_nan() || f.is_infinite() {
                    self.float_value = f64::NAN;
                } else {
                    self.float_value = 0.0;
                }
            }
            ItemType::Quantile => {
                if h.is_some() {
                    self.seen = false;
                    annos.add(annotations::histogram_ignored_in_aggregation_info(
                        "quantile", pos,
                    ));
                } else {
                    self.values.push(f);
                }
            }
            ItemType::Group => {
                self.float_value = 1.0;
            }
            ItemType::Min | ItemType::Max if h.is_some() => {
                self.seen = false;
                let name = if op == ItemType::Min { "min" } else { "max" };
                annos.add(annotations::histogram_ignored_in_aggregation_info(
                    name, pos,
                ));
            }
            _ => {}
        }
    }

    fn add_sum_sample(&mut self, value: f64) {
        let (sum, c) = kahan_inc(value, self.float_value, self.float_kahan_c);
        self.float_value = sum;
        self.float_kahan_c = c;
        self.float_count += 1;
    }
}

fn generate_grouping_labels(metric: &Labels, without: bool, grouping: &[String]) -> Labels {
    let mut builder = LabelsBuilder::new(metric.clone());
    if without {
        let names: Vec<&str> = grouping.iter().map(String::as_str).collect();
        builder.del(&names);
        builder.del(&[METRIC_NAME, "__type__", "__unit__"]);
    } else if !grouping.is_empty() {
        let names: Vec<&str> = grouping.iter().map(String::as_str).collect();
        builder.keep(&names);
    } else {
        return Labels::empty();
    }
    builder.labels()
}

fn grouping_key(metric: &Labels, grouping: &[String], without: bool) -> u64 {
    let mut buf = Vec::new();
    if without {
        let names: Vec<&str> = grouping.iter().map(String::as_str).collect();
        metric.bytes_without_labels(&mut buf, &names);
    } else {
        let names: Vec<&str> = grouping.iter().map(String::as_str).collect();
        metric.bytes_with_labels(&mut buf, &names);
    }
    {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        buf.hash(&mut h);
        h.finish()
    }
}

fn merge_series_with_same_labelset(matrix: Matrix) -> Result<Matrix, EngineError> {
    if matrix.len() <= 1 {
        return Ok(matrix);
    }
    let mut out: Vec<Series> = Vec::new();
    let mut index: HashMap<u64, usize> = HashMap::new();
    for s in matrix {
        let h = s.metric.hash();
        if let Some(&i) = index.get(&h) {
            out[i].floats.extend(s.floats);
            out[i].histograms.extend(s.histograms);
        } else {
            index.insert(h, out.len());
            out.push(s);
        }
    }
    for series in &mut out {
        series.floats.sort_by_key(|p| p.t);
        series.histograms.sort_by_key(|p| p.t);
        if series.floats.windows(2).any(|w| w[0].t == w[1].t)
            || series.histograms.windows(2).any(|w| w[0].t == w[1].t)
        {
            return Err(EngineError::InvalidQuery(
                "vector cannot contain metrics with the same labelset".to_string(),
            ));
        }
        let mut fi = 0;
        let mut hi = 0;
        while fi < series.floats.len() && hi < series.histograms.len() {
            let ft = series.floats[fi].t;
            let ht = series.histograms[hi].t;
            if ft == ht {
                return Err(EngineError::InvalidQuery(
                    "vector cannot contain metrics with the same labelset".to_string(),
                ));
            } else if ft < ht {
                fi += 1;
            } else {
                hi += 1;
            }
        }
    }
    Ok(out)
}

fn valid_label_name(name: &str) -> bool {
    !name.is_empty() && std::str::from_utf8(name.as_bytes()).is_ok()
}

fn valid_label_name_bytes(raw: &[u8]) -> bool {
    std::str::from_utf8(raw).is_ok_and(|name| !name.is_empty())
}

fn hash_ratio_offset(metric: &Labels) -> f64 {
    let h = metric.hash();
    (h as f64) / (u64::MAX as f64)
}

fn hash_ratio_keep(ratio: f64, metric: &Labels) -> bool {
    let offset = hash_ratio_offset(metric);
    (ratio >= 0.0 && offset < ratio) || (ratio < 0.0 && offset >= 1.0 + ratio)
}

#[derive(Clone, Copy)]
struct KElem {
    idx: usize,
    f: f64,
}

#[derive(Default)]
struct KGroup {
    seen: bool,
    heap: Vec<KElem>,
}

fn k_less_by_value(a: &KElem, b: &KElem) -> bool {
    if a.f.is_nan() {
        return true;
    }
    a.f < b.f
}

fn k_less_by_reverse_value(a: &KElem, b: &KElem) -> bool {
    if a.f.is_nan() {
        return true;
    }
    a.f > b.f
}

type KLess<'a> = &'a dyn Fn(&KElem, &KElem) -> bool;

fn heap_up(h: &mut [KElem], mut j: usize, less: KLess) {
    while j > 0 {
        let i = (j - 1) / 2;
        if !less(&h[j], &h[i]) {
            break;
        }
        h.swap(i, j);
        j = i;
    }
}

fn heap_down(h: &mut [KElem], i0: usize, n: usize, less: KLess) -> bool {
    let mut i = i0;
    loop {
        let j1 = 2 * i + 1;
        if j1 >= n {
            break;
        }
        let mut j = j1;
        let j2 = j1 + 1;
        if j2 < n && less(&h[j2], &h[j1]) {
            j = j2;
        }
        if !less(&h[j], &h[i]) {
            break;
        }
        h.swap(i, j);
        i = j;
    }
    i > i0
}

fn heap_push(h: &mut Vec<KElem>, x: KElem, less: KLess) {
    h.push(x);
    let last = h.len() - 1;
    heap_up(h, last, less);
}

fn heap_fix(h: &mut [KElem], i: usize, less: KLess) {
    let n = h.len();
    if !heap_down(h, i, n, less) {
        heap_up(h, i, less);
    }
}

struct FParams {
    series: Option<Series>,
    const_value: f64,
    is_constant: bool,
    min_value: f64,
    max_value: f64,
    has_any_nan: bool,
    index: usize,
}

impl FParams {
    fn new(
        _ev: &mut Evaluator,
        expr: Option<&mut Expr>,
        warnings: &mut Annotations,
    ) -> Result<Self, EngineError> {
        let Some(expr) = expr else {
            return Ok(Self {
                series: None,
                const_value: 0.0,
                is_constant: false,
                min_value: f64::MAX,
                max_value: -f64::MAX,
                has_any_nan: false,
                index: 0,
            });
        };
        let is_constant = matches!(expr, Expr::NumberLiteral(_));
        let (value, ws) = _ev.eval(expr)?;
        warnings.merge(&ws);
        let mat = into_matrix(value)?;
        if mat.is_empty() {
            return Ok(Self {
                series: None,
                const_value: 0.0,
                is_constant,
                min_value: f64::MAX,
                max_value: -f64::MAX,
                has_any_nan: false,
                index: 0,
            });
        }
        let series = mat
            .into_iter()
            .next()
            .unwrap_or_else(|| Series::new(Labels::empty()));
        let mut min_value = f64::MAX;
        let mut max_value = -f64::MAX;
        let mut has_any_nan = false;
        if is_constant {
            let v = series.floats.first().map(|f| f.f).unwrap_or(f64::NAN);
            min_value = v;
            max_value = v;
            has_any_nan = v.is_nan();
            return Ok(Self {
                series: Some(series),
                const_value: v,
                is_constant,
                min_value,
                max_value,
                has_any_nan,
                index: 0,
            });
        }
        for f in &series.floats {
            min_value = min_value.min(f.f);
            max_value = max_value.max(f.f);
            if f.f.is_nan() {
                has_any_nan = true;
            }
        }
        Ok(Self {
            series: Some(series),
            const_value: 0.0,
            is_constant,
            min_value,
            max_value,
            has_any_nan,
            index: 0,
        })
    }

    fn next(&mut self) -> f64 {
        if self.is_constant {
            return self.const_value;
        }
        if let Some(series) = &mut self.series {
            if let Some(f) = series.floats.get(self.index) {
                self.index += 1;
                return f.f;
            }
        }
        0.0
    }
}

fn vector_selector_single(
    it: &mut dyn ChunkIterator,
    offset_ms: i64,
    ts: i64,
    lookback_delta_ms: i64,
) -> Result<(i64, i64, f64, Option<FloatHistogram>, bool), EngineError> {
    let ref_time = ts - offset_ms;
    let kind = it.seek(ref_time);
    if kind == super::storage::SampleValueKind::None {
        if let Some(err) = it.err() {
            return Err(EngineError::Storage(err));
        }
    }
    let mut st = 0;
    let mut t = 0;
    let mut v = 0.0;
    let mut h: Option<FloatHistogram> = None;
    match kind {
        super::storage::SampleValueKind::None => {}
        super::storage::SampleValueKind::Float => {
            let s = it.at();
            st = s.st;
            t = s.t;
            v = s.f;
        }
        super::storage::SampleValueKind::Histogram
        | super::storage::SampleValueKind::FloatHistogram => {
            let s = it.at();
            st = s.st;
            t = s.t;
            h = it.at_float_histogram();
        }
    }
    if kind == super::storage::SampleValueKind::None || t > ref_time {
        let mut prev = it.peek_prev();
        if prev.is_none() {
            // Unwrapped test iterators don't track their previous sample.
            let mut probe_kind = it.seek(i64::MIN);
            while probe_kind != super::storage::SampleValueKind::None {
                let mut sample = it.at();
                if sample.t > ref_time {
                    break;
                }
                if matches!(
                    probe_kind,
                    super::storage::SampleValueKind::Histogram
                        | super::storage::SampleValueKind::FloatHistogram
                ) {
                    sample.fh = it
                        .at_float_histogram()
                        .or_else(|| sample.h.as_ref().map(|h| h.to_float()));
                    sample.h = None;
                }
                prev = Some(sample);
                probe_kind = it.next();
            }
        }
        let Some(s) = prev else {
            return Ok((0, 0, 0.0, None, false));
        };
        if s.t <= ref_time - lookback_delta_ms {
            return Ok((0, 0, 0.0, None, false));
        }
        st = s.st;
        t = s.t;
        v = 0.0;
        h = None;
        match s.kind() {
            super::storage::SampleValueKind::Float => v = s.f,
            super::storage::SampleValueKind::Histogram
            | super::storage::SampleValueKind::FloatHistogram => {
                h = s.fh.clone().or_else(|| s.h.as_ref().map(|h| h.to_float()));
            }
            _ => {}
        }
    }
    if is_stale_nan(v) || h.as_ref().is_some_and(|h| is_stale_nan(h.sum)) {
        return Ok((0, 0, 0.0, None, false));
    }
    Ok((st, t, v, h, true))
}

#[allow(clippy::too_many_arguments)]
fn matrix_iter_slice(
    ev: &mut Evaluator,
    it: &mut dyn ChunkIterator,
    mint: i64,
    maxt: i64,
    floats: &mut Vec<FPoint>,
    histograms: &mut Vec<HPoint>,
    mut start_timestamps: Option<&mut super::storage::StartTimestamps>,
) -> MatrixIterSliceResult {
    let old_floats = floats.len();
    let old_histograms = histograms.len();
    let dropped_hists: Vec<HPoint> = histograms.iter().filter(|h| h.t <= mint).cloned().collect();
    floats.retain(|f| f.t > mint);
    histograms.retain(|h| h.t > mint);
    let drop_floats = old_floats - floats.len();
    let drop_histograms = old_histograms - histograms.len();
    ev.current_samples = ev.current_samples.saturating_sub(
        drop_floats as i64
            + dropped_hists
                .iter()
                .map(|h| histogram_weight(&h.h))
                .sum::<i64>(),
    );
    if let Some(st) = start_timestamps.as_deref_mut() {
        if drop_floats > 0 {
            st.floats.drain(..drop_floats.min(st.floats.len()));
        }
        if drop_histograms > 0 {
            st.histograms
                .drain(..drop_histograms.min(st.histograms.len()));
        }
    }
    if mint == maxt {
        ev.stats.update_peak(ev.current_samples);
        return Ok((
            floats.clone(),
            histograms.clone(),
            start_timestamps.map(|s| s.clone()),
        ));
    }
    let mut st = start_timestamps;
    let mut last_float_t = floats.last().map(|f| f.t).unwrap_or(mint);
    let mut last_hist_t = histograms.last().map(|h| h.t).unwrap_or(mint);
    let mut kind = it.seek(mint);
    if kind == super::storage::SampleValueKind::None {
        if let Some(err) = it.err() {
            return Err(EngineError::Storage(err));
        }
    }
    loop {
        match kind {
            super::storage::SampleValueKind::None => break,
            super::storage::SampleValueKind::Float => {
                let s = it.at();
                if s.t > maxt {
                    break;
                }
                if !is_stale_nan(s.f) && s.t > last_float_t {
                    floats.push(FPoint { t: s.t, f: s.f });
                    last_float_t = s.t;
                    ev.consume_samples(1)?;
                    if let Some(st) = st.as_deref_mut() {
                        st.floats.push(s.st);
                    }
                }
            }
            super::storage::SampleValueKind::Histogram
            | super::storage::SampleValueKind::FloatHistogram => {
                let s = it.at();
                if s.t > maxt {
                    break;
                }
                if let Some(h) = it.at_float_histogram() {
                    if !is_stale_nan(h.sum) && s.t > last_hist_t {
                        let size = (h.size() + 8) / 16;
                        histograms.push(HPoint { t: s.t, h });
                        last_hist_t = s.t;
                        ev.consume_samples(size as i64)?;
                        if let Some(st) = st.as_deref_mut() {
                            st.histograms.push(s.st);
                        }
                    }
                }
            }
        }
        kind = it.next();
    }
    if let Some(err) = it.err() {
        return Err(EngineError::Storage(err));
    }
    Ok((floats.clone(), histograms.clone(), st.map(|s| s.clone())))
}

fn interpolate_float(p1: FPoint, p2: FPoint, t: i64) -> f64 {
    p1.f + (p2.f - p1.f) * (t - p1.t) as f64 / (p2.t - p1.t) as f64
}

fn interpolate_histograms_engine(
    h1: &FloatHistogram,
    t1: i64,
    h2: &FloatHistogram,
    t2: i64,
    t: i64,
    is_counter: bool,
    _annos: &mut Annotations,
) -> Result<FloatHistogram, String> {
    if t == t1 {
        return Ok(h1.copy());
    }
    if t == t2 {
        return Ok(h2.copy());
    }
    let fraction = (t - t1) as f64 / (t2 - t1) as f64;
    if is_counter && h2.detect_reset(h1) {
        let mut result = h2.copy();
        result.mul(fraction);
        return Ok(result);
    }
    let mut result = h2.copy();
    result.sub(h1).map_err(|e| e.to_string())?;
    result.mul(fraction);
    result.add(h1).map_err(|e| e.to_string())?;
    Ok(result)
}

fn extend_floats(
    floats: &[FPoint],
    start_timestamps: &[i64],
    range_start: i64,
    range_end: i64,
    lookback_start: i64,
    smoothed: bool,
) -> Vec<FPoint> {
    if floats.is_empty() {
        return Vec::new();
    }
    let mut last_sample_index = floats.len() - 1;
    let mut first_sample_index = floats
        .partition_point(|p| p.t <= range_start)
        .saturating_sub(1);
    if first_sample_index >= floats.len() {
        first_sample_index = 0;
    }
    if smoothed {
        last_sample_index = floats
            .partition_point(|p| p.t < range_end)
            .min(floats.len() - 1);
    }
    if floats[last_sample_index].t <= range_start {
        return Vec::new();
    }
    let (left, _) = pick_or_interpolate_left(
        floats,
        start_timestamps,
        first_sample_index,
        range_start,
        lookback_start,
        smoothed,
        false,
    );
    let (right, _) = pick_or_interpolate_right(
        floats,
        start_timestamps,
        last_sample_index,
        range_end,
        lookback_start,
        smoothed,
        false,
    );
    if floats[first_sample_index].t <= range_start {
        first_sample_index += 1;
    }
    if floats[last_sample_index].t >= range_end {
        last_sample_index = last_sample_index.saturating_sub(1);
    }
    let mut out = Vec::with_capacity(last_sample_index.saturating_sub(first_sample_index) + 3);
    out.push(FPoint {
        t: range_start,
        f: left,
    });
    if first_sample_index <= last_sample_index {
        out.extend_from_slice(&floats[first_sample_index..=last_sample_index]);
    }
    out.push(FPoint {
        t: range_end,
        f: right,
    });
    out
}

fn set_offset_for_at_modifier(eval_time: i64, expr: &mut Expr) {
    fn get_offset(
        eval_time: i64,
        timestamp: Option<i64>,
        original_offset_ns: i64,
        subq_offset_ns: i64,
        subq_ts: Option<i64>,
    ) -> i64 {
        let Some(ts) = timestamp else {
            return original_offset_ns;
        };
        let mut subq_offset_ns = subq_offset_ns;
        if let Some(subq_ts) = subq_ts {
            subq_offset_ns += (eval_time - subq_ts) * 1_000_000;
        }
        original_offset_ns + (eval_time - ts) * 1_000_000 - subq_offset_ns
    }

    fn walk(expr: &mut Expr, eval_time: i64, subq_offset_ns: i64, subq_ts: Option<i64>) {
        match expr {
            Expr::VectorSelector(vs) => {
                vs.offset_ns = get_offset(
                    eval_time,
                    vs.timestamp,
                    vs.original_offset_ns,
                    subq_offset_ns,
                    subq_ts,
                );
            }
            Expr::MatrixSelector(m) => {
                walk(&mut m.vector_selector, eval_time, subq_offset_ns, subq_ts)
            }
            Expr::Subquery(s) => {
                s.offset_ns = get_offset(
                    eval_time,
                    s.timestamp,
                    s.original_offset_ns,
                    subq_offset_ns,
                    subq_ts,
                );
                let (child_offset_ns, child_ts) = match s.timestamp {
                    Some(ts) => (s.original_offset_ns, Some(ts)),
                    None => (subq_offset_ns + s.original_offset_ns, subq_ts),
                };
                walk(&mut s.expr, eval_time, child_offset_ns, child_ts);
            }
            Expr::Paren(p) => walk(&mut p.expr, eval_time, subq_offset_ns, subq_ts),
            Expr::Unary(u) => walk(&mut u.expr, eval_time, subq_offset_ns, subq_ts),
            Expr::Binary(b) => {
                walk(&mut b.lhs, eval_time, subq_offset_ns, subq_ts);
                walk(&mut b.rhs, eval_time, subq_offset_ns, subq_ts);
            }
            Expr::Aggregate(a) => {
                if let Some(e) = &mut a.expr {
                    walk(e, eval_time, subq_offset_ns, subq_ts);
                }
                if let Some(p) = &mut a.param {
                    walk(p, eval_time, subq_offset_ns, subq_ts);
                }
            }
            Expr::Call(c) => {
                for arg in &mut c.args.0 {
                    walk(arg, eval_time, subq_offset_ns, subq_ts);
                }
            }
            Expr::StepInvariant(s) => walk(&mut s.expr, eval_time, subq_offset_ns, subq_ts),
            _ => {}
        }
    }
    walk(expr, eval_time, 0, None);
}

fn detect_histogram_stats_decoding(expr: &mut Expr) {
    const STATS_FUNCS: &[&str] = &[
        "histogram_count",
        "histogram_sum",
        "histogram_avg",
        "timestamp",
        "start_timestamp",
        "absent",
    ];
    const SAFE_FUNCS: &[&str] = &[
        "rate",
        "increase",
        "irate",
        "delta",
        "idelta",
        "sum_over_time",
        "avg_over_time",
        "first_over_time",
        "last_over_time",
        "count_over_time",
        "present_over_time",
        "absent_over_time",
        "ts_of_first_over_time",
        "ts_of_last_over_time",
        "label_replace",
        "label_join",
        "sort_by_label",
        "sort_by_label_desc",
        "info",
    ];

    fn can_skip(path: &[Expr]) -> bool {
        let mut stats_func_found = false;
        for node in path.iter().rev() {
            if matches!(node, Expr::Subquery(_)) {
                return false;
            }
            if stats_func_found {
                continue;
            }
            match node {
                Expr::Call(c) => {
                    if STATS_FUNCS.contains(&c.func.name.as_str()) {
                        stats_func_found = true;
                        continue;
                    }
                    if !SAFE_FUNCS.contains(&c.func.name.as_str()) {
                        return false;
                    }
                }
                Expr::Aggregate(a) => match a.op {
                    ItemType::Sum
                    | ItemType::Avg
                    | ItemType::Count
                    | ItemType::Group
                    | ItemType::LimitK
                    | ItemType::LimitRatio => {}
                    _ => return false,
                },
                Expr::Binary(b) => match b.op {
                    ItemType::Add
                    | ItemType::Sub
                    | ItemType::Mul
                    | ItemType::Div
                    | ItemType::Land
                    | ItemType::Lor
                    | ItemType::Lunless => {}
                    _ => return false,
                },
                Expr::Paren(_)
                | Expr::Unary(_)
                | Expr::StepInvariant(_)
                | Expr::MatrixSelector(_) => {}
                _ => return false,
            }
        }
        stats_func_found
    }

    fn walk(expr: &mut Expr, path: &mut [Expr]) {
        if let Expr::VectorSelector(vs) = expr {
            vs.skip_histogram_buckets = can_skip(path);
            return;
        }
        let mut child_path = path.to_vec();
        child_path.push(expr.clone());
        match expr {
            Expr::Aggregate(a) => {
                if let Some(e) = a.expr.as_deref_mut() {
                    walk(e, &mut child_path);
                }
                if let Some(p) = a.param.as_deref_mut() {
                    walk(p, &mut child_path);
                }
            }
            Expr::Binary(b) => {
                walk(&mut b.lhs, &mut child_path);
                walk(&mut b.rhs, &mut child_path);
            }
            Expr::Call(c) => {
                for arg in &mut c.args.0 {
                    walk(arg, &mut child_path);
                }
            }
            Expr::MatrixSelector(m) => walk(&mut m.vector_selector, &mut child_path),
            Expr::Subquery(s) => walk(&mut s.expr, &mut child_path),
            Expr::Paren(p) => walk(&mut p.expr, &mut child_path),
            Expr::Unary(u) => walk(&mut u.expr, &mut child_path),
            Expr::StepInvariant(s) => walk(&mut s.expr, &mut child_path),
            Expr::Duration(d) => {
                if let Some(lhs) = d.lhs.as_deref_mut() {
                    walk(lhs, &mut child_path);
                }
                if let Some(rhs) = d.rhs.as_deref_mut() {
                    walk(rhs, &mut child_path);
                }
            }
            _ => {}
        }
    }

    walk(expr, &mut Vec::new());
}

pub fn preprocess_expr(
    mut expr: Expr,
    start: SystemTime,
    end: SystemTime,
    step: Duration,
    enable_at_modifier: bool,
    enable_negative_offset: bool,
) -> Result<Expr, EngineError> {
    detect_histogram_stats_decoding(&mut expr);
    fold_query_context_functions(&mut expr, start, end, step);
    let start_ms = system_time_to_ms(start);
    let end_ms = system_time_to_ms(end);
    resolve_durations(&mut expr, step, end_ms.saturating_sub(start_ms))?;
    resolve_start_end(&mut expr, start_ms, end_ms);
    let _ = enable_at_modifier;
    let _ = enable_negative_offset;
    let (_, should_wrap) = preprocess_helper(&mut expr, start_ms, end_ms);
    if should_wrap {
        expr = Expr::StepInvariant(Box::new(crate::ast::StepInvariantExpr {
            expr: Box::new(expr),
        }));
    }
    Ok(expr)
}

fn system_time_to_ms(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(e) => -(e.duration().as_millis() as i64),
    }
}

fn fold_query_context_functions(
    expr: &mut Expr,
    start: SystemTime,
    end: SystemTime,
    step: Duration,
) {
    let start_ms = system_time_to_ms(start);
    let end_ms = system_time_to_ms(end);
    if let Expr::Call(c) = expr {
        let value = match c.func.name.as_str() {
            "start" => Some(start_ms as f64 / 1000.0),
            "end" => Some(end_ms as f64 / 1000.0),
            "range" => Some(
                end.duration_since(start)
                    .unwrap_or(Duration::ZERO)
                    .as_secs_f64(),
            ),
            "step" => Some(if start != end {
                step.as_secs_f64()
            } else {
                0.0
            }),
            _ => None,
        };
        if let Some(v) = value {
            *expr = Expr::NumberLiteral(crate::ast::NumberLiteral {
                val: v,
                duration: false,
                pos_range: c.pos_range,
            });
            return;
        }
    }
    match expr {
        Expr::Binary(b) => {
            fold_query_context_functions(&mut b.lhs, start, end, step);
            fold_query_context_functions(&mut b.rhs, start, end, step);
        }
        Expr::Call(c) => {
            for arg in &mut c.args.0 {
                fold_query_context_functions(arg, start, end, step);
            }
        }
        Expr::Aggregate(a) => {
            if let Some(e) = &mut a.expr {
                fold_query_context_functions(e, start, end, step);
            }
            if let Some(p) = &mut a.param {
                fold_query_context_functions(p, start, end, step);
            }
        }
        Expr::Unary(u) => fold_query_context_functions(&mut u.expr, start, end, step),
        Expr::Paren(p) => fold_query_context_functions(&mut p.expr, start, end, step),
        Expr::Subquery(s) => fold_query_context_functions(&mut s.expr, start, end, step),
        _ => {}
    }
}

fn resolve_durations(
    expr: &mut Expr,
    step: Duration,
    query_range_ms: i64,
) -> Result<(), EngineError> {
    match expr {
        Expr::VectorSelector(vs) => {
            if let Some(e) = &vs.original_offset_expr {
                let d = duration_expr_value(e, step, query_range_ms)?;
                if d.is_nan() || d.is_infinite() {
                    return Err(EngineError::InvalidQuery(
                        "duration is NaN or infinite".to_string(),
                    ));
                }
                vs.original_offset_ns = (d * 1000.0) as i64 * 1_000_000;
            }
        }
        Expr::MatrixSelector(m) => {
            if let Some(e) = &m.range_expr {
                let d = duration_expr_value(e, step, query_range_ms)?;
                if d <= 0.0 || d.is_nan() || d.is_infinite() {
                    return Err(EngineError::InvalidQuery(
                        "duration must be greater than 0".to_string(),
                    ));
                }
                m.range_ns = (d * 1000.0) as i64 * 1_000_000;
            }
            resolve_durations(&mut m.vector_selector, step, query_range_ms)?;
        }
        Expr::Subquery(s) => {
            if let Some(e) = &s.original_offset_expr {
                let d = duration_expr_value(e, step, query_range_ms)?;
                s.original_offset_ns = (d * 1000.0) as i64 * 1_000_000;
            }
            if let Some(e) = &s.step_expr {
                let d = duration_expr_value(e, step, query_range_ms)?;
                if d <= 0.0 || d.is_nan() || d.is_infinite() {
                    return Err(EngineError::InvalidQuery(
                        "duration must be greater than 0".to_string(),
                    ));
                }
                s.step_ns = (d * 1000.0) as i64 * 1_000_000;
            }
            if let Some(e) = &s.range_expr {
                let d = duration_expr_value(e, step, query_range_ms)?;
                if d <= 0.0 || d.is_nan() || d.is_infinite() {
                    return Err(EngineError::InvalidQuery(
                        "duration must be greater than 0".to_string(),
                    ));
                }
                s.range_ns = (d * 1000.0) as i64 * 1_000_000;
            }
            resolve_durations(&mut s.expr, step, query_range_ms)?;
        }
        Expr::Paren(p) => resolve_durations(&mut p.expr, step, query_range_ms)?,
        Expr::Unary(u) => resolve_durations(&mut u.expr, step, query_range_ms)?,
        Expr::Binary(b) => {
            resolve_durations(&mut b.lhs, step, query_range_ms)?;
            resolve_durations(&mut b.rhs, step, query_range_ms)?;
        }
        Expr::Aggregate(a) => {
            if let Some(e) = &mut a.expr {
                resolve_durations(e, step, query_range_ms)?;
            }
            if let Some(p) = &mut a.param {
                resolve_durations(p, step, query_range_ms)?;
            }
        }
        Expr::Call(c) => {
            for arg in &mut c.args.0 {
                resolve_durations(arg, step, query_range_ms)?;
            }
        }
        Expr::StepInvariant(s) => resolve_durations(&mut s.expr, step, query_range_ms)?,
        _ => {}
    }
    Ok(())
}

fn duration_expr_value(
    expr: &Expr,
    step: Duration,
    query_range_ms: i64,
) -> Result<f64, EngineError> {
    match expr {
        Expr::NumberLiteral(n) => Ok(n.val),
        Expr::Duration(d) => {
            let lhs = d
                .lhs
                .as_deref()
                .map(|e| duration_expr_value(e, step, query_range_ms))
                .transpose()?
                .unwrap_or(0.0);
            let rhs = d
                .rhs
                .as_deref()
                .map(|e| duration_expr_value(e, step, query_range_ms))
                .transpose()?
                .unwrap_or(0.0);
            match d.op {
                ItemType::Step => Ok(step.as_secs_f64()),
                ItemType::Range => Ok(query_range_ms as f64 / 1000.0),
                ItemType::MinOf => Ok(if lhs > rhs || lhs.is_nan() { rhs } else { lhs }),
                ItemType::MaxOf => Ok(if lhs < rhs || lhs.is_nan() { rhs } else { lhs }),
                ItemType::Add => Ok(if d.lhs.is_none() { rhs } else { lhs + rhs }),
                ItemType::Sub => Ok(if d.lhs.is_none() { -rhs } else { lhs - rhs }),
                ItemType::Mul => Ok(lhs * rhs),
                ItemType::Div => {
                    if rhs == 0.0 {
                        Err(EngineError::InvalidQuery("division by zero".to_string()))
                    } else {
                        Ok(lhs / rhs)
                    }
                }
                ItemType::Mod => {
                    if rhs == 0.0 {
                        Err(EngineError::InvalidQuery("modulo by zero".to_string()))
                    } else {
                        Ok(lhs % rhs)
                    }
                }
                ItemType::Pow => Ok(mimir_common::math_util::pow(lhs, rhs)),
                _ => Err(EngineError::InvalidQuery(format!(
                    "unexpected duration expression operator {d:?}"
                ))),
            }
        }
        _ => Err(EngineError::InvalidQuery(
            "unexpected duration expression type".to_string(),
        )),
    }
}

fn resolve_start_end(expr: &mut Expr, start_ms: i64, end_ms: i64) {
    match expr {
        Expr::VectorSelector(vs) => match vs.start_or_end {
            ItemType::Start => vs.timestamp = Some(start_ms),
            ItemType::End => vs.timestamp = Some(end_ms),
            _ => {}
        },
        Expr::Subquery(s) => {
            match s.start_or_end {
                ItemType::Start => s.timestamp = Some(start_ms),
                ItemType::End => s.timestamp = Some(end_ms),
                _ => {}
            }
            resolve_start_end(&mut s.expr, start_ms, end_ms);
        }
        Expr::MatrixSelector(m) => resolve_start_end(&mut m.vector_selector, start_ms, end_ms),
        Expr::Paren(p) => resolve_start_end(&mut p.expr, start_ms, end_ms),
        Expr::Unary(u) => resolve_start_end(&mut u.expr, start_ms, end_ms),
        Expr::Binary(b) => {
            resolve_start_end(&mut b.lhs, start_ms, end_ms);
            resolve_start_end(&mut b.rhs, start_ms, end_ms);
        }
        Expr::Aggregate(a) => {
            if let Some(e) = &mut a.expr {
                resolve_start_end(e, start_ms, end_ms);
            }
            if let Some(p) = &mut a.param {
                resolve_start_end(p, start_ms, end_ms);
            }
        }
        Expr::Call(c) => {
            for arg in &mut c.args.0 {
                resolve_start_end(arg, start_ms, end_ms);
            }
        }
        Expr::StepInvariant(s) => resolve_start_end(&mut s.expr, start_ms, end_ms),
        _ => {}
    }
}

fn preprocess_helper(expr: &mut Expr, start_ms: i64, end_ms: i64) -> (bool, bool) {
    match expr {
        Expr::VectorSelector(vs) => {
            if vs.start_or_end == ItemType::Start {
                vs.timestamp = Some(start_ms);
            } else if vs.start_or_end == ItemType::End {
                vs.timestamp = Some(end_ms);
            }
            (vs.timestamp.is_some(), vs.timestamp.is_some())
        }
        Expr::Aggregate(a) => {
            unwrap_paren(&mut a.expr);
            unwrap_paren(&mut a.param);
            if let Some(e) = &mut a.expr {
                preprocess_helper(e, start_ms, end_ms)
            } else {
                (false, false)
            }
        }
        Expr::Binary(b) => {
            let (li, lw) = preprocess_helper(&mut b.lhs, start_ms, end_ms);
            let (ri, rw) = preprocess_helper(&mut b.rhs, start_ms, end_ms);
            if li && ri {
                return (true, true);
            }
            if lw {
                *b.lhs = step_invariant(b.lhs.as_ref().clone());
            }
            if rw {
                *b.rhs = step_invariant(b.rhs.as_ref().clone());
            }
            (false, false)
        }
        Expr::Call(c) => {
            let unsafe_fn = matches!(
                c.func.name.as_str(),
                "days_in_month"
                    | "day_of_month"
                    | "day_of_week"
                    | "day_of_year"
                    | "end"
                    | "hour"
                    | "minute"
                    | "month"
                    | "year"
                    | "predict_linear"
                    | "range"
                    | "start"
                    | "step"
                    | "time"
                    | "timestamp"
            );
            let mut invariant = !unsafe_fn;
            let mut timestamp_safe = c.func.name == "timestamp";
            let mut should_wrap = vec![false; c.args.0.len()];
            for (i, arg) in c.args.0.iter_mut().enumerate() {
                unwrap_paren_expr(arg);
                let (ai, aw) = preprocess_helper(arg, start_ms, end_ms);
                should_wrap[i] = aw;
                if c.func.name == "info" && i == 1 {
                    should_wrap[i] = false;
                    continue;
                }
                invariant = invariant && ai;
                if !ai || !matches!(arg, Expr::VectorSelector(_)) {
                    timestamp_safe = false;
                }
            }
            if c.func.name == "info" {
                invariant = invariant && info_reference_is_uniform(&c.args.0[0]);
            }
            if invariant || timestamp_safe {
                return (true, true);
            }
            for (i, w) in should_wrap.iter().enumerate() {
                if *w {
                    c.args.0[i] = step_invariant(c.args.0[i].clone());
                }
            }
            (false, false)
        }
        Expr::MatrixSelector(m) => {
            let (invariant, _) = preprocess_helper(&mut m.vector_selector, start_ms, end_ms);
            (invariant, false)
        }
        Expr::Subquery(s) => {
            let (invariant, _) = preprocess_helper(&mut s.expr, start_ms, end_ms);
            if invariant {
                *s.expr = step_invariant(s.expr.as_ref().clone());
            }
            if s.start_or_end == ItemType::Start {
                s.timestamp = Some(start_ms);
            } else if s.start_or_end == ItemType::End {
                s.timestamp = Some(end_ms);
            }
            (s.timestamp.is_some(), false)
        }
        Expr::Paren(p) => preprocess_helper(&mut p.expr, start_ms, end_ms),
        Expr::Unary(u) => preprocess_helper(&mut u.expr, start_ms, end_ms),
        Expr::StringLiteral(_) | Expr::NumberLiteral(_) => (true, false),
        Expr::Duration(_) => (true, false),
        Expr::StepInvariant(s) => preprocess_helper(&mut s.expr, start_ms, end_ms),
    }
}

fn unwrap_paren_expr(expr: &mut Expr) {
    while let Expr::Paren(p) = expr {
        *expr = p.expr.as_ref().clone();
    }
}

fn unwrap_paren(expr: &mut Option<Box<Expr>>) {
    if let Some(e) = expr {
        let mut inner = e.as_ref().clone();
        unwrap_paren_expr(&mut inner);
        **e = inner;
    }
}

fn step_invariant(expr: Expr) -> Expr {
    Expr::StepInvariant(Box::new(crate::ast::StepInvariantExpr {
        expr: Box::new(expr),
    }))
}

pub fn find_min_max_time_for_info(
    expr: &Expr,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
    lookback_delta_ms: i64,
) -> (i64, i64) {
    let stmt = EvalStmt {
        expr: expr.clone(),
        start_ms,
        end_ms,
        interval_ms: step_ms,
        lookback_delta_ms,
    };
    find_min_max_time(&stmt)
}

pub fn find_min_max_time_public(stmt: &EvalStmt) -> (i64, i64) {
    find_min_max_time(stmt)
}

pub fn set_offset_for_at_modifier_public(eval_time: i64, expr: &mut Expr) {
    set_offset_for_at_modifier(eval_time, expr);
}

pub fn detect_histogram_stats_decoding_public(expr: &mut Expr) {
    detect_histogram_stats_decoding(expr);
}

pub fn vector_elem_binop_public(
    op: ItemType,
    lhs: &Sample,
    rhs: &Sample,
    return_bool: bool,
    warnings: &mut Annotations,
) -> Result<Option<Sample>, EngineError> {
    let result = vector_elem_binop(
        op,
        lhs,
        rhs,
        return_bool,
        warnings,
        PositionRange::default(),
    )?;
    Ok(match result {
        ElemBinop::Keep(sample) => Some(sample),
        ElemBinop::Failed(sample) => sample,
        ElemBinop::Drop => None,
    })
}

pub fn subquery_time_range(
    parent_start: i64,
    parent_end: i64,
    parent_interval: i64,
    offset_ms: i64,
    range_ms: i64,
    subquery_interval: i64,
    fixed: bool,
) -> (i64, i64) {
    let interval = if subquery_interval > 0 {
        subquery_interval
    } else {
        1
    };
    let end = if fixed {
        parent_start
    } else if parent_interval > 0 {
        parent_start + ((parent_end - parent_start) / parent_interval) * parent_interval
    } else {
        parent_end
    };
    let boundary = parent_start - offset_ms - range_ms;
    let mut start = interval * (boundary / interval);
    if start <= boundary {
        start += interval;
    }
    (start, end - offset_ms)
}

#[cfg(test)]
mod info_error_source_tests {
    use std::sync::Arc;

    use mimir_common::errors::{go_find, promql, PlainError};
    use mimir_tsdb::labels::{Labels, METRIC_NAME};
    use mimir_tsdb::matcher::LabelMatcher;

    use super::*;
    use crate::engine::storage::{
        ChunkIterator, Querier, Queryable, Sample, SampleValueKind, SelectHints, Series, SeriesSet,
        VecSeriesSet,
    };

    #[derive(Clone)]
    enum InfoFailMode {
        SetErr,
        IterErr,
    }

    struct InfoFailQueryable(InfoFailMode);
    struct InfoFailQuerier(InfoFailMode);

    struct StaticSeries {
        labels: Labels,
        samples: Vec<Sample>,
        iter_err: Option<(String, Arc<dyn std::error::Error + Send + Sync>)>,
    }

    struct StaticIter {
        samples: Vec<Sample>,
        idx: isize,
        iter_err: Option<(String, Arc<dyn std::error::Error + Send + Sync>)>,
    }

    impl ChunkIterator for StaticIter {
        fn next(&mut self) -> SampleValueKind {
            let next = self.idx + 1;
            if (next as usize) >= self.samples.len() {
                return SampleValueKind::None;
            }
            self.idx = next;
            self.samples[next as usize].kind()
        }

        fn seek(&mut self, t: i64) -> SampleValueKind {
            loop {
                let kind = self.next();
                if kind == SampleValueKind::None || self.at().t >= t {
                    return kind;
                }
            }
        }

        fn at(&self) -> Sample {
            self.samples[self.idx as usize].clone()
        }

        fn err(&self) -> Option<String> {
            self.iter_err.as_ref().map(|(msg, _)| msg.clone())
        }

        fn err_source(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
            self.iter_err.as_ref().map(|(_, src)| Arc::clone(src))
        }
    }

    impl Series for StaticSeries {
        fn labels(&self) -> &Labels {
            &self.labels
        }

        fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
            Box::new(StaticIter {
                samples: self.samples.clone(),
                idx: -1,
                iter_err: self.iter_err.clone(),
            })
        }
    }

    struct ErrSourceSet {
        msg: String,
        src: Arc<dyn std::error::Error + Send + Sync>,
    }

    impl SeriesSet for ErrSourceSet {
        fn next(&mut self) -> bool {
            false
        }
        fn at(&self) -> &dyn Series {
            unreachable!()
        }
        fn err(&self) -> Option<String> {
            Some(self.msg.clone())
        }
        fn err_source(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
            Some(Arc::clone(&self.src))
        }
    }

    impl Queryable for InfoFailQueryable {
        fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
            Ok(Box::new(InfoFailQuerier(self.0.clone())))
        }
    }

    impl Querier for InfoFailQuerier {
        fn select(&self, sort: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
            self.select_with_hints(sort, &SelectHints::default(), matchers)
        }

        fn select_with_hints(
            &self,
            _sort: bool,
            hints: &SelectHints,
            _matchers: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            if hints.func != "info" {
                let s: Box<dyn Series> = Box::new(StaticSeries {
                    labels: Labels::from_pairs([(METRIC_NAME, "metric"), ("job", "api")]),
                    samples: vec![Sample {
                        t: 1_000,
                        st: 0,
                        f: 1.0,
                        h: None,
                        fh: None,
                    }],
                    iter_err: None,
                });
                return Box::new(VecSeriesSet::new(vec![s]));
            }
            let typed: Arc<dyn std::error::Error + Send + Sync> = Arc::new(
                promql::ErrStorage::new(PlainError::new("info store failed")),
            );
            match self.0 {
                InfoFailMode::SetErr => Box::new(ErrSourceSet {
                    msg: typed.to_string(),
                    src: typed,
                }),
                InfoFailMode::IterErr => {
                    let s: Box<dyn Series> = Box::new(StaticSeries {
                        labels: Labels::from_pairs([(METRIC_NAME, "target_info"), ("job", "api")]),
                        samples: Vec::new(),
                        iter_err: Some((typed.to_string(), typed)),
                    });
                    Box::new(VecSeriesSet::new(vec![s]))
                }
            }
        }
    }

    #[test]
    fn info_preserves_storage_error_source_on_set_and_iterator_errors() {
        let engine = Engine::new(EngineOpts {
            enable_experimental_functions: true,
            ..EngineOpts::default()
        });
        for mode in [InfoFailMode::SetErr, InfoFailMode::IterErr] {
            let queryable: Arc<dyn Queryable> = Arc::new(InfoFailQueryable(mode));
            let query = engine
                .new_instant_query(queryable, None, "info(metric)", 1_000)
                .unwrap();
            let res = query.exec();
            assert!(matches!(res.error, Some(EngineError::Storage(_))));
            let src = res
                .error_source
                .expect("info() must preserve error_source for storage errors");
            assert!(
                go_find::<promql::ErrStorage>(src.as_ref()).is_some(),
                "expected ErrStorage in error_source, got {src}"
            );
        }
    }
}
