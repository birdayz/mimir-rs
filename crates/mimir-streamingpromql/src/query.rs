//! Top-level PromQL query execution.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/query.go.

use std::sync::Arc;

use crate::engine::QueryTracker;
use mimir_promql::{EvalStmt, Expr, ValueType};
use mimir_proto::client::streaming::InflightMemoryConsumptionTracker;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::compat::{PromLabel, PromLabels};
use mimir_tsdb::labels::Labels;

use crate::evaluator::{EvaluationObserver, EvaluationSummary, Evaluator, NodeCompletionInfo};
use crate::planning::Node;
use crate::result::{
    PromString, QueryErrorKind, QueryResult, QueryStats, Sample, Scalar, Series, Value,
};
use crate::types::{
    pool::{put_fpoint_slice, put_hpoint_slice, put_series_metadata_slice},
    Annotations, Error, FPoint, HPoint, InstantVectorSeriesData, OperatorEvaluationStats,
    QueryTimeRange, RangeVectorStepData, ScalarData, SeriesMetadata,
};

pub struct Query {
    pub(crate) evaluator: Option<Evaluator>,
    pub(crate) statement: EvalStmt,
    pub(crate) original_expression: String,
    pub(crate) time_range: QueryTimeRange,
    pub(crate) top_level_value_type: ValueType,
    pub(crate) lookback_delta_ms: i64,
    pub(crate) enable_delayed_name_removal: bool,
    pub(crate) enable_per_step_stats: bool,
    pub(crate) max_fetched_series_per_query: u64,
    pub(crate) memory_tracker: Arc<MemoryConsumptionTracker>,
    pub(crate) memory_tracker_factory: Option<Arc<InflightMemoryConsumptionTracker>>,
    pub(crate) active_query_tracker: Option<Arc<dyn QueryTracker>>,
    pub(crate) result: QueryResult,
    pub(crate) executed: bool,
    pub(crate) closed: bool,
    pub(crate) estimated_peak_memory_consumption:
        Option<mimir_common::native_histogram::SingleHistogram>,
    pub(crate) post_processors: Vec<Arc<dyn QueryPostProcessor>>,
    pub(crate) query_context: Option<crate::planning::QueryContext>,
}

/// Go `QueryPostProcessor`: invoked once after a query has executed successfully, for example to
/// populate a cache from the query stats. Not invoked if the query fails; must not modify the
/// result.
pub trait QueryPostProcessor: Send + Sync {
    fn post_process(
        &self,
        ctx: Option<&crate::planning::QueryContext>,
        original_expression: &str,
    ) -> Result<(), String>;
}

impl Query {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        evaluator: Evaluator,
        expression: Expr,
        original_expression: String,
        time_range: QueryTimeRange,
        top_level_value_type: ValueType,
        lookback_delta_ms: i64,
        enable_delayed_name_removal: bool,
        enable_per_step_stats: bool,
        max_fetched_series_per_query: u64,
        memory_tracker: Arc<MemoryConsumptionTracker>,
        memory_tracker_factory: Arc<InflightMemoryConsumptionTracker>,
        active_query_tracker: Arc<dyn QueryTracker>,
    ) -> Self {
        let statement = EvalStmt {
            expr: expression,
            start_ms: time_range.start_t,
            end_ms: time_range.end_t,
            interval_ms: if time_range.is_instant {
                0
            } else {
                time_range.interval_milliseconds
            },
            lookback_delta_ms,
        };
        Self {
            evaluator: Some(evaluator),
            statement,
            original_expression,
            time_range,
            top_level_value_type,
            lookback_delta_ms,
            enable_delayed_name_removal,
            enable_per_step_stats,
            max_fetched_series_per_query,
            memory_tracker,
            memory_tracker_factory: Some(memory_tracker_factory),
            active_query_tracker: Some(active_query_tracker),
            result: QueryResult::default(),
            executed: false,
            closed: false,
            estimated_peak_memory_consumption: None,
            post_processors: Vec::new(),
            query_context: None,
        }
    }

    pub fn exec(&mut self) -> QueryResult {
        self.exec_mut();
        self.result.clone()
    }

    pub fn execute(&mut self) -> &QueryResult {
        self.exec_mut();
        &self.result
    }

    fn exec_mut(&mut self) {
        if self.executed || self.closed {
            return;
        }
        self.executed = true;
        self.result = QueryResult::default();

        let Some(mut evaluator) = self.evaluator.take() else {
            self.result.error = Some("query has no evaluator".into());
            return;
        };

        let mut observer = QueryObserver {
            time_range: self.time_range,
            max_fetched_series_per_query: self.max_fetched_series_per_query,
            memory_tracker: Arc::clone(&self.memory_tracker),
            series_metadata: Vec::new(),
            vector: Vec::new(),
            matrix: Vec::new(),
            scalar: None,
            string: None,
            annotations: Annotations::new(),
            result_is_vector: self.time_range.is_instant
                && self.top_level_value_type == ValueType::Vector,
            total_series: 0,
            stats: QueryStats::default(),
            enable_per_step_stats: self.enable_per_step_stats,
        };

        let evaluation_tracker_id = self.active_query_tracker.as_ref().and_then(|tracker| {
            tracker
                .insert(&self.original_expression, "evaluation", self.time_range)
                .ok()
        });
        let evaluation_tracker = Arc::clone(&self.memory_tracker);
        let evaluation_result =
            mimir_proto::client::streaming::with_memory_tracker_sync(evaluation_tracker, || {
                evaluator.evaluate(&mut observer)
            });
        match evaluation_result {
            Ok(()) => {
                let finish_result = if self.enable_delayed_name_removal
                    && self.time_range.is_instant
                    && self.top_level_value_type == ValueType::Matrix
                {
                    merge_matrix_series_with_same_labelset(
                        &mut observer.matrix,
                        &self.memory_tracker,
                    )
                } else {
                    Ok(())
                };
                if let Err(error) = finish_result {
                    self.set_execution_error(&error);
                    release_value(&mut self.result.value, &self.memory_tracker);
                    self.result.value = Value::Matrix(Vec::new());
                    observer.release();
                } else {
                    self.result.value = observer.value();
                }
                let (warnings, infos) =
                    observer
                        .annotations
                        .as_strings(&self.original_expression, 0, 0);
                self.result.warnings = warnings;
                self.result.infos = infos;
            }
            Err(error) => {
                self.set_execution_error(&error);
                observer.release();
            }
        }
        release_series_metadata(&mut observer.series_metadata, &self.memory_tracker);
        if let (Some(tracker), Some(id)) = (&self.active_query_tracker, evaluation_tracker_id) {
            tracker.delete(id);
        }
        self.result.stats = observer.stats;
        self.result.stats.peak_estimated_memory_bytes = self
            .memory_tracker
            .peak_estimated_memory_consumption_bytes();
        if let Some(histogram) = &self.estimated_peak_memory_consumption {
            histogram.observe(self.result.stats.peak_estimated_memory_bytes as f64);
        }
        evaluator.release_resources();
        self.evaluator = Some(evaluator);
        if self.result.error.is_none() {
            for post_processor in &self.post_processors {
                if let Err(err) = post_processor
                    .post_process(self.query_context.as_ref(), &self.original_expression)
                {
                    self.result.value = Default::default();
                    self.result.error = Some(format!("post-processing query failed: {err}"));
                    break;
                }
            }
        }
        if self.result.error.is_some() {
            self.deregister_memory_tracker();
        }
    }

    fn set_execution_error(&mut self, error: &crate::types::Error) {
        self.result.error = Some(error.to_string());
        self.result.error_kind = match error {
            crate::types::Error::Timeout(_) => QueryErrorKind::Timeout,
            crate::types::Error::Canceled(_) => QueryErrorKind::Canceled,
            _ => QueryErrorKind::Other,
        };
        if let crate::types::Error::NotSupported(reason) = error {
            self.result.not_supported_reason =
                Some(crate::engine::strip_not_supported_prefix(reason.clone()));
        }
    }

    pub fn memory_tracker(&self) -> &Arc<MemoryConsumptionTracker> {
        &self.memory_tracker
    }

    fn deregister_memory_tracker(&self) {
        if let Some(factory) = &self.memory_tracker_factory {
            factory.deregister(&self.memory_tracker);
        }
    }

    fn release_retained_memory(&mut self) {
        if let Some(evaluator) = &mut self.evaluator {
            evaluator.release_resources();
        }
    }

    pub fn statement(&self) -> &EvalStmt {
        &self.statement
    }

    pub fn stats(&self) -> &QueryStats {
        &self.result.stats
    }

    pub fn node_costs(&self) -> &[crate::types::NodeQueryCost] {
        &self.result.stats.node_costs
    }

    pub fn result(&self) -> &QueryResult {
        &self.result
    }

    pub fn original_expression(&self) -> &str {
        &self.original_expression
    }

    pub fn top_level_value_type(&self) -> ValueType {
        self.top_level_value_type
    }

    pub fn time_range(&self) -> QueryTimeRange {
        self.time_range
    }

    pub fn lookback_delta_ms(&self) -> i64 {
        self.lookback_delta_ms
    }

    /// The evaluator's cancellation flag; `exec` consumes the evaluator, so a cancel hook has
    /// to be taken before it runs. `None` once the query is closed.
    pub fn cancellation_token(&self) -> Option<Arc<std::sync::atomic::AtomicBool>> {
        self.evaluator.as_ref().map(Evaluator::cancellation_token)
    }

    pub fn cancel(&mut self) {
        if let Some(evaluator) = &self.evaluator {
            evaluator.cancel();
        }
    }

    pub fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if let Some(mut evaluator) = self.evaluator.take() {
            evaluator.close();
        }
        release_value(&mut self.result.value, &self.memory_tracker);
        self.result.value = Value::Vector(Vec::new());
        self.release_retained_memory();
        self.deregister_memory_tracker();
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }
}

impl Drop for Query {
    fn drop(&mut self) {
        self.close();
    }
}

struct QueryObserver {
    time_range: QueryTimeRange,
    max_fetched_series_per_query: u64,
    memory_tracker: Arc<MemoryConsumptionTracker>,
    series_metadata: Vec<SeriesMetadata>,
    vector: Vec<Sample>,
    matrix: Vec<Series>,
    scalar: Option<Scalar>,
    string: Option<PromString>,
    annotations: Annotations,
    result_is_vector: bool,
    total_series: u64,
    stats: QueryStats,
    enable_per_step_stats: bool,
}

impl QueryObserver {
    fn value(&mut self) -> Value {
        if !self.matrix.is_empty() {
            self.matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
            return Value::Matrix(std::mem::take(&mut self.matrix));
        }
        if !self.vector.is_empty() {
            return Value::Vector(std::mem::take(&mut self.vector));
        }
        if let Some(string) = self.string.take() {
            return Value::String(string);
        }
        if let Some(scalar) = self.scalar.take() {
            return Value::Scalar(scalar);
        }
        if self.result_is_vector {
            return Value::Vector(Vec::new());
        }
        Value::Matrix(Vec::new())
    }

    fn release(&mut self) {
        release_series_metadata(&mut self.series_metadata, &self.memory_tracker);
        for sample in &mut self.vector {
            self.memory_tracker
                .decrease_memory_consumption_for_labels(&labels_to_prom(&sample.metric));
        }
        for series in &mut self.matrix {
            self.memory_tracker
                .decrease_memory_consumption_for_labels(&labels_to_prom(&series.metric));
            release_series(series, &self.memory_tracker);
        }
        self.vector.clear();
        self.matrix.clear();
    }
}

impl EvaluationObserver for QueryObserver {
    fn series_metadata_evaluated(
        &mut self,
        _node: &dyn Node,
        mut series: Vec<SeriesMetadata>,
    ) -> Result<(), Error> {
        if self.max_fetched_series_per_query > 0 {
            self.total_series = self.total_series.saturating_add(series.len() as u64);
            if self.total_series > self.max_fetched_series_per_query {
                put_series_metadata_slice(&mut series, &self.memory_tracker);
                return Err(Error::Limit(format!(
                    "the query exceeded the maximum number of series fetched by a single query (limit: {})",
                    self.max_fetched_series_per_query
                )));
            }
        }
        release_series_metadata(&mut self.series_metadata, &self.memory_tracker);
        self.series_metadata = series;
        Ok(())
    }

    fn instant_vector_series_data_evaluated(
        &mut self,
        _node: &dyn Node,
        series_index: usize,
        _series_count: usize,
        mut data: InstantVectorSeriesData,
    ) -> Result<(), Error> {
        if data.floats.is_empty() && data.histograms.is_empty() {
            put_fpoint_slice(&mut data.floats, &self.memory_tracker);
            put_hpoint_slice(&mut data.histograms, &self.memory_tracker);
            return Ok(());
        }
        let Some(series) = self.series_metadata.get_mut(series_index) else {
            put_fpoint_slice(&mut data.floats, &self.memory_tracker);
            put_hpoint_slice(&mut data.histograms, &self.memory_tracker);
            return Err(Error::Message(format!(
                "series index {series_index} out of range"
            )));
        };
        let metadata = std::mem::take(series);
        if self.result_is_vector {
            if data.floats.len() + data.histograms.len() != 1 {
                self.memory_tracker
                    .decrease_memory_consumption_for_labels(&labels_to_prom(&metadata.labels));
                put_fpoint_slice(&mut data.floats, &self.memory_tracker);
                put_hpoint_slice(&mut data.histograms, &self.memory_tracker);
                return Err(Error::Message(format!(
                    "expected exactly one sample for series {}, but got {} floats, {} histograms",
                    metadata.labels,
                    data.floats.len(),
                    data.histograms.len()
                )));
            }
            if let Some(point) = data.floats.pop() {
                self.vector.push(Sample {
                    metric: metadata.labels,
                    t: point.t,
                    f: point.f,
                    h: None,
                });
            } else if let Some(point) = data.histograms.pop() {
                self.vector.push(Sample {
                    metric: metadata.labels,
                    t: point.t,
                    f: 0.0,
                    h: point.h,
                });
            }
            put_fpoint_slice(&mut data.floats, &self.memory_tracker);
            put_hpoint_slice(&mut data.histograms, &self.memory_tracker);
        } else {
            self.matrix.push(Series {
                metric: metadata.labels,
                floats: std::mem::take(&mut data.floats),
                histograms: std::mem::take(&mut data.histograms),
            });
        }
        Ok(())
    }

    fn range_vector_step_samples_evaluated(
        &mut self,
        _node: &dyn Node,
        series_index: usize,
        step_index: usize,
        step: &RangeVectorStepData,
    ) -> Result<(), Error> {
        if step_index != 0 {
            return Err(Error::Message(format!(
                "unexpected step index for range vector result: {step_index}"
            )));
        }
        let has_floats = step.floats.as_ref().is_some_and(|points| points.any());
        let has_histograms = step.histograms.as_ref().is_some_and(|points| points.any());
        if !has_floats && !has_histograms {
            return Ok(());
        }
        let mut floats = step
            .floats
            .as_ref()
            .map(|points| points.copy_points(&self.memory_tracker))
            .transpose()?
            .unwrap_or_default();
        let mut histograms = match step
            .histograms
            .as_ref()
            .map(|points| points.copy_points(&self.memory_tracker))
            .transpose()
        {
            Ok(histograms) => histograms.unwrap_or_default(),
            Err(error) => {
                put_fpoint_slice(&mut floats, &self.memory_tracker);
                return Err(error);
            }
        };
        let Some(metadata) = self.series_metadata.get_mut(series_index) else {
            put_fpoint_slice(&mut floats, &self.memory_tracker);
            put_hpoint_slice(&mut histograms, &self.memory_tracker);
            return Err(Error::Message(format!(
                "series index {series_index} out of range"
            )));
        };
        let metadata = std::mem::take(metadata);
        self.matrix.push(Series {
            metric: metadata.labels,
            floats: std::mem::take(&mut floats),
            histograms: std::mem::take(&mut histograms),
        });
        Ok(())
    }

    fn scalar_evaluated(&mut self, _node: &dyn Node, mut data: ScalarData) -> Result<(), Error> {
        if self.time_range.is_instant {
            let point = data.samples.first().copied().unwrap_or_default();
            self.scalar = Some(Scalar {
                t: point.t,
                v: point.f,
            });
            put_fpoint_slice(&mut data.samples, &self.memory_tracker);
        } else {
            self.matrix = vec![Series {
                metric: Labels::empty(),
                floats: std::mem::take(&mut data.samples),
                histograms: Vec::new(),
            }];
        }
        Ok(())
    }

    fn string_evaluated(&mut self, _node: &dyn Node, value: &str) -> Result<(), Error> {
        self.string = Some(PromString {
            t: self.time_range.start_t,
            v: value.to_string(),
        });
        Ok(())
    }

    fn evaluation_completed(&mut self, summary: &mut EvaluationSummary) -> Result<(), Error> {
        let Some(NodeCompletionInfo {
            annotations,
            mut stats,
        }) = summary.completed_nodes.remove(&0)
        else {
            return Err(Error::Message(format!(
                "expected exactly one node completion info entry, but got {}",
                summary.completed_nodes.len()
            )));
        };
        self.annotations = annotations;
        let (samples, node_costs) = match stats.try_finalize_and_compute_prometheus_stats() {
            Ok(result) => result,
            Err(error) => {
                stats.close();
                return Err(error);
            }
        };
        let mut samples = samples;
        samples.enable_per_step_stats = self.enable_per_step_stats;
        self.stats = QueryStats {
            samples,
            node_costs,
            peak_estimated_memory_bytes: 0,
        };
        stats.close();
        Ok(())
    }
}

fn labels_to_prom(labels: &Labels) -> PromLabels {
    PromLabels {
        labels: labels
            .iter()
            .map(|(name, value)| PromLabel {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect(),
    }
}

fn release_series_metadata(metadata: &mut Vec<SeriesMetadata>, tracker: &MemoryConsumptionTracker) {
    if metadata.is_empty() {
        return;
    }
    put_series_metadata_slice(metadata, tracker);
}

fn release_series(series: &mut Series, tracker: &MemoryConsumptionTracker) {
    put_fpoint_slice(&mut series.floats, tracker);
    put_hpoint_slice(&mut series.histograms, tracker);
}

fn release_value(value: &mut Value, tracker: &MemoryConsumptionTracker) {
    match value {
        Value::Vector(samples) => {
            for sample in samples.iter() {
                tracker.decrease_memory_consumption_for_labels(&labels_to_prom(&sample.metric));
            }
            samples.clear();
        }
        Value::Matrix(series) => {
            for item in series.iter_mut() {
                tracker.decrease_memory_consumption_for_labels(&labels_to_prom(&item.metric));
                release_series(item, tracker);
            }
            series.clear();
        }
        Value::Scalar(_) | Value::String(_) => {}
    }
}

fn merge_matrix_series_with_same_labelset(
    matrix: &mut Vec<Series>,
    tracker: &MemoryConsumptionTracker,
) -> Result<(), Error> {
    if matrix
        .windows(2)
        .all(|window| window[0].metric != window[1].metric)
    {
        return Ok(());
    }
    matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
    let mut merged: Vec<Series> = Vec::with_capacity(matrix.len());
    for mut series in matrix.drain(..) {
        if let Some(last) = merged.last_mut() {
            if last.metric == series.metric {
                last.floats.append(&mut series.floats);
                last.histograms.append(&mut series.histograms);
                last.floats.sort_by_key(|point| point.t);
                last.histograms.sort_by_key(|point| point.t);
                if last.floats.windows(2).any(|w| w[0].t == w[1].t)
                    || last.histograms.windows(2).any(|w| w[0].t == w[1].t)
                {
                    return Err(Error::Message(
                        "vector cannot contain metrics with the same labelset".into(),
                    ));
                }
                let mut fi = 0;
                let mut hi = 0;
                while fi < last.floats.len() && hi < last.histograms.len() {
                    if last.floats[fi].t == last.histograms[hi].t {
                        return Err(Error::Message(
                            "vector cannot contain metrics with the same labelset".into(),
                        ));
                    }
                    if last.floats[fi].t < last.histograms[hi].t {
                        fi += 1;
                    } else {
                        hi += 1;
                    }
                }
                tracker.decrease_memory_consumption_for_labels(&labels_to_prom(&series.metric));
                continue;
            }
        }
        merged.push(series);
    }
    *matrix = merged;
    Ok(())
}

pub fn result_to_vector(result: &QueryResult) -> Option<&[Sample]> {
    result.value.as_vector()
}

pub fn result_to_matrix(result: &QueryResult) -> Option<&[Series]> {
    result.value.as_matrix()
}

pub type QueryValue = Value;
pub type InstantVectorSeriesDataAlias = InstantVectorSeriesData;
pub type FPointAlias = FPoint;
pub type HPointAlias = HPoint;
pub type OperatorEvaluationStatsAlias = OperatorEvaluationStats;
