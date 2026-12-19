//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/histogram_function.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::labels::{LabelsBuilder, METRIC_NAME};

use super::histogram_group::{sort_groups, Bucket, Buckets, HistogramGrouper};
use super::quantile::{bucket_fraction, bucket_quantile, histogram_fraction, histogram_quantile};
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{
    append_series_metadata, InstantVectorSeriesData, QueryTimeRange, SeriesMetadata,
};
use crate::types::operator::{
    InstantVectorOperator, Matcher, Operator, PrepareParams, ScalarOperator, SeriesOperator,
    StringOperator, EOS,
};
use crate::types::pool::{
    get_fpoint_slice, get_series_metadata_slice, put_fpoint_slice, put_hpoint_slice,
    put_series_metadata_slice,
};
use crate::types::stats::{finalize_and_combine, OperatorEvaluationStats};

trait HistogramFunctionImpl: Send {
    fn load_arguments(&mut self) -> Result<(), Error>;
    fn compute_classic(
        &mut self,
        point_index: usize,
        buckets: &mut Buckets,
        metric_name: &str,
    ) -> f64;
    fn compute_native(
        &mut self,
        point_index: usize,
        h: &mimir_tsdb::chunkenc::FloatHistogram,
        metric_name: &str,
    ) -> (f64, Annotations);
    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error>;
    fn after_prepare(&mut self) -> Result<(), Error>;
    fn finished_reading(&mut self) -> Result<(), Error>;
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error>;
    fn close(&mut self);
}

pub struct HistogramFunction {
    grouper: HistogramGrouper,
    func: Box<dyn HistogramFunctionImpl>,
    expression_position: PositionRange,
    remaining_groups: Vec<usize>,
    next_group_idx: usize,
}

impl HistogramFunction {
    pub fn new_quantile(
        ph_arg: Box<dyn ScalarOperator>,
        inner: Box<dyn InstantVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
        time_range: QueryTimeRange,
        enable_delayed_name_removal: bool,
    ) -> Self {
        let inner_expression_position = inner.expression_position();
        let grouper = HistogramGrouper::new(
            inner,
            tracker.clone(),
            time_range,
            enable_delayed_name_removal,
        );
        Self {
            grouper,
            func: Box::new(HistogramQuantileImpl {
                ph_arg,
                ph_values: Vec::new(),
                tracker,
                annotations: Annotations::new(),
                inner_expression_position,
            }),
            expression_position,
            remaining_groups: Vec::new(),
            next_group_idx: 0,
        }
    }

    pub fn new_fraction(
        lower: Box<dyn ScalarOperator>,
        upper: Box<dyn ScalarOperator>,
        inner: Box<dyn InstantVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
        time_range: QueryTimeRange,
        enable_delayed_name_removal: bool,
    ) -> Self {
        let inner_expression_position = inner.expression_position();
        let grouper = HistogramGrouper::new(
            inner,
            tracker.clone(),
            time_range,
            enable_delayed_name_removal,
        );
        Self {
            grouper,
            func: Box::new(HistogramFractionImpl {
                lower_arg: lower,
                upper_arg: upper,
                lower_values: Vec::new(),
                upper_values: Vec::new(),
                tracker,
                inner_expression_position,
            }),
            expression_position,
            remaining_groups: Vec::new(),
            next_group_idx: 0,
        }
    }

    fn metadata_for_group(&self, labels: &mimir_tsdb::labels::Labels) -> SeriesMetadata {
        if self.grouper.enable_delayed_name_removal {
            SeriesMetadata {
                labels: labels.clone(),
                drop_name: true,
            }
        } else {
            SeriesMetadata {
                labels: labels.drop_reserved(|name| name == METRIC_NAME),
                drop_name: false,
            }
        }
    }
}

impl Operator for HistogramFunction {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.grouper.release_all();
        self.func.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.func.prepare(params, tracker.clone())?;
        self.grouper.inner.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.func.after_prepare()?;
        self.grouper.inner.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.grouper.release_all();
        self.func.finished_reading()?;
        self.grouper.inner.finished_reading()
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let (mut stats, child) = self.func.finalize()?;
        let inner_stats = self.grouper.inner.finalize()?;
        stats.add(&inner_stats.0)?;
        let mut annotations = self.grouper.annotations.clone();
        annotations.merge(&child);
        annotations.merge(&inner_stats.1);
        Ok((stats, annotations))
    }
}

impl SeriesOperator for HistogramFunction {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.func.load_arguments()?;
        let mut inner_series = self.grouper.inner.series_metadata(matchers, tracker)?;
        if inner_series.is_empty() {
            put_series_metadata_slice(&mut inner_series, &self.grouper.memory_consumption_tracker);
            return Ok(Vec::new());
        }
        let mut groups = match self.grouper.build_groups(&inner_series) {
            Ok(groups) => groups,
            Err(err) => {
                put_series_metadata_slice(
                    &mut inner_series,
                    &self.grouper.memory_consumption_tracker,
                );
                return Err(err);
            }
        };
        put_series_metadata_slice(&mut inner_series, &self.grouper.memory_consumption_tracker);
        sort_groups(&mut groups, &self.grouper.groups);
        let mut metadata =
            get_series_metadata_slice(groups.len(), &self.grouper.memory_consumption_tracker)?;
        for group in groups {
            let metadata_for_group = self.metadata_for_group(&group.labels);
            append_series_metadata(
                &mut metadata,
                &[metadata_for_group],
                &self.grouper.memory_consumption_tracker,
            )?;
            self.remaining_groups.push(group.group);
        }
        Ok(metadata)
    }
}

impl InstantVectorOperator for HistogramFunction {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.next_group_idx >= self.remaining_groups.len() {
            return Err(EOS);
        }
        let group_idx = self.remaining_groups[self.next_group_idx];
        self.next_group_idx += 1;
        self.grouper.accumulate_until_group_complete(group_idx)?;
        let last_input_series_idx = self.grouper.groups[group_idx].last_input_series_idx;
        let metric_name = self.grouper.metric_name_for_series(last_input_series_idx);
        let annotations = std::cell::RefCell::new(Annotations::new());
        let mut compute =
            |point_idx: usize, input: super::histogram_group::OutputInput<'_>| match input {
                super::histogram_group::OutputInput::Classic(buckets) => {
                    let value = self.func.compute_classic(point_idx, buckets, &metric_name);
                    Ok((value, true))
                }
                super::histogram_group::OutputInput::Native(h) => {
                    let (value, annos) = self.func.compute_native(point_idx, h, &metric_name);
                    annotations.borrow_mut().merge(&annos);
                    Ok((value, true))
                }
            };
        let floats = self
            .grouper
            .compute_output_points(group_idx, &mut compute)?;
        self.grouper.annotations.merge(&annotations.into_inner());
        self.grouper.release_group(group_idx);
        Ok(InstantVectorSeriesData {
            floats,
            histograms: Vec::new(),
        })
    }
}

struct HistogramQuantileImpl {
    ph_arg: Box<dyn ScalarOperator>,
    ph_values: Vec<crate::types::data::FPoint>,
    tracker: Arc<MemoryConsumptionTracker>,
    annotations: Annotations,
    inner_expression_position: PositionRange,
}

impl HistogramFunctionImpl for HistogramQuantileImpl {
    fn load_arguments(&mut self) -> Result<(), Error> {
        self.ph_values = self.ph_arg.get_values()?.samples;
        for p in &self.ph_values {
            if p.f.is_nan() || !(0.0..=1.0).contains(&p.f) {
                self.annotations
                    .add(crate::types::annotations::new_invalid_quantile_warning(
                        p.f,
                        self.ph_arg.expression_position(),
                    ));
            }
        }
        Ok(())
    }

    fn compute_classic(
        &mut self,
        point_index: usize,
        buckets: &mut Buckets,
        metric_name: &str,
    ) -> f64 {
        let ph = self
            .ph_values
            .get(point_index)
            .map(|p| p.f)
            .unwrap_or(f64::NAN);
        let mut converted: Vec<super::quantile::Bucket> = buckets
            .iter()
            .map(|b| super::quantile::Bucket {
                upper_bound: b.upper_bound,
                count: b.count,
            })
            .collect();
        let (quantile, forced, _, _, _, _) = bucket_quantile(ph, &mut converted);
        if forced {
            self.annotations.add(
                crate::types::annotations::new_histogram_quantile_forced_monotonicity_info(
                    metric_name,
                    self.inner_expression_position,
                    0,
                    0.0,
                    0.0,
                    0.0,
                ),
            );
        }
        quantile
    }

    fn compute_native(
        &mut self,
        point_index: usize,
        h: &mimir_tsdb::chunkenc::FloatHistogram,
        metric_name: &str,
    ) -> (f64, Annotations) {
        let ph = self
            .ph_values
            .get(point_index)
            .map(|p| p.f)
            .unwrap_or(f64::NAN);
        histogram_quantile(ph, h, metric_name, self.inner_expression_position)
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.ph_arg.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.ph_arg.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        put_fpoint_slice(&mut self.ph_values, &self.tracker);
        self.ph_arg.finished_reading()
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let (stats, child) = self.ph_arg.finalize()?;
        let mut annos = self.annotations.clone();
        annos.merge(&child);
        Ok((stats, annos))
    }

    fn close(&mut self) {
        self.ph_arg.close();
    }
}

struct HistogramFractionImpl {
    lower_arg: Box<dyn ScalarOperator>,
    upper_arg: Box<dyn ScalarOperator>,
    lower_values: Vec<crate::types::data::FPoint>,
    upper_values: Vec<crate::types::data::FPoint>,
    tracker: Arc<MemoryConsumptionTracker>,
    inner_expression_position: PositionRange,
}

impl HistogramFunctionImpl for HistogramFractionImpl {
    fn load_arguments(&mut self) -> Result<(), Error> {
        self.lower_values = self.lower_arg.get_values()?.samples;
        self.upper_values = self.upper_arg.get_values()?.samples;
        Ok(())
    }

    fn compute_classic(
        &mut self,
        point_index: usize,
        buckets: &mut Buckets,
        _metric_name: &str,
    ) -> f64 {
        let lower = self
            .lower_values
            .get(point_index)
            .map(|p| p.f)
            .unwrap_or(f64::NAN);
        let upper = self
            .upper_values
            .get(point_index)
            .map(|p| p.f)
            .unwrap_or(f64::NAN);
        let mut converted: Vec<super::quantile::Bucket> = buckets
            .iter()
            .map(|b| super::quantile::Bucket {
                upper_bound: b.upper_bound,
                count: b.count,
            })
            .collect();
        bucket_fraction(lower, upper, &mut converted)
    }

    fn compute_native(
        &mut self,
        point_index: usize,
        h: &mimir_tsdb::chunkenc::FloatHistogram,
        metric_name: &str,
    ) -> (f64, Annotations) {
        let lower = self
            .lower_values
            .get(point_index)
            .map(|p| p.f)
            .unwrap_or(f64::NAN);
        let upper = self
            .upper_values
            .get(point_index)
            .map(|p| p.f)
            .unwrap_or(f64::NAN);
        histogram_fraction(lower, upper, h, metric_name, self.inner_expression_position)
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.lower_arg.prepare(params, tracker.clone())?;
        self.upper_arg.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.lower_arg.after_prepare()?;
        self.upper_arg.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        put_fpoint_slice(&mut self.lower_values, &self.tracker);
        put_fpoint_slice(&mut self.upper_values, &self.tracker);
        self.lower_arg.finished_reading()?;
        self.upper_arg.finished_reading()
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let mut stats = self.lower_arg.finalize()?;
        let upper = self.upper_arg.finalize()?;
        stats.0.add(&upper.0)?;
        let mut annotations = stats.1;
        annotations.merge(&upper.1);
        Ok((stats.0, annotations))
    }

    fn close(&mut self) {
        self.lower_arg.close();
        self.upper_arg.close();
    }
}

pub struct HistogramQuantilesFunction {
    grouper: HistogramGrouper,
    quantile_args: Vec<Box<dyn ScalarOperator>>,
    quantile_label_op: Box<dyn StringOperator>,
    quantile_values: Vec<Vec<crate::types::data::FPoint>>,
    quantile_strings: Vec<Vec<String>>,
    output_labels: Vec<String>,
    remaining_groups: Vec<usize>,
    next_group_idx: usize,
    current_label_idx: usize,
    expression_position: PositionRange,
}

impl HistogramQuantilesFunction {
    pub fn new(
        quantile_args: Vec<Box<dyn ScalarOperator>>,
        quantile_label_op: Box<dyn StringOperator>,
        inner: Box<dyn InstantVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
        time_range: QueryTimeRange,
        enable_delayed_name_removal: bool,
    ) -> Self {
        Self {
            grouper: HistogramGrouper::new(inner, tracker, time_range, enable_delayed_name_removal),
            quantile_args,
            quantile_label_op,
            quantile_values: Vec::new(),
            quantile_strings: Vec::new(),
            output_labels: Vec::new(),
            remaining_groups: Vec::new(),
            next_group_idx: 0,
            current_label_idx: 0,
            expression_position,
        }
    }

    #[allow(dead_code)]
    fn quantile_for_step(&self, label_idx: usize, point_idx: usize) -> Result<(f64, bool), Error> {
        let label = self
            .output_labels
            .get(label_idx)
            .cloned()
            .unwrap_or_default();
        let mut matched: Option<usize> = None;
        for (arg_idx, strings) in self.quantile_strings.iter().enumerate() {
            if strings.get(point_idx).map(|s| s.as_str()) == Some(label.as_str()) {
                if matched.is_some() {
                    return Err("vector cannot contain metrics with the same labelset".into());
                }
                matched = Some(arg_idx);
            }
        }
        let Some(arg_idx) = matched else {
            return Ok((0.0, false));
        };
        Ok((
            self.quantile_values
                .get(arg_idx)
                .and_then(|values| values.get(point_idx))
                .map(|p| p.f)
                .unwrap_or(f64::NAN),
            true,
        ))
    }
}

impl Operator for HistogramQuantilesFunction {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }
    fn close(&mut self) {
        self.grouper.release_all();
        self.quantile_label_op.close();
        for arg in &mut self.quantile_args {
            arg.close();
        }
    }
    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.quantile_label_op.prepare(params, tracker.clone())?;
        for arg in &mut self.quantile_args {
            arg.prepare(params, tracker.clone())?;
        }
        self.grouper.inner.prepare(params, tracker)
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        self.quantile_label_op.after_prepare()?;
        for arg in &mut self.quantile_args {
            arg.after_prepare()?;
        }
        self.grouper.inner.after_prepare()
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        self.grouper.release_all();
        for values in &mut self.quantile_values {
            put_fpoint_slice(values, &self.grouper.memory_consumption_tracker);
        }
        self.quantile_values.clear();
        self.quantile_strings.clear();
        self.output_labels.clear();
        self.quantile_label_op.finished_reading()?;
        for arg in &mut self.quantile_args {
            arg.finished_reading()?;
        }
        self.grouper.inner.finished_reading()
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let mut ops: Vec<&mut dyn Operator> = Vec::new();
        ops.push(self.grouper.inner.as_mut());
        ops.push(self.quantile_label_op.as_mut());
        for arg in &mut self.quantile_args {
            ops.push(arg.as_mut());
        }
        let (stats, child) = finalize_and_combine(ops)?;
        let mut annotations = self.grouper.annotations.clone();
        annotations.merge(&child);
        Ok((stats, annotations))
    }
}

impl SeriesOperator for HistogramQuantilesFunction {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.quantile_values.clear();
        self.quantile_strings.clear();
        self.output_labels.clear();
        let mut seen = std::collections::HashSet::new();
        for arg in &mut self.quantile_args {
            let values = arg.get_values()?.samples;
            let mut strings = Vec::with_capacity(values.len());
            for p in &values {
                if p.f.is_nan() || !(0.0..=1.0).contains(&p.f) {
                    self.grouper.annotations.add(
                        crate::types::annotations::new_invalid_quantile_warning(
                            p.f,
                            arg.expression_position(),
                        ),
                    );
                }
                let label = mimir_tsdb::labels::format_openmetrics_float(p.f);
                if seen.insert(label.clone()) {
                    self.output_labels.push(label.clone());
                }
                strings.push(label);
            }
            self.quantile_values.push(values);
            self.quantile_strings.push(strings);
        }
        let mut inner_series = self.grouper.inner.series_metadata(matchers, tracker)?;
        if inner_series.is_empty() {
            put_series_metadata_slice(&mut inner_series, &self.grouper.memory_consumption_tracker);
            return Ok(Vec::new());
        }
        let mut groups = match self.grouper.build_groups(&inner_series) {
            Ok(groups) => groups,
            Err(err) => {
                put_series_metadata_slice(
                    &mut inner_series,
                    &self.grouper.memory_consumption_tracker,
                );
                return Err(err);
            }
        };
        put_series_metadata_slice(&mut inner_series, &self.grouper.memory_consumption_tracker);
        sort_groups(&mut groups, &self.grouper.groups);
        let quantile_label = self.quantile_label_op.get_value();
        let mut builder = LabelsBuilder::new(mimir_tsdb::labels::Labels::empty());
        let mut metadata = get_series_metadata_slice(
            groups.len() * self.output_labels.len(),
            &self.grouper.memory_consumption_tracker,
        )?;
        for group in groups {
            self.remaining_groups.push(group.group);
            for label in &self.output_labels {
                let labels = if self.grouper.enable_delayed_name_removal {
                    builder.reset(group.labels.clone());
                    builder.set(&quantile_label, label);
                    builder.labels()
                } else {
                    builder.reset(group.labels.drop_reserved(|name| name == METRIC_NAME));
                    builder.set(&quantile_label, label);
                    builder.labels()
                };
                append_series_metadata(
                    &mut metadata,
                    &[SeriesMetadata {
                        labels,
                        drop_name: self.grouper.enable_delayed_name_removal,
                    }],
                    &self.grouper.memory_consumption_tracker,
                )?;
            }
        }
        Ok(metadata)
    }
}

impl InstantVectorOperator for HistogramQuantilesFunction {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.output_labels.is_empty() {
            return Err(EOS);
        }
        let group_idx = self.next_group_idx / self.output_labels.len();
        self.current_label_idx = self.next_group_idx % self.output_labels.len();
        if group_idx >= self.remaining_groups.len() {
            return Err(EOS);
        }
        let bucket_group = self.remaining_groups[group_idx];
        self.next_group_idx += 1;
        if self.current_label_idx == 0 {
            self.grouper.accumulate_until_group_complete(bucket_group)?;
        }
        let label_idx = self.current_label_idx;
        let mut ph_values = Vec::with_capacity(self.grouper.time_range.step_count);
        for point_idx in 0..self.grouper.time_range.step_count {
            ph_values.push(self.quantile_for_step(label_idx, point_idx)?);
        }
        let expression_position = self.grouper.inner.expression_position();
        let metric_name = self
            .grouper
            .metric_name_for_series(self.grouper.groups[bucket_group].last_input_series_idx);
        let mut compute_annotations = Annotations::new();
        let mut compute = |point_idx: usize, input: super::histogram_group::OutputInput<'_>| {
            match input {
                super::histogram_group::OutputInput::Classic(buckets) => {
                    let Some((ph, true)) = ph_values.get(point_idx).copied() else {
                        return Ok((0.0, false));
                    };
                    let mut converted: Vec<super::quantile::Bucket> = buckets
                        .iter()
                        .map(|b| super::quantile::Bucket {
                            upper_bound: b.upper_bound,
                            count: b.count,
                        })
                        .collect();
                    let (quantile, forced, _, _, _, _) = bucket_quantile(ph, &mut converted);
                    if forced {
                        compute_annotations.add(
                            crate::types::annotations::new_histogram_quantile_forced_monotonicity_info(
                                &metric_name,
                                expression_position,
                                0,
                                0.0,
                                0.0,
                                0.0,
                            ),
                        );
                    }
                    Ok((quantile, true))
                }
                super::histogram_group::OutputInput::Native(h) => {
                    let Some((ph, true)) = ph_values.get(point_idx).copied() else {
                        return Ok((0.0, false));
                    };
                    let (value, annos) =
                        histogram_quantile(ph, h, &metric_name, expression_position);
                    compute_annotations.merge(&annos);
                    Ok((value, true))
                }
            }
        };
        let floats = self
            .grouper
            .compute_output_points(bucket_group, &mut compute)?;
        self.grouper.annotations.merge(&compute_annotations);
        if self.current_label_idx == self.output_labels.len() - 1 {
            self.grouper.release_group(bucket_group);
        }
        Ok(InstantVectorSeriesData {
            floats,
            histograms: Vec::new(),
        })
    }
}

#[allow(dead_code)]
fn _unused(_b: Bucket, _f: Vec<crate::types::data::FPoint>) {
    let _ = get_fpoint_slice;
    let _ = put_hpoint_slice;
}
