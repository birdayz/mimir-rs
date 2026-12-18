//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/function_over_range_vector.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::annotations::{Annotation, Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, ScalarData, SeriesMetadata};
use crate::types::operator::FastFloatRangeFunc;
use crate::types::operator::{
    InstantVectorOperator, Operator, PrepareParams, RangeVectorOperator, ScalarOperator, EOS,
};
use crate::types::pool::{put_fpoint_slice, put_hpoint_slice};
use crate::types::stats::finalize_and_combine;
use crate::types::RangeVectorStepView;

use super::common::{FunctionOverRangeVectorDefinition, RangeVectorSeriesValidationFunction};

pub struct FunctionOverRangeVector {
    pub inner: Box<dyn RangeVectorOperator>,
    pub scalar_args: Vec<Box<dyn ScalarOperator>>,
    pub memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    pub func: FunctionOverRangeVectorDefinition,
    annotations: Annotations,
    scalar_args_data: Vec<ScalarData>,
    metric_names: crate::operators::metric_names::MetricNames,
    current_series_index: usize,
    time_range: QueryTimeRange,
    enable_delayed_name_removal: bool,
    expression_position: PositionRange,
    series_validation_func: Option<Box<RangeVectorSeriesValidationFunction>>,
}

impl FunctionOverRangeVector {
    pub fn new(
        inner: Box<dyn RangeVectorOperator>,
        scalar_args: Vec<Box<dyn ScalarOperator>>,
        memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
        func: FunctionOverRangeVectorDefinition,
        expression_position: PositionRange,
        time_range: QueryTimeRange,
        enable_delayed_name_removal: bool,
    ) -> Self {
        let series_validation_func = func
            .series_validation_func_factory
            .as_ref()
            .map(|factory| factory());
        Self {
            inner,
            scalar_args,
            memory_consumption_tracker,
            func,
            annotations: Annotations::new(),
            scalar_args_data: Vec::new(),
            metric_names: Default::default(),
            current_series_index: 0,
            time_range,
            enable_delayed_name_removal,
            expression_position,
            series_validation_func,
        }
    }

    fn process_scalar_args(&mut self) -> Result<(), Error> {
        self.scalar_args_data.clear();
        for arg in &mut self.scalar_args {
            self.scalar_args_data.push(arg.get_values()?);
        }
        Ok(())
    }

    fn annotation_position(&self) -> PositionRange {
        if self.func.use_first_argument_position_for_annotations {
            if let Some(arg) = self.scalar_args.first() {
                return arg.expression_position();
            }
        }
        self.inner.expression_position()
    }
}

impl Operator for FunctionOverRangeVector {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.inner.close();
        for arg in &mut self.scalar_args {
            arg.close();
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker.clone())?;
        for arg in &mut self.scalar_args {
            arg.prepare(params, tracker.clone())?;
        }
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()?;
        for arg in &mut self.scalar_args {
            arg.after_prepare()?;
        }
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        for data in &mut self.scalar_args_data {
            put_fpoint_slice(&mut data.samples, &self.memory_consumption_tracker);
        }
        self.scalar_args_data.clear();
        self.inner.finished_reading()?;
        for arg in &mut self.scalar_args {
            arg.finished_reading()?;
        }
        Ok(())
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let mut ops: Vec<&mut dyn Operator> = Vec::with_capacity(1 + self.scalar_args.len());
        ops.push(self.inner.as_mut());
        for arg in &mut self.scalar_args {
            ops.push(arg.as_mut());
        }
        let (stats, child) = finalize_and_combine(ops)?;
        self.annotations.merge(&child);
        Ok((stats, self.annotations.clone()))
    }
}

impl crate::types::operator::SeriesOperator for FunctionOverRangeVector {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.process_scalar_args()?;
        let metadata = self.inner.series_metadata(matchers, tracker)?;
        self.metric_names.capture_metric_names(&metadata);
        if let Some(func) = &self.func.series_metadata_function.func {
            return func(
                metadata,
                &self.memory_consumption_tracker,
                self.enable_delayed_name_removal,
            );
        }
        Ok(metadata)
    }
}

impl InstantVectorOperator for FunctionOverRangeVector {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.inner.next_series()?;
        let mut data = InstantVectorSeriesData::default();
        let pos = self.annotation_position();
        let metric_name: &str = self.metric_names.get(self.current_series_index);
        let emitted: std::sync::Mutex<Vec<Annotation>> = std::sync::Mutex::new(Vec::new());
        let has_emitted = std::sync::atomic::AtomicBool::new(false);
        let emit = |generator: super::common::AnnotationGenerator| {
            let mut target = match emitted.lock() {
                Ok(target) => target,
                Err(poisoned) => poisoned.into_inner(),
            };
            target.push(generator(metric_name, pos));
            has_emitted.store(true, std::sync::atomic::Ordering::Relaxed);
        };

        let step_func = self.func.step_func.as_deref();
        let scalar_args_data = &self.scalar_args_data;
        let time_range = self.time_range;
        let tracker = &self.memory_consumption_tracker;
        let fast_float_func = self.func.fast_float_func;
        let result = self.inner.for_each_step_sample(&mut |step| {
            let fast_result = fast_float_func
                .filter(|_| !step.anchored && !step.smoothed)
                .filter(|_| step.histograms.as_ref().is_none_or(|h| !h.any()))
                .and_then(|func| eval_fast_float_step(func, step));
            let result = match fast_result {
                Some(result) => result,
                None => {
                    let Some(step_func) = step_func else {
                        return Err(Error::NotSupported(
                            "missing range vector step function".into(),
                        ));
                    };
                    step_func(step, scalar_args_data, time_range, &emit, tracker)?
                }
            };
            if result.has_float {
                if data.floats.is_empty() {
                    let remaining = time_range
                        .step_count
                        .saturating_sub(time_range.point_index(step.step_t).max(0) as usize);
                    data.floats = crate::types::pool::get_fpoint_slice(remaining, tracker)?;
                }
                data.floats
                    .push(crate::types::data::FPoint::new(step.step_t, result.f));
            }
            if let Some(h) = result.h {
                if data.histograms.is_empty() {
                    let remaining = time_range
                        .step_count
                        .saturating_sub(time_range.point_index(step.step_t).max(0) as usize);
                    data.histograms = crate::types::pool::get_hpoint_slice(remaining, tracker)?;
                }
                data.histograms
                    .push(crate::types::data::HPoint::new(step.step_t, Some(h)));
            }
            Ok(())
        });
        if result.is_ok() {
            if let Some(validate) = &mut self.series_validation_func {
                validate(&data, metric_name, &emit);
            }
        }
        if has_emitted.load(std::sync::atomic::Ordering::Relaxed) {
            let drained = std::mem::take(&mut *match emitted.lock() {
                Ok(target) => target,
                Err(poisoned) => poisoned.into_inner(),
            });
            for annotation in drained {
                self.annotations.add(annotation);
            }
        }
        result?;
        self.current_series_index += 1;
        Ok(data)
    }
}

#[allow(dead_code)]
fn _unused_eos(err: Error) -> bool {
    err.is_eos()
}

#[allow(dead_code)]
fn _unused_hpoints(
    points: &mut Vec<crate::types::data::HPoint>,
    tracker: &MemoryConsumptionTracker,
) {
    put_hpoint_slice(points, tracker);
}

#[allow(dead_code)]
const _EOS: Error = EOS;

/// Direct float-only kernels for the functions that declare a FastFloatRangeFunc.
/// Histograms and smoothed/anchored ranges deliberately fall back to the regular step function.
fn eval_fast_float_step(
    func: FastFloatRangeFunc,
    step: &RangeVectorStepView<'_>,
) -> Option<super::common::RangeVectorStepResult> {
    let (head, tail) = step
        .floats
        .as_ref()
        .map(|f| f.points())
        .unwrap_or((&[], &[]));
    if head.is_empty() && tail.is_empty() {
        return None;
    }
    let count = head.len() + tail.len();
    let first = *head.first().or_else(|| tail.first())?;
    let last = tail.last().or_else(|| head.last()).copied()?;
    let range_seconds = (step.range_end - step.range_start) as f64 / 1000.0;
    match func {
        FastFloatRangeFunc::Rate | FastFloatRangeFunc::Increase => {
            if count < 2 {
                return None;
            }
            let (first, last, delta) = super::rate_increase::calculate_float_delta(head, tail);
            Some(super::common::RangeVectorStepResult::float(
                super::rate_increase::calculate_float_rate(
                    true,
                    func == FastFloatRangeFunc::Rate,
                    step.range_start,
                    step.range_end,
                    range_seconds,
                    &first,
                    &last,
                    delta,
                    count,
                    false,
                ),
            ))
        }
        FastFloatRangeFunc::Delta => {
            if count < 2 {
                return None;
            }
            let delta = last.f - first.f;
            Some(super::common::RangeVectorStepResult::float(
                super::rate_increase::calculate_float_rate(
                    false,
                    false,
                    step.range_start,
                    step.range_end,
                    range_seconds,
                    &first,
                    &last,
                    delta,
                    count,
                    false,
                ),
            ))
        }
        FastFloatRangeFunc::CountOverTime => {
            Some(super::common::RangeVectorStepResult::float(count as f64))
        }
        FastFloatRangeFunc::SumOverTime => {
            let mut sum = 0.0;
            let mut c = 0.0;
            for p in head.iter().chain(tail) {
                let (s, nc) = crate::floats::kahan_sum_inc(p.f, sum, c);
                sum = s;
                c = nc;
            }
            Some(super::common::RangeVectorStepResult::float(sum + c))
        }
        FastFloatRangeFunc::AvgOverTime => Some(super::common::RangeVectorStepResult::float(
            super::range_vectors::avg_floats(head.iter().chain(tail).map(|p| p.f)),
        )),
        FastFloatRangeFunc::MinOverTime => {
            let mut min = first.f;
            for p in head.iter().chain(tail).skip(1) {
                if p.f < min || min.is_nan() {
                    min = p.f;
                }
            }
            Some(super::common::RangeVectorStepResult::float(min))
        }
        FastFloatRangeFunc::MaxOverTime => {
            let mut max = first.f;
            for p in head.iter().chain(tail).skip(1) {
                if p.f > max || max.is_nan() {
                    max = p.f;
                }
            }
            Some(super::common::RangeVectorStepResult::float(max))
        }
    }
}
