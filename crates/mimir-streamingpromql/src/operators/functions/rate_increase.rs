//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/rate_increase.go.

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramValidationError};

use super::common::{
    drop_series_name_definition, emit_metric_annotation, FunctionOverRangeVectorDefinition,
    RangeVectorStepFunction,
};
use super::extended_histogram_rate::extended_histogram_rate;
use super::native_histograms::native_histogram_error_result;
use crate::types::annotations::{
    new_mixed_floats_histograms_warning, new_native_histogram_not_counter_warning,
    new_native_histogram_not_gauge_warning,
};
use crate::types::data::{FPoint, HPoint};
use crate::types::operator::{Error, FastFloatRangeFunc};

fn handle_native_histogram_error(
    err: Error,
    emit: &super::common::EmitAnnotation,
) -> Result<(), Error> {
    if matches!(&err, Error::Message(message) if message == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema.sentinel_message())
    {
        emit_metric_annotation(
            emit,
            crate::types::annotations::new_mixed_exponential_custom_histograms_warning,
        );
        return Ok(());
    }
    Err(err)
}

pub fn rate_definition(is_rate: bool) -> FunctionOverRangeVectorDefinition {
    let mut def = FunctionOverRangeVectorDefinition::new(rate_step(is_rate))
        .with_validation_factory(Arc::new(rate_series_validator))
        .with_fast_float_func(if is_rate {
            FastFloatRangeFunc::Rate
        } else {
            FastFloatRangeFunc::Increase
        })
        .with_series_names();
    def.series_metadata_function = drop_series_name_definition();
    def
}

pub fn delta_definition() -> FunctionOverRangeVectorDefinition {
    let mut def = FunctionOverRangeVectorDefinition::new(delta_step())
        .with_fast_float_func(FastFloatRangeFunc::Delta)
        .with_series_names();
    def.series_metadata_function = drop_series_name_definition();
    def
}

fn min_histogram_points(smoothed_or_anchored: bool) -> usize {
    if smoothed_or_anchored {
        1
    } else {
        2
    }
}

fn rate_step(is_rate: bool) -> Arc<RangeVectorStepFunction> {
    Arc::new(move |step, _, _, emit, _| {
        let f_count = step.floats.as_ref().map(|f| f.count()).unwrap_or(0);
        let h_count = step.histograms.as_ref().map(|h| h.count()).unwrap_or(0);
        if step.mixed_in_extended_range || (f_count > 0 && h_count > 0) {
            emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
            return Ok(Default::default());
        }
        let range_seconds = (step.range_end - step.range_start) as f64 / 1000.0;
        let smoothed_or_anchored = step.smoothed || step.anchored;
        if f_count >= 2 {
            let (head, tail) = step
                .floats
                .as_ref()
                .map(|f| f.points())
                .unwrap_or((&[], &[]));
            let (first, last, delta) = calculate_float_delta(head, tail);
            let value = calculate_float_rate(
                true,
                is_rate,
                step.range_start,
                step.range_end,
                range_seconds,
                &first,
                &last,
                delta,
                f_count,
                smoothed_or_anchored,
            );
            return Ok(super::common::RangeVectorStepResult::float(value));
        }
        if h_count >= min_histogram_points(smoothed_or_anchored) {
            let Some(view) = step.histograms.as_ref() else {
                return Ok(Default::default());
            };
            let val = if smoothed_or_anchored {
                match extended_histogram_rate(
                    view,
                    step.range_start,
                    step.range_end,
                    range_seconds,
                    true,
                    is_rate,
                    step.smoothed,
                    emit,
                ) {
                    Ok(h) => h,
                    Err(err) => {
                        handle_native_histogram_error(err, emit)?;
                        return Ok(Default::default());
                    }
                }
            } else {
                let (head, tail) = view.points();
                let (first, last, delta, fp_count) =
                    match calculate_histogram_delta(head, tail, emit) {
                        Ok(v) => v,
                        Err(err) => {
                            handle_native_histogram_error(err, emit)?;
                            return Ok(Default::default());
                        }
                    };
                Some(calculate_histogram_rate(
                    true,
                    is_rate,
                    step.range_start,
                    step.range_end,
                    range_seconds,
                    &first,
                    &last,
                    delta,
                    h_count,
                    fp_count,
                ))
            };
            return Ok(match val {
                Some(h) => super::common::RangeVectorStepResult::histogram(Arc::new(h)),
                None => Default::default(),
            });
        }
        Ok(Default::default())
    })
}

fn delta_step() -> Arc<RangeVectorStepFunction> {
    Arc::new(move |step, _, _, emit, _| {
        let f_count = step.floats.as_ref().map(|f| f.count()).unwrap_or(0);
        let h_count = step.histograms.as_ref().map(|h| h.count()).unwrap_or(0);
        if step.mixed_in_extended_range || (f_count > 0 && h_count > 0) {
            emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
            return Ok(Default::default());
        }
        let range_seconds = (step.range_end - step.range_start) as f64 / 1000.0;
        let smoothed_or_anchored = step.smoothed || step.anchored;
        if f_count >= 2 {
            let (head, tail) = step
                .floats
                .as_ref()
                .map(|f| f.points())
                .unwrap_or((&[], &[]));
            let first = head[0];
            let last = if tail.is_empty() {
                head[head.len() - 1]
            } else {
                tail[tail.len() - 1]
            };
            let delta = last.f - first.f;
            let val = calculate_float_rate(
                false,
                false,
                step.range_start,
                step.range_end,
                range_seconds,
                &first,
                &last,
                delta,
                f_count,
                smoothed_or_anchored,
            );
            return Ok(super::common::RangeVectorStepResult::float(val));
        }
        if h_count >= min_histogram_points(smoothed_or_anchored) {
            let Some(view) = step.histograms.as_ref() else {
                return Ok(Default::default());
            };
            let val = if smoothed_or_anchored {
                match extended_histogram_rate(
                    view,
                    step.range_start,
                    step.range_end,
                    range_seconds,
                    false,
                    false,
                    step.smoothed,
                    emit,
                ) {
                    Ok(h) => h,
                    Err(err) => {
                        handle_native_histogram_error(err, emit)?;
                        return Ok(Default::default());
                    }
                }
            } else {
                let (head, tail) = view.points();
                let first = &head[0];
                let last = if tail.is_empty() {
                    &head[head.len() - 1]
                } else {
                    &tail[tail.len() - 1]
                };
                let empty_hist = FloatHistogram::default();
                let first_h = first.h.as_deref().unwrap_or(&empty_hist);
                let last_h = last.h.as_deref().unwrap_or(&empty_hist);
                if first_h.uses_custom_buckets() != last_h.uses_custom_buckets() {
                    emit_metric_annotation(
                        emit,
                        crate::types::annotations::new_mixed_exponential_custom_histograms_warning,
                    );
                    return Ok(Default::default());
                }
                let mut delta_h = last_h.clone();
                let (_collision, reconciled) = match delta_h.sub(first_h) {
                    Ok(v) => v,
                    Err(err) => {
                        handle_native_histogram_error(err.into(), emit)?;
                        return Ok(Default::default());
                    }
                };
                if first_h.counter_reset_hint != CounterResetHint::GaugeType
                    || last_h.counter_reset_hint != CounterResetHint::GaugeType
                {
                    emit_metric_annotation(emit, new_native_histogram_not_gauge_warning);
                }
                if reconciled {
                    super::range_vectors::emit_sub_mismatched(emit);
                }
                Some(calculate_histogram_rate(
                    false,
                    false,
                    step.range_start,
                    step.range_end,
                    range_seconds,
                    first,
                    last,
                    delta_h,
                    h_count,
                    first_h.count,
                ))
            };
            return Ok(match val {
                Some(h) => super::common::RangeVectorStepResult::histogram(Arc::new(h)),
                None => Default::default(),
            });
        }
        Ok(Default::default())
    })
}

/// O(1) equivalent of [`calculate_float_delta`] for points known to be non-decreasing
/// (no NaN, hence no counter resets).
#[inline]
pub fn calculate_monotonic_float_delta(head: &[FPoint], tail: &[FPoint]) -> (FPoint, FPoint, f64) {
    let first = head[0];
    let last = if tail.is_empty() {
        head[head.len() - 1]
    } else {
        tail[tail.len() - 1]
    };
    (first, last, last.f - first.f)
}

pub fn calculate_float_delta(head: &[FPoint], tail: &[FPoint]) -> (FPoint, FPoint, f64) {
    let first = head[0];
    let rest = &head[1..];
    let last = if tail.is_empty() {
        rest[rest.len() - 1]
    } else {
        tail[tail.len() - 1]
    };
    let mut delta = last.f - first.f;
    let mut previous = first.f;
    for p in rest {
        if p.f < previous {
            delta += previous;
        }
        previous = p.f;
    }
    for p in tail {
        if p.f < previous {
            delta += previous;
        }
        previous = p.f;
    }
    (first, last, delta)
}

#[allow(clippy::too_many_arguments)]
pub fn calculate_float_rate(
    is_counter: bool,
    is_rate: bool,
    range_start: i64,
    range_end: i64,
    range_seconds: f64,
    first: &FPoint,
    last: &FPoint,
    delta: f64,
    count: usize,
    smoothed_or_anchored: bool,
) -> f64 {
    if smoothed_or_anchored {
        return if is_rate {
            delta / range_seconds
        } else {
            delta
        };
    }
    calculate_float_rate_fast(
        is_counter,
        is_rate,
        range_start,
        range_end,
        range_seconds,
        first,
        last,
        delta,
        count,
    )
}

/// Same as [`calculate_float_delta`] over a single contiguous slice, returning only the delta.
#[inline]
pub fn calculate_float_delta_slice(points: &[FPoint]) -> f64 {
    let first = points[0];
    let last = points[points.len() - 1];
    let mut delta = last.f - first.f;
    let mut previous = first.f;
    for p in &points[1..] {
        if p.f < previous {
            delta += previous;
        }
        previous = p.f;
    }
    delta
}

/// Bit-for-bit identical to the straightforward extrapolation; the guards only skip divisions
/// whose outcome is decided with a wide safety margin.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
pub fn calculate_float_rate_fast(
    is_counter: bool,
    is_rate: bool,
    range_start: i64,
    range_end: i64,
    range_seconds: f64,
    first: &FPoint,
    last: &FPoint,
    delta: f64,
    count: usize,
) -> f64 {
    let mut duration_to_start = if first.t == range_start {
        0.0
    } else {
        (first.t - range_start) as f64 / 1000.0
    };
    let mut duration_to_end = if range_end == last.t {
        0.0
    } else {
        (range_end - last.t) as f64 / 1000.0
    };
    let sampled_interval = (last.t - first.t) as f64 / 1000.0;
    let count_m1 = (count as f64) - 1.0;
    let guard = sampled_interval * 1.099;
    let need_threshold =
        duration_to_start * count_m1 >= guard || duration_to_end * count_m1 >= guard;
    let mut average = 0.0;
    let mut threshold = 0.0;
    if need_threshold {
        average = sampled_interval / count_m1;
        threshold = average * 1.1;
        if duration_to_start >= threshold {
            duration_to_start = average / 2.0;
        }
    }
    if is_counter && delta > 0.0 && first.f >= 0.0 {
        let decided_not_smaller = duration_to_start == 0.0
            || (delta > 1e-200
                && delta < 1e200
                && first.f < 1e200
                && sampled_interval * first.f >= duration_to_start * delta * 1.0001);
        if !decided_not_smaller {
            let duration_to_zero = sampled_interval * (first.f / delta);
            if duration_to_zero < duration_to_start {
                duration_to_start = duration_to_zero;
            }
        }
    }
    if need_threshold && duration_to_end >= threshold {
        duration_to_end = average / 2.0;
    }
    let mut factor = (sampled_interval + duration_to_start + duration_to_end) / sampled_interval;
    if is_rate {
        factor /= range_seconds;
    }
    delta * factor
}

pub fn calculate_histogram_delta(
    head: &[HPoint],
    tail: &[HPoint],
    emit: &super::common::EmitAnnotation,
) -> Result<(HPoint, HPoint, FloatHistogram, f64), Error> {
    let empty_hist = FloatHistogram::default();
    let mut first = head[0].clone();
    let rest = &head[1..];
    if first
        .h
        .as_deref()
        .is_some_and(|h| h.counter_reset_hint == CounterResetHint::GaugeType)
    {
        emit_metric_annotation(emit, new_native_histogram_not_counter_warning);
    }
    let second = if !rest.is_empty() { &rest[0] } else { &tail[0] };
    let orig_first_h = first.h.as_deref().unwrap_or(&empty_hist);
    let fp_count = orig_first_h.count;
    let second_h = second.h.as_deref().unwrap_or(&empty_hist);
    if second_h.detect_reset(orig_first_h) {
        first.h = Some(Arc::new(FloatHistogram {
            schema: second_h.schema,
            custom_values: second_h.custom_values.clone(),
            ..FloatHistogram::default()
        }));
    }
    let last = if !tail.is_empty() {
        tail[tail.len() - 1].clone()
    } else {
        rest[rest.len() - 1].clone()
    };
    let last_h = last.h.as_deref().unwrap_or(&empty_hist);
    if last_h.counter_reset_hint == CounterResetHint::GaugeType {
        emit_metric_annotation(emit, new_native_histogram_not_counter_warning);
    }
    let first_h = first.h.as_deref().unwrap_or(&empty_hist);
    let mut desired_schema = first_h.schema.min(last_h.schema);
    let using_custom = first_h.uses_custom_buckets();
    if last_h.uses_custom_buckets() != using_custom {
        emit_metric_annotation(
            emit,
            crate::types::annotations::new_mixed_exponential_custom_histograms_warning,
        );
        return Err(mimir_tsdb::chunkenc::HistogramValidationError::sentinel(
            mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema,
        )
        .into());
    }
    let mut delta = last_h.copy_to_schema(desired_schema)?;
    let (_collision, reconciled) = delta.sub(first_h)?;
    if reconciled {
        super::range_vectors::emit_sub_mismatched(emit);
    }
    let mut previous: &FloatHistogram = first_h;
    for p in rest.iter().chain(tail) {
        let h = p.h.as_deref().unwrap_or(&empty_hist);
        if h.detect_reset(previous) {
            let (_c, rec) = delta.add(previous)?;
            if rec {
                super::range_vectors::emit_add_mismatched(emit);
            }
        }
        if h.uses_custom_buckets() != using_custom {
            emit_metric_annotation(
                emit,
                crate::types::annotations::new_mixed_exponential_custom_histograms_warning,
            );
            return Err(mimir_tsdb::chunkenc::HistogramValidationError::sentinel(
                mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema,
            )
            .into());
        }
        desired_schema = desired_schema.min(h.schema);
        if h.counter_reset_hint == CounterResetHint::GaugeType {
            emit_metric_annotation(emit, new_native_histogram_not_counter_warning);
        }
        previous = h;
    }
    if delta.schema != desired_schema {
        delta = delta.copy_to_schema(desired_schema)?;
    }
    Ok((first, last, delta, fp_count))
}

#[allow(clippy::too_many_arguments)]
pub fn calculate_histogram_rate(
    is_counter: bool,
    is_rate: bool,
    range_start: i64,
    range_end: i64,
    range_seconds: f64,
    first: &HPoint,
    last: &HPoint,
    mut delta: FloatHistogram,
    count: usize,
    fp_hist_count_before_reset: f64,
) -> FloatHistogram {
    let mut duration_to_start = (first.t - range_start) as f64 / 1000.0;
    let mut duration_to_end = (range_end - last.t) as f64 / 1000.0;
    let sampled_interval = (last.t - first.t) as f64 / 1000.0;
    let average = sampled_interval / (count as f64 - 1.0);
    let threshold = average * 1.1;
    if duration_to_start >= threshold {
        duration_to_start = average / 2.0;
    }
    if is_counter && delta.count > 0.0 && fp_hist_count_before_reset >= 0.0 {
        let duration_to_zero = sampled_interval * (fp_hist_count_before_reset / delta.count);
        if duration_to_zero < duration_to_start {
            duration_to_start = duration_to_zero;
        }
    }
    if duration_to_end >= threshold {
        duration_to_end = average / 2.0;
    }
    let mut factor = (sampled_interval + duration_to_start + duration_to_end) / sampled_interval;
    if is_rate {
        factor /= range_seconds;
    }
    delta.counter_reset_hint = CounterResetHint::GaugeType;
    delta.compact(0);
    delta.mul(factor);
    delta
}

fn rate_series_validator() -> Box<super::common::RangeVectorSeriesValidationFunction> {
    let mut last_checked = String::new();
    Box::new(move |data, metric_name, emit| {
        if data.floats.is_empty() || metric_name.is_empty() || metric_name == last_checked {
            return;
        }
        if !(metric_name.ends_with("_total")
            || metric_name.ends_with("_count")
            || metric_name.ends_with("_sum")
            || metric_name.ends_with("_bucket"))
        {
            emit(Box::new(|metric_name, pos| {
                crate::types::annotations::new_possible_non_counter_info(metric_name, pos)
            }));
        }
        last_checked = metric_name.to_string();
    })
}

#[allow(dead_code)]
fn _unused(err: HistogramValidationError, tracker: &MemoryConsumptionTracker) {
    let _ = native_histogram_error_result;
    let _ = tracker;
    let _ = err;
}

#[cfg(test)]
mod monotonic_delta_tests {
    use super::*;

    fn pts(v: &[f64]) -> Vec<FPoint> {
        v.iter()
            .enumerate()
            .map(|(i, f)| FPoint::new(i as i64 * 1000, *f))
            .collect()
    }

    #[test]
    fn monotonic_fast_path_matches_general() {
        for vals in [
            vec![1.0, 1.0, 2.5, 7.0, 7.0, 1e300],
            vec![0.0, f64::INFINITY],
            vec![-3.0, -2.0, 0.0],
        ] {
            let p = pts(&vals);
            for split in 0..p.len() {
                let (h, t) = p.split_at(split.max(1));
                let a = calculate_float_delta(h, t);
                let b = calculate_monotonic_float_delta(h, t);
                assert_eq!(a.0, b.0);
                assert_eq!(a.1, b.1);
                assert_eq!(a.2.to_bits(), b.2.to_bits());
            }
        }
    }

    #[test]
    fn reset_and_nan_are_not_monotonic() {
        let t = MemoryConsumptionTracker::unlimited();
        let mut b =
            crate::types::FPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited()));
        for (i, v) in [1.0, 5.0, 2.0, 4.0].iter().enumerate() {
            b.append(FPoint::new(i as i64, *v), &t).unwrap();
        }
        assert!(!b.is_monotonic_non_decreasing());
        let (h, tl) = b.slices_all();
        let (_, _, d) = calculate_float_delta(h, tl);
        assert_eq!(d, 3.0 + 5.0);
    }
}
