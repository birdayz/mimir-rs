//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/extended_histogram_rate.go.

use std::sync::Arc;

use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramValidationError};

use super::common::{emit_metric_annotation, EmitAnnotation};
use super::range_vectors::{emit_add_mismatched, emit_sub_mismatched, sum_histograms};
use super::rate_increase::calculate_histogram_rate;
use crate::types::annotations::{
    new_mixed_exponential_custom_histograms_warning, new_native_histogram_not_counter_warning,
    new_native_histogram_not_gauge_warning,
};
use crate::types::data::HPoint;
use crate::types::data::HSlices;
use crate::types::operator::Error;

pub fn interpolate_histograms(
    h1: &FloatHistogram,
    t1: i64,
    h2: &FloatHistogram,
    t2: i64,
    t: i64,
    is_counter: bool,
    emit_annotation: &EmitAnnotation,
) -> Result<FloatHistogram, Error> {
    let emit = |op: crate::types::annotations::HistogramOperation| match op {
        crate::types::annotations::HistogramOperation::Subtraction => {
            emit_sub_mismatched(emit_annotation)
        }
        crate::types::annotations::HistogramOperation::Addition => {
            emit_add_mismatched(emit_annotation)
        }
        _ => {}
    };
    crate::types::histogram::interpolate_histograms(h1, t1, h2, t2, t, is_counter, emit)
        .map_err(|e| Error::Message(e.to_string()))
}

fn pick_or_interpolate_left(
    view: &HSlices<'_>,
    first: usize,
    range_start: i64,
    smoothed: bool,
    is_counter: bool,
    emit: &EmitAnnotation,
) -> Result<FloatHistogram, Error> {
    let first_point = view.point_at(first);
    if smoothed && first_point.t < range_start {
        let next = view.point_at(first + 1);
        return interpolate_histograms(
            first_point
                .h
                .as_deref()
                .unwrap_or(&FloatHistogram::default()),
            first_point.t,
            next.h.as_deref().unwrap_or(&FloatHistogram::default()),
            next.t,
            range_start,
            is_counter,
            emit,
        );
    }
    Ok(first_point.h.as_deref().cloned().unwrap_or_default())
}

fn pick_or_interpolate_right(
    view: &HSlices<'_>,
    last: usize,
    range_end: i64,
    smoothed: bool,
    is_counter: bool,
    emit: &EmitAnnotation,
) -> Result<FloatHistogram, Error> {
    let last_point = view.point_at(last);
    if smoothed && last > 0 && last_point.t > range_end {
        let prev = view.point_at(last - 1);
        return interpolate_histograms(
            prev.h.as_deref().unwrap_or(&FloatHistogram::default()),
            prev.t,
            last_point
                .h
                .as_deref()
                .unwrap_or(&FloatHistogram::default()),
            last_point.t,
            range_end,
            is_counter,
            emit,
        );
    }
    Ok(last_point
        .h
        .as_deref()
        .map(FloatHistogram::copy)
        .unwrap_or_default())
}

pub fn add_histogram_with_annotations(
    base: &mut FloatHistogram,
    other: &FloatHistogram,
    emit: &EmitAnnotation,
) -> Result<bool, Error> {
    match base.add(other) {
        Ok((_collision, reconciled)) => {
            if reconciled {
                emit_add_mismatched(emit);
            }
            Ok(true)
        }
        Err(err) => {
            if err.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema {
                emit_metric_annotation(emit, new_mixed_exponential_custom_histograms_warning);
                return Ok(false);
            }
            Err(Error::Message(err.to_string()))
        }
    }
}

pub fn sub_histogram_with_annotations(
    base: &mut FloatHistogram,
    other: &FloatHistogram,
    emit: &EmitAnnotation,
) -> Result<bool, Error> {
    match base.sub(other) {
        Ok((_collision, reconciled)) => {
            if reconciled {
                emit_sub_mismatched(emit);
            }
            Ok(true)
        }
        Err(err) => {
            if err.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema {
                emit_metric_annotation(emit, new_mixed_exponential_custom_histograms_warning);
                return Ok(false);
            }
            Err(Error::Message(err.to_string()))
        }
    }
}

pub fn validate_histogram_range(
    view: &HSlices<'_>,
    first: usize,
    last: usize,
    is_counter: bool,
    emit: &EmitAnnotation,
) -> bool {
    let using_custom = view
        .point_at(first)
        .h
        .as_deref()
        .is_some_and(|h| h.uses_custom_buckets());
    let (head, tail) = view.points_in_index_range(first, last);
    for p in head.iter().chain(tail) {
        let Some(h) = &p.h else {
            continue;
        };
        if h.uses_custom_buckets() != using_custom {
            emit_metric_annotation(emit, new_mixed_exponential_custom_histograms_warning);
            return false;
        }
        if is_counter && h.counter_reset_hint == CounterResetHint::GaugeType {
            emit_metric_annotation(emit, new_native_histogram_not_counter_warning);
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
pub fn correct_for_counter_resets_histogram(
    view: &HSlices<'_>,
    first_sample_index: usize,
    last_sample_index: usize,
    left: &FloatHistogram,
    right: &FloatHistogram,
    range_start: i64,
    smoothed: bool,
    emit: &EmitAnnotation,
) -> Result<(Option<FloatHistogram>, bool), Error> {
    let mut first_to_check = first_sample_index + 1;
    let mut prev = left.clone();
    let first_point = view.point_at(first_sample_index);
    if smoothed && first_point.t < range_start {
        let next = view.point_at(first_sample_index + 1);
        let first_h = first_point.h.as_deref().cloned().unwrap_or_default();
        let next_h = next.h.as_deref().cloned().unwrap_or_default();
        if next_h.detect_reset(&first_h) {
            prev = next_h;
            first_to_check += 1;
        }
    }
    let last_to_check = last_sample_index as isize - 1;
    if first_to_check as isize > last_to_check + 1 {
        return Ok((None, true));
    }
    let mut correction: Option<FloatHistogram> = None;
    let add_correction = |h: &FloatHistogram, correction: &mut Option<FloatHistogram>| {
        if let Some(existing) = correction {
            add_histogram_with_annotations(existing, h, emit)
        } else {
            *correction = Some(h.copy());
            Ok(true)
        }
    };
    if first_to_check as isize <= last_to_check {
        let (head, tail) = view.points_in_index_range(first_to_check, last_to_check as usize);
        for p in head.iter().chain(tail) {
            let h = p.h.as_deref().cloned().unwrap_or_default();
            if h.detect_reset(&prev) && !add_correction(&prev, &mut correction)? {
                return Ok((None, false));
            }
            prev = h;
        }
    }
    if right.detect_reset(&prev) && !add_correction(&prev, &mut correction)? {
        return Ok((None, false));
    }
    Ok((correction, true))
}

#[allow(clippy::too_many_arguments)]
pub fn extended_histogram_rate(
    view: &HSlices<'_>,
    original_range_start: i64,
    original_range_end: i64,
    range_seconds: f64,
    is_counter: bool,
    is_rate: bool,
    smoothed: bool,
    emit: &EmitAnnotation,
) -> Result<Option<FloatHistogram>, Error> {
    let count = view.count();
    if count == 0 {
        return Ok(None);
    }
    let mut last_sample_index = count - 1;
    let mut first_sample_index = 0usize;
    for i in 0..last_sample_index {
        if view.point_at(i).t > original_range_start {
            first_sample_index = i.saturating_sub(1);
            break;
        }
        first_sample_index = i;
    }
    if smoothed {
        let mut found = last_sample_index;
        for i in 0..=last_sample_index {
            if view.point_at(i).t >= original_range_end {
                found = i;
                break;
            }
        }
        last_sample_index = found;
    } else if view.point_at(last_sample_index).t > original_range_end {
        if last_sample_index == 0 {
            return Ok(None);
        }
        last_sample_index -= 1;
    }
    if view.point_at(last_sample_index).t <= original_range_start {
        return Ok(None);
    }
    if smoothed && view.point_at(first_sample_index).t > original_range_end {
        return Ok(None);
    }
    if !validate_histogram_range(
        view,
        first_sample_index,
        last_sample_index,
        is_counter,
        emit,
    ) {
        return Ok(None);
    }
    let left = pick_or_interpolate_left(
        view,
        first_sample_index,
        original_range_start,
        smoothed,
        is_counter,
        emit,
    )?;
    let right = pick_or_interpolate_right(
        view,
        last_sample_index,
        original_range_end,
        smoothed,
        is_counter,
        emit,
    )?;
    if !is_counter
        && (left.counter_reset_hint != CounterResetHint::GaugeType
            || right.counter_reset_hint != CounterResetHint::GaugeType)
    {
        emit_metric_annotation(emit, new_native_histogram_not_gauge_warning);
    }
    let mut correction = None;
    if is_counter {
        let (c, ok) = correct_for_counter_resets_histogram(
            view,
            first_sample_index,
            last_sample_index,
            &left,
            &right,
            original_range_start,
            smoothed,
            emit,
        )?;
        if !ok {
            return Ok(None);
        }
        correction = c;
    }
    let mut delta = right;
    if !sub_histogram_with_annotations(&mut delta, &left, emit)? {
        return Ok(None);
    }
    if let Some(correction) = correction {
        if !add_histogram_with_annotations(&mut delta, &correction, emit)? {
            return Ok(None);
        }
    }
    if is_rate {
        delta.div(range_seconds);
    }
    delta.counter_reset_hint = CounterResetHint::GaugeType;
    delta.compact(0);
    Ok(Some(delta))
}

#[allow(dead_code)]
fn _unused(_h: HPoint, _e: HistogramValidationError) {
    let _ = calculate_histogram_rate;
    let _ = sum_histograms;
    let _: Option<Arc<FloatHistogram>> = None;
}
