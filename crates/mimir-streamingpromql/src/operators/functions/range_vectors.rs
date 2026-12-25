//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/range_vectors.go.

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};

use super::common::{
    drop_series_name_definition, emit_annotation, emit_metric_annotation, EmitAnnotation,
    FunctionOverRangeVectorDefinition, RangeVectorStepFunction, RangeVectorStepResult,
};
use super::native_histograms::native_histogram_error_result;
use super::rate_increase::{calculate_float_rate, calculate_histogram_rate};
use crate::types::annotations::{
    new_histogram_ignored_in_mixed_range_info, new_invalid_quantile_warning,
    new_mixed_floats_histograms_warning, new_native_histogram_not_counter_warning,
    new_native_histogram_not_gauge_warning, new_start_time_overlap_warning,
};
use crate::types::data::{FPoint, HPoint, RangeVectorStepData, RangeVectorStepView};
use crate::types::operator::{Error, FastFloatRangeFunc};

pub fn emit_compat(
    emit_annotation: &EmitAnnotation,
    f: impl Fn(mimir_promql::posrange::PositionRange) -> crate::types::annotations::Annotation
        + Send
        + Sync
        + 'static,
) {
    emit_annotation(Box::new(move |_, pos| f(pos)));
}

pub fn emit_add_mismatched(emit_annotation: &EmitAnnotation) {
    emit_annotation(Box::new(|_, pos| {
        crate::types::annotations::new_mismatched_custom_buckets_histograms_info(
            pos,
            crate::types::annotations::HistogramOperation::Addition,
        )
    }));
}

pub fn emit_sub_mismatched(emit_annotation: &EmitAnnotation) {
    emit_annotation(Box::new(|_, pos| {
        crate::types::annotations::new_mismatched_custom_buckets_histograms_info(
            pos,
            crate::types::annotations::HistogramOperation::Subtraction,
        )
    }));
}

pub fn emit_agg_mismatched(emit_annotation: &EmitAnnotation) {
    emit_annotation(Box::new(|_, pos| {
        crate::types::annotations::new_mismatched_custom_buckets_histograms_info(
            pos,
            crate::types::annotations::HistogramOperation::Aggregation,
        )
    }));
}

pub fn emit_agg_counter_reset_collision(emit_annotation: &EmitAnnotation) {
    emit_annotation(Box::new(|_, pos| {
        crate::types::annotations::new_histogram_counter_reset_collision_warning(
            pos,
            crate::types::annotations::HistogramOperation::Aggregation,
        )
    }));
}

fn simple_range(
    step_func: Arc<super::common::RangeVectorStepFunction>,
    drop_name: bool,
) -> FunctionOverRangeVectorDefinition {
    let mut def = FunctionOverRangeVectorDefinition::new(step_func).with_series_names();
    if drop_name {
        def.series_metadata_function = drop_series_name_definition();
    }
    def
}

fn simple_range_fast(
    func: FastFloatRangeFunc,
    step_func: Arc<super::common::RangeVectorStepFunction>,
    drop_name: bool,
) -> FunctionOverRangeVectorDefinition {
    simple_range(step_func, drop_name).with_fast_float_func(func)
}

pub fn count_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range_fast(
        FastFloatRangeFunc::CountOverTime,
        Arc::new(|step, _, _, _, _| {
            let f = step.floats.as_ref().map(|v| v.count()).unwrap_or(0);
            let h = step.histograms.as_ref().map(|v| v.count()).unwrap_or(0);
            if f + h == 0 {
                return Ok(RangeVectorStepResult::none());
            }
            Ok(RangeVectorStepResult::float((f + h) as f64))
        }),
        true,
    )
}

pub fn last_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, _, _, _, _| {
            let float = step.floats.as_ref().and_then(|v| v.last());
            let hist = step.histograms.as_ref().and_then(|v| v.last());
            match (float, hist) {
                (None, None) => Ok(RangeVectorStepResult::none()),
                (Some(f), None) => Ok(RangeVectorStepResult::float(f.f)),
                (Some(f), Some(h)) if f.t > h.t => Ok(RangeVectorStepResult::float(f.f)),
                (_, Some(h)) => Ok(match h.h {
                    Some(h) => {
                        RangeVectorStepResult::histogram(crate::types::histogram::copy_shared(h))
                    }
                    None => RangeVectorStepResult::none(),
                }),
            }
        }),
        false,
    )
}

pub fn first_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, _, _, _, _| {
            let float = step.floats.as_ref().filter(|v| v.any()).map(|v| v.first());
            let hist = step
                .histograms
                .as_ref()
                .filter(|v| v.any())
                .map(|v| v.first());
            match (float, hist) {
                (None, None) => Ok(RangeVectorStepResult::none()),
                (Some(f), None) => Ok(RangeVectorStepResult::float(f.f)),
                (Some(f), Some(h)) if f.t < h.t => Ok(RangeVectorStepResult::float(f.f)),
                (_, Some(h)) => Ok(match h.h {
                    Some(h) => {
                        RangeVectorStepResult::histogram(crate::types::histogram::copy_shared(h))
                    }
                    None => RangeVectorStepResult::none(),
                }),
            }
        }),
        false,
    )
}

pub fn present_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, _, _, _, _| {
            if step.floats.as_ref().is_some_and(|v| v.any())
                || step.histograms.as_ref().is_some_and(|v| v.any())
            {
                Ok(RangeVectorStepResult::float(1.0))
            } else {
                Ok(RangeVectorStepResult::none())
            }
        }),
        true,
    )
}

fn for_each_float(step: &RangeVectorStepView<'_>, mut f: impl FnMut(FPoint)) {
    if let Some(view) = &step.floats {
        let (head, tail) = view.points();
        for p in head {
            f(*p);
        }
        for p in tail {
            f(*p);
        }
    }
}

fn float_count(step: &RangeVectorStepView<'_>) -> usize {
    step.floats.as_ref().map(|v| v.count()).unwrap_or(0)
}

fn hist_count(step: &RangeVectorStepView<'_>) -> usize {
    step.histograms.as_ref().map(|v| v.count()).unwrap_or(0)
}

pub fn max_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range_fast(
        FastFloatRangeFunc::MaxOverTime,
        Arc::new(|step, _, _, emit, _| {
            let mut values = Vec::new();
            for_each_float(step, |p| values.push(p));
            if values.is_empty() {
                return Ok(RangeVectorStepResult::none());
            }
            if hist_count(step) > 0 {
                emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
            }
            let mut max = values[0].f;
            for p in &values[1..] {
                if p.f > max || max.is_nan() {
                    max = p.f;
                }
            }
            Ok(RangeVectorStepResult::float(max))
        }),
        true,
    )
}

pub fn min_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range_fast(
        FastFloatRangeFunc::MinOverTime,
        Arc::new(|step, _, _, emit, _| {
            let mut values = Vec::new();
            for_each_float(step, |p| values.push(p));
            if values.is_empty() {
                return Ok(RangeVectorStepResult::none());
            }
            if hist_count(step) > 0 {
                emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
            }
            let mut min = values[0].f;
            for p in &values[1..] {
                if p.f < min || min.is_nan() {
                    min = p.f;
                }
            }
            Ok(RangeVectorStepResult::float(min))
        }),
        true,
    )
}

fn ts_over_time(
    step: &RangeVectorStepView<'_>,
    emit: &EmitAnnotation,
    is_min: bool,
) -> Result<RangeVectorStepResult, Error> {
    let mut values = Vec::new();
    for_each_float(step, |p| values.push(p));
    if values.is_empty() {
        return Ok(RangeVectorStepResult::none());
    }
    if hist_count(step) > 0 {
        emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
    }
    let mut best = values[0];
    for p in &values[1..] {
        let take = if is_min {
            p.f <= best.f || best.f.is_nan()
        } else {
            p.f >= best.f || best.f.is_nan()
        };
        if take {
            best = *p;
        }
    }
    Ok(RangeVectorStepResult::float(best.t as f64 / 1000.0))
}

pub fn ts_of_min_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, _, _, emit, _| ts_over_time(step, emit, true)),
        true,
    )
}

pub fn ts_of_max_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, _, _, emit, _| ts_over_time(step, emit, false)),
        true,
    )
}

pub fn ts_of_last_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, _, _, _, _| {
            let float = step.floats.as_ref().and_then(|v| v.last());
            let hist = step.histograms.as_ref().and_then(|v| v.last());
            match (float, hist) {
                (None, None) => Ok(RangeVectorStepResult::none()),
                (Some(f), None) => Ok(RangeVectorStepResult::float(f.t as f64 / 1000.0)),
                (None, Some(h)) => Ok(RangeVectorStepResult::float(h.t as f64 / 1000.0)),
                (Some(f), Some(h)) => {
                    Ok(RangeVectorStepResult::float(f.t.max(h.t) as f64 / 1000.0))
                }
            }
        }),
        true,
    )
}

pub fn ts_of_first_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, _, _, _, _| {
            let floats = step.floats.as_ref().map(|v| v.count()).unwrap_or(0);
            let hists = hist_count(step);
            if floats + hists == 0 {
                return Ok(RangeVectorStepResult::none());
            }
            let t = match (floats > 0, hists > 0) {
                (true, true) => {
                    let f = step.floats.as_ref().map(|v| v.first().t).unwrap_or(0);
                    let h = step.histograms.as_ref().map(|v| v.first().t).unwrap_or(0);
                    f.min(h)
                }
                (true, false) => step.floats.as_ref().map(|v| v.first().t).unwrap_or(0),
                _ => step.histograms.as_ref().map(|v| v.first().t).unwrap_or(0),
            };
            Ok(RangeVectorStepResult::float(t as f64 / 1000.0))
        }),
        true,
    )
}

pub fn sum_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range_fast(
        FastFloatRangeFunc::SumOverTime,
        Arc::new(|step, _, _, emit, _| {
            let f_count = float_count(step);
            let h_count = hist_count(step);
            if f_count == 0 && h_count == 0 {
                return Ok(RangeVectorStepResult::none());
            }
            if f_count > 0 && h_count > 0 {
                emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
                return Ok(RangeVectorStepResult::none());
            }
            if f_count > 0 {
                let mut sum = 0.0;
                let mut c = 0.0;
                for_each_float(step, |p| {
                    let (s, nc) = crate::floats::kahan_sum_inc(p.f, sum, c);
                    sum = s;
                    c = nc;
                });
                return Ok(RangeVectorStepResult::float(sum + c));
            }
            let (head, tail) = step
                .histograms
                .as_ref()
                .map(|v| v.points())
                .unwrap_or((&[], &[]));
            match sum_histograms(head, tail, emit) {
                Ok(Some(h)) => Ok(RangeVectorStepResult::histogram(Arc::new(h))),
                Ok(None) => Ok(RangeVectorStepResult::none()),
                Err(err) => Err(err),
            }
        }),
        true,
    )
}

pub fn sum_histograms(
    head: &[HPoint],
    tail: &[HPoint],
    emit: &EmitAnnotation,
) -> Result<Option<FloatHistogram>, Error> {
    let mut all: Vec<HPoint> = head.iter().cloned().chain(tail.iter().cloned()).collect();
    if all.is_empty() {
        return Ok(None);
    }
    let mut sum = all[0]
        .h
        .as_deref()
        .map(FloatHistogram::copy)
        .unwrap_or_default();
    all.remove(0);
    let mut compensation: Option<FloatHistogram> = None;
    let mut counter_reset_seen = sum.counter_reset_hint == CounterResetHint::CounterReset;
    let mut not_counter_reset_seen = sum.counter_reset_hint == CounterResetHint::NotCounterReset;
    let mut reconciled_seen = false;
    for p in all {
        let h = p.h.unwrap_or_default();
        match h.counter_reset_hint {
            CounterResetHint::CounterReset => counter_reset_seen = true,
            CounterResetHint::NotCounterReset => not_counter_reset_seen = true,
            _ => {}
        }
        let (comp, _collision, reconciled) =
            match mimir_tsdb::chunkenc::FloatHistogram::kahan_add(&mut sum, &h, compensation) {
                Ok(v) => v,
                Err(err)
                    if err.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema =>
                {
                    emit_metric_annotation(
                        emit,
                        crate::types::annotations::new_mixed_exponential_custom_histograms_warning,
                    );
                    return Ok(None);
                }
                Err(err) => return Err(err.into()),
            };
        compensation = Some(comp);
        reconciled_seen |= reconciled;
    }
    if counter_reset_seen && not_counter_reset_seen {
        emit_agg_counter_reset_collision(emit);
    }
    if reconciled_seen {
        emit_agg_mismatched(emit);
    }
    if let Some(comp) = compensation {
        match mimir_tsdb::chunkenc::FloatHistogram::add(&mut sum, &comp) {
            Ok(_) => {}
            Err(err)
                if err.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema =>
            {
                emit_metric_annotation(
                    emit,
                    crate::types::annotations::new_mixed_exponential_custom_histograms_warning,
                );
                return Ok(None);
            }
            Err(err) => return Err(err.into()),
        }
    }
    Ok(Some(sum))
}

/// Go `KahanSumHistograms`: returns the sum and its separate Kahan compensation, leaving
/// histogram errors to the caller.
pub fn kahan_sum_histograms(
    head: &[HPoint],
    tail: &[HPoint],
    emit: &EmitAnnotation,
) -> Result<(FloatHistogram, Option<FloatHistogram>), mimir_tsdb::chunkenc::HistogramValidationError>
{
    let mut sum = head[0]
        .h
        .as_deref()
        .map(FloatHistogram::copy)
        .unwrap_or_default();
    let mut counter_reset_seen = false;
    let mut not_counter_reset_seen = false;
    let mut reconciled_seen = false;
    let mut track = |h: &FloatHistogram| match h.counter_reset_hint {
        CounterResetHint::CounterReset => counter_reset_seen = true,
        CounterResetHint::NotCounterReset => not_counter_reset_seen = true,
        _ => {}
    };
    track(&sum);
    let mut compensation: Option<FloatHistogram> = None;
    for p in head[1..].iter().chain(tail) {
        let h = p.h.as_deref().cloned().unwrap_or_default();
        track(&h);
        let (comp, _collision, reconciled) =
            mimir_tsdb::chunkenc::FloatHistogram::kahan_add(&mut sum, &h, compensation)?;
        compensation = Some(comp);
        reconciled_seen |= reconciled;
    }
    if counter_reset_seen && not_counter_reset_seen {
        emit_agg_counter_reset_collision(emit);
    }
    if reconciled_seen {
        emit_agg_mismatched(emit);
    }
    Ok((sum, compensation))
}

/// Go `KahanAvgHistograms`: returns the incremental average and its separate Kahan compensation.
pub fn kahan_avg_histograms(
    head: &[HPoint],
    tail: &[HPoint],
    emit: &EmitAnnotation,
) -> Result<(FloatHistogram, Option<FloatHistogram>), mimir_tsdb::chunkenc::HistogramValidationError>
{
    let mut avg_so_far = head[0]
        .h
        .as_deref()
        .map(FloatHistogram::copy)
        .unwrap_or_default();
    let mut count = 1.0;
    let mut counter_reset_seen = false;
    let mut not_counter_reset_seen = false;
    let mut reconciled_seen = false;
    let mut track = |h: &FloatHistogram| match h.counter_reset_hint {
        CounterResetHint::CounterReset => counter_reset_seen = true,
        CounterResetHint::NotCounterReset => not_counter_reset_seen = true,
        _ => {}
    };
    track(&avg_so_far);
    let mut kahan_c: Option<FloatHistogram> = None;
    for p in head[1..].iter().chain(tail) {
        let h = p.h.as_deref().cloned().unwrap_or_default();
        track(&h);
        count += 1.0;
        let q = (count - 1.0) / count;
        if let Some(c) = kahan_c.as_mut() {
            c.mul(q);
        }
        let mut to_add = h;
        to_add.div(count);
        avg_so_far.mul(q);
        let (comp, _collision, reconciled) =
            mimir_tsdb::chunkenc::FloatHistogram::kahan_add(&mut avg_so_far, &to_add, kahan_c)?;
        kahan_c = Some(comp);
        reconciled_seen |= reconciled;
    }
    if counter_reset_seen && not_counter_reset_seen {
        emit_agg_counter_reset_collision(emit);
    }
    if reconciled_seen {
        emit_agg_mismatched(emit);
    }
    Ok((avg_so_far, kahan_c))
}

pub fn avg_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range_fast(
        FastFloatRangeFunc::AvgOverTime,
        Arc::new(|step, _, _, emit, _| {
            let f_count = float_count(step);
            let h_count = hist_count(step);
            if f_count == 0 && h_count == 0 {
                return Ok(RangeVectorStepResult::none());
            }
            if f_count > 0 && h_count > 0 {
                emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
                return Ok(RangeVectorStepResult::none());
            }
            if f_count > 0 {
                let mut values = Vec::new();
                for_each_float(step, |p| values.push(p.f));
                return Ok(RangeVectorStepResult::float(avg_floats(
                    values.iter().copied(),
                )));
            }
            let (head, tail) = step
                .histograms
                .as_ref()
                .map(|v| v.points())
                .unwrap_or((&[], &[]));
            match avg_histograms(head, tail, emit) {
                Ok(Some(h)) => Ok(RangeVectorStepResult::histogram(Arc::new(h))),
                Ok(None) => Ok(RangeVectorStepResult::none()),
                Err(err) => Err(err),
            }
        }),
        true,
    )
}

pub(crate) fn avg_floats(values: impl IntoIterator<Item = f64>) -> f64 {
    let mut sum = 0.0;
    let mut c = 0.0;
    let mut count = 0.0;
    let mut avg_so_far = 0.0;
    let mut incremental = false;
    for f in values {
        count += 1.0;
        if !incremental {
            let (new_sum, new_c) = crate::floats::kahan_sum_inc(f, sum, c);
            if count == 1.0 || !new_sum.is_infinite() {
                sum = new_sum;
                c = new_c;
                continue;
            }
            incremental = true;
            avg_so_far = sum / (count - 1.0);
            c /= count - 1.0;
        }
        if avg_so_far.is_infinite() {
            if f.is_infinite() && (avg_so_far > 0.0) == (f > 0.0) {
                continue;
            }
            if !f.is_infinite() && !f.is_nan() {
                continue;
            }
        }
        let (a, nc) =
            crate::floats::kahan_sum_inc(f / count - (avg_so_far + c) / count, avg_so_far, c);
        avg_so_far = a;
        c = nc;
    }
    if incremental {
        avg_so_far + c
    } else {
        (sum + c) / count
    }
}

fn avg_histograms(
    head: &[HPoint],
    tail: &[HPoint],
    emit: &EmitAnnotation,
) -> Result<Option<FloatHistogram>, Error> {
    let all: Vec<HPoint> = head.iter().cloned().chain(tail.iter().cloned()).collect();
    if all.is_empty() {
        return Ok(None);
    }
    let mut avg = all[0]
        .h
        .as_deref()
        .map(FloatHistogram::copy)
        .unwrap_or_default();
    let mut count = 1.0;
    let mut counter_reset_seen = avg.counter_reset_hint == CounterResetHint::CounterReset;
    let mut not_counter_reset_seen = avg.counter_reset_hint == CounterResetHint::NotCounterReset;
    let mut reconciled_seen = false;
    let mut compensation: Option<FloatHistogram> = None;
    for p in all.into_iter().skip(1) {
        let h = p.h.unwrap_or_default();
        match h.counter_reset_hint {
            CounterResetHint::CounterReset => counter_reset_seen = true,
            CounterResetHint::NotCounterReset => not_counter_reset_seen = true,
            _ => {}
        }
        count += 1.0;
        let q = (count - 1.0) / count;
        if let Some(c) = &mut compensation {
            c.mul(q);
        }
        let mut to_add = h;
        to_add = std::sync::Arc::new(to_add.as_ref().clone());
        std::sync::Arc::make_mut(&mut to_add).div(count);
        avg.mul(q);
        let (comp, _collision, reconciled) = match mimir_tsdb::chunkenc::FloatHistogram::kahan_add(
            &mut avg,
            &to_add,
            compensation,
        ) {
            Ok(v) => v,
            Err(err)
                if err.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema =>
            {
                emit_metric_annotation(
                    emit,
                    crate::types::annotations::new_mixed_exponential_custom_histograms_warning,
                );
                return Ok(None);
            }
            Err(err) => return Err(err.into()),
        };
        compensation = Some(comp);
        reconciled_seen |= reconciled;
    }
    if counter_reset_seen && not_counter_reset_seen {
        emit_agg_counter_reset_collision(emit);
    }
    if reconciled_seen {
        emit_agg_mismatched(emit);
    }
    if let Some(comp) = compensation {
        match mimir_tsdb::chunkenc::FloatHistogram::add(&mut avg, &comp) {
            Ok(_) => {}
            Err(err)
                if err.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema =>
            {
                emit_metric_annotation(
                    emit,
                    crate::types::annotations::new_mixed_exponential_custom_histograms_warning,
                );
                return Ok(None);
            }
            Err(err) => return Err(err.into()),
        }
    }
    Ok(Some(avg))
}

pub fn changes_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(resets_changes(false), true)
}

pub fn resets_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(resets_changes(true), true)
}

pub fn pick_anchor_start_indices(
    load_float: impl Fn(usize) -> (f64, i64, bool, usize),
    load_hist: impl Fn(usize) -> (Option<Arc<FloatHistogram>>, i64, bool, usize),
    n_floats: usize,
    n_hists: usize,
    range_start: i64,
) -> (usize, usize, bool) {
    let mut last_float = None;
    let mut last_hist = None;
    for i in 0..n_floats {
        let (_, t, _, _) = load_float(i);
        if t <= range_start {
            last_float = Some(i);
        } else {
            break;
        }
    }
    for i in 0..n_hists {
        let (_, t, _, _) = load_hist(i);
        if t <= range_start {
            last_hist = Some(i);
        } else {
            break;
        }
    }
    let next_float = last_float.map(|i| i + 1).unwrap_or(0);
    let next_hist = last_hist.map(|i| i + 1).unwrap_or(0);
    if next_float >= n_floats && next_hist >= n_hists {
        return (0, 0, false);
    }
    if last_float.is_none() && last_hist.is_none() {
        return (0, 0, true);
    }
    let mut float_is_anchor = last_hist.is_none();
    if !float_is_anchor && last_float.is_some() {
        let (_, ft, _, _) = load_float(last_float.unwrap_or(0));
        let (_, ht, _, _) = load_hist(last_hist.unwrap_or(0));
        float_is_anchor = ft >= ht;
    }
    if float_is_anchor {
        (last_float.unwrap_or(usize::MAX), next_hist, true)
    } else {
        (next_float, last_hist.unwrap_or(usize::MAX), true)
    }
}

fn resets_changes(is_reset: bool) -> Arc<RangeVectorStepFunction> {
    Arc::new(move |step, _, _, _, _| {
        let f_head_tail = step
            .floats
            .as_ref()
            .map(|v| v.points())
            .unwrap_or((&[], &[]));
        let h_head_tail = step
            .histograms
            .as_ref()
            .map(|v| v.points())
            .unwrap_or((&[], &[]));
        if f_head_tail.0.is_empty()
            && h_head_tail.0.is_empty()
            && f_head_tail.1.is_empty()
            && h_head_tail.1.is_empty()
        {
            return Ok(RangeVectorStepResult::none());
        }
        let f_points: Vec<FPoint> = f_head_tail.0.iter().chain(f_head_tail.1).copied().collect();
        let h_points: Vec<HPoint> = h_head_tail.0.iter().chain(h_head_tail.1).cloned().collect();
        let mut f_idx = 0usize;
        let mut h_idx = 0usize;
        if step.anchored {
            let (fi, hi, has) = pick_anchor_start_indices(
                |i| {
                    f_points
                        .get(i)
                        .map(|p| (p.f, p.t, true, i + 1))
                        .unwrap_or((0.0, 0, false, i))
                },
                |i| {
                    h_points
                        .get(i)
                        .map(|p| (p.h.clone(), p.t, true, i + 1))
                        .unwrap_or((None, 0, false, i))
                },
                f_points.len(),
                h_points.len(),
                step.range_start,
            );
            if !has {
                return Ok(RangeVectorStepResult::none());
            }
            f_idx = fi;
            h_idx = hi;
        }
        enum Prev {
            Float(f64),
            Hist(Arc<FloatHistogram>),
        }
        let mut prev = if f_idx < f_points.len()
            && (h_idx >= h_points.len() || f_points[f_idx].t <= h_points[h_idx].t)
        {
            let p = f_points[f_idx];
            f_idx += 1;
            Prev::Float(p.f)
        } else if h_idx < h_points.len() {
            let p = h_points[h_idx].clone();
            h_idx += 1;
            Prev::Hist(p.h.unwrap_or_default())
        } else {
            return Ok(RangeVectorStepResult::none());
        };
        let mut count = 0.0;
        // Upstream feeds the first sample through the loop again, so it is compared with itself.
        if is_reset {
            if let Prev::Hist(first) = &prev {
                if first.detect_reset(first) {
                    count += 1.0;
                }
            }
        }
        loop {
            let next = match (&prev, f_idx < f_points.len(), h_idx < h_points.len()) {
                (_, true, true) => {
                    if f_points[f_idx].t <= h_points[h_idx].t {
                        let p = f_points[f_idx];
                        f_idx += 1;
                        Some(Prev::Float(p.f))
                    } else {
                        let p = h_points[h_idx].clone();
                        h_idx += 1;
                        Some(Prev::Hist(p.h.unwrap_or_default()))
                    }
                }
                (_, true, false) => {
                    let p = f_points[f_idx];
                    f_idx += 1;
                    Some(Prev::Float(p.f))
                }
                (_, false, true) => {
                    let p = h_points[h_idx].clone();
                    h_idx += 1;
                    Some(Prev::Hist(p.h.unwrap_or_default()))
                }
                _ => None,
            };
            let Some(current) = next else { break };
            match (&prev, &current) {
                (Prev::Float(pf), Prev::Float(cf)) => {
                    if is_reset {
                        if cf < pf {
                            count += 1.0;
                        }
                    } else if cf != pf && !(cf.is_nan() && pf.is_nan()) {
                        count += 1.0;
                    }
                }
                (Prev::Hist(ph), Prev::Hist(ch)) => {
                    if is_reset {
                        if ch.detect_reset(ph) {
                            count += 1.0;
                        }
                    } else if !ch.prom_equals(ph) {
                        count += 1.0;
                    }
                }
                _ => count += 1.0,
            }
            prev = current;
        }
        Ok(RangeVectorStepResult::float(count))
    })
}

pub fn deriv_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, _, _, emit, _| {
            if float_count(step) > 0 && hist_count(step) > 0 {
                emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
            }
            let (head, tail) = step
                .floats
                .as_ref()
                .map(|v| v.points())
                .unwrap_or((&[], &[]));
            if head.len() + tail.len() < 2 {
                return Ok(RangeVectorStepResult::none());
            }
            let (slope, _) = linear_regression(head, tail, head[0].t);
            Ok(RangeVectorStepResult::float(slope))
        }),
        true,
    )
}

pub fn predict_linear_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, args, time_range, emit, _| {
            if float_count(step) > 0 && hist_count(step) > 0 {
                emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
            }
            let (head, tail) = step
                .floats
                .as_ref()
                .map(|v| v.points())
                .unwrap_or((&[], &[]));
            if head.len() + tail.len() < 2 {
                return Ok(RangeVectorStepResult::none());
            }
            let (slope, intercept) = linear_regression(head, tail, step.step_t);
            let idx = time_range.point_index(step.step_t) as usize;
            let duration = args
                .first()
                .and_then(|a| a.samples.get(idx))
                .map(|p| p.f)
                .unwrap_or(f64::NAN);
            Ok(RangeVectorStepResult::float(slope * duration + intercept))
        }),
        true,
    )
}

pub fn linear_regression(head: &[FPoint], tail: &[FPoint], intercept_time: i64) -> (f64, f64) {
    let mut n = 0.0;
    let mut sum_x = 0.0;
    let mut cx = 0.0;
    let mut sum_y = 0.0;
    let mut cy = 0.0;
    let mut sum_xy = 0.0;
    let mut cxy = 0.0;
    let mut sum_x2 = 0.0;
    let mut cx2 = 0.0;
    let init_y = head.first().map(|p| p.f).unwrap_or(0.0);
    let mut const_y = true;
    let mut accumulate = |points: &[FPoint], is_head: bool| {
        for (i, sample) in points.iter().enumerate() {
            if const_y && (i > 0 || !is_head) && sample.f != init_y {
                const_y = false;
            }
            n += 1.0;
            let x = (sample.t - intercept_time) as f64 / 1e3;
            let (v, c) = crate::floats::kahan_sum_inc(x, sum_x, cx);
            sum_x = v;
            cx = c;
            let (v, c) = crate::floats::kahan_sum_inc(sample.f, sum_y, cy);
            sum_y = v;
            cy = c;
            let (v, c) = crate::floats::kahan_sum_inc(x * sample.f, sum_xy, cxy);
            sum_xy = v;
            cxy = c;
            let (v, c) = crate::floats::kahan_sum_inc(x * x, sum_x2, cx2);
            sum_x2 = v;
            cx2 = c;
        }
    };
    accumulate(head, true);
    accumulate(tail, false);
    if const_y {
        if init_y.is_infinite() {
            return (f64::NAN, f64::NAN);
        }
        return (0.0, init_y);
    }
    sum_x += cx;
    sum_y += cy;
    sum_xy += cxy;
    sum_x2 += cx2;
    let cov_xy = sum_xy - sum_x * sum_y / n;
    let var_x = sum_x2 - sum_x * sum_x / n;
    let slope = cov_xy / var_x;
    let intercept = sum_y / n - slope * sum_x / n;
    (slope, intercept)
}

pub fn irate_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(irate_idelta(true), true)
}

pub fn idelta_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(irate_idelta(false), true)
}

fn irate_idelta(is_rate: bool) -> Arc<RangeVectorStepFunction> {
    Arc::new(move |step, _, _, emit, _| {
        let f_count = float_count(step);
        let h_count = hist_count(step);
        if f_count + h_count < 2 {
            return Ok(RangeVectorStepResult::none());
        }
        if f_count < 2 && h_count < 2 {
            emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
            return Ok(RangeVectorStepResult::none());
        }
        let last_float = step.floats.as_ref().and_then(|v| v.last());
        let last_hist = step.histograms.as_ref().and_then(|v| v.last());
        let use_histograms = match (last_float, last_hist) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(f), Some(h)) if f.t > h.t => {
                if f_count < 2 {
                    emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
                    return Ok(RangeVectorStepResult::none());
                }
                let second = step
                    .floats
                    .as_ref()
                    .map(|v| v.point_at(f_count - 2))
                    .unwrap_or_default();
                if second.t < h.t {
                    emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
                    return Ok(RangeVectorStepResult::none());
                }
                false
            }
            (Some(f), Some(_)) => {
                if h_count < 2 {
                    emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
                    return Ok(RangeVectorStepResult::none());
                }
                let second = step
                    .histograms
                    .as_ref()
                    .map(|v| v.point_at(h_count - 2))
                    .unwrap_or_default();
                if second.t < f.t {
                    emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
                    return Ok(RangeVectorStepResult::none());
                }
                true
            }
        };
        if use_histograms {
            let last = step
                .histograms
                .as_ref()
                .map(|v| v.point_at(h_count - 1))
                .unwrap_or_default();
            let second = step
                .histograms
                .as_ref()
                .map(|v| v.point_at(h_count - 2))
                .unwrap_or_default();
            return histogram_irate_idelta(is_rate, &last, &second, emit);
        }
        let last = step
            .floats
            .as_ref()
            .map(|v| v.point_at(f_count - 1))
            .unwrap_or_default();
        let second = step
            .floats
            .as_ref()
            .map(|v| v.point_at(f_count - 2))
            .unwrap_or_default();
        let mut value = if is_rate && last.f < second.f {
            last.f
        } else {
            last.f - second.f
        };
        let interval = last.t - second.t;
        if interval == 0 {
            return Ok(RangeVectorStepResult::none());
        }
        if is_rate {
            value /= interval as f64 / 1000.0;
        }
        Ok(RangeVectorStepResult::float(value))
    })
}

fn histogram_irate_idelta(
    is_rate: bool,
    last: &HPoint,
    second: &HPoint,
    emit: &EmitAnnotation,
) -> Result<RangeVectorStepResult, Error> {
    let last_h = last.h.as_deref().cloned().unwrap_or_default();
    let second_h = second.h.as_deref().cloned().unwrap_or_default();
    let mut result = last_h.copy();
    if is_rate
        && (last_h.counter_reset_hint == CounterResetHint::GaugeType
            || second_h.counter_reset_hint == CounterResetHint::GaugeType)
    {
        emit_metric_annotation(emit, new_native_histogram_not_counter_warning);
    }
    if !is_rate
        && (last_h.counter_reset_hint != CounterResetHint::GaugeType
            || second_h.counter_reset_hint != CounterResetHint::GaugeType)
    {
        emit_metric_annotation(emit, new_native_histogram_not_gauge_warning);
    }
    if !is_rate || !last_h.detect_reset(&second_h) {
        match result.sub(&second_h) {
            Ok((_c, reconciled)) => {
                if reconciled {
                    emit_sub_mismatched(emit);
                }
            }
            Err(err)
                if err.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema =>
            {
                emit_metric_annotation(
                    emit,
                    crate::types::annotations::new_mixed_exponential_custom_histograms_warning,
                );
                return Ok(RangeVectorStepResult::none());
            }
            Err(err) => return Err(err.into()),
        }
    }
    result.counter_reset_hint = CounterResetHint::GaugeType;
    result.compact(0);
    let interval = last.t - second.t;
    if interval == 0 {
        return Ok(RangeVectorStepResult::none());
    }
    if is_rate {
        result.div(interval as f64 / 1000.0);
    }
    Ok(RangeVectorStepResult::histogram(Arc::new(result)))
}

fn stddev_stdvar(is_stddev: bool) -> Arc<RangeVectorStepFunction> {
    Arc::new(move |step, _, _, emit, _| {
        let mut values = Vec::new();
        for_each_float(step, |p| values.push(p.f));
        if values.is_empty() {
            return Ok(RangeVectorStepResult::none());
        }
        if hist_count(step) > 0 {
            emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
        }
        let mut count = 0.0;
        let mut mean = 0.0;
        let mut mean_c = 0.0;
        let mut deviation = 0.0;
        let mut deviation_c = 0.0;
        for value in values {
            count += 1.0;
            let delta = value - (mean + mean_c);
            let (m, mc) = crate::floats::kahan_sum_inc(delta / count, mean, mean_c);
            mean = m;
            mean_c = mc;
            let (d, dc) = crate::floats::kahan_sum_inc(
                delta * (value - (mean + mean_c)),
                deviation,
                deviation_c,
            );
            deviation = d;
            deviation_c = dc;
        }
        let mut result = (deviation + deviation_c) / count;
        if is_stddev {
            result = result.sqrt();
        }
        Ok(RangeVectorStepResult::float(result))
    })
}

pub fn stddev_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(stddev_stdvar(true), true)
}

pub fn stdvar_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(stddev_stdvar(false), true)
}

pub fn quantile_over_time_definition() -> FunctionOverRangeVectorDefinition {
    let mut def = simple_range(
        Arc::new(|step, args, time_range, emit, tracker| {
            if float_count(step) == 0 {
                return Ok(RangeVectorStepResult::none());
            }
            if hist_count(step) > 0 {
                emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
            }
            let idx = time_range.point_index(step.step_t) as usize;
            let q = args
                .first()
                .and_then(|a| a.samples.get(idx))
                .map(|p| p.f)
                .unwrap_or(f64::NAN);
            if q.is_nan() || !(0.0..=1.0).contains(&q) {
                emit_annotation(emit, move |pos| new_invalid_quantile_warning(q, pos));
            }
            let (head, tail) = step
                .floats
                .as_ref()
                .map(|v| v.points())
                .unwrap_or((&[], &[]));
            let mut values =
                crate::types::pool::get_f64_slice_empty(head.len() + tail.len(), tracker)?;
            for_each_float(step, |p| values.push(p.f));
            let result = crate::floats::quantile(q, &mut values);
            crate::types::pool::put_f64_slice(&mut values, tracker);
            Ok(RangeVectorStepResult::float(result))
        }),
        true,
    );
    def.use_first_argument_position_for_annotations = true;
    def
}

pub fn double_exponential_smoothing_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, args, time_range, emit, _| {
            if float_count(step) == 0 && hist_count(step) == 0 {
                return Ok(RangeVectorStepResult::none());
            }
            let idx = time_range.point_index(step.step_t) as usize;
            let sf = args
                .first()
                .and_then(|a| a.samples.get(idx))
                .map(|p| p.f)
                .unwrap_or(f64::NAN);
            if sf <= 0.0 || sf >= 1.0 {
                return Err(format!(
                    "invalid smoothing factor. Expected: 0 < sf < 1, got: {}",
                    mimir_tsdb::chunkenc::format_go_f(sf)
                )
                .into());
            }
            let tf = args
                .get(1)
                .and_then(|a| a.samples.get(idx))
                .map(|p| p.f)
                .unwrap_or(f64::NAN);
            if tf <= 0.0 || tf >= 1.0 {
                return Err(format!(
                    "invalid trend factor. Expected: 0 < tf < 1, got: {}",
                    mimir_tsdb::chunkenc::format_go_f(tf)
                )
                .into());
            }
            if float_count(step) > 0 && hist_count(step) > 0 {
                emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
            }
            let (head, tail) = step
                .floats
                .as_ref()
                .map(|v| v.points())
                .unwrap_or((&[], &[]));
            calculate_double_exponential_smoothing(head, tail, sf, tf)
        }),
        true,
    )
}

pub fn calculate_double_exponential_smoothing(
    head: &[FPoint],
    tail: &[FPoint],
    smoothing_factor: f64,
    trend_factor: f64,
) -> Result<RangeVectorStepResult, Error> {
    if head.len() + tail.len() < 2 {
        return Ok(RangeVectorStepResult::none());
    }
    let mut smooth0 = 0.0;
    let mut smooth1 = head[0].f;
    let mut estimated_trend = if head.len() == 1 {
        tail[0].f - head[0].f
    } else {
        head[1].f - head[0].f
    };
    let mut first_after_init = true;
    let mut accumulate = |samples: &[FPoint]| {
        for sample in samples {
            let x = smoothing_factor * sample.f;
            if first_after_init {
                first_after_init = false;
            } else {
                estimated_trend =
                    trend_factor * (smooth1 - smooth0) + (1.0 - trend_factor) * estimated_trend;
            }
            let y = (1.0 - smoothing_factor) * (smooth1 + estimated_trend);
            smooth0 = smooth1;
            smooth1 = x + y;
        }
    };
    accumulate(&head[1..]);
    accumulate(tail);
    Ok(RangeVectorStepResult::float(smooth1))
}

pub fn mad_over_time_definition() -> FunctionOverRangeVectorDefinition {
    simple_range(
        Arc::new(|step, _, _, emit, tracker| {
            let (head, tail) = step
                .floats
                .as_ref()
                .map(|v| v.points())
                .unwrap_or((&[], &[]));
            let mut values =
                crate::types::pool::get_f64_slice_empty(head.len() + tail.len(), tracker)?;
            for_each_float(step, |p| values.push(p.f));
            if values.is_empty() {
                crate::types::pool::put_f64_slice(&mut values, tracker);
                return Ok(RangeVectorStepResult::none());
            }
            if hist_count(step) > 0 {
                emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
            }
            if values.iter().any(|v| v.is_nan()) {
                crate::types::pool::put_f64_slice(&mut values, tracker);
                return Ok(RangeVectorStepResult::float(f64::NAN));
            }
            let median = crate::floats::quantile(0.5, &mut values);
            for v in &mut values {
                *v = (*v - median).abs();
            }
            let result = crate::floats::quantile(0.5, &mut values);
            crate::types::pool::put_f64_slice(&mut values, tracker);
            Ok(RangeVectorStepResult::float(result))
        }),
        true,
    )
}

pub fn sum_histograms_from_parts(
    head: &[HPoint],
    tail: &[HPoint],
    emit: &EmitAnnotation,
) -> Result<Option<FloatHistogram>, Error> {
    sum_histograms(head, tail, emit)
}

#[allow(dead_code, clippy::type_complexity)]
fn _unused(
    _step: &RangeVectorStepData,
    _tracker: &MemoryConsumptionTracker,
    _h: FloatHistogram,
    _hint: CounterResetHint,
    _rate: fn(bool, usize, &[FPoint], &[FPoint], i64, i64, f64, bool) -> f64,
) {
    let _ = calculate_float_rate;
    let _ = calculate_histogram_rate;
    let _ = native_histogram_error_result;
    let _ = new_start_time_overlap_warning;
    let _ = put_unused;
}

#[allow(dead_code)]
fn put_unused() {}
