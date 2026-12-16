//! Ported from github.com/prometheus/prometheus/promql/functions.go
//!
//! Complete PromQL function implementations. Range-vector functions consume
//! the evaluator's matrix window; instant-vector functions operate per step.

use std::cmp::Ordering;
use std::collections::HashMap;

use mimir_common::go_time::{go_float_to_i64, GoUtc};
use mimir_common::math_util;
use mimir_tsdb::chunkenc::CounterResetHint;
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};
use mimir_tsdb::matcher::MatchType;

use crate::ast::Expressions;

use super::annotations::{self, Annotations, HistogramOperation};
use super::quantile::{
    bucket_fraction, bucket_quantile, histogram_fraction, histogram_quantile, Bucket,
};
use super::storage::StartTimestamps;
use super::value::{FPoint, Sample, Series, Vector};

pub const NORMAL_NAN_BITS: u64 = 0x7ff8_0000_0000_0001;

#[derive(Clone, Debug, Default)]
pub struct EvalNodeHelper {
    pub ts: i64,
    pub out: Vector,
    pub lookback_delta_ms: i64,
    pub enable_delayed_name_removal: bool,
    pub start_timestamps: Option<StartTimestamps>,
    pub signature_to_metric_with_buckets: Vec<MetricWithBuckets>,
    pub native_histogram_samples: Vec<Sample>,
    pub quantile_strs: HashMap<u64, String>,
    pub signature_to_labels_with_quantile: HashMap<Vec<u8>, Vec<(u64, Labels)>>,
    pub lbl_buf: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct MetricWithBuckets {
    pub metric: Labels,
    pub buckets: Vec<Bucket>,
}

pub type FunctionCall = fn(
    vector_vals: &[Vector],
    matrix_vals: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations);

pub fn function_names() -> impl Iterator<Item = &'static str> {
    crate::functions::FUNCTIONS.keys().copied()
}

pub fn function_call(name: &str) -> Option<FunctionCall> {
    match name {
        "abs" => Some(func_abs),
        "absent" => Some(func_absent),
        "absent_over_time" => Some(func_absent_over_time),
        "acos" => Some(func_acos),
        "acosh" => Some(func_acosh),
        "asin" => Some(func_asin),
        "asinh" => Some(func_asinh),
        "atan" => Some(func_atan),
        "atanh" => Some(func_atanh),
        "avg_over_time" => Some(func_avg_over_time),
        "ceil" => Some(func_ceil),
        "changes" => Some(func_changes),
        "clamp" => Some(func_clamp),
        "clamp_max" => Some(func_clamp_max),
        "clamp_min" => Some(func_clamp_min),
        "cos" => Some(func_cos),
        "cosh" => Some(func_cosh),
        "count_over_time" => Some(func_count_over_time),
        "days_in_month" => Some(func_days_in_month),
        "day_of_month" => Some(func_day_of_month),
        "day_of_week" => Some(func_day_of_week),
        "day_of_year" => Some(func_day_of_year),
        "deg" => Some(func_deg),
        "delta" => Some(func_delta),
        "deriv" => Some(func_deriv),
        "double_exponential_smoothing" | "holt_winters" => Some(func_double_exponential_smoothing),
        "exp" => Some(func_exp),
        "first_over_time" => Some(func_first_over_time),
        "floor" => Some(func_floor),
        "histogram_avg" => Some(func_histogram_avg),
        "histogram_count" => Some(func_histogram_count),
        "histogram_fraction" => Some(func_histogram_fraction),
        "histogram_quantile" => Some(func_histogram_quantile),
        "histogram_quantiles" => Some(func_histogram_quantiles),
        "histogram_stddev" => Some(func_histogram_stddev),
        "histogram_stdvar" => Some(func_histogram_stdvar),
        "histogram_sum" => Some(func_histogram_sum),
        "hour" => Some(func_hour),
        "idelta" => Some(func_idelta),
        "increase" => Some(func_increase),
        "info" => None,
        "integral" => Some(func_integral),
        "irate" => Some(func_irate),
        "label_join" | "label_replace" => None,
        "last_over_time" => Some(func_last_over_time),
        "ln" => Some(func_ln),
        "log10" => Some(func_log10),
        "log2" => Some(func_log2),
        "mad_over_time" => Some(func_mad_over_time),
        "max_of" => Some(func_max_of),
        "max_over_time" => Some(func_max_over_time),
        "min_of" => Some(func_min_of),
        "min_over_time" => Some(func_min_over_time),
        "minute" => Some(func_minute),
        "month" => Some(func_month),
        "pi" => Some(func_pi),
        "predict_linear" => Some(func_predict_linear),
        "present_over_time" => Some(func_present_over_time),
        "quantile_over_time" => Some(func_quantile_over_time),
        "rad" => Some(func_rad),
        "rate" => Some(func_rate),
        "resets" => Some(func_resets),
        "round" => Some(func_round),
        "scalar" => Some(func_scalar),
        "sgn" => Some(func_sgn),
        "sin" => Some(func_sin),
        "sinh" => Some(func_sinh),
        "sort" => Some(func_sort),
        "sort_by_label" => Some(func_sort_by_label),
        "sort_by_label_desc" => Some(func_sort_by_label_desc),
        "sort_desc" => Some(func_sort_desc),
        "sqrt" => Some(func_sqrt),
        "start_timestamp" => Some(func_start_timestamp),
        "stddev_over_time" => Some(func_stddev_over_time),
        "stdvar_over_time" => Some(func_stdvar_over_time),
        "sum_over_time" => Some(func_sum_over_time),
        "tan" => Some(func_tan),
        "tanh" => Some(func_tanh),
        "time" => Some(func_time),
        "timestamp" => Some(func_timestamp),
        "ts_of_first_over_time" => Some(func_ts_of_first_over_time),
        "ts_of_last_over_time" => Some(func_ts_of_last_over_time),
        "ts_of_max_over_time" => Some(func_ts_of_max_over_time),
        "ts_of_min_over_time" => Some(func_ts_of_min_over_time),
        "vector" => Some(func_vector),
        "year" => Some(func_year),
        _ => None,
    }
}

pub fn get_metric_name(metric: &Labels) -> String {
    metric.get(METRIC_NAME).to_string()
}

fn drop_metric_name_if_needed(metric: &Labels, delayed: bool) -> Labels {
    if delayed {
        metric.clone()
    } else {
        metric.drop_reserved(|name| name == METRIC_NAME || name == "__type__" || name == "__unit__")
    }
}

fn simple_float_func(
    vector_vals: &[Vector],
    enh: &mut EvalNodeHelper,
    f: impl Fn(f64) -> f64,
) -> Vector {
    let mut out = std::mem::take(&mut enh.out);
    for sample in &vector_vals[0] {
        if sample.h.is_some() {
            continue;
        }
        out.push(Sample {
            metric: drop_metric_name_if_needed(&sample.metric, enh.enable_delayed_name_removal),
            f: f(sample.f),
            drop_name: true,
            ..Sample::float(Labels::empty(), 0, 0.0)
        });
    }
    out
}

fn simple_histogram_func(
    vector_vals: &[Vector],
    enh: &mut EvalNodeHelper,
    f: impl Fn(&FloatHistogram) -> f64,
) -> Vector {
    let mut out = std::mem::take(&mut enh.out);
    for sample in &vector_vals[0] {
        if let Some(h) = &sample.h {
            out.push(Sample {
                metric: drop_metric_name_if_needed(&sample.metric, enh.enable_delayed_name_removal),
                f: f(h),
                drop_name: true,
                ..Sample::float(Labels::empty(), 0, 0.0)
            });
        }
    }
    out
}

fn aggr_over_time(
    matrix_val: &[Series],
    enh: &mut EvalNodeHelper,
    f: impl Fn(&Series) -> f64,
) -> Vector {
    if matrix_val.is_empty() {
        return std::mem::take(&mut enh.out);
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, f(&matrix_val[0])));
    out
}

fn aggr_hist_over_time(
    matrix_val: &[Series],
    enh: &mut EvalNodeHelper,
    mut f: impl FnMut(&Series) -> Result<FloatHistogram, String>,
) -> (Vector, Option<String>) {
    if matrix_val.is_empty() {
        return (std::mem::take(&mut enh.out), None);
    }
    match f(&matrix_val[0]) {
        Ok(h) => {
            let mut out = std::mem::take(&mut enh.out);
            out.push(Sample::histogram(Labels::empty(), 0, h));
            (out, None)
        }
        Err(e) => (std::mem::take(&mut enh.out), Some(e)),
    }
}

pub fn kahan_inc(inc: f64, sum: f64, c: f64) -> (f64, f64) {
    let t = sum + inc;
    let new_c = if t.is_infinite() {
        0.0
    } else if sum.abs() >= inc.abs() {
        c + ((sum - t) + inc)
    } else {
        c + ((inc - t) + sum)
    };
    (t, new_c)
}

fn func_time(
    _v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        vec![Sample::float(Labels::empty(), 0, enh.ts as f64 / 1000.0)],
        Annotations::new(),
    )
}

fn func_pi(
    _v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    _enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        vec![Sample::float(Labels::empty(), 0, std::f64::consts::PI)],
        Annotations::new(),
    )
}

fn func_vector(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, v[0][0].f));
    (out, Annotations::new())
}

fn func_scalar(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let mut value = 0.0;
    let mut found = false;
    for s in &v[0] {
        if s.h.is_some() {
            continue;
        }
        if found {
            let mut out = std::mem::take(&mut enh.out);
            out.push(Sample::float(Labels::empty(), 0, f64::NAN));
            return (out, Annotations::new());
        }
        found = true;
        value = s.f;
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(
        Labels::empty(),
        0,
        if found { value } else { f64::NAN },
    ));
    (out, Annotations::new())
}

fn func_absent(
    v: &[Vector],
    _m: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if !v[0].is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(
        create_labels_for_absent_function(&args.0[0]),
        0,
        1.0,
    ));
    (out, Annotations::new())
}

fn func_absent_over_time(
    _v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, 1.0));
    (out, Annotations::new())
}

fn func_present_over_time(
    _v: &[Vector],
    matrix: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (aggr_over_time(matrix, enh, |_| 1.0), Annotations::new())
}

fn func_count_over_time(
    _v: &[Vector],
    matrix: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        aggr_over_time(matrix, enh, |s| {
            (s.floats.len() + s.histograms.len()) as f64
        }),
        Annotations::new(),
    )
}

fn func_first_over_time(
    _v: &[Vector],
    matrix: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let el = &matrix[0];
    let mut out = std::mem::take(&mut enh.out);
    let f = el.floats.first();
    let h = el.histograms.first();
    let mut sample = match (f, h) {
        (Some(f), Some(h)) if h.t < f.t => Sample::histogram(el.metric.clone(), 0, h.h.copy()),
        (Some(f), _) => Sample::float(el.metric.clone(), 0, f.f),
        (None, Some(h)) => Sample::histogram(el.metric.clone(), 0, h.h.copy()),
        (None, None) => return (out, Annotations::new()),
    };
    sample.drop_name = el.drop_name;
    out.push(sample);
    (out, Annotations::new())
}

fn func_last_over_time(
    _v: &[Vector],
    matrix: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let el = &matrix[0];
    let mut out = std::mem::take(&mut enh.out);
    let f = el.floats.last();
    let h = el.histograms.last();
    let mut sample = match (f, h) {
        (Some(_), Some(h)) if f.is_none_or(|f| h.t >= f.t) => {
            Sample::histogram(el.metric.clone(), 0, h.h.copy())
        }
        (Some(f), _) => Sample::float(el.metric.clone(), 0, f.f),
        (None, Some(h)) => Sample::histogram(el.metric.clone(), 0, h.h.copy()),
        (None, None) => return (out, Annotations::new()),
    };
    sample.drop_name = el.drop_name;
    out.push(sample);
    (out, Annotations::new())
}

fn compare_over_time(
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
    compare: impl Fn(f64, f64) -> bool,
    return_timestamp: bool,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let samples = &matrix[0];
    let mut annos = Annotations::new();
    if samples.floats.is_empty() {
        return (std::mem::take(&mut enh.out), annos);
    }
    if !samples.histograms.is_empty() {
        annos.add(annotations::histogram_ignored_in_mixed_range_info(
            &get_metric_name(&samples.metric),
            args.0[0].position_range(),
        ));
    }
    let mut value = samples.floats[0].f;
    let mut ts = samples.floats[0].t;
    for f in &samples.floats {
        if compare(f.f, value) {
            value = f.f;
            ts = f.t;
        }
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(
        Labels::empty(),
        0,
        if return_timestamp {
            ts as f64 / 1000.0
        } else {
            value
        },
    ));
    (out, annos)
}

fn func_max_over_time(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    compare_over_time(m, a, e, |cur, max| cur > max || max.is_nan(), false)
}
fn func_min_over_time(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    compare_over_time(m, a, e, |cur, max| cur < max || max.is_nan(), false)
}
fn func_ts_of_max_over_time(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    compare_over_time(m, a, e, |cur, max| cur >= max || max.is_nan(), true)
}
fn func_ts_of_min_over_time(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    compare_over_time(m, a, e, |cur, max| cur <= max || max.is_nan(), true)
}

fn func_avg_over_time(
    _v: &[Vector],
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let first = &matrix[0];
    if !first.floats.is_empty() && !first.histograms.is_empty() {
        let mut annos = Annotations::new();
        annos.add(annotations::mixed_floats_histograms_warning(
            &get_metric_name(&first.metric),
            args.0[0].position_range(),
        ));
        return (std::mem::take(&mut enh.out), annos);
    }
    if first.floats.is_empty() {
        let mut annos = Annotations::new();
        let (vec, err) = aggr_hist_over_time(matrix, enh, |s| {
            let mut counter_reset_seen = false;
            let mut not_counter_reset_seen = false;
            let mut nhcb_seen = false;
            let mut sum = s.histograms[0].h.copy();
            track_hist_reset(&sum, &mut counter_reset_seen, &mut not_counter_reset_seen);
            let mut mean: Option<FloatHistogram> = None;
            let mut kahan_c: Option<FloatHistogram> = None;
            let mut count = 1.0;
            let mut incremental_mean = false;
            for (i, h) in s.histograms[1..].iter().enumerate() {
                track_hist_reset(&h.h, &mut counter_reset_seen, &mut not_counter_reset_seen);
                count = (i + 2) as f64;
                if !incremental_mean {
                    let mut sum_copy = sum.copy();
                    let c_copy = kahan_c.as_ref().map(|c| c.copy());
                    let (new_c, _, nhcb) = sum_copy
                        .kahan_add(&h.h, c_copy)
                        .map_err(|e| e.to_string())?;
                    if nhcb {
                        nhcb_seen = true;
                    }
                    if !sum_copy.has_overflow() {
                        sum = sum_copy;
                        kahan_c = Some(new_c);
                        continue;
                    }
                    incremental_mean = true;
                    mean = Some(sum.copy().div(count - 1.0).clone());
                    if let Some(c) = kahan_c.as_mut() {
                        c.div(count - 1.0);
                    }
                }
                let q = (count - 1.0) / count;
                if let Some(c) = kahan_c.as_mut() {
                    c.mul(q);
                }
                let to_add = h.h.copy().div(count).clone();
                let m = mean.as_mut().ok_or("mean missing")?;
                let (new_c, _, nhcb) = m
                    .mul(q)
                    .kahan_add(&to_add, kahan_c.take())
                    .map_err(|e| e.to_string())?;
                kahan_c = Some(new_c);
                if nhcb {
                    nhcb_seen = true;
                }
            }
            if counter_reset_seen && not_counter_reset_seen {
                annos.add(annotations::histogram_counter_reset_collision_warning(
                    args.0[0].position_range(),
                    HistogramOperation::Aggregation,
                ));
            }
            if nhcb_seen {
                annos.add(annotations::mismatched_custom_buckets_histograms_info(
                    args.0[0].position_range(),
                    HistogramOperation::Aggregation,
                ));
            }
            if incremental_mean {
                let mut m = mean.unwrap_or_default();
                if let Some(c) = kahan_c {
                    m.add(&c).map_err(|e| e.to_string())?;
                }
                return Ok(m);
            }
            let mut result = sum.div(count).clone();
            if let Some(mut c) = kahan_c {
                result.add(c.div(count)).map_err(|e| e.to_string())?;
            }
            Ok(result)
        });
        if let Some(err) = err {
            if err.contains("mix of exponential and custom") {
                let mut a = Annotations::new();
                a.add(annotations::mixed_exponential_custom_histograms_warning(
                    &get_metric_name(&first.metric),
                    args.0[0].position_range(),
                ));
                return (std::mem::take(&mut enh.out), a);
            }
            let mut out = std::mem::take(&mut enh.out);
            out.push(Sample::float(Labels::empty(), 0, f64::NAN));
            return (out, annos);
        }
        return (vec, annos);
    }
    (
        aggr_over_time(matrix, enh, |s| {
            let mut sum = s.floats[0].f;
            let mut count = 1.0;
            let mut mean = 0.0;
            let mut kahan_c = 0.0;
            let mut incremental_mean = false;
            for (i, f) in s.floats[1..].iter().enumerate() {
                count = (i + 2) as f64;
                if !incremental_mean {
                    let (new_sum, new_c) = kahan_inc(f.f, sum, kahan_c);
                    if !new_sum.is_infinite() {
                        sum = new_sum;
                        kahan_c = new_c;
                        continue;
                    }
                    incremental_mean = true;
                    mean = sum / (count - 1.0);
                    kahan_c /= count - 1.0;
                }
                let q = (count - 1.0) / count;
                let (m, c) = kahan_inc(f.f / count, q * mean, q * kahan_c);
                mean = m;
                kahan_c = c;
            }
            if incremental_mean {
                mean + kahan_c
            } else {
                sum / count + kahan_c / count
            }
        }),
        Annotations::new(),
    )
}

fn track_hist_reset(
    h: &FloatHistogram,
    counter_reset_seen: &mut bool,
    not_counter_reset_seen: &mut bool,
) {
    match h.counter_reset_hint {
        CounterResetHint::CounterReset => *counter_reset_seen = true,
        CounterResetHint::NotCounterReset => *not_counter_reset_seen = true,
        _ => {}
    }
}

fn func_sum_over_time(
    _v: &[Vector],
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let first = &matrix[0];
    if !first.floats.is_empty() && !first.histograms.is_empty() {
        let mut annos = Annotations::new();
        annos.add(annotations::mixed_floats_histograms_warning(
            &get_metric_name(&first.metric),
            args.0[0].position_range(),
        ));
        return (std::mem::take(&mut enh.out), annos);
    }
    if first.floats.is_empty() {
        let mut annos = Annotations::new();
        let (vec, err) = aggr_hist_over_time(matrix, enh, |s| {
            let mut counter_reset_seen = false;
            let mut not_counter_reset_seen = false;
            let mut nhcb_seen = false;
            let mut sum = s.histograms[0].h.copy();
            track_hist_reset(&sum, &mut counter_reset_seen, &mut not_counter_reset_seen);
            let mut comp: Option<FloatHistogram> = None;
            for h in &s.histograms[1..] {
                track_hist_reset(&h.h, &mut counter_reset_seen, &mut not_counter_reset_seen);
                let (new_c, _, nhcb) = sum.kahan_add(&h.h, comp).map_err(|e| e.to_string())?;
                comp = Some(new_c);
                if nhcb {
                    nhcb_seen = true;
                }
            }
            if let Some(c) = comp {
                let (_, nhcb) = sum.add(&c).map_err(|e| e.to_string())?;
                if nhcb {
                    nhcb_seen = true;
                }
            }
            if counter_reset_seen && not_counter_reset_seen {
                annos.add(annotations::histogram_counter_reset_collision_warning(
                    args.0[0].position_range(),
                    HistogramOperation::Aggregation,
                ));
            }
            if nhcb_seen {
                annos.add(annotations::mismatched_custom_buckets_histograms_info(
                    args.0[0].position_range(),
                    HistogramOperation::Aggregation,
                ));
            }
            Ok(sum)
        });
        if let Some(err) = err {
            if err.contains("mix of exponential and custom") {
                let mut a = Annotations::new();
                a.add(annotations::mixed_exponential_custom_histograms_warning(
                    &get_metric_name(&first.metric),
                    args.0[0].position_range(),
                ));
                return (std::mem::take(&mut enh.out), a);
            }
            return (std::mem::take(&mut enh.out), annos);
        }
        return (vec, annos);
    }
    (
        aggr_over_time(matrix, enh, |s| {
            let mut sum = 0.0;
            let mut c = 0.0;
            for f in &s.floats {
                let (new_sum, new_c) = kahan_inc(f.f, sum, c);
                sum = new_sum;
                c = new_c;
            }
            if sum.is_infinite() {
                sum
            } else {
                sum + c
            }
        }),
        Annotations::new(),
    )
}

macro_rules! simple_math_fn {
    ($name:ident, $f:expr) => {
        fn $name(
            v: &[Vector],
            _m: &[Series],
            _a: &Expressions,
            enh: &mut EvalNodeHelper,
        ) -> (Vector, Annotations) {
            (simple_float_func(v, enh, $f), Annotations::new())
        }
    };
}

simple_math_fn!(func_abs, f64::abs);
simple_math_fn!(func_ceil, f64::ceil);
simple_math_fn!(func_floor, f64::floor);
simple_math_fn!(func_exp, math_util::exp);
simple_math_fn!(func_sqrt, f64::sqrt);
simple_math_fn!(func_ln, math_util::log);
simple_math_fn!(func_log2, math_util::log2);
simple_math_fn!(func_log10, math_util::log10);
simple_math_fn!(func_sin, math_util::sin);
simple_math_fn!(func_cos, math_util::cos);
simple_math_fn!(func_tan, math_util::tan);
simple_math_fn!(func_asin, math_util::asin);
simple_math_fn!(func_acos, math_util::acos);
simple_math_fn!(func_atan, math_util::atan);
simple_math_fn!(func_sinh, math_util::sinh);
simple_math_fn!(func_cosh, math_util::cosh);
simple_math_fn!(func_tanh, math_util::tanh);
simple_math_fn!(func_asinh, math_util::asinh);
simple_math_fn!(func_acosh, math_util::acosh);
simple_math_fn!(func_atanh, math_util::atanh);
simple_math_fn!(func_deg, |v| v * math_util::DEG_PER_RAD);
simple_math_fn!(func_rad, |v| v * math_util::RAD_PER_DEG);

fn func_sgn(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        simple_float_func(v, enh, |v| {
            if v < 0.0 {
                -1.0
            } else if v > 0.0 {
                1.0
            } else {
                v
            }
        }),
        Annotations::new(),
    )
}

fn func_min_of(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let mut a = v[0][0].f;
    let b = v[1][0].f;
    if a > b || a.is_nan() {
        a = b;
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, a));
    (out, Annotations::new())
}

fn func_max_of(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let mut a = v[0][0].f;
    let b = v[1][0].f;
    if a < b || a.is_nan() {
        a = b;
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, a));
    (out, Annotations::new())
}

fn func_clamp(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let min_val = v[1][0].f;
    let max_val = v[2][0].f;
    (clamp_vec(&v[0], min_val, max_val, enh), Annotations::new())
}

fn func_clamp_max(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let max_val = v[1][0].f;
    (
        clamp_vec(&v[0], f64::NEG_INFINITY, max_val, enh),
        Annotations::new(),
    )
}

fn func_clamp_min(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let min_val = v[1][0].f;
    (
        clamp_vec(&v[0], min_val, f64::INFINITY, enh),
        Annotations::new(),
    )
}

use mimir_common::math_util::{go_max as go_math_max, go_min as go_math_min};

#[allow(dead_code)]
fn clamp_vec(vec: &Vector, min_val: f64, max_val: f64, enh: &mut EvalNodeHelper) -> Vector {
    let mut out = std::mem::take(&mut enh.out);
    if max_val < min_val {
        return out;
    }
    for el in vec {
        if el.h.is_some() {
            continue;
        }
        out.push(Sample {
            metric: drop_metric_name_if_needed(&el.metric, enh.enable_delayed_name_removal),
            f: go_math_max(min_val, go_math_min(max_val, el.f)),
            drop_name: true,
            ..Sample::float(Labels::empty(), 0, 0.0)
        });
    }
    out
}

fn func_round(
    v: &[Vector],
    _m: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let mut to_nearest = 1.0;
    if args.0.len() >= 2 {
        to_nearest = v[1][0].f;
    }
    let to_nearest_inverse = 1.0 / to_nearest;
    (
        simple_float_func(v, enh, |f| {
            (f * to_nearest_inverse + 0.5).floor() / to_nearest_inverse
        }),
        Annotations::new(),
    )
}

fn func_timestamp(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let mut out = std::mem::take(&mut enh.out);
    for el in &v[0] {
        out.push(Sample {
            metric: drop_metric_name_if_needed(&el.metric, enh.enable_delayed_name_removal),
            f: el.t as f64 / 1000.0,
            drop_name: true,
            ..Sample::float(Labels::empty(), 0, 0.0)
        });
    }
    (out, Annotations::new())
}

fn func_start_timestamp(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let mut out = std::mem::take(&mut enh.out);
    let sts = enh
        .start_timestamps
        .as_ref()
        .map(|s| s.floats.clone())
        .unwrap_or_default();
    for (i, el) in v[0].iter().enumerate() {
        if i >= sts.len() {
            continue;
        }
        out.push(Sample {
            metric: drop_metric_name_if_needed(&el.metric, enh.enable_delayed_name_removal),
            f: sts[i] as f64 / 1000.0,
            drop_name: true,
            ..Sample::float(Labels::empty(), 0, 0.0)
        });
    }
    (out, Annotations::new())
}

fn func_sort(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    _enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let mut out: Vec<Sample> = v[0].iter().filter(|s| s.h.is_none()).cloned().collect();
    out.sort_by(|a, b| {
        let (a_nan, b_nan) = (a.f.is_nan(), b.f.is_nan());
        if a_nan {
            if b_nan {
                return Ordering::Equal;
            }
            return Ordering::Greater;
        }
        if b_nan {
            return Ordering::Less;
        }
        a.f.partial_cmp(&b.f)
            .unwrap_or(Ordering::Equal)
            .then_with(|| label_cmp(&a.metric, &b.metric))
    });
    (out, Annotations::new())
}

fn func_sort_desc(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    _enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let mut out: Vec<Sample> = v[0].iter().filter(|s| s.h.is_none()).cloned().collect();
    out.sort_by(|a, b| {
        let (a_nan, b_nan) = (a.f.is_nan(), b.f.is_nan());
        if a_nan {
            if b_nan {
                return Ordering::Equal;
            }
            return Ordering::Greater;
        }
        if b_nan {
            return Ordering::Less;
        }
        b.f.partial_cmp(&a.f)
            .unwrap_or(Ordering::Equal)
            .then_with(|| label_cmp(&a.metric, &b.metric))
    });
    (out, Annotations::new())
}

fn label_cmp(a: &Labels, b: &Labels) -> Ordering {
    a.cmp(b)
}

fn func_sort_by_label(
    v: &[Vector],
    _m: &[Series],
    args: &Expressions,
    _enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let labels = string_slice_from_args(&args.0[1..]);
    let mut out = v[0].clone();
    out.sort_by(|a, b| {
        for label in &labels {
            let lv1 = a.metric.get(label);
            let lv2 = b.metric.get(label);
            if lv1 != lv2 {
                let ord = natsort_cmp(lv1, lv2);
                if ord != CmpOrdering::Equal {
                    return ord;
                }
            }
        }
        label_cmp(&a.metric, &b.metric)
    });
    (out, Annotations::new())
}

fn func_sort_by_label_desc(
    v: &[Vector],
    _m: &[Series],
    args: &Expressions,
    _enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let labels = string_slice_from_args(&args.0[1..]);
    let mut out = v[0].clone();
    out.sort_by(|a, b| {
        for label in &labels {
            let lv1 = a.metric.get(label);
            let lv2 = b.metric.get(label);
            if lv1 != lv2 {
                let ord = natsort_cmp(lv1, lv2);
                if ord != CmpOrdering::Equal {
                    return ord.reverse();
                }
            }
        }
        label_cmp(&a.metric, &b.metric).reverse()
    });
    (out, Annotations::new())
}

use std::cmp::Ordering as CmpOrdering;

fn natsort_cmp(a: &str, b: &str) -> CmpOrdering {
    let mut ai = a.chars().peekable();
    let mut bi = b.chars().peekable();
    loop {
        match (ai.peek().copied(), bi.peek().copied()) {
            (None, None) => return CmpOrdering::Equal,
            (None, Some(_)) => return CmpOrdering::Less,
            (Some(_), None) => return CmpOrdering::Greater,
            (Some(ac), Some(bc)) => {
                if ac.is_ascii_digit() && bc.is_ascii_digit() {
                    let mut an = String::new();
                    let mut bn = String::new();
                    while ai.peek().is_some_and(|c| c.is_ascii_digit()) {
                        an.push(ai.next().unwrap_or('0'));
                    }
                    while bi.peek().is_some_and(|c| c.is_ascii_digit()) {
                        bn.push(bi.next().unwrap_or('0'));
                    }
                    let ord = match (an.parse::<i64>(), bn.parse::<i64>()) {
                        (Ok(av), Ok(bv)) => av.cmp(&bv),
                        _ => an.cmp(&bn),
                    };
                    match ord {
                        CmpOrdering::Equal => continue,
                        other => return other,
                    }
                } else {
                    match ac.cmp(&bc) {
                        CmpOrdering::Equal => {
                            ai.next();
                            bi.next();
                        }
                        other => return other,
                    }
                }
            }
        }
    }
}

fn string_slice_from_args(args: &[crate::ast::Expr]) -> Vec<String> {
    args.iter()
        .filter_map(|e| match e {
            crate::ast::Expr::StringLiteral(s) => Some(s.val.clone()),
            _ => None,
        })
        .collect()
}

fn st_or_default(start_timestamps: &[i64], i: usize, default: i64) -> i64 {
    start_timestamps.get(i).copied().unwrap_or(default)
}

pub(crate) fn is_start_timestamp_reset(
    prev_start_timestamp: i64,
    prev_timestamp: i64,
    curr_start_timestamp: i64,
    curr_timestamp: i64,
) -> bool {
    if prev_start_timestamp == curr_start_timestamp
        || curr_start_timestamp == 0
        || curr_start_timestamp >= curr_timestamp
    {
        return false;
    }
    if curr_start_timestamp < prev_timestamp {
        return false;
    }
    if curr_start_timestamp > prev_timestamp {
        return true;
    }
    if prev_start_timestamp > prev_timestamp {
        return false;
    }
    prev_start_timestamp != 0 && prev_start_timestamp != prev_timestamp
}

fn is_start_timestamp_reset_after(t: i64, start_timestamp: i64, timestamp: i64) -> bool {
    if start_timestamp <= t || timestamp <= t {
        return false;
    }
    is_start_timestamp_reset(t, t, start_timestamp, timestamp)
}

fn check_start_time_overlap(
    prev_start_timestamp: i64,
    prev_timestamp: i64,
    curr_start_timestamp: i64,
) -> bool {
    curr_start_timestamp != 0
        && curr_start_timestamp < prev_timestamp
        && curr_start_timestamp != prev_start_timestamp
}

pub fn interpolate(p1: FPoint, p2: FPoint, t: i64, is_counter: bool) -> f64 {
    let mut y1 = p1.f;
    let y2 = p2.f;
    if is_counter && y2 < y1 {
        y1 = 0.0;
    }
    y1 + (y2 - y1) * (t - p1.t) as f64 / (p2.t - p1.t) as f64
}

fn validate_histogram_range(
    h: &[super::value::HPoint],
    is_counter: bool,
    annos: &mut Annotations,
    metric_name: &str,
    pos: crate::posrange::PositionRange,
) -> bool {
    let using_custom = h[0].h.uses_custom_buckets();
    for p in h {
        if p.h.uses_custom_buckets() != using_custom {
            annos.add(annotations::mixed_exponential_custom_histograms_warning(
                metric_name,
                pos,
            ));
            return false;
        }
        if is_counter && p.h.counter_reset_hint == CounterResetHint::GaugeType {
            annos.add(annotations::native_histogram_not_counter_warning(
                metric_name,
                pos,
            ));
        }
    }
    true
}

fn annos_from_interpolation_error(
    annos: &mut Annotations,
    err: &str,
    metric_name: &str,
    pos: crate::posrange::PositionRange,
) {
    if err.contains("mix of exponential and custom") {
        annos.add(annotations::mixed_exponential_custom_histograms_warning(
            metric_name,
            pos,
        ));
        return;
    }
    std::panic::panic_any(super::engine::EngineError::InvalidQuery(err.to_string()));
}

#[allow(clippy::too_many_arguments)]
pub fn interpolate_histograms(
    h1: &FloatHistogram,
    t1: i64,
    h2: &FloatHistogram,
    t2: i64,
    t: i64,
    is_counter: bool,
    annos: &mut Annotations,
    pos: crate::posrange::PositionRange,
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
    let (_, nhcb) = result.sub(h1).map_err(|e| e.to_string())?;
    if nhcb {
        annos.add(annotations::mismatched_custom_buckets_histograms_info(
            pos,
            HistogramOperation::Subtraction,
        ));
    }
    result.mul(fraction);
    let (_, nhcb) = result.add(h1).map_err(|e| e.to_string())?;
    if nhcb {
        annos.add(annotations::mismatched_custom_buckets_histograms_info(
            pos,
            HistogramOperation::Addition,
        ));
    }
    Ok(result)
}

pub(crate) fn pick_or_interpolate_left(
    floats: &[FPoint],
    start_timestamps: &[i64],
    first: usize,
    range_start: i64,
    lookback_start: i64,
    smoothed: bool,
    is_counter: bool,
) -> (f64, i64) {
    let first_dp = floats[first];
    let first_st = st_or_default(start_timestamps, first, 0);
    let mut returned_st = first_st;
    if returned_st > range_start {
        returned_st = 0;
    }
    if first_dp.t == range_start {
        return (first_dp.f, first_st);
    }
    if first_dp.t > range_start {
        if !is_counter {
            return (first_dp.f, returned_st);
        }
        if !is_start_timestamp_reset_after(lookback_start, first_st, first_dp.t) {
            return (first_dp.f, returned_st);
        }
        if is_start_timestamp_reset_after(range_start, first_st, first_dp.t) {
            return (0.0, returned_st);
        }
        if smoothed {
            return (
                interpolate(
                    FPoint {
                        t: first_st,
                        f: 0.0,
                    },
                    first_dp,
                    range_start,
                    is_counter,
                ),
                returned_st,
            );
        }
        return (0.0, returned_st);
    }
    let mut next_dp = floats[first + 1];
    let next_st = st_or_default(start_timestamps, first + 1, 0);
    let mut base_dp = first_dp;
    if is_counter {
        if is_start_timestamp_reset_after(range_start, next_st, next_dp.t) {
            next_dp = FPoint { t: next_st, f: 0.0 };
        } else if is_start_timestamp_reset(first_st, first_dp.t, next_st, next_dp.t) {
            base_dp = FPoint { t: next_st, f: 0.0 };
            returned_st = next_st;
        }
    }
    if smoothed {
        (
            interpolate(base_dp, next_dp, range_start, is_counter),
            returned_st,
        )
    } else {
        (base_dp.f, returned_st)
    }
}

pub(crate) fn pick_or_interpolate_right(
    floats: &[FPoint],
    start_timestamps: &[i64],
    last: usize,
    range_end: i64,
    lookback_start: i64,
    smoothed: bool,
    is_counter: bool,
) -> (f64, i64) {
    let last_dp = floats[last];
    let last_st = st_or_default(start_timestamps, last, 0);
    let mut returned_st = last_st;
    if returned_st > range_end {
        returned_st = 0;
    }
    if last_dp.t <= range_end {
        return (last_dp.f, returned_st);
    }
    if last == 0 {
        if !is_counter {
            return (last_dp.f, returned_st);
        }
        if !is_start_timestamp_reset_after(lookback_start, last_st, last_dp.t) {
            return (last_dp.f, returned_st);
        }
        if is_start_timestamp_reset_after(range_end, last_st, last_dp.t) {
            return (0.0, returned_st);
        }
        if smoothed {
            return (
                interpolate(
                    FPoint { t: last_st, f: 0.0 },
                    last_dp,
                    range_end,
                    is_counter,
                ),
                returned_st,
            );
        }
        return (0.0, returned_st);
    }
    let mut prev_dp = floats[last - 1];
    let prev_st = st_or_default(start_timestamps, last - 1, 0);
    let mut last_dp = last_dp;
    if is_counter {
        if is_start_timestamp_reset_after(range_end, last_st, last_dp.t) {
            last_dp = FPoint { t: last_st, f: 0.0 };
            returned_st = prev_st;
        } else if is_start_timestamp_reset(prev_st, prev_dp.t, last_st, last_dp.t) {
            prev_dp = FPoint { t: last_st, f: 0.0 };
        }
    }
    if smoothed {
        (
            interpolate(prev_dp, last_dp, range_end, is_counter),
            returned_st,
        )
    } else {
        (prev_dp.f, returned_st)
    }
}

#[allow(clippy::too_many_arguments)]
fn correct_for_counter_resets(
    left: f64,
    right: f64,
    left_t: i64,
    right_t: i64,
    left_st: i64,
    right_st: i64,
    points: &[FPoint],
    start_timestamps: &[i64],
) -> f64 {
    let mut correction = 0.0;
    let mut prev = left;
    let mut prev_t = left_t;
    let mut prev_st = left_st;
    for (i, p) in points.iter().enumerate() {
        let st = st_or_default(start_timestamps, i, 0);
        if p.f < prev || is_start_timestamp_reset(prev_st, prev_t, st, p.t) {
            correction += prev;
        }
        prev = p.f;
        prev_t = p.t;
        prev_st = st;
    }
    if right < prev || is_start_timestamp_reset(prev_st, prev_t, right_st, right_t) {
        correction += prev;
    }
    correction
}

fn extended_rate(
    vals: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
    is_counter: bool,
    is_rate: bool,
) -> (Vector, Annotations) {
    let Some(ms) = as_matrix_selector(&args.0[0]) else {
        return (std::mem::take(&mut enh.out), Annotations::new());
    };
    let Some(vs) = as_vector_selector(ms) else {
        return (std::mem::take(&mut enh.out), Annotations::new());
    };
    let samples = &vals[0];
    let f = &samples.floats;
    let range_start = enh.ts - (ms.range_ns + vs.offset_ns) / 1_000_000;
    let range_end = enh.ts - vs.offset_ns / 1_000_000;
    let lookback_start = range_start - enh.lookback_delta_ms;
    let smoothed = vs.smoothed;
    let start_timestamps = enh
        .start_timestamps
        .as_ref()
        .map(|s| s.floats.clone())
        .unwrap_or_default();
    let mut last_sample_index = f.len() - 1;
    let mut first_sample_index = (f.partition_point(|p| p.t <= range_start)).saturating_sub(1);
    if first_sample_index >= f.len() {
        first_sample_index = 0;
    }
    if smoothed {
        last_sample_index = f.partition_point(|p| p.t < range_end).min(f.len() - 1);
    }
    if f[last_sample_index].t <= range_start {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    if smoothed && f[first_sample_index].t > range_end {
        let first_st = st_or_default(&start_timestamps, first_sample_index, 0);
        if !is_counter
            || !is_start_timestamp_reset_after(lookback_start, first_st, f[first_sample_index].t)
            || is_start_timestamp_reset_after(range_end, first_st, f[first_sample_index].t)
        {
            return (std::mem::take(&mut enh.out), Annotations::new());
        }
    }
    let (left, left_st) = pick_or_interpolate_left(
        f,
        &start_timestamps,
        first_sample_index,
        range_start,
        lookback_start,
        smoothed,
        is_counter,
    );
    let (right, right_st) = pick_or_interpolate_right(
        f,
        &start_timestamps,
        last_sample_index,
        range_end,
        lookback_start,
        smoothed,
        is_counter,
    );
    let mut result_float = right - left;
    if is_counter {
        let mut first = first_sample_index as isize;
        let mut last = last_sample_index as isize;
        if f[first as usize].t <= range_start {
            first += 1;
        }
        if f[last as usize].t >= range_end {
            last -= 1;
        }
        let st_len = start_timestamps.len() as isize;
        let st_start = first.min(st_len).max(0) as usize;
        let st_end = (last + 1).min(st_len).max(st_start as isize) as usize;
        let (points, sts): (&[FPoint], &[i64]) = if last < first {
            (&[], &start_timestamps[st_start..st_end])
        } else {
            (
                &f[first as usize..=last as usize],
                &start_timestamps[st_start..st_end],
            )
        };
        result_float += correct_for_counter_resets(
            left,
            right,
            range_start,
            range_end,
            left_st,
            right_st,
            points,
            sts,
        );
    }
    if is_rate {
        result_float /= ms.range_ns as f64 / 1e9;
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, result_float));
    (out, Annotations::new())
}

pub fn histogram_rate(
    points: &[super::value::HPoint],
    start_timestamps: &[i64],
    is_counter: bool,
    labels: &Labels,
    pos: crate::posrange::PositionRange,
) -> (Option<FloatHistogram>, Annotations) {
    let mut annos = Annotations::new();
    let mut prev = points[0].h.copy();
    let mut using_custom = prev.uses_custom_buckets();
    let last = points[points.len() - 1].h.copy();
    if is_counter
        && (prev.counter_reset_hint == CounterResetHint::GaugeType
            || last.counter_reset_hint == CounterResetHint::GaugeType)
    {
        annos.add(annotations::native_histogram_not_counter_warning(
            &get_metric_name(labels),
            pos,
        ));
    }
    if is_counter {
        let second = points[1].h.copy();
        let st_reset = start_timestamps.len() > 1
            && is_start_timestamp_reset(
                start_timestamps[0],
                points[0].t,
                start_timestamps[1],
                points[1].t,
            );
        if st_reset || second.detect_reset(&prev) {
            prev = FloatHistogram::default();
            prev.schema = second.schema;
            prev.custom_values = second.custom_values.clone();
            using_custom = second.uses_custom_buckets();
        }
    }
    if last.uses_custom_buckets() != using_custom {
        let mut a = Annotations::new();
        a.add(annotations::mixed_exponential_custom_histograms_warning(
            &get_metric_name(labels),
            pos,
        ));
        return (None, a);
    }
    let mut min_schema = last.schema.min(prev.schema);
    for p in &points[1..points.len() - 1] {
        let curr = &p.h;
        if is_counter && curr.counter_reset_hint == CounterResetHint::GaugeType {
            annos.add(annotations::native_histogram_not_counter_warning(
                &get_metric_name(labels),
                pos,
            ));
        }
        if curr.schema < min_schema {
            min_schema = curr.schema;
        }
        if curr.uses_custom_buckets() != using_custom {
            let mut a = Annotations::new();
            a.add(annotations::mixed_exponential_custom_histograms_warning(
                &get_metric_name(labels),
                pos,
            ));
            return (None, a);
        }
    }
    let mut h = match last.copy_to_schema(min_schema) {
        Ok(h) => h,
        Err(e) => std::panic::panic_any(super::engine::EngineError::InvalidQuery(e.to_string())),
    };
    let (_, nhcb) = match h.sub(&prev) {
        Ok(v) => v,
        Err(e) if e.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema => {
            let mut a = Annotations::new();
            a.add(annotations::mixed_exponential_custom_histograms_warning(
                &get_metric_name(labels),
                pos,
            ));
            return (None, a);
        }
        Err(e) => std::panic::panic_any(super::engine::EngineError::InvalidQuery(e.to_string())),
    };
    if nhcb {
        annos.add(annotations::mismatched_custom_buckets_histograms_info(
            pos,
            HistogramOperation::Subtraction,
        ));
    }
    if is_counter {
        let mut overlap_detected = false;
        for (i, p) in points[1..].iter().enumerate() {
            let curr = &p.h;
            if !overlap_detected
                && i + 1 < start_timestamps.len()
                && check_start_time_overlap(
                    start_timestamps[i],
                    points[i].t,
                    start_timestamps[i + 1],
                )
            {
                annos.add(annotations::start_time_overlap_warning(
                    &get_metric_name(labels),
                    pos,
                ));
                overlap_detected = true;
            }
            let st_reset = i + 1 < start_timestamps.len()
                && is_start_timestamp_reset(
                    start_timestamps[i],
                    points[i].t,
                    start_timestamps[i + 1],
                    p.t,
                );
            if st_reset || curr.detect_reset(&prev) {
                let (_, nhcb) = match h.add(&prev) {
                    Ok(v) => v,
                    Err(e)
                        if e.kind
                            == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema =>
                    {
                        let mut a = Annotations::new();
                        a.add(annotations::mixed_exponential_custom_histograms_warning(
                            &get_metric_name(labels),
                            pos,
                        ));
                        return (None, a);
                    }
                    Err(e) => std::panic::panic_any(super::engine::EngineError::InvalidQuery(
                        e.to_string(),
                    )),
                };
                if nhcb {
                    annos.add(annotations::mismatched_custom_buckets_histograms_info(
                        pos,
                        HistogramOperation::Addition,
                    ));
                }
            }
            prev = curr.copy();
        }
    } else if points[0].h.counter_reset_hint != CounterResetHint::GaugeType
        || points[points.len() - 1].h.counter_reset_hint != CounterResetHint::GaugeType
    {
        annos.add(annotations::native_histogram_not_gauge_warning(
            &get_metric_name(labels),
            pos,
        ));
    }
    h.counter_reset_hint = CounterResetHint::GaugeType;
    let _ = h.compact(0);
    (Some(h), annos)
}

fn extrapolated_rate(
    vals: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
    is_counter: bool,
    is_rate: bool,
) -> (Vector, Annotations) {
    let Some(ms) = as_matrix_selector(&args.0[0]) else {
        return (std::mem::take(&mut enh.out), Annotations::new());
    };
    let Some(vs) = as_vector_selector(ms) else {
        return (std::mem::take(&mut enh.out), Annotations::new());
    };
    if vs.anchored || vs.smoothed {
        let samples = &vals[0];
        if !samples.histograms.is_empty() && !samples.floats.is_empty() {
            let mut annos = Annotations::new();
            annos.add(annotations::mixed_floats_histograms_warning(
                &get_metric_name(&samples.metric),
                args.0[0].position_range(),
            ));
            return (std::mem::take(&mut enh.out), annos);
        }
        if !samples.histograms.is_empty() {
            return extended_histogram_rate(vals, args, enh, is_counter, is_rate);
        }
        if !samples.floats.is_empty() {
            return extended_rate(vals, args, enh, is_counter, is_rate);
        }
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let samples = &vals[0];
    let range_start = enh.ts - (ms.range_ns + vs.offset_ns) / 1_000_000;
    let range_end = enh.ts - vs.offset_ns / 1_000_000;
    let mut annos = Annotations::new();
    if !samples.histograms.is_empty() && !samples.floats.is_empty() {
        annos.add(annotations::mixed_floats_histograms_warning(
            &get_metric_name(&samples.metric),
            args.0[0].position_range(),
        ));
        return (std::mem::take(&mut enh.out), annos);
    }
    let mut result_float = 0.0;
    let mut result_histogram: Option<FloatHistogram> = None;
    let first_t;
    let last_t;
    let num_samples_minus_one;
    let start_timestamps_vec;
    let start_timestamps: &[i64] = if let Some(sts) = &enh.start_timestamps {
        if !samples.histograms.is_empty() {
            &sts.histograms
        } else {
            &sts.floats
        }
    } else {
        start_timestamps_vec = Vec::new();
        &start_timestamps_vec
    };
    if !samples.histograms.is_empty() {
        num_samples_minus_one = samples.histograms.len() as i64 - 1;
        first_t = samples.histograms[0].t;
        last_t = samples.histograms[num_samples_minus_one as usize].t;
        if samples.histograms.len() > 1 {
            let (h, a) = histogram_rate(
                &samples.histograms,
                start_timestamps,
                is_counter,
                &samples.metric,
                args.0[0].position_range(),
            );
            annos.merge(&a);
            match h {
                Some(h) => result_histogram = Some(h),
                None => return (std::mem::take(&mut enh.out), annos),
            }
        }
    } else if !samples.floats.is_empty() {
        num_samples_minus_one = samples.floats.len() as i64 - 1;
        first_t = samples.floats[0].t;
        last_t = samples.floats[num_samples_minus_one as usize].t;
        result_float = samples.floats[num_samples_minus_one as usize].f - samples.floats[0].f;
        if is_counter {
            let mut overlap_detected = false;
            for (i, curr) in samples.floats[1..].iter().enumerate() {
                let prev = samples.floats[i];
                if !overlap_detected
                    && i + 1 < start_timestamps.len()
                    && check_start_time_overlap(
                        start_timestamps[i],
                        prev.t,
                        start_timestamps[i + 1],
                    )
                {
                    annos.add(annotations::start_time_overlap_warning(
                        &get_metric_name(&samples.metric),
                        args.0[0].position_range(),
                    ));
                    overlap_detected = true;
                }
                if curr.f < prev.f
                    || (i + 1 < start_timestamps.len()
                        && is_start_timestamp_reset(
                            start_timestamps[i],
                            prev.t,
                            start_timestamps[i + 1],
                            curr.t,
                        ))
                {
                    result_float += prev.f;
                }
            }
        }
    } else {
        return (std::mem::take(&mut enh.out), annos);
    }
    let mut duration_to_start = (first_t - range_start) as f64 / 1000.0;
    let mut duration_to_end = (range_end - last_t) as f64 / 1000.0;
    let mut sampled_interval = (last_t - first_t) as f64 / 1000.0;
    let average_duration_between_samples = if num_samples_minus_one > 0 {
        sampled_interval / num_samples_minus_one as f64
    } else {
        0.0
    };
    let extrapolation_threshold = average_duration_between_samples * 1.1;
    if is_counter
        && !start_timestamps.is_empty()
        && start_timestamps[0] != 0
        && start_timestamps[0] > range_start
        && start_timestamps[0] < first_t
    {
        duration_to_start = 0.0;
        sampled_interval = (last_t - start_timestamps[0]) as f64 / 1000.0;
        if !samples.floats.is_empty() {
            result_float += samples.floats[0].f;
        } else if !samples.histograms.is_empty() {
            match result_histogram.as_mut() {
                None => result_histogram = Some(samples.histograms[0].h.copy()),
                Some(h) => {
                    if let Err(e) = h.add(&samples.histograms[0].h) {
                        let _ = e;
                    }
                }
            }
        }
    } else if num_samples_minus_one == 0 {
        return (std::mem::take(&mut enh.out), annos);
    } else {
        if duration_to_start >= extrapolation_threshold {
            duration_to_start = average_duration_between_samples / 2.0;
        }
        if is_counter {
            let mut duration_to_zero = duration_to_start;
            if result_float > 0.0 && !samples.floats.is_empty() && samples.floats[0].f >= 0.0 {
                duration_to_zero = sampled_interval * (samples.floats[0].f / result_float);
            } else if let Some(h) = &result_histogram {
                if h.count > 0.0 && !samples.histograms.is_empty() {
                    duration_to_zero = sampled_interval * (samples.histograms[0].h.count / h.count);
                }
            }
            if duration_to_zero < duration_to_start {
                duration_to_start = duration_to_zero;
            }
        }
    }
    if duration_to_end >= extrapolation_threshold {
        duration_to_end = average_duration_between_samples / 2.0;
    }
    let mut factor = 1.0;
    if sampled_interval != 0.0 {
        factor = (sampled_interval + duration_to_start + duration_to_end) / sampled_interval;
    }
    if is_rate {
        factor /= ms.range_ns as f64 / 1e9;
    }
    let mut out = std::mem::take(&mut enh.out);
    if let Some(h) = result_histogram.as_mut() {
        h.mul(factor);
        out.push(Sample::histogram(Labels::empty(), 0, h.clone()));
    } else {
        result_float *= factor;
        out.push(Sample::float(Labels::empty(), 0, result_float));
    }
    (out, annos)
}

fn extended_histogram_rate(
    vals: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
    is_counter: bool,
    is_rate: bool,
) -> (Vector, Annotations) {
    let Some(ms) = as_matrix_selector(&args.0[0]) else {
        return (std::mem::take(&mut enh.out), Annotations::new());
    };
    let Some(vs) = as_vector_selector(ms) else {
        return (std::mem::take(&mut enh.out), Annotations::new());
    };
    let samples = &vals[0];
    let h = &samples.histograms;
    let range_start = enh.ts - (ms.range_ns + vs.offset_ns) / 1_000_000;
    let range_end = enh.ts - vs.offset_ns / 1_000_000;
    let pos = args.0[0].position_range();
    let metric_name = get_metric_name(&samples.metric);
    let mut annos = Annotations::new();
    let mut last_sample_index = h.len() - 1;
    let mut first_sample_index = h.partition_point(|p| p.t <= range_start).saturating_sub(1);
    if first_sample_index >= h.len() {
        first_sample_index = 0;
    }
    if vs.smoothed {
        last_sample_index = h.partition_point(|p| p.t < range_end).min(h.len() - 1);
    }
    if h[last_sample_index].t <= range_start {
        return (std::mem::take(&mut enh.out), annos);
    }
    if vs.smoothed && h[first_sample_index].t > range_end {
        return (std::mem::take(&mut enh.out), annos);
    }
    if !validate_histogram_range(
        &h[first_sample_index..=last_sample_index],
        is_counter,
        &mut annos,
        &metric_name,
        pos,
    ) {
        return (std::mem::take(&mut enh.out), annos);
    }
    let left = if vs.smoothed && h[first_sample_index].t < range_start {
        match interpolate_histograms(
            &h[first_sample_index].h,
            h[first_sample_index].t,
            &h[first_sample_index + 1].h,
            h[first_sample_index + 1].t,
            range_start,
            is_counter,
            &mut annos,
            pos,
        ) {
            Ok(h) => h,
            Err(e) => {
                annos_from_interpolation_error(&mut annos, &e, &metric_name, pos);
                return (std::mem::take(&mut enh.out), annos);
            }
        }
    } else {
        h[first_sample_index].h.copy()
    };
    let right = if vs.smoothed && last_sample_index > 0 && h[last_sample_index].t > range_end {
        match interpolate_histograms(
            &h[last_sample_index - 1].h,
            h[last_sample_index - 1].t,
            &h[last_sample_index].h,
            h[last_sample_index].t,
            range_end,
            is_counter,
            &mut annos,
            pos,
        ) {
            Ok(h) => h,
            Err(e) => {
                annos_from_interpolation_error(&mut annos, &e, &metric_name, pos);
                return (std::mem::take(&mut enh.out), annos);
            }
        }
    } else {
        h[last_sample_index].h.copy()
    };
    if !is_counter
        && (left.counter_reset_hint != CounterResetHint::GaugeType
            || right.counter_reset_hint != CounterResetHint::GaugeType)
    {
        annos.add(annotations::native_histogram_not_gauge_warning(
            &metric_name,
            pos,
        ));
    }
    let mut result_histogram = right.copy();
    match result_histogram.sub(&left) {
        Ok(_) => {}
        Err(e) if e.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema => {
            annos.add(annotations::mixed_exponential_custom_histograms_warning(
                &metric_name,
                pos,
            ));
            return (std::mem::take(&mut enh.out), annos);
        }
        Err(e) => std::panic::panic_any(super::engine::EngineError::InvalidQuery(e.to_string())),
    }
    if is_counter {
        let (correction, correction_annos, ok) = correct_for_counter_resets_histogram(
            h,
            first_sample_index,
            last_sample_index,
            &left,
            &right,
            range_start,
            vs.smoothed,
            &metric_name,
            pos,
        );
        annos.merge(&correction_annos);
        if !ok {
            return (std::mem::take(&mut enh.out), annos);
        }
        if let Some(correction) = correction {
            match result_histogram.add(&correction) {
                Ok(_) => {}
                Err(e)
                    if e.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema =>
                {
                    annos.add(annotations::mixed_exponential_custom_histograms_warning(
                        &metric_name,
                        pos,
                    ));
                    return (std::mem::take(&mut enh.out), annos);
                }
                Err(e) => {
                    std::panic::panic_any(super::engine::EngineError::InvalidQuery(e.to_string()))
                }
            }
        }
    }
    if is_rate {
        result_histogram.div(ms.range_ns as f64 / 1e9);
    }
    result_histogram.counter_reset_hint = CounterResetHint::GaugeType;
    let _ = result_histogram.compact(0);
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::histogram(Labels::empty(), 0, result_histogram));
    (out, annos)
}

#[allow(clippy::too_many_arguments)]
fn correct_for_counter_resets_histogram(
    h: &[super::value::HPoint],
    first_sample_index: usize,
    last_sample_index: usize,
    left: &FloatHistogram,
    right: &FloatHistogram,
    range_start: i64,
    smoothed: bool,
    metric_name: &str,
    _pos: crate::posrange::PositionRange,
) -> (Option<FloatHistogram>, Annotations, bool) {
    let mut first = first_sample_index + 1;
    let mut prev = left.copy();
    if smoothed
        && h[first_sample_index].t < range_start
        && h[first_sample_index + 1]
            .h
            .detect_reset(&h[first_sample_index].h)
    {
        prev = h[first_sample_index + 1].h.copy();
        first += 1;
    }
    let last = last_sample_index as isize - 1;
    if first as isize > last + 1 {
        return (None, Annotations::new(), true);
    }
    let mut correction: Option<FloatHistogram> = None;
    let annos = Annotations::new();
    let mut add_correction = |h: &FloatHistogram| -> bool {
        match correction.as_mut() {
            None => {
                correction = Some(h.copy());
                true
            }
            Some(c) => c.add(h).is_ok(),
        }
    };
    for p in &h[first..=(last as usize)] {
        if p.h.detect_reset(&prev) && !add_correction(&prev) {
            return (None, annos, false);
        }
        prev = p.h.copy();
    }
    if right.detect_reset(&prev) && !add_correction(&prev) {
        return (None, annos, false);
    }
    let _ = metric_name;
    (correction, annos, true)
}

fn as_matrix_selector(expr: &crate::ast::Expr) -> Option<&crate::ast::MatrixSelector> {
    match expr {
        crate::ast::Expr::MatrixSelector(m) => Some(m),
        _ => None,
    }
}

fn as_vector_selector(ms: &crate::ast::MatrixSelector) -> Option<&crate::ast::VectorSelector> {
    match ms.vector_selector.as_ref() {
        crate::ast::Expr::VectorSelector(v) => Some(v),
        _ => None,
    }
}

fn func_delta(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    extrapolated_rate(m, a, e, false, false)
}
fn func_rate(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    extrapolated_rate(m, a, e, true, true)
}
fn func_increase(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    extrapolated_rate(m, a, e, true, false)
}

fn instant_value(
    vals: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
    is_rate: bool,
) -> (Vector, Annotations) {
    let samples = &vals[0];
    let mut annos = Annotations::new();
    if samples.floats.len() + samples.histograms.len() < 2 {
        return (std::mem::take(&mut enh.out), annos);
    }
    #[derive(Clone)]
    struct SampleWithSt {
        sample: Sample,
        st: i64,
    }
    let mut ss: Vec<SampleWithSt> = Vec::with_capacity(2);
    let sts = enh.start_timestamps.clone();
    for i in samples.floats.len().saturating_sub(2)..samples.floats.len() {
        let mut st = 0;
        if let Some(sts) = &sts {
            if i < sts.floats.len() {
                st = sts.floats[i];
            }
        }
        ss.push(SampleWithSt {
            sample: Sample::float(Labels::empty(), samples.floats[i].t, samples.floats[i].f),
            st,
        });
    }
    for i in samples.histograms.len().saturating_sub(2)..samples.histograms.len() {
        let mut st = 0;
        if let Some(sts) = &sts {
            if i < sts.histograms.len() {
                st = sts.histograms[i];
            }
        }
        let s = SampleWithSt {
            sample: Sample::histogram(
                Labels::empty(),
                samples.histograms[i].t,
                samples.histograms[i].h.copy(),
            ),
            st,
        };
        match ss.len() {
            0 => ss.push(s),
            1 => {
                if s.sample.t < ss[0].sample.t {
                    ss.insert(0, s);
                } else {
                    ss.push(s);
                }
            }
            _ => {
                if s.sample.t < ss[0].sample.t {
                } else if s.sample.t > ss[1].sample.t {
                    ss[0] = ss[1].clone();
                    ss[1] = s;
                } else {
                    ss[0] = s;
                }
            }
        }
    }
    let mut result_sample = ss[1].clone();
    let sampled_interval = ss[1].sample.t - ss[0].sample.t;
    if sampled_interval == 0 {
        return (std::mem::take(&mut enh.out), annos);
    }
    match (&ss[1].sample.h, &ss[0].sample.h) {
        (None, None) => {
            if !is_rate
                || !(ss[1].sample.f < ss[0].sample.f
                    || is_start_timestamp_reset(ss[0].st, ss[0].sample.t, ss[1].st, ss[1].sample.t))
            {
                result_sample.sample.f = ss[1].sample.f - ss[0].sample.f;
            }
        }
        (Some(_), Some(_)) => {
            let mut result_h = ss[1].sample.h.clone().unwrap_or_default();
            if is_rate
                && (result_h.counter_reset_hint == CounterResetHint::GaugeType
                    || ss[0]
                        .sample
                        .h
                        .as_ref()
                        .is_some_and(|h| h.counter_reset_hint == CounterResetHint::GaugeType))
            {
                annos.add(annotations::native_histogram_not_counter_warning(
                    &get_metric_name(&samples.metric),
                    args.0[0].position_range(),
                ));
            }
            if !is_rate
                && (result_h.counter_reset_hint != CounterResetHint::GaugeType
                    || ss[0]
                        .sample
                        .h
                        .as_ref()
                        .is_some_and(|h| h.counter_reset_hint != CounterResetHint::GaugeType))
            {
                annos.add(annotations::native_histogram_not_gauge_warning(
                    &get_metric_name(&samples.metric),
                    args.0[0].position_range(),
                ));
            }
            let st_reset =
                is_start_timestamp_reset(ss[0].st, ss[0].sample.t, ss[1].st, ss[1].sample.t);
            let detect_reset = ss[0]
                .sample
                .h
                .as_ref()
                .is_some_and(|h| result_h.detect_reset(h));
            if !is_rate || (!st_reset && !detect_reset) {
                match result_h.sub(
                    ss[0]
                        .sample
                        .h
                        .as_ref()
                        .unwrap_or(&FloatHistogram::default()),
                ) {
                    Ok((_, nhcb)) => {
                        if nhcb {
                            annos.add(annotations::mismatched_custom_buckets_histograms_info(
                                args.0[0].position_range(),
                                HistogramOperation::Subtraction,
                            ));
                        }
                    }
                    Err(e)
                        if e.kind
                            == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema =>
                    {
                        let mut a = Annotations::new();
                        a.add(annotations::mixed_exponential_custom_histograms_warning(
                            &get_metric_name(&samples.metric),
                            args.0[0].position_range(),
                        ));
                        return (std::mem::take(&mut enh.out), a);
                    }
                    Err(e) => std::panic::panic_any(super::engine::EngineError::InvalidQuery(
                        e.to_string(),
                    )),
                }
            }
            result_h.counter_reset_hint = CounterResetHint::GaugeType;
            let _ = result_h.compact(0);
            result_sample.sample =
                Sample::histogram(Labels::empty(), result_sample.sample.t, result_h);
        }
        _ => {
            let mut a = Annotations::new();
            a.add(annotations::mixed_floats_histograms_warning(
                &get_metric_name(&samples.metric),
                args.0[0].position_range(),
            ));
            return (std::mem::take(&mut enh.out), a);
        }
    }
    if is_rate {
        if let Some(h) = result_sample.sample.h.as_mut() {
            h.div(sampled_interval as f64 / 1000.0);
        } else {
            result_sample.sample.f /= sampled_interval as f64 / 1000.0;
        }
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(result_sample.sample);
    (out, annos)
}

fn func_irate(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    instant_value(m, a, e, true)
}
fn func_idelta(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    instant_value(m, a, e, false)
}

fn func_deriv(
    _v: &[Vector],
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let samples = &matrix[0];
    if samples.floats.len() < 2 {
        let mut annos = Annotations::new();
        if samples.floats.len() == 1 && !samples.histograms.is_empty() {
            annos.add(annotations::histogram_ignored_in_mixed_range_info(
                &get_metric_name(&samples.metric),
                args.0[0].position_range(),
            ));
        }
        return (std::mem::take(&mut enh.out), annos);
    }
    let (slope, _) = linear_regression(&samples.floats, samples.floats[0].t);
    let mut annos = Annotations::new();
    if !samples.histograms.is_empty() {
        annos.add(annotations::histogram_ignored_in_mixed_range_info(
            &get_metric_name(&samples.metric),
            args.0[0].position_range(),
        ));
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, slope));
    (out, annos)
}

fn func_predict_linear(
    v: &[Vector],
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if v.is_empty() || v[0].is_empty() || matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let samples = &matrix[0];
    let duration = v[0][0].f;
    if samples.floats.len() < 2 {
        let mut annos = Annotations::new();
        if samples.floats.len() == 1 && !samples.histograms.is_empty() {
            annos.add(annotations::histogram_ignored_in_mixed_range_info(
                &get_metric_name(&samples.metric),
                args.0[0].position_range(),
            ));
        }
        return (std::mem::take(&mut enh.out), annos);
    }
    let (slope, intercept) = linear_regression(&samples.floats, enh.ts);
    let mut annos = Annotations::new();
    if !samples.histograms.is_empty() {
        annos.add(annotations::histogram_ignored_in_mixed_range_info(
            &get_metric_name(&samples.metric),
            args.0[0].position_range(),
        ));
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(
        Labels::empty(),
        0,
        slope * duration + intercept,
    ));
    (out, annos)
}

fn linear_regression(samples: &[FPoint], intercept_time: i64) -> (f64, f64) {
    let mut n = 0.0;
    let mut sum_x = 0.0;
    let mut c_x = 0.0;
    let mut sum_y = 0.0;
    let mut c_y = 0.0;
    let mut sum_xy = 0.0;
    let mut c_xy = 0.0;
    let mut sum_x2 = 0.0;
    let mut c_x2 = 0.0;
    let init_y = samples[0].f;
    let mut const_y = true;
    for (i, sample) in samples.iter().enumerate() {
        if const_y && i > 0 && sample.f != init_y {
            const_y = false;
        }
        n += 1.0;
        let x = (sample.t - intercept_time) as f64 / 1e3;
        let (a, b) = kahan_inc(x, sum_x, c_x);
        sum_x = a;
        c_x = b;
        let (a, b) = kahan_inc(sample.f, sum_y, c_y);
        sum_y = a;
        c_y = b;
        let (a, b) = kahan_inc(x * sample.f, sum_xy, c_xy);
        sum_xy = a;
        c_xy = b;
        let (a, b) = kahan_inc(x * x, sum_x2, c_x2);
        sum_x2 = a;
        c_x2 = b;
    }
    if const_y {
        if init_y.is_infinite() {
            return (f64::NAN, f64::NAN);
        }
        return (0.0, init_y);
    }
    sum_x += c_x;
    sum_y += c_y;
    sum_xy += c_xy;
    sum_x2 += c_x2;
    let cov_xy = sum_xy - sum_x * sum_y / n;
    let var_x = sum_x2 - sum_x * sum_x / n;
    let slope = cov_xy / var_x;
    let intercept = sum_y / n - slope * sum_x / n;
    (slope, intercept)
}

fn func_double_exponential_smoothing(
    v: &[Vector],
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if v.len() < 2 || v[0].is_empty() || v[1].is_empty() || matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let samples = &matrix[0];
    let sf = v[0][0].f;
    let tf = v[1][0].f;
    if sf <= 0.0 || sf >= 1.0 || tf <= 0.0 || tf >= 1.0 {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let l = samples.floats.len();
    if l < 2 {
        let mut annos = Annotations::new();
        if l == 1 && !samples.histograms.is_empty() {
            annos.add(annotations::histogram_ignored_in_mixed_range_info(
                &get_metric_name(&samples.metric),
                args.0[0].position_range(),
            ));
        }
        return (std::mem::take(&mut enh.out), annos);
    }
    let mut s0 = 0.0;
    let mut s1 = samples.floats[0].f;
    let mut b = samples.floats[1].f - samples.floats[0].f;
    let mut x;
    let mut y;
    for (i, f) in samples.floats.iter().enumerate().skip(1) {
        x = sf * f.f;
        b = calc_trend_value(i - 1, tf, s0, s1, b);
        y = (1.0 - sf) * (s1 + b);
        s0 = s1;
        s1 = x + y;
    }
    let mut annos = Annotations::new();
    if !samples.histograms.is_empty() {
        annos.add(annotations::histogram_ignored_in_mixed_range_info(
            &get_metric_name(&samples.metric),
            args.0[0].position_range(),
        ));
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, s1));
    (out, annos)
}

fn calc_trend_value(i: usize, tf: f64, s0: f64, s1: f64, b: f64) -> f64 {
    if i == 0 {
        return b;
    }
    tf * (s1 - s0) + (1.0 - tf) * b
}

fn func_quantile_over_time(
    v: &[Vector],
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if v.is_empty() || v[0].is_empty() || matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let q = v[0][0].f;
    let el = &matrix[0];
    if el.floats.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let mut annos = Annotations::new();
    if q.is_nan() || !(0.0..=1.0).contains(&q) {
        annos.add(annotations::invalid_quantile_warning(
            q,
            args.0[0].position_range(),
        ));
    }
    if !el.histograms.is_empty() {
        annos.add(annotations::histogram_ignored_in_mixed_range_info(
            &get_metric_name(&el.metric),
            args.0[0].position_range(),
        ));
    }
    let mut values: Vec<f64> = el.floats.iter().map(|f| f.f).collect();
    let result = quantile_float(q, &mut values);
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, result));
    (out, annos)
}

fn quantile_float(q: f64, values: &mut [f64]) -> f64 {
    if values.is_empty() || q.is_nan() {
        return f64::NAN;
    }
    if q < 0.0 {
        return f64::NEG_INFINITY;
    }
    if q > 1.0 {
        return f64::INFINITY;
    }
    values.sort_by(|a, b| match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        (false, false) => a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal),
    });
    let n = values.len() as f64;
    let rank = q * (n - 1.0);
    let lower_index = rank.floor().max(0.0);
    let upper_index = (lower_index + 1.0).min(n - 1.0);
    let weight = rank - rank.floor();
    if weight == 0.0 {
        return values[lower_index as usize];
    }
    let lower = values[lower_index as usize];
    let upper = values[upper_index as usize];
    if lower == upper && lower.to_bits() == upper.to_bits() {
        return lower;
    }
    lower * (1.0 - weight) + upper * weight
}

fn func_mad_over_time(
    _v: &[Vector],
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let samples = &matrix[0];
    let mut annos = Annotations::new();
    if samples.floats.is_empty() {
        return (std::mem::take(&mut enh.out), annos);
    }
    if !samples.histograms.is_empty() {
        annos.add(annotations::histogram_ignored_in_mixed_range_info(
            &get_metric_name(&samples.metric),
            args.0[0].position_range(),
        ));
    }
    let mut values: Vec<f64> = Vec::with_capacity(samples.floats.len());
    for f in &samples.floats {
        if f.f.is_nan() {
            let mut out = std::mem::take(&mut enh.out);
            out.push(Sample::float(Labels::empty(), 0, f64::NAN));
            return (out, annos);
        }
        values.push(f.f);
    }
    let median = quantile_float(0.5, &mut values.clone());
    let mut deviations: Vec<f64> = values.iter().map(|v| (v - median).abs()).collect();
    let result = quantile_float(0.5, &mut deviations);
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, result));
    (out, annos)
}

fn variance_over_time(
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
    sqrt: bool,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let samples = &matrix[0];
    let mut annos = Annotations::new();
    if samples.floats.is_empty() {
        return (std::mem::take(&mut enh.out), annos);
    }
    if !samples.histograms.is_empty() {
        annos.add(annotations::histogram_ignored_in_mixed_range_info(
            &get_metric_name(&samples.metric),
            args.0[0].position_range(),
        ));
    }
    let mut count = 0.0;
    let mut mean = 0.0;
    let mut c_mean = 0.0;
    let mut aux = 0.0;
    let mut c_aux = 0.0;
    for f in &samples.floats {
        count += 1.0;
        let delta = f.f - (mean + c_mean);
        let (m, c) = kahan_inc(delta / count, mean, c_mean);
        mean = m;
        c_mean = c;
        let (a, ca) = kahan_inc(delta * (f.f - (mean + c_mean)), aux, c_aux);
        aux = a;
        c_aux = ca;
    }
    let mut variance = (aux + c_aux) / count;
    if sqrt {
        variance = variance.sqrt();
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, variance));
    (out, annos)
}

fn func_stddev_over_time(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    variance_over_time(m, a, e, true)
}
fn func_stdvar_over_time(
    _v: &[Vector],
    m: &[Series],
    a: &Expressions,
    e: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    variance_over_time(m, a, e, false)
}

fn func_integral(
    v: &[Vector],
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let samples = &matrix[0];
    let mut annos = Annotations::new();
    if samples.floats.is_empty() {
        return (std::mem::take(&mut enh.out), annos);
    }
    if !samples.histograms.is_empty() {
        annos.add(annotations::histogram_ignored_in_mixed_range_info(
            &get_metric_name(&samples.metric),
            args.0[0].position_range(),
        ));
    }
    let mut strategy = 2i32;
    if !v.is_empty() && !v[0].is_empty() {
        let strategy_arg = v[0][0].f;
        if strategy_arg.is_nan()
            || strategy_arg.is_infinite()
            || strategy_arg.trunc() != strategy_arg
            || !(0.0..=2.0).contains(&strategy_arg)
        {
            annos.add(annotations::invalid_integral_strategy_warning(
                strategy_arg,
                args.0[1].position_range(),
            ));
        } else {
            strategy = strategy_arg as i32;
        }
    }
    let nan_as_zero = |v: f64| if v.is_nan() { 0.0 } else { v };
    let mut sum = 0.0;
    let mut c = 0.0;
    let mut prev = FPoint { t: 0, f: 0.0 };
    for (i, f) in samples.floats.iter().enumerate() {
        let curr_val = nan_as_zero(f.f);
        let prev_val = nan_as_zero(prev.f);
        let mut value = 0.0;
        let mut c_value = 0.0;
        match strategy {
            0 => value = prev_val,
            1 => value = curr_val,
            _ => {
                if prev_val != 0.0 || curr_val != 0.0 {
                    let (v, cv) = kahan_inc(curr_val, prev_val, 0.0);
                    if v.is_infinite() && !curr_val.is_infinite() && !prev_val.is_infinite() {
                        let (v2, cv2) = kahan_inc(curr_val / 2.0, prev_val / 2.0, 0.0);
                        value = v2;
                        c_value = cv2;
                    } else {
                        value = v / 2.0;
                        c_value = cv / 2.0;
                    }
                }
            }
        }
        if i > 0 && (value != 0.0 || c_value != 0.0) {
            let delta_t = (f.t - prev.t) as f64 / 1000.0;
            let (s, cc) = kahan_inc(value * delta_t, sum, c + c_value * delta_t);
            sum = s;
            c = cc;
        }
        prev = *f;
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(
        Labels::empty(),
        0,
        if sum.is_infinite() { sum } else { sum + c },
    ));
    (out, annos)
}

fn func_changes(
    _v: &[Vector],
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let floats = &matrix[0].floats;
    let histograms = &matrix[0].histograms;
    if floats.is_empty() && histograms.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let (first_float, first_histogram, found) =
        pick_first_sample_indices(floats, histograms, args, enh);
    if !found {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let mut changes = 0u64;
    let mut i_float = first_float;
    let mut i_histogram = first_histogram;
    let mut prev: Option<Sample> = None;
    while i_float < floats.len() || i_histogram < histograms.len() {
        let cur = if i_histogram >= histograms.len()
            || (i_float < floats.len() && floats[i_float].t < histograms[i_histogram].t)
        {
            let s = Sample::float(Labels::empty(), floats[i_float].t, floats[i_float].f);
            i_float += 1;
            s
        } else if i_float >= floats.len()
            || (i_histogram < histograms.len() && floats[i_float].t > histograms[i_histogram].t)
        {
            let s = Sample::histogram(
                Labels::empty(),
                histograms[i_histogram].t,
                histograms[i_histogram].h.copy(),
            );
            i_histogram += 1;
            s
        } else {
            break;
        };
        if let Some(prev) = &prev {
            match (&prev.h, &cur.h) {
                (None, None) => {
                    if cur.f != prev.f && !(cur.f.is_nan() && prev.f.is_nan()) {
                        changes += 1;
                    }
                }
                (Some(a), Some(b)) => {
                    if !a.prom_equals(b) {
                        changes += 1;
                    }
                }
                _ => changes += 1,
            }
        }
        prev = Some(cur);
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, changes as f64));
    (out, Annotations::new())
}

fn func_resets(
    _v: &[Vector],
    matrix: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let floats = &matrix[0].floats;
    let histograms = &matrix[0].histograms;
    if floats.is_empty() && histograms.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let sts = enh.start_timestamps.clone().unwrap_or_default();
    let (first_float, first_histogram, found) =
        pick_first_sample_indices(floats, histograms, args, enh);
    if !found {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let mut resets = 0u64;
    let mut i_float = first_float;
    let mut i_histogram = first_histogram;
    let mut prev: Option<(Sample, i64)> = None;
    while i_float < floats.len() || i_histogram < histograms.len() {
        let (cur, cur_st) = if i_histogram >= histograms.len()
            || (i_float < floats.len() && floats[i_float].t < histograms[i_histogram].t)
        {
            let st = sts.floats.get(i_float).copied().unwrap_or(0);
            let s = Sample::float(Labels::empty(), floats[i_float].t, floats[i_float].f);
            i_float += 1;
            (s, st)
        } else if i_float >= floats.len()
            || (i_histogram < histograms.len() && floats[i_float].t > histograms[i_histogram].t)
        {
            let st = sts.histograms.get(i_histogram).copied().unwrap_or(0);
            let s = Sample::histogram(
                Labels::empty(),
                histograms[i_histogram].t,
                histograms[i_histogram].h.copy(),
            );
            i_histogram += 1;
            (s, st)
        } else {
            break;
        };
        if let Some((prev_sample, prev_st)) = &prev {
            match (&prev_sample.h, &cur.h) {
                (None, None) => {
                    if cur.f < prev_sample.f
                        || is_start_timestamp_reset(*prev_st, prev_sample.t, cur_st, cur.t)
                    {
                        resets += 1;
                    }
                }
                (Some(a), Some(b)) => {
                    if is_start_timestamp_reset(*prev_st, prev_sample.t, cur_st, cur.t)
                        || b.detect_reset(a)
                    {
                        resets += 1;
                    }
                }
                _ => resets += 1,
            }
        }
        prev = Some((cur, cur_st));
    }
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(Labels::empty(), 0, resets as f64));
    (out, Annotations::new())
}

fn pick_first_sample_indices(
    floats: &[FPoint],
    histograms: &[super::value::HPoint],
    args: &Expressions,
    enh: &EvalNodeHelper,
) -> (usize, usize, bool) {
    let Some(ms) = as_matrix_selector(&args.0[0]) else {
        return (0, 0, false);
    };
    let Some(vs) = as_vector_selector(ms) else {
        return (0, 0, false);
    };
    if !vs.anchored {
        return (0, 0, true);
    }
    let range_start = enh.ts - (ms.range_ns + vs.offset_ns) / 1_000_000;
    let last_float_le = floats.partition_point(|p| p.t <= range_start) as isize - 1;
    let last_hist_le = histograms.partition_point(|p| p.t <= range_start) as isize - 1;
    if last_float_le + 1 >= floats.len() as isize && last_hist_le + 1 >= histograms.len() as isize {
        return (0, 0, false);
    }
    if last_float_le < 0 && last_hist_le < 0 {
        return (0, 0, true);
    }
    if last_hist_le < 0
        || (last_float_le >= 0
            && floats[last_float_le as usize].t >= histograms[last_hist_le as usize].t)
    {
        (last_float_le as usize, (last_hist_le + 1) as usize, true)
    } else {
        ((last_float_le + 1) as usize, last_hist_le as usize, true)
    }
}

fn func_histogram_count(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        simple_histogram_func(v, enh, |h| h.count),
        Annotations::new(),
    )
}
fn func_histogram_sum(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (simple_histogram_func(v, enh, |h| h.sum), Annotations::new())
}
fn func_histogram_avg(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        simple_histogram_func(v, enh, |h| h.sum / h.count),
        Annotations::new(),
    )
}

fn histogram_variance(v: &[Vector], enh: &mut EvalNodeHelper, sqrt: bool) -> (Vector, Annotations) {
    (
        simple_histogram_func(v, enh, |h| {
            let mean = h.sum / h.count;
            let mut variance = 0.0;
            let mut c_variance = 0.0;
            let mut iter = h.all_bucket_iter();
            while iter.next_bucket() {
                let bucket = iter.at();
                if bucket.count == 0.0 {
                    continue;
                }
                let val = if h.uses_custom_buckets() {
                    (bucket.upper + bucket.lower) / 2.0
                } else if bucket.lower <= 0.0 && bucket.upper >= 0.0 {
                    0.0
                } else {
                    let mut val = (bucket.upper * bucket.lower).sqrt();
                    if bucket.upper < 0.0 {
                        val = -val;
                    }
                    val
                };
                let delta = val - mean;
                let (nv, nc) = kahan_inc(bucket.count * delta * delta, variance, c_variance);
                variance = nv;
                c_variance = nc;
            }
            variance += c_variance;
            variance /= h.count;
            if sqrt {
                variance.sqrt()
            } else {
                variance
            }
        }),
        Annotations::new(),
    )
}

fn func_histogram_stddev(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    histogram_variance(v, enh, true)
}
fn func_histogram_stdvar(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    histogram_variance(v, enh, false)
}

#[allow(clippy::too_many_arguments)]
fn reset_histograms(
    in_vec: &Vector,
    arg: &crate::ast::Expr,
    enable_delayed_name_removal: bool,
) -> (Vec<MetricWithBuckets>, Vec<Sample>, Annotations) {
    let mut annos = Annotations::new();
    let mut by_sig: Vec<MetricWithBuckets> = Vec::new();
    let mut native = Vec::new();
    for sample in in_vec {
        if sample.h.is_some() {
            native.push(sample.clone());
            continue;
        }
        let bucket_label = sample.metric.get("le");
        let upper_bound = match bucket_label.parse::<f64>() {
            Ok(v) if !v.is_nan() => v,
            _ => {
                let metric_name = if enable_delayed_name_removal {
                    get_metric_name(&sample.metric)
                } else {
                    String::new()
                };
                annos.add(annotations::bad_bucket_label_warning(
                    &metric_name,
                    bucket_label,
                    arg.position_range(),
                ));
                continue;
            }
        };
        let mut key_metric = sample.metric.clone();
        let mut builder = LabelsBuilder::new(key_metric.clone());
        builder.del(&["le"]);
        key_metric = builder.labels();
        let key = key_metric.as_bytes().to_vec();
        if let Some(existing) = by_sig.iter_mut().find(|m| m.metric.as_bytes() == key) {
            existing.buckets.push(Bucket {
                upper_bound,
                count: sample.f,
            });
        } else {
            by_sig.push(MetricWithBuckets {
                metric: key_metric.clone(),
                buckets: vec![Bucket {
                    upper_bound,
                    count: sample.f,
                }],
            });
        }
    }
    for sample in &mut native {
        let mut b = LabelsBuilder::new(sample.metric.clone());
        b.del(&["le"]);
        let key_metric = b.labels();
        if let Some(pos) = by_sig
            .iter()
            .position(|m| m.metric == key_metric && !m.buckets.is_empty())
        {
            let metric_name = if enable_delayed_name_removal {
                get_metric_name(&sample.metric)
            } else {
                String::new()
            };
            annos.add(annotations::mixed_classic_native_histograms_warning(
                &metric_name,
                arg.position_range(),
            ));
            by_sig.remove(pos);
            sample.h = None;
        }
    }
    (by_sig, native, annos)
}

fn get_or_create_labels_with_quantile(
    enh: &mut EvalNodeHelper,
    lbls: &Labels,
    quantile_label: &str,
    q: f64,
) -> Labels {
    let mut buf = Vec::new();
    lbls.bytes(&mut buf);
    let q_bits = q.to_bits();
    let entry = enh
        .signature_to_labels_with_quantile
        .entry(buf)
        .or_default();
    if let Some((_, l)) = entry.iter().find(|(qq, _)| *qq == q_bits) {
        return l.clone();
    }
    let quantile_str = if q.is_nan() {
        "NaN".to_string()
    } else {
        enh.quantile_strs
            .get(&q_bits)
            .cloned()
            .unwrap_or_else(|| format_open_metrics_float(q))
    };
    let mut b = LabelsBuilder::new(lbls.clone());
    b.set(quantile_label, &quantile_str);
    let labels = b.labels();
    entry.push((q_bits, labels.clone()));
    labels
}

fn format_open_metrics_float(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v == f64::INFINITY {
        return "+Inf".to_string();
    }
    if v == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    if v == 0.0 {
        return "0.0".to_string();
    }
    let formatted = format!("{v}");
    if formatted.contains(['.', 'e']) {
        formatted
    } else {
        format!("{formatted}.0")
    }
}

fn func_histogram_fraction(
    v: &[Vector],
    _m: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if v.len() < 3 || v[0].is_empty() || v[1].is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let lower = v[0][0].f;
    let upper = v[1][0].f;
    let (classic, native, mut annos) =
        reset_histograms(&v[2], &args.0[2], enh.enable_delayed_name_removal);
    let mut out = std::mem::take(&mut enh.out);
    for sample in native {
        if let Some(h) = &sample.h {
            let metric =
                drop_metric_name_if_needed(&sample.metric, enh.enable_delayed_name_removal);
            let metric_name = if enh.enable_delayed_name_removal {
                get_metric_name(&sample.metric)
            } else {
                String::new()
            };
            let (hf, a) =
                histogram_fraction(lower, upper, h, &metric_name, args.0[2].position_range());
            annos.merge(&a);
            out.push(Sample {
                metric,
                f: hf,
                drop_name: true,
                ..Sample::float(Labels::empty(), 0, 0.0)
            });
        }
    }
    for mb in classic {
        if mb.buckets.is_empty() {
            continue;
        }
        let metric = drop_metric_name_if_needed(&mb.metric, enh.enable_delayed_name_removal);
        out.push(Sample {
            metric,
            f: bucket_fraction(lower, upper, &mb.buckets),
            drop_name: true,
            ..Sample::float(Labels::empty(), 0, 0.0)
        });
    }
    (out, annos)
}

fn validate_quantile(q: f64, arg: &crate::ast::Expr) -> Option<annotations::Annotation> {
    if q.is_nan() || !(0.0..=1.0).contains(&q) {
        Some(annotations::invalid_quantile_warning(
            q,
            arg.position_range(),
        ))
    } else {
        None
    }
}

fn func_histogram_quantile(
    v: &[Vector],
    _m: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if v.len() < 2 || v[0].is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let q = v[0][0].f;
    let mut annos = Annotations::new();
    if let Some(a) = validate_quantile(q, &args.0[0]) {
        annos.add(a);
    }
    let (classic, native, a) = reset_histograms(&v[1], &args.0[1], enh.enable_delayed_name_removal);
    annos.merge(&a);
    let mut out = std::mem::take(&mut enh.out);
    for sample in native {
        if let Some(h) = &sample.h {
            let metric =
                drop_metric_name_if_needed(&sample.metric, enh.enable_delayed_name_removal);
            let metric_name = if enh.enable_delayed_name_removal {
                get_metric_name(&sample.metric)
            } else {
                String::new()
            };
            let (hq, ha) = histogram_quantile(q, h, &metric_name, args.0[1].position_range());
            annos.merge(&ha);
            out.push(Sample {
                metric,
                f: hq,
                drop_name: true,
                ..Sample::float(Labels::empty(), 0, 0.0)
            });
        }
    }
    for mb in classic {
        if !mb.buckets.is_empty() {
            let (quantile, forced, _fixed, min_bucket, max_bucket, max_diff) =
                bucket_quantile(q, &mb.buckets.clone());
            if forced {
                let metric_name = if enh.enable_delayed_name_removal {
                    get_metric_name(&mb.metric)
                } else {
                    String::new()
                };
                annos.add(annotations::histogram_quantile_forced_monotonicity_info(
                    &metric_name,
                    args.0[1].position_range(),
                    enh.ts,
                    min_bucket,
                    max_bucket,
                    max_diff,
                ));
            }
            let metric = drop_metric_name_if_needed(&mb.metric, enh.enable_delayed_name_removal);
            out.push(Sample {
                metric,
                f: quantile,
                drop_name: true,
                ..Sample::float(Labels::empty(), 0, 0.0)
            });
        }
    }
    (out, annos)
}

fn func_histogram_quantiles(
    v: &[Vector],
    _m: &[Series],
    args: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    let in_vec = &v[0];
    let quantile_label = match &args.0[1] {
        crate::ast::Expr::StringLiteral(s) => s.val.clone(),
        _ => String::new(),
    };
    let mut annos = Annotations::new();
    let mut qs = Vec::new();
    for (i, quantile) in v.iter().enumerate().skip(2) {
        let q = quantile[0].f;
        if let Some(a) = validate_quantile(q, &args.0[i]) {
            annos.add(a);
        }
        let bits = q.to_bits();
        enh.quantile_strs
            .entry(bits)
            .or_insert_with(|| format_open_metrics_float(q));
        qs.push(q);
    }
    let (classic, native, a) =
        reset_histograms(in_vec, &args.0[0], enh.enable_delayed_name_removal);
    annos.merge(&a);
    let mut out = std::mem::take(&mut enh.out);
    for q in qs {
        for sample in &native {
            if let Some(h) = &sample.h {
                let metric =
                    drop_metric_name_if_needed(&sample.metric, enh.enable_delayed_name_removal);
                let metric_name = if enh.enable_delayed_name_removal {
                    get_metric_name(&sample.metric)
                } else {
                    String::new()
                };
                let (hq, ha) = histogram_quantile(q, h, &metric_name, args.0[0].position_range());
                annos.merge(&ha);
                let metric = get_or_create_labels_with_quantile(enh, &metric, &quantile_label, q);
                out.push(Sample {
                    metric,
                    f: hq,
                    drop_name: true,
                    ..Sample::float(Labels::empty(), 0, 0.0)
                });
            }
        }
        for mb in &classic {
            if !mb.buckets.is_empty() {
                let (hq, forced, _fixed, min_bucket, max_bucket, max_diff) =
                    bucket_quantile(q, &mb.buckets.clone());
                if forced {
                    let metric_name = if enh.enable_delayed_name_removal {
                        get_metric_name(&mb.metric)
                    } else {
                        String::new()
                    };
                    annos.add(annotations::histogram_quantile_forced_monotonicity_info(
                        &metric_name,
                        args.0[0].position_range(),
                        enh.ts,
                        min_bucket,
                        max_bucket,
                        max_diff,
                    ));
                }
                let metric =
                    drop_metric_name_if_needed(&mb.metric, enh.enable_delayed_name_removal);
                let metric = get_or_create_labels_with_quantile(enh, &metric, &quantile_label, q);
                out.push(Sample {
                    metric,
                    f: hq,
                    drop_name: true,
                    ..Sample::float(Labels::empty(), 0, 0.0)
                });
            }
        }
    }
    (out, annos)
}

fn date_wrapper(
    vector_vals: &[Vector],
    enh: &mut EvalNodeHelper,
    f: impl Fn(i64) -> f64,
) -> Vector {
    let mut out = std::mem::take(&mut enh.out);
    if vector_vals.is_empty() {
        out.push(Sample::float(
            Labels::empty(),
            0,
            f(enh.ts.div_euclid(1000)),
        ));
        return out;
    }
    for el in &vector_vals[0] {
        if el.h.is_some() {
            continue;
        }
        let secs = go_float_to_i64(el.f.floor());
        out.push(Sample {
            metric: drop_metric_name_if_needed(&el.metric, enh.enable_delayed_name_removal),
            f: f(secs),
            drop_name: true,
            ..Sample::float(Labels::empty(), 0, 0.0)
        });
    }
    out
}

fn utc_parts_from_secs(secs: i64) -> (i64, u32, u32, u32, u32, u32, u32) {
    let days = secs.div_euclid(86_400);
    let mut rem = secs.rem_euclid(86_400);
    let hour = (rem / 3600) as u32;
    rem %= 3600;
    let minute = (rem / 60) as u32;
    let second = (rem % 60) as u32;
    let (year, month, day) = civil_from_days(days);
    let weekday = (days + 4).rem_euclid(7) as u32;
    let yday = day_of_year(year, month, day);
    (year, month, day, hour, minute, second, weekday).pipe_with_yday(yday)
}

trait PipeWithYday {
    fn pipe_with_yday(self, yday: u32) -> (i64, u32, u32, u32, u32, u32, u32);
}
impl PipeWithYday for (i64, u32, u32, u32, u32, u32, u32) {
    fn pipe_with_yday(self, _yday: u32) -> (i64, u32, u32, u32, u32, u32, u32) {
        self
    }
}

fn utc_parts(ms: i64) -> (i64, u32, u32, u32, u32, u32, u32) {
    utc_parts_from_secs(ms.div_euclid(1000))
}

pub(crate) fn format_rfc3339(ms: i64) -> String {
    let (year, month, day, hour, minute, second, _) = utc_parts(ms);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.000Z")
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m as u32, d as u32)
}

fn day_of_year(year: i64, month: u32, day: u32) -> u32 {
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let days = [0u32, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    days[month.saturating_sub(1) as usize] + day + u32::from(leap && month > 2)
}

fn func_day_of_month(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        date_wrapper(v, enh, |secs| GoUtc::from_unix(secs).day() as f64),
        Annotations::new(),
    )
}
fn func_day_of_week(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        date_wrapper(v, enh, |secs| GoUtc::from_unix(secs).weekday() as f64),
        Annotations::new(),
    )
}
fn func_day_of_year(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        date_wrapper(v, enh, |secs| GoUtc::from_unix(secs).year_day() as f64),
        Annotations::new(),
    )
}
fn func_days_in_month(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        date_wrapper(v, enh, |secs| GoUtc::from_unix(secs).days_in_month() as f64),
        Annotations::new(),
    )
}
fn func_hour(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        date_wrapper(v, enh, |secs| GoUtc::from_unix(secs).hour() as f64),
        Annotations::new(),
    )
}
fn func_minute(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        date_wrapper(v, enh, |secs| GoUtc::from_unix(secs).minute() as f64),
        Annotations::new(),
    )
}
fn func_month(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        date_wrapper(v, enh, |secs| GoUtc::from_unix(secs).month() as f64),
        Annotations::new(),
    )
}
fn func_year(
    v: &[Vector],
    _m: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    (
        date_wrapper(v, enh, |secs| GoUtc::from_unix(secs).year() as f64),
        Annotations::new(),
    )
}

fn func_ts_of_first_over_time(
    _v: &[Vector],
    matrix: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let el = &matrix[0];
    let tf = el.floats.first().map_or(i64::MAX, |p| p.t);
    let th = el.histograms.first().map_or(i64::MAX, |p| p.t);
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(
        el.metric.clone(),
        0,
        tf.min(th) as f64 / 1000.0,
    ));
    (out, Annotations::new())
}

fn func_ts_of_last_over_time(
    _v: &[Vector],
    matrix: &[Series],
    _a: &Expressions,
    enh: &mut EvalNodeHelper,
) -> (Vector, Annotations) {
    if matrix.is_empty() {
        return (std::mem::take(&mut enh.out), Annotations::new());
    }
    let el = &matrix[0];
    let tf = el.floats.last().map_or(i64::MIN, |p| p.t);
    let th = el.histograms.last().map_or(i64::MIN, |p| p.t);
    let mut out = std::mem::take(&mut enh.out);
    out.push(Sample::float(
        el.metric.clone(),
        0,
        tf.max(th) as f64 / 1000.0,
    ));
    (out, Annotations::new())
}

pub fn create_labels_for_absent_function(expr: &crate::ast::Expr) -> Labels {
    match expr {
        crate::ast::Expr::VectorSelector(vs) => {
            let mut labels: Vec<(String, String)> = Vec::new();
            let mut has: Vec<String> = Vec::new();
            for m in &vs.label_matchers {
                if m.name == METRIC_NAME || m.name == "__type__" || m.name == "__unit__" {
                    continue;
                }
                if m.match_type == MatchType::Equal && !has.iter().any(|n| n == &m.name) {
                    labels.retain(|(n, _)| n != &m.name);
                    if !m.value.is_empty() {
                        labels.push((m.name.clone(), m.value.clone()));
                    }
                    has.push(m.name.clone());
                } else {
                    labels.retain(|(n, _)| n != &m.name);
                }
            }
            labels.sort();
            let refs: Vec<(&str, &str)> = labels
                .iter()
                .map(|(n, v)| (n.as_str(), v.as_str()))
                .collect();
            Labels::from_pairs(refs)
        }
        crate::ast::Expr::MatrixSelector(ms) => {
            create_labels_for_absent_function(&ms.vector_selector)
        }
        _ => Labels::empty(),
    }
}

pub fn string_from_arg(expr: &crate::ast::Expr) -> String {
    match expr {
        crate::ast::Expr::StringLiteral(s) => s.val.clone(),
        _ => String::new(),
    }
}
