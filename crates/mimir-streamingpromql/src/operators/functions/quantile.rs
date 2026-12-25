//! Classic and native histogram quantile helpers.
//!
//! Ported from github.com/prometheus/prometheus/promql/quantile.go.

use mimir_common::math_util;
use mimir_promql::posrange::PositionRange;
use mimir_tsdb::chunkenc::histogram_model::Bucket as HistogramBucket;
use mimir_tsdb::chunkenc::FloatHistogram;

use crate::types::annotations::{
    new_native_histogram_fraction_nans_info, new_native_histogram_quantile_nan_result_info,
    new_native_histogram_quantile_nan_skew_info, Annotation, Annotations,
};

const SMALL_DELTA_TOLERANCE: f64 = 1e-12;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Bucket {
    pub upper_bound: f64,
    pub count: f64,
}

pub type Buckets = Vec<Bucket>;

#[allow(clippy::needless_range_loop)]
fn coalesce_buckets(buckets: &mut Vec<Bucket>) {
    if buckets.is_empty() {
        return;
    }
    let mut last = buckets[0];
    let mut i = 0;
    for j in 1..buckets.len() {
        let b = buckets[j];
        if b.upper_bound == last.upper_bound {
            last.count += b.count;
        } else {
            buckets[i] = last;
            last = b;
            i += 1;
        }
    }
    buckets[i] = last;
    buckets.truncate(i + 1);
}

fn almost_equal(a: f64, b: f64, tolerance: f64) -> bool {
    const MIN_NORMAL: f64 = f64::from_bits(0x0010_0000_0000_0000);
    if a.is_nan() && b.is_nan() {
        return true;
    }
    if a == b {
        return true;
    }
    let abs_sum = a.abs() + b.abs();
    let diff = (a - b).abs();
    if a == 0.0 || b == 0.0 || abs_sum < MIN_NORMAL {
        return diff < tolerance * MIN_NORMAL;
    }
    diff / abs_sum.min(f64::MAX) < tolerance
}

fn ensure_monotonic(buckets: &mut [Bucket], tolerance: f64) -> (bool, bool, f64, f64, f64) {
    let mut forced = false;
    let mut fixed = false;
    let mut min_bucket = f64::INFINITY;
    let mut max_bucket = f64::NEG_INFINITY;
    let mut max_diff = 0.0f64;
    if buckets.is_empty() {
        return (forced, fixed, min_bucket, max_bucket, max_diff);
    }
    let mut prev = buckets[0].count;
    for bucket in buckets.iter_mut().skip(1) {
        let curr = bucket.count;
        if curr == prev {
            continue;
        }
        if almost_equal(prev, curr, tolerance) {
            bucket.count = prev;
            fixed = true;
            continue;
        }
        if curr < prev {
            bucket.count = prev;
            forced = true;
            min_bucket = min_bucket.min(bucket.upper_bound);
            max_bucket = max_bucket.max(bucket.upper_bound);
            max_diff = max_diff.max(prev - curr);
            continue;
        }
        prev = curr;
    }
    (forced, fixed, min_bucket, max_bucket, max_diff)
}

pub fn bucket_quantile(q: f64, buckets: &mut Buckets) -> (f64, bool, bool, f64, f64, f64) {
    if q.is_nan() {
        return (f64::NAN, false, false, 0.0, 0.0, 0.0);
    }
    if q < 0.0 {
        return (f64::NEG_INFINITY, false, false, 0.0, 0.0, 0.0);
    }
    if q > 1.0 {
        return (f64::INFINITY, false, false, 0.0, 0.0, 0.0);
    }
    if buckets.is_empty() {
        return (f64::NAN, false, false, 0.0, 0.0, 0.0);
    }
    buckets.sort_by(|a, b| {
        a.upper_bound
            .partial_cmp(&b.upper_bound)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    if !buckets[buckets.len() - 1].upper_bound.is_infinite()
        || buckets[buckets.len() - 1].upper_bound.is_sign_negative()
    {
        return (f64::NAN, false, false, 0.0, 0.0, 0.0);
    }
    coalesce_buckets(buckets);
    let (forced, fixed, min_bucket, max_bucket, max_diff) =
        ensure_monotonic(buckets, SMALL_DELTA_TOLERANCE);
    if buckets.len() < 2 {
        return (f64::NAN, forced, fixed, min_bucket, max_bucket, max_diff);
    }
    let observations = buckets[buckets.len() - 1].count;
    if observations == 0.0 {
        return (f64::NAN, forced, fixed, min_bucket, max_bucket, max_diff);
    }
    let rank = q * observations;
    let mut b = 0usize;
    while b < buckets.len() - 1 && buckets[b].count < rank {
        b += 1;
    }
    let quantile = if b == buckets.len() - 1 {
        buckets[buckets.len() - 2].upper_bound
    } else if b == 0 && buckets[0].upper_bound <= 0.0 {
        buckets[0].upper_bound
    } else {
        let mut bucket_start = 0.0;
        let bucket_end = buckets[b].upper_bound;
        let mut count = buckets[b].count;
        let mut rank = rank;
        if b > 0 {
            bucket_start = buckets[b - 1].upper_bound;
            count -= buckets[b - 1].count;
            rank -= buckets[b - 1].count;
        }
        bucket_start + (bucket_end - bucket_start) * (rank / count)
    };
    (quantile, forced, fixed, min_bucket, max_bucket, max_diff)
}

pub fn bucket_fraction(lower: f64, upper: f64, buckets: &mut Buckets) -> f64 {
    if buckets.is_empty() {
        return f64::NAN;
    }
    buckets.sort_by(|a, b| {
        a.upper_bound
            .partial_cmp(&b.upper_bound)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    if !buckets[buckets.len() - 1].upper_bound.is_infinite()
        || buckets[buckets.len() - 1].upper_bound.is_sign_negative()
    {
        return f64::NAN;
    }
    coalesce_buckets(buckets);
    let count = buckets[buckets.len() - 1].count;
    if count == 0.0 || lower.is_nan() || upper.is_nan() {
        return f64::NAN;
    }
    if lower >= upper {
        return 0.0;
    }
    let mut rank = 0.0;
    let mut lower_rank = 0.0;
    let mut upper_rank = 0.0;
    let mut lower_set = false;
    let mut upper_set = false;
    let mut lower_bound = if buckets[0].upper_bound <= 0.0 {
        f64::NEG_INFINITY
    } else {
        0.0
    };
    for i in 0..buckets.len() {
        let b = buckets[i];
        if i > 0 {
            lower_bound = buckets[i - 1].upper_bound;
        }
        let upper_bound = b.upper_bound;
        let interpolate = |v: f64| {
            if lower_bound == f64::NEG_INFINITY {
                return b.count;
            }
            rank + (b.count - rank) * (v - lower_bound) / (upper_bound - lower_bound)
        };
        if !lower_set && lower_bound >= lower {
            lower_rank = rank;
            lower_set = true;
        }
        if !upper_set && lower_bound >= upper {
            upper_rank = rank;
            upper_set = true;
        }
        if lower_set && upper_set {
            break;
        }
        if !lower_set && lower_bound < lower && upper_bound > lower {
            lower_rank = interpolate(lower);
            lower_set = true;
        }
        if !upper_set && lower_bound < upper && upper_bound > upper {
            upper_rank = interpolate(upper);
            upper_set = true;
        }
        if lower_set && upper_set {
            break;
        }
        rank = b.count;
    }
    if !lower_set || lower_rank > count {
        lower_rank = count;
    }
    if !upper_set || upper_rank > count {
        upper_rank = count;
    }
    (upper_rank - lower_rank) / count
}

pub fn histogram_quantile(
    q: f64,
    h: &FloatHistogram,
    metric_name: &str,
    pos: PositionRange,
) -> (f64, Annotations) {
    let mut annos = Annotations::new();
    if q < 0.0 {
        return (f64::NEG_INFINITY, annos);
    }
    if q > 1.0 {
        return (f64::INFINITY, annos);
    }
    if h.count == 0.0 || q.is_nan() {
        return (f64::NAN, annos);
    }
    let forward = h.sum.is_nan() || q < 0.5;
    let mut buckets: Box<dyn Iterator<Item = HistogramBucket<f64>> + '_> = if forward {
        Box::new(h.all_bucket_iter())
    } else {
        Box::new(h.all_reverse_bucket_iter())
    };
    let mut rank = if forward { q } else { 1.0 - q } * h.count;
    let mut bucket = HistogramBucket {
        lower: 0.0,
        upper: 0.0,
        lower_inclusive: false,
        upper_inclusive: false,
        count: 0.0,
        index: 0,
    };
    let mut count = 0.0;
    for next in buckets.by_ref() {
        bucket = next;
        if bucket.count == 0.0 {
            continue;
        }
        count += bucket.count;
        if count >= rank {
            break;
        }
    }
    if !h.uses_custom_buckets() && bucket.lower < 0.0 && bucket.upper > 0.0 {
        if h.negative_buckets.is_empty() && !h.positive_buckets.is_empty() {
            bucket.lower = 0.0;
        } else if h.positive_buckets.is_empty() && !h.negative_buckets.is_empty() {
            bucket.upper = 0.0;
        }
    } else if h.uses_custom_buckets() {
        if bucket.lower == f64::NEG_INFINITY {
            if bucket.upper <= 0.0 {
                return (bucket.upper, annos);
            }
            bucket.lower = 0.0;
        } else if bucket.upper == f64::INFINITY {
            return (bucket.lower, annos);
        }
    }
    if count > h.count {
        count = h.count;
    }
    if count < rank {
        if h.sum.is_nan() {
            annos.add(new_native_histogram_quantile_nan_result_info(
                metric_name,
                pos,
            ));
            return (f64::NAN, annos);
        }
        return (bucket.upper, annos);
    }
    if forward {
        rank -= count - bucket.count;
    } else {
        rank = count - rank;
    }
    if h.sum.is_nan() {
        for next in buckets {
            count += next.count;
        }
        if count < h.count {
            annos.add(new_native_histogram_quantile_nan_skew_info(
                metric_name,
                pos,
            ));
        }
    }
    let fraction = rank / bucket.count;
    if h.uses_custom_buckets() || (bucket.lower <= 0.0 && bucket.upper >= 0.0) {
        return (
            bucket.lower + (bucket.upper - bucket.lower) * fraction,
            annos,
        );
    }
    let log_lower = math_util::log2(bucket.lower.abs());
    let log_upper = math_util::log2(bucket.upper.abs());
    if bucket.lower > 0.0 {
        (
            math_util::exp2(log_lower + (log_upper - log_lower) * fraction),
            annos,
        )
    } else {
        (
            -math_util::exp2(log_upper + (log_lower - log_upper) * (1.0 - fraction)),
            annos,
        )
    }
}

pub fn histogram_fraction(
    lower: f64,
    upper: f64,
    h: &FloatHistogram,
    metric_name: &str,
    pos: PositionRange,
) -> (f64, Annotations) {
    let mut annos = Annotations::new();
    if h.count == 0.0 || lower.is_nan() || upper.is_nan() {
        return (f64::NAN, annos);
    }
    if lower >= upper {
        return (0.0, annos);
    }
    let mut rank = 0.0;
    let mut lower_rank = 0.0;
    let mut upper_rank = 0.0;
    let mut lower_set = false;
    let mut upper_set = false;
    let buckets: Vec<_> = h.all_bucket_iter().collect();
    for b in &buckets {
        let mut b = *b;
        let mut zero_bucket = false;
        if h.uses_custom_buckets() {
            if b.lower == f64::NEG_INFINITY && b.upper > 0.0 {
                b.lower = 0.0;
            }
        } else if b.lower <= 0.0 && b.upper >= 0.0 {
            zero_bucket = true;
            if h.negative_buckets.is_empty() && !h.positive_buckets.is_empty() {
                b.lower = 0.0;
            } else if h.positive_buckets.is_empty() && !h.negative_buckets.is_empty() {
                b.upper = 0.0;
            }
        }
        let linear = |v: f64| {
            if b.lower == f64::NEG_INFINITY {
                return b.count;
            }
            rank + b.count * b.fraction_below(v, true)
        };
        let exponential = |v: f64| rank + b.count * b.fraction_below(v, false);
        if !lower_set && b.lower >= lower {
            lower_rank = rank;
            lower_set = true;
        }
        if !upper_set && b.lower >= upper {
            upper_rank = rank;
            upper_set = true;
        }
        if lower_set && upper_set {
            break;
        }
        if !lower_set && b.lower < lower && b.upper > lower {
            lower_rank = if h.uses_custom_buckets() || zero_bucket {
                linear(lower)
            } else {
                exponential(lower)
            };
            lower_set = true;
        }
        if !upper_set && b.lower < upper && b.upper > upper {
            upper_rank = if h.uses_custom_buckets() || zero_bucket {
                linear(upper)
            } else {
                exponential(upper)
            };
            upper_set = true;
        }
        if lower_set && upper_set {
            break;
        }
        rank += b.count;
    }
    let count = if h.sum.is_nan() {
        let count = buckets.iter().fold(0.0, |count, b| count + b.count);
        if count < h.count {
            annos.add(new_native_histogram_fraction_nans_info(metric_name, pos));
        }
        count
    } else {
        h.count
    };
    if !lower_set || lower_rank > count {
        lower_rank = count;
    }
    if !upper_set || upper_rank > count {
        upper_rank = count;
    }
    ((upper_rank - lower_rank) / h.count, annos)
}

#[allow(dead_code)]
fn _annotation(_: Option<Annotation>) {}
