//! Ported from github.com/prometheus/prometheus/promql/quantile.go
//!
//! Quantile helpers for classic and native histograms. The pinned upstream
//! source is Prometheus v1.99.0 (the same source vendored by Mimir).

use std::cmp::Ordering;

use mimir_common::math_util;
use mimir_tsdb::chunkenc::histogram_model::Bucket as NativeBucket;
use mimir_tsdb::chunkenc::{is_stale_nan, FloatHistogram};

use crate::posrange::PositionRange;

use super::annotations::{self, Annotations};

/// Threshold for relative deltas between classic histogram buckets that are
/// ignored by histogram_quantile because they are most likely artifacts of
/// floating point precision issues.
pub const SMALL_DELTA_TOLERANCE: f64 = 1e-12;

/// A classic histogram bucket. Counts are cumulative.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Bucket {
    pub upper_bound: f64,
    pub count: f64,
}

fn compare_bucket_upper_bounds(a: &Bucket, b: &Bucket) -> Ordering {
    // We don't expect the bucket boundary to be a NaN.
    if a.upper_bound < b.upper_bound {
        Ordering::Less
    } else if a.upper_bound > b.upper_bound {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

/// Merges buckets with the same upper bound.
///
/// The input buckets must be sorted. The returned slice is the coalesced
/// prefix of `buckets`, matching the upstream in-place implementation.
pub fn coalesce_buckets(buckets: &mut [Bucket]) -> &[Bucket] {
    if buckets.is_empty() {
        return buckets;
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
    &buckets[..=i]
}

fn almost_equal(a: f64, b: f64, epsilon: f64) -> bool {
    const MIN_NORMAL: f64 = f64::from_bits(0x0010_0000_0000_0000);
    // A staleness marker is only equal to another staleness marker.
    if is_stale_nan(a) || is_stale_nan(b) {
        return is_stale_nan(a) && is_stale_nan(b);
    }
    // NaN has no equality but for testing we still want to know whether both
    // values are NaN.
    if a.is_nan() && b.is_nan() {
        return true;
    }
    if a == b {
        return true;
    }
    let abs_sum = a.abs() + b.abs();
    let diff = (a - b).abs();
    if a == 0.0 || b == 0.0 || abs_sum < MIN_NORMAL {
        return diff < epsilon * MIN_NORMAL;
    }
    diff / abs_sum.min(f64::MAX) < epsilon
}

/// Forces monotonically increasing bucket counts and silently corrects
/// numerically insignificant differences, returning
/// `(forced_monotonic, fixed_precision, min_bucket, max_bucket, max_diff)`.
pub fn ensure_monotonic_and_ignore_small_deltas(
    buckets: &mut [Bucket],
    tolerance: f64,
) -> (bool, bool, f64, f64, f64) {
    let mut forced_monotonic = false;
    let mut fixed_precision = false;
    let mut min_bucket = f64::INFINITY;
    let mut max_bucket = f64::NEG_INFINITY;
    let mut max_diff = 0.0;
    let mut prev = buckets[0].count;
    for b in buckets.iter_mut().skip(1) {
        let curr = b.count; // Assumed always positive.
        if curr == prev {
            // No correction needed if the counts are identical between buckets.
            continue;
        }
        if almost_equal(prev, curr, tolerance) {
            // Silently correct numerically insignificant differences from
            // floating point precision errors, regardless of direction.
            // Do not update 'prev' as we are ignoring the difference.
            b.count = prev;
            fixed_precision = true;
            continue;
        }
        if curr < prev {
            // Force monotonicity by removing any decreases regardless of magnitude.
            // Do not update 'prev' as we are ignoring the decrease.
            b.count = prev;
            forced_monotonic = true;
            if b.upper_bound < min_bucket {
                min_bucket = b.upper_bound;
            }
            if b.upper_bound > max_bucket {
                max_bucket = b.upper_bound;
            }
            let diff = prev - curr;
            if diff > max_diff {
                max_diff = diff;
            }
            continue;
        }
        prev = curr;
    }
    (
        forced_monotonic,
        fixed_precision,
        min_bucket,
        max_bucket,
        max_diff,
    )
}

/// Alias for [ensure_monotonic_and_ignore_small_deltas].
pub fn ensure_monotonic(buckets: &mut [Bucket], tolerance: f64) -> (bool, bool, f64, f64, f64) {
    ensure_monotonic_and_ignore_small_deltas(buckets, tolerance)
}

/// Calculates the quantile `q` based on the given buckets, sorted by upper
/// bound first. See the upstream BucketQuantile documentation for the
/// interpolation and edge-case semantics.
///
/// Returns
/// `(quantile, forced_monotonic, fixed_precision, min_bucket, max_bucket, max_diff)`.
pub fn bucket_quantile(q: f64, buckets: &[Bucket]) -> (f64, bool, bool, f64, f64, f64) {
    let mut forced_monotonic = false;
    let mut fixed_precision = false;
    let mut min_bucket = 0.0;
    let mut max_bucket = 0.0;
    let mut max_diff = 0.0;

    if q.is_nan() {
        return (
            f64::NAN,
            forced_monotonic,
            fixed_precision,
            min_bucket,
            max_bucket,
            max_diff,
        );
    }
    if q < 0.0 {
        return (
            f64::NEG_INFINITY,
            forced_monotonic,
            fixed_precision,
            min_bucket,
            max_bucket,
            max_diff,
        );
    }
    if q > 1.0 {
        return (
            f64::INFINITY,
            forced_monotonic,
            fixed_precision,
            min_bucket,
            max_bucket,
            max_diff,
        );
    }
    if buckets.is_empty() {
        return (
            f64::NAN,
            forced_monotonic,
            fixed_precision,
            min_bucket,
            max_bucket,
            max_diff,
        );
    }

    let mut buckets = buckets.to_vec();
    buckets.sort_by(compare_bucket_upper_bounds);
    if buckets[buckets.len() - 1].upper_bound != f64::INFINITY {
        return (
            f64::NAN,
            forced_monotonic,
            fixed_precision,
            min_bucket,
            max_bucket,
            max_diff,
        );
    }

    let coalesced_len = coalesce_buckets(&mut buckets).len();
    buckets.truncate(coalesced_len);
    let (forced, fixed, min_b, max_b, max_d) =
        ensure_monotonic_and_ignore_small_deltas(&mut buckets, SMALL_DELTA_TOLERANCE);
    forced_monotonic = forced;
    fixed_precision = fixed;
    min_bucket = min_b;
    max_bucket = max_b;
    max_diff = max_d;

    if buckets.len() < 2 {
        return (
            f64::NAN,
            forced_monotonic,
            fixed_precision,
            min_bucket,
            max_bucket,
            max_diff,
        );
    }
    let observations = buckets[buckets.len() - 1].count;
    if observations == 0.0 {
        return (
            f64::NAN,
            forced_monotonic,
            fixed_precision,
            min_bucket,
            max_bucket,
            max_diff,
        );
    }
    let mut rank = q * observations;
    let b = buckets[..buckets.len() - 1].partition_point(|b| b.count < rank);

    let quantile = if b == buckets.len() - 1 {
        buckets[buckets.len() - 2].upper_bound
    } else if b == 0 && buckets[0].upper_bound <= 0.0 {
        buckets[0].upper_bound
    } else {
        let mut bucket_start = 0.0;
        let bucket_end = buckets[b].upper_bound;
        let mut count = buckets[b].count;
        if b > 0 {
            bucket_start = buckets[b - 1].upper_bound;
            count -= buckets[b - 1].count;
            rank -= buckets[b - 1].count;
        }
        bucket_start + (bucket_end - bucket_start) * (rank / count)
    };
    (
        quantile,
        forced_monotonic,
        fixed_precision,
        min_bucket,
        max_bucket,
        max_diff,
    )
}

fn empty_native_bucket() -> NativeBucket<f64> {
    NativeBucket {
        lower: 0.0,
        upper: 0.0,
        lower_inclusive: false,
        upper_inclusive: false,
        count: 0.0,
        index: 0,
    }
}

/// Calculates the quantile `q` based on the given native histogram.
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

    let mut bucket = None;
    let mut count = 0.0;
    let mut rank;
    // If there are NaN observations in the histogram (h.Sum is NaN), use the
    // forward iterator. If q < 0.5, use the forward iterator. If q >= 0.5, use
    // the reverse iterator.
    let mut it = if h.sum.is_nan() || q < 0.5 {
        rank = q * h.count;
        h.all_bucket_iter()
    } else {
        rank = (1.0 - q) * h.count;
        h.all_reverse_bucket_iter()
    };

    for b in it.by_ref() {
        bucket = Some(b);
        if b.count == 0.0 {
            continue;
        }
        count += b.count;
        if count >= rank {
            break;
        }
    }
    let mut bucket = bucket.unwrap_or_else(empty_native_bucket);

    if !h.uses_custom_buckets() && bucket.lower < 0.0 && bucket.upper > 0.0 {
        if h.negative_buckets.is_empty() && !h.positive_buckets.is_empty() {
            // The result is in the zero bucket and the histogram has only
            // positive buckets. So we consider 0 to be the lower bound.
            bucket.lower = 0.0;
        } else if h.positive_buckets.is_empty() && !h.negative_buckets.is_empty() {
            // The result is in the zero bucket and the histogram has only
            // negative buckets. So we consider 0 to be the upper bound.
            bucket.upper = 0.0;
        }
    } else if h.uses_custom_buckets() {
        if bucket.lower == f64::NEG_INFINITY {
            // First bucket, with lower bound -Inf.
            if bucket.upper <= 0.0 {
                return (bucket.upper, annos);
            }
            bucket.lower = 0.0;
        } else if bucket.upper == f64::INFINITY {
            // Last bucket, with upper bound +Inf.
            return (bucket.lower, annos);
        }
    }
    // Due to numerical inaccuracies, we could end up with a higher count
    // than h.Count. Thus, make sure count is never higher than h.Count.
    if count > h.count {
        count = h.count;
    }
    // We could have hit the highest bucket without even reaching the rank
    // (this should only happen if the histogram contains observations of the
    // value NaN, in which case Sum is also NaN), in which case we simply
    // return NaN.
    if count < rank {
        if h.sum.is_nan() {
            annos.add(annotations::native_histogram_quantile_nan_result_info(
                metric_name,
                pos,
            ));
            return (f64::NAN, annos);
        }
        // This should not happen. Either NaNs are in the +Inf bucket (NHCB) and
        // then count >= rank, or Sum is set to NaN. Might be a precision issue
        // or something wrong with the histogram, fall back to returning the
        // upper bound of the highest explicit bucket.
        return (bucket.upper, annos);
    }

    // NaN observations increase h.Count but not the total number of
    // observations in the buckets. Therefore, we have to use the forward
    // iterator to find percentiles.
    if h.sum.is_nan() || q < 0.5 {
        rank -= count - bucket.count;
    } else {
        rank = count - rank;
    }
    // We recognize histograms containing NaN observations by checking if their
    // h.Sum is NaN and total number of observations is higher than the h.Count.
    if h.sum.is_nan() {
        // Detect if h.Count is greater than sum of buckets. Preserve the
        // selected bucket for interpolation below.
        for b in it {
            count += b.count;
        }
        if count < h.count {
            annos.add(annotations::native_histogram_quantile_nan_skew_info(
                metric_name,
                pos,
            ));
        }
    }

    // The fraction of how far we are into the current bucket.
    let fraction = rank / bucket.count;

    // Return linear interpolation for custom buckets and for quantiles that
    // end up in the zero bucket.
    if h.uses_custom_buckets() || (bucket.lower <= 0.0 && bucket.upper >= 0.0) {
        return (
            bucket.lower + (bucket.upper - bucket.lower) * fraction,
            annos,
        );
    }

    // For exponential buckets, we interpolate on a logarithmic scale.
    let log_lower = math_util::log2(bucket.lower.abs());
    let log_upper = math_util::log2(bucket.upper.abs());
    if bucket.lower > 0.0 {
        return (
            math_util::exp2(log_lower + (log_upper - log_lower) * fraction),
            annos,
        );
    }
    // Otherwise, we are in a negative bucket and have to mirror things.
    (
        -math_util::exp2(log_upper + (log_lower - log_upper) * (1.0 - fraction)),
        annos,
    )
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
    let mut count = 0.0;
    let mut rank = 0.0;
    let mut lower_rank = 0.0;
    let mut upper_rank = 0.0;
    let mut lower_set = false;
    let mut upper_set = false;
    let mut it = h.all_bucket_iter();
    while it.next_bucket() {
        let mut b = it.at();
        count += b.count;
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
                b.count
            } else {
                rank + b.count * b.fraction_below(v, true)
            }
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
    if h.sum.is_nan() {
        while it.next_bucket() {
            count += it.at().count;
        }
        if count < h.count {
            annos.add(annotations::native_histogram_fraction_nans_info(
                metric_name,
                pos,
            ));
        }
    } else {
        count = h.count;
    }
    if !lower_set || lower_rank > count {
        lower_rank = count;
    }
    if !upper_set || upper_rank > count {
        upper_rank = count;
    }
    ((upper_rank - lower_rank) / h.count, annos)
}

pub fn bucket_fraction(lower: f64, upper: f64, buckets: &[Bucket]) -> f64 {
    if buckets.is_empty() {
        return f64::NAN;
    }
    let mut buckets = buckets.to_vec();
    buckets.sort_by(|a, b| {
        a.upper_bound
            .partial_cmp(&b.upper_bound)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    if !buckets
        .last()
        .is_some_and(|b| b.upper_bound == f64::INFINITY)
    {
        return f64::NAN;
    }
    let mut coalesced = buckets;
    let coalesced_len = coalesce_buckets(&mut coalesced).len();
    coalesced.truncate(coalesced_len);
    let count = coalesced[coalesced.len() - 1].count;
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
    let mut lower_bound = if coalesced[0].upper_bound <= 0.0 {
        f64::NEG_INFINITY
    } else {
        0.0
    };
    for i in 0..coalesced.len() {
        let b = coalesced[i];
        if i > 0 {
            lower_bound = coalesced[i - 1].upper_bound;
        }
        let upper_bound = b.upper_bound;
        let interpolate = |v: f64| {
            if lower_bound == f64::NEG_INFINITY {
                b.count
            } else {
                rank + (b.count - rank) * (v - lower_bound) / (upper_bound - lower_bound)
            }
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

pub fn quantile(q: f64, values: &mut [f64]) -> f64 {
    if values.is_empty() || q.is_nan() {
        return f64::NAN;
    }
    if q < 0.0 {
        return f64::NEG_INFINITY;
    }
    if q > 1.0 {
        return f64::INFINITY;
    }
    mimir_common::gosort::sort_by(values, |a, b| a.is_nan() || a < b);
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
