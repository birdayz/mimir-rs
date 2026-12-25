//! Floating-point helpers used by the streaming engine.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/floats.

fn is_inf(f: f64) -> bool {
    f > f64::MAX || f < -f64::MAX
}

/// Computes the sum of `inc` and `sum` using the Kahan summation algorithm.
pub fn kahan_sum_inc(inc: f64, sum: f64, c: f64) -> (f64, f64) {
    let t = sum + inc;
    let new_c = if is_inf(t) {
        0.0
    } else if sum.abs() >= inc.abs() {
        c + ((sum - t) + inc)
    } else {
        c + ((inc - t) + sum)
    };
    (t, new_c)
}

/// Calculates the given quantile of a vector of samples.
///
/// `values` is sorted in place. If `values` has zero elements or `q` is NaN,
/// NaN is returned. If `q < 0`, negative infinity is returned. If `q > 1`,
/// positive infinity is returned.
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

    // Go's slices.Sort treats -0 and 0 as equal, so which one a rank selects depends on its algorithm.
    mimir_common::gosort::sort_by(values, |a, b| (a.is_nan() && !b.is_nan()) || a < b);
    let n = values.len() as f64;
    let rank = q * (n - 1.0);
    let lower_index = rank.floor().max(0.0);
    let upper_index = (lower_index + 1.0).min(n - 1.0);
    let weight = rank - rank.floor();
    if weight == 0.0 {
        return values[lower_index as usize];
    }
    values[lower_index as usize] * (1.0 - weight) + values[upper_index as usize] * weight
}
