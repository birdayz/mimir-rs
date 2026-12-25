//! Ported from github.com/grafana/mimir/pkg/streamingpromql/types/histogram_interpolation.go.

use std::sync::Arc;

use mimir_tsdb::chunkenc::{FloatHistogram, HistogramValidationError};

use crate::types::annotations::HistogramOperation;

/// `FloatHistogram.Copy` that keeps the allocation when the copy would be identical. Go's copy drops
/// the zero bucket of custom bucket histograms, which is only set after multiplying or dividing by
/// NaN, or dividing by 0.
pub fn copy_shared(h: Arc<FloatHistogram>) -> Arc<FloatHistogram> {
    if h.uses_custom_buckets() && (h.zero_count.to_bits() != 0 || h.zero_threshold.to_bits() != 0) {
        Arc::new(h.copy())
    } else {
        h
    }
}

pub fn interpolate_histograms(
    h1: &FloatHistogram,
    t1: i64,
    h2: &FloatHistogram,
    t2: i64,
    t: i64,
    is_counter: bool,
    mut emit_nhcb_reconciled_annotation: impl FnMut(HistogramOperation),
) -> Result<FloatHistogram, HistogramValidationError> {
    if t == t1 {
        return Ok(h1.copy());
    }
    if t == t2 {
        return Ok(h2.copy());
    }
    if h1.uses_custom_buckets() != h2.uses_custom_buckets() {
        return Err(HistogramValidationError::new(
            mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema,
            mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema
                .sentinel_message()
                .to_string(),
        ));
    }
    let fraction = (t - t1) as f64 / (t2 - t1) as f64;
    if is_counter && h2.detect_reset(h1) {
        let mut result = h2.copy();
        result.mul(fraction);
        return Ok(result);
    }
    let mut result = h2.copy();
    let (_, reconciled) = result.sub(h1)?;
    if reconciled {
        emit_nhcb_reconciled_annotation(HistogramOperation::Subtraction);
    }
    result.mul(fraction);
    let (_, reconciled) = result.add(h1)?;
    if reconciled {
        emit_nhcb_reconciled_annotation(HistogramOperation::Addition);
    }
    Ok(result)
}
