//! Ported from github.com/prometheus/prometheus/util/zeropool (as used by
//! github.com/grafana/mimir/pkg/querier/batch/{merge,stream,chunk}.go) and
//! github.com/prometheus/prometheus/model/histogram {Histogram,FloatHistogram}.CopyTo and
//! github.com/prometheus/prometheus/tsdb/chunkenc iterator At*Histogram(dst) methods.

use mimir_tsdb::chunkenc::{FloatHistogram, Histogram};

use super::iterator::{Batch, BATCH_SIZE};

pub const HISTOGRAM_POOL_MAX: usize = 4 * BATCH_SIZE;

#[derive(Debug, Default)]
pub struct HistogramPool {
    h: Vec<Histogram>,
    fh: Vec<FloatHistogram>,
}

impl HistogramPool {
    #[inline]
    pub fn get_h(&mut self) -> Histogram {
        self.h.pop().unwrap_or_default()
    }

    #[inline]
    pub fn put_h(&mut self, h: Histogram) {
        if self.h.len() < HISTOGRAM_POOL_MAX {
            self.h.push(h);
        }
    }

    #[inline]
    pub fn get_fh(&mut self) -> FloatHistogram {
        self.fh.pop().unwrap_or_default()
    }

    #[inline]
    pub fn put_fh(&mut self, h: FloatHistogram) {
        if self.fh.len() < HISTOGRAM_POOL_MAX {
            self.fh.push(h);
        }
    }

    #[inline]
    pub fn h_len(&self) -> usize {
        self.h.len()
    }

    #[inline]
    pub fn fh_len(&self) -> usize {
        self.fh.len()
    }

    /// Moves every histogram out of the batch lanes into the pool; lanes keep their capacity.
    ///
    /// Reverse insertion cancels the LIFO pop order, so a batch that is recycled and refilled with
    /// the same shape gets the same objects back in the same lane order.
    pub fn recycle_lanes(&mut self, b: &mut Batch) {
        for h in b.histogram_values.drain(..).rev() {
            self.put_h(h);
        }
        for h in b.float_histogram_values.drain(..).rev() {
            self.put_fh(h);
        }
    }
}

/// Go Histogram.CopyTo.
pub fn copy_histogram_into(src: &Histogram, dst: &mut Histogram) {
    dst.counter_reset_hint = src.counter_reset_hint;
    dst.schema = src.schema;
    dst.count = src.count;
    dst.sum = src.sum;
    if src.uses_custom_buckets() {
        dst.zero_threshold = 0.0;
        dst.zero_count = 0;
        dst.negative_spans.clear();
        dst.negative_buckets.clear();
        dst.custom_values.clone_from(&src.custom_values);
    } else {
        dst.zero_threshold = src.zero_threshold;
        dst.zero_count = src.zero_count;
        dst.negative_spans.clone_from(&src.negative_spans);
        dst.negative_buckets.clone_from(&src.negative_buckets);
        dst.custom_values.clear();
    }
    dst.positive_spans.clone_from(&src.positive_spans);
    dst.positive_buckets.clone_from(&src.positive_buckets);
}

/// Go chunkenc.Iterator.AtFloatHistogram(dst) copy semantics.
///
/// Unlike FloatHistogram.CopyTo, this preserves the stored zero bucket fields and all
/// slices. Native histogram iterators copy every field into the caller-provided object.
pub fn copy_float_histogram_at_into(src: &FloatHistogram, dst: &mut FloatHistogram) {
    dst.counter_reset_hint = src.counter_reset_hint;
    dst.schema = src.schema;
    dst.zero_threshold = src.zero_threshold;
    dst.zero_count = src.zero_count;
    dst.count = src.count;
    dst.sum = src.sum;
    dst.positive_spans.clone_from(&src.positive_spans);
    dst.positive_buckets.clone_from(&src.positive_buckets);
    dst.negative_spans.clone_from(&src.negative_spans);
    dst.negative_buckets.clone_from(&src.negative_buckets);
    dst.custom_values.clone_from(&src.custom_values);
}

/// Go FloatHistogram.CopyTo.
pub fn copy_float_histogram_into(src: &FloatHistogram, dst: &mut FloatHistogram) {
    dst.counter_reset_hint = src.counter_reset_hint;
    dst.schema = src.schema;
    dst.count = src.count;
    dst.sum = src.sum;
    if src.uses_custom_buckets() {
        dst.zero_threshold = 0.0;
        dst.zero_count = 0.0;
        dst.negative_spans.clear();
        dst.negative_buckets.clear();
        dst.custom_values.clone_from(&src.custom_values);
    } else {
        dst.zero_threshold = src.zero_threshold;
        dst.zero_count = src.zero_count;
        dst.negative_spans.clone_from(&src.negative_spans);
        dst.negative_buckets.clone_from(&src.negative_buckets);
        dst.custom_values.clear();
    }
    dst.positive_spans.clone_from(&src.positive_spans);
    dst.positive_buckets.clone_from(&src.positive_buckets);
}
