//! Regression tests for selector iterator batch/ST behavior.
//! Upstream Go reference: pkg/streamingpromql/operators/selectors/iterator.go.

use std::sync::Arc;

use crate::operators::selectors::iterator::{SeriesIterator, ValueType};
use crate::operators::selectors::{MemorySeries, StorageSample};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};
use mimir_tsdb::labels::Labels;

fn hist(count: f64, hint: CounterResetHint) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: hint,
        schema: 0,
        count,
        sum: count,
        positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![count],
        ..Default::default()
    }
}

#[test]
fn empty_batch_does_not_change_histogram_reset_hint_or_cursor() {
    let first = hist(10.0, CounterResetHint::UnknownCounterReset);
    let series = Arc::new(MemorySeries::new(
        Labels::from_pairs([("__name__", "metric")]),
        vec![StorageSample::Histogram(crate::types::HPoint::new(
            100,
            Some(Arc::new(first.clone())),
        ))],
    ));
    let mut it = SeriesIterator::new(series, true);
    assert_eq!(it.next(), ValueType::FloatHistogram);
    let before = it.at_float_histogram();
    assert_eq!(
        before.1.as_ref().unwrap().counter_reset_hint,
        CounterResetHint::UnknownCounterReset
    );

    let mut dst = [];
    let mut st = [];
    assert_eq!(
        it.next_float_batch_with_st(&mut dst, &mut st, i64::MAX),
        (0, ValueType::Float)
    );
    let after_with_st = it.at_float_histogram();
    assert_eq!(after_with_st, before);

    assert_eq!(
        it.next_float_batch(&mut [], i64::MAX),
        (0, ValueType::Float)
    );
    let after_plain = it.at_float_histogram();
    assert_eq!(after_plain, before);

    let mut dst = [(0, 0.0); 1];
    let mut empty_st = [];
    assert_eq!(
        it.next_float_batch_with_st(&mut dst, &mut empty_st, i64::MAX),
        (0, ValueType::Float)
    );
    assert_eq!(it.at_float_histogram(), before);

    // A batch call with both buffers non-empty advances past the histogram.
    let mut dst = [(0, 0.0); 1];
    assert_eq!(
        it.next_float_batch(&mut dst, i64::MAX),
        (0, ValueType::None)
    );
    assert_eq!(it.at_t(), i64::MIN);
    assert_eq!(it.next(), ValueType::None);
}

#[test]
fn slice_and_lazy_st_paths_are_identical_for_mixed_zero_and_nonzero_st() {
    use super::StorageSeriesIterator;

    struct Mixed(Vec<(i64, i64, f64)>, isize);
    impl StorageSeriesIterator for Mixed {
        fn next(&mut self) -> ValueType {
            self.1 += 1;
            if self.1 as usize >= self.0.len() {
                ValueType::None
            } else {
                ValueType::Float
            }
        }
        fn seek(&mut self, t: i64) -> ValueType {
            self.1 = self.0.partition_point(|sample| sample.0 < t) as isize;
            if self.1 as usize >= self.0.len() {
                ValueType::None
            } else {
                ValueType::Float
            }
        }
        fn at_t(&self) -> i64 {
            self.0[self.1 as usize].0
        }
        fn at_st(&self) -> i64 {
            self.0[self.1 as usize].1
        }
        fn at(&self) -> (i64, f64) {
            let (t, _, v) = self.0[self.1 as usize];
            (t, v)
        }
        fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
            (0, None)
        }
        fn current_type(&self) -> ValueType {
            if self.1 < 0 || self.1 as usize >= self.0.len() {
                ValueType::None
            } else {
                ValueType::Float
            }
        }
    }

    // Slice-backed MemorySeries has no separate ST field, so its ST is the sample
    // timestamp. Compare it with a lazy source that has the same semantics.
    let points = vec![(100, 100, 1.0), (200, 200, 2.0), (300, 300, 3.0)];
    let slice = Arc::new(MemorySeries::from_floats(
        Labels::from_pairs([("__name__", "metric")]),
        points.iter().map(|&(t, _, v)| (t, v)).collect(),
    ));
    let mut slice_it = SeriesIterator::new(slice, false);
    let mut lazy_it = SeriesIterator::new(Arc::new(LazyMixed(points)), false);

    let mut slice_dst = [(0, 0.0); 3];
    let mut slice_st = [0; 3];
    let mut lazy_dst = [(0, 0.0); 3];
    let mut lazy_st = [0; 3];
    let slice_result = slice_it.next_float_batch_with_st(&mut slice_dst, &mut slice_st, i64::MAX);
    let lazy_result = lazy_it.next_float_batch_with_st(&mut lazy_dst, &mut lazy_st, i64::MAX);
    assert_eq!(slice_result, lazy_result);
    assert_eq!(slice_result, (3, ValueType::Float));
    assert_eq!(slice_dst, lazy_dst);
    assert_eq!(slice_st, [100, 200, 300]);
    assert_eq!(slice_st, lazy_st);
    assert_eq!(slice_it.at_st(), lazy_it.at_st());
    assert_eq!(slice_it.at_st(), 300);

    // A lazy source with encoded STs must preserve them through the same batch API.
    let points = vec![(100, 0, 1.0), (200, 170, 2.0), (300, 0, 3.0)];
    let mut lazy_it = SeriesIterator::new(Arc::new(LazyMixed(points)), false);
    let mut lazy_dst = [(0, 0.0); 3];
    let mut lazy_st = [0; 3];
    assert_eq!(
        lazy_it.next_float_batch_with_st(&mut lazy_dst, &mut lazy_st, i64::MAX),
        (3, ValueType::Float)
    );
    assert_eq!(lazy_dst, [(100, 1.0), (200, 2.0), (300, 3.0)]);
    assert_eq!(lazy_st, [0, 170, 0]);
    assert_eq!(lazy_it.at_st(), 0);

    struct LazyMixed(Vec<(i64, i64, f64)>);
    impl super::StorageSeries for LazyMixed {
        fn labels(&self) -> &Labels {
            static LABELS: std::sync::OnceLock<Labels> = std::sync::OnceLock::new();
            LABELS.get_or_init(|| Labels::from_pairs([("__name__", "metric")]))
        }
        fn samples(&self) -> &[StorageSample] {
            &[]
        }
        fn lazy_iterator(&self) -> Option<Box<dyn StorageSeriesIterator>> {
            Some(Box::new(Mixed(self.0.clone(), -1)))
        }
    }
}

#[test]
fn short_st_slices_bound_the_read_and_keep_the_hint() {
    let series = Arc::new(MemorySeries::new(
        Labels::from_pairs([("__name__", "metric")]),
        vec![StorageSample::Histogram(crate::types::HPoint::new(
            100,
            Some(Arc::new(hist(10.0, CounterResetHint::UnknownCounterReset))),
        ))],
    ));
    let mut it = SeriesIterator::new(series, true);
    assert_eq!(it.next(), ValueType::FloatHistogram);
    let before = it.at_float_histogram();
    let mut dst = [(0, 0.0); 2];
    let short = [7];
    let mut empty_st = [];
    assert_eq!(
        it.next_float_batch_with_st(&mut dst, &mut empty_st, i64::MAX),
        (0, ValueType::Float)
    );
    assert_eq!(it.at_float_histogram(), before);

    let mut st = [0, 0];
    assert_eq!(
        it.next_float_batch_with_st(&mut dst, &mut st, i64::MAX),
        (0, ValueType::None)
    );
    assert_eq!(short, [7]);
    assert_eq!(st, [0, 0]);
}
