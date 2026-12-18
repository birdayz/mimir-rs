//! Regression tests for RangeVectorSelector raw bulk-read scratch accounting.
//! Upstream Go reference: pkg/streamingpromql/operators/selectors/range_vector_selector.go.

use std::sync::Arc;

use crate::operators::selectors::selector::Subset;
use crate::operators::selectors::{
    MemorySeries, MemoryStorage, RangeVectorSelector, Selector, StorageSeries,
};
use crate::types::operator::FastFloatRangeFunc;
use crate::types::pool::put_fpoint_slice;
use crate::types::{Matcher, Operator, QueryTimeRange, RangeVectorOperator, SeriesOperator};
use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::MatchType;

fn dense_series(instance: &str, n: usize) -> Arc<MemorySeries> {
    Arc::new(MemorySeries::from_floats(
        Labels::from_pairs([("__name__", "metric"), ("instance", instance)]),
        (0..n).map(|i| (1_000 * (i as i64 + 1), i as f64)).collect(),
    ))
}

fn make_selector(
    series: Vec<Arc<dyn StorageSeries>>,
    tracker: Arc<MemoryConsumptionTracker>,
    time_range: QueryTimeRange,
    range_ms: i64,
) -> RangeVectorSelector {
    let storage = Arc::new(MemoryStorage::new(series).with_time_range_filtering());
    let mut selector = Selector::new(
        storage,
        time_range,
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
        Arc::clone(&tracker),
    );
    selector.range_ms = range_ms;
    selector.lookback_delta_ms = 300_000;
    selector.subsets.push(Subset::new(
        vec![mimir_tsdb::matcher::LabelMatcher::new(MatchType::Equal, "instance", "1").unwrap()],
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
    ));
    RangeVectorSelector::new(selector, tracker, 0)
}

#[test]
fn raw_float_bulk_scratch_is_charged_once_and_released_only_at_terminal_cleanup() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let time_range = QueryTimeRange::new_instant(40_000);
    let mut op = make_selector(
        vec![dense_series("1", 100), dense_series("2", 100)],
        Arc::clone(&tracker),
        time_range,
        40_000,
    );
    op.prepare(&Default::default(), Arc::clone(&tracker))
        .unwrap();
    op.series_metadata(&Vec::new(), Arc::clone(&tracker))
        .unwrap();

    op.next_series().unwrap();
    let mut first = op
        .eval_fast_float_series(FastFloatRangeFunc::CountOverTime, &tracker)
        .unwrap()
        .unwrap();
    assert!(!first.floats.is_empty());
    put_fpoint_slice(&mut first.floats, &tracker);
    let raw = op.raw_floats.as_ref().unwrap();
    let raw_ptr = raw.as_ptr();
    let raw_capacity = raw.capacity();
    assert!(raw_capacity >= 256);
    let raw_bytes = (raw_capacity * std::mem::size_of::<(i64, f64)>()) as u64;
    assert_eq!(op.raw_floats_charged, raw_bytes);
    assert!(
        tracker.current_estimated_memory_consumption_bytes_by_source(
            MemoryConsumptionSource::FPointSlices
        ) >= raw_bytes
    );

    op.next_series().unwrap();
    let mut second = op
        .eval_fast_float_series(FastFloatRangeFunc::CountOverTime, &tracker)
        .unwrap()
        .unwrap();
    assert!(!second.floats.is_empty());
    put_fpoint_slice(&mut second.floats, &tracker);
    let raw = op.raw_floats.as_ref().unwrap();
    assert_eq!(raw.as_ptr(), raw_ptr, "raw bulk buffer was reallocated");
    assert_eq!(
        raw.capacity(),
        raw_capacity,
        "raw bulk buffer capacity changed for the second series"
    );
    assert_eq!(op.raw_floats_charged, raw_bytes);

    op.finished_reading().unwrap();
    assert!(op.raw_floats.is_none());
    assert_eq!(op.raw_floats_charged, 0);
    op.close();
}

#[test]
fn raw_float_bulk_scratch_charge_failure_is_fallible_and_leaves_no_buffer() {
    let tracker = Arc::new(MemoryConsumptionTracker::new(1, None));
    let time_range = QueryTimeRange::new_instant(40_000);
    let mut op = make_selector(
        vec![dense_series("1", 300)],
        Arc::clone(&tracker),
        time_range,
        40_000,
    );
    op.iterator = Some(crate::operators::selectors::iterator::SeriesIterator::new(
        Arc::new(MemorySeries::from_floats(
            Labels::from_pairs([("__name__", "metric"), ("instance", "1")]),
            (0..300)
                .map(|i| (1_000 * (i as i64 + 1), i as f64))
                .collect(),
        )),
        false,
    ));
    op.range_milliseconds = 40_000;
    let err = op
        .eval_fast_float_series(FastFloatRangeFunc::CountOverTime, &tracker)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("exceeded the maximum allowed estimated amount of memory"),
        "{err}"
    );
    assert!(op.raw_floats.is_none());
    assert_eq!(op.raw_floats_charged, 0);
    assert_eq!(op.raw_floats_charged, 0);
    op.close();
}

#[test]
fn raw_float_bulk_scratch_drop_releases_charge() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let time_range = QueryTimeRange::new_instant(40_000);
    let mut op = make_selector(
        vec![dense_series("1", 300)],
        Arc::clone(&tracker),
        time_range,
        40_000,
    );
    op.prepare(&Default::default(), Arc::clone(&tracker))
        .unwrap();
    op.series_metadata(&Vec::new(), Arc::clone(&tracker))
        .unwrap();
    op.next_series().unwrap();
    let mut result = op
        .eval_fast_float_series(FastFloatRangeFunc::CountOverTime, &tracker)
        .unwrap()
        .unwrap();
    put_fpoint_slice(&mut result.floats, &tracker);
    assert!(op.raw_floats.is_some());
    assert!(op.raw_floats.as_ref().unwrap().capacity() >= 256);
    assert!(op.raw_floats_charged > 0);
    drop(op);
    let after_drop = tracker.current_estimated_memory_consumption_bytes_by_source(
        MemoryConsumptionSource::FPointSlices,
    );
    assert_eq!(after_drop, 0);
}
