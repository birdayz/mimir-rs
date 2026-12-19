//! Go-parity memory accounting tests for RangeVectorSelector's ring buffers.
//! Upstream Go reference: pkg/streamingpromql/operators/selectors/range_vector_selector.go.

use std::sync::Arc;

use crate::operators::selectors::selector::Subset;
use crate::operators::selectors::{
    MemorySeries, MemoryStorage, RangeVectorSelector, Selector, StorageSeries,
};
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

fn prepare(op: &mut RangeVectorSelector, tracker: &Arc<MemoryConsumptionTracker>) {
    op.prepare(&Default::default(), Arc::clone(tracker))
        .unwrap();
    op.series_metadata(&Vec::new(), Arc::clone(tracker))
        .unwrap();
}

#[test]
fn ring_buffer_growth_is_charged_and_released_at_terminal_cleanup() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let time_range = QueryTimeRange::new_instant(4_100_000);
    let mut op = make_selector(
        vec![dense_series("1", 4_000)],
        Arc::clone(&tracker),
        time_range,
        4_200_000,
    );
    prepare(&mut op, &tracker);

    op.next_series().unwrap();
    let step = op.next_step_samples().unwrap();
    assert_eq!(step.floats.as_ref().unwrap().count(), 4_000);
    assert!(op.floats.count() >= 4_000);
    assert!(tracker.current_estimated_memory_consumption_bytes() > 0);
    assert!(
        tracker.peak_estimated_memory_consumption_bytes()
            >= 4_000 * std::mem::size_of::<crate::types::FPoint>() as u64
    );
    assert!(
        tracker.current_estimated_memory_consumption_bytes_by_source(
            MemoryConsumptionSource::FPointSlices
        ) >= 4_096 * std::mem::size_of::<crate::types::FPoint>() as u64
    );

    op.finished_reading().unwrap();
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes_by_source(
            MemoryConsumptionSource::FPointSlices
        ),
        0
    );
    op.close();
}

#[test]
fn ring_buffer_close_releases_charge() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let time_range = QueryTimeRange::new_instant(40_000);
    let mut op = make_selector(
        vec![dense_series("1", 100)],
        Arc::clone(&tracker),
        time_range,
        40_000,
    );
    prepare(&mut op, &tracker);
    op.next_series().unwrap();
    op.next_step_samples().unwrap();
    assert!(
        tracker.current_estimated_memory_consumption_bytes_by_source(
            MemoryConsumptionSource::FPointSlices
        ) > 0
    );
    op.close();
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes_by_source(
            MemoryConsumptionSource::FPointSlices
        ),
        0
    );
}
