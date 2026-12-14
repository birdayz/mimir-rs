// Streaming aggregations poll the installed cancellation check between inner series.

#[allow(dead_code, unused_imports)]
mod aggregations_common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use aggregations_common::{instant_range, labels, tracker};
use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_streamingpromql::evaluator::cancellation;
use mimir_streamingpromql::operators::aggregations::count_values::CountValues;
use mimir_streamingpromql::operators::aggregations::operator::Aggregation;
use mimir_streamingpromql::operators::aggregations::topkbottomk::topk_bottomk;
use mimir_streamingpromql::operators::scalars::ScalarConstant;
use mimir_streamingpromql::operators::string::StringLiteral;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::{
    Error, FPoint, InstantVectorOperator, InstantVectorSeriesData, SeriesOperator,
};

const SERIES: usize = 50;
const CANCEL_AFTER_CHECKS: usize = 3;
const CANCELLED: &str = "test cancelled";

fn cancel_after_checks() -> (cancellation::CancellationScope, Arc<AtomicUsize>) {
    let checks = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&checks);
    let scope = cancellation::enter(Arc::new(move || {
        (seen.fetch_add(1, Ordering::SeqCst) + 1 > CANCEL_AFTER_CHECKS)
            .then(|| Error::Message(CANCELLED.to_string()))
    }));
    (scope, checks)
}

fn input(tracker: &Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>) -> TestOperator {
    let series = (0..SERIES)
        .map(|idx| labels(&[("group", "a"), ("idx", &idx.to_string())]))
        .collect();
    let data = (0..SERIES)
        .map(|idx| {
            let mut floats = mimir_streamingpromql::types::pool::get_fpoint_slice(1, tracker)
                .expect("float points");
            floats.push(FPoint::new(0, idx as f64));
            InstantVectorSeriesData {
                floats,
                histograms: vec![],
            }
        })
        .collect();
    TestOperator::new(series, data, tracker.clone())
}

fn assert_cancelled<T>(result: Result<T, Error>, checks: &AtomicUsize) {
    match result {
        Err(Error::Message(message)) => assert_eq!(CANCELLED, message),
        Err(other) => panic!("unexpected error {other}"),
        Ok(_) => panic!("aggregation ran to completion despite cancellation"),
    }
    assert!(
        checks.load(Ordering::SeqCst) <= CANCEL_AFTER_CHECKS + 1,
        "kept consuming series after cancellation"
    );
}

#[test]
fn sum_stops_between_inner_series_on_cancellation() {
    let tracker = tracker();
    let mut op = Aggregation::new(
        Box::new(input(&tracker)),
        instant_range(0),
        vec!["group".into()],
        false,
        ItemType::Sum,
        tracker.clone(),
        PositionRange::default(),
    )
    .expect("aggregation");
    let _metadata = op.series_metadata(&[], tracker).expect("metadata");
    let (_scope, checks) = cancel_after_checks();
    assert_cancelled(op.next_series(), &checks);
}

#[test]
fn count_values_stops_between_inner_series_on_cancellation() {
    let tracker = tracker();
    let time_range = instant_range(0);
    let mut op = CountValues::new(
        Box::new(input(&tracker)),
        Box::new(StringLiteral::new(
            "value".to_string(),
            time_range,
            tracker.clone(),
            PositionRange::default(),
        )),
        time_range,
        vec!["group".into()],
        false,
        tracker.clone(),
        PositionRange::default(),
    );
    let (_scope, checks) = cancel_after_checks();
    assert_cancelled(op.series_metadata(&[], tracker), &checks);
}

#[test]
fn topk_instant_stops_between_inner_series_on_cancellation() {
    let tracker = tracker();
    let time_range = instant_range(0);
    let param = ScalarConstant::new(2.0, time_range, tracker.clone(), PositionRange::default());
    let mut op = topk_bottomk::new(
        Box::new(input(&tracker)),
        Box::new(param),
        time_range,
        vec!["group".into()],
        false,
        false,
        tracker.clone(),
        PositionRange::default(),
    );
    let (_scope, checks) = cancel_after_checks();
    assert_cancelled(op.series_metadata(&[], tracker), &checks);
}

#[test]
fn aggregation_without_a_cancellation_scope_is_unaffected() {
    let tracker = tracker();
    let mut op = Aggregation::new(
        Box::new(input(&tracker)),
        instant_range(0),
        vec!["group".into()],
        false,
        ItemType::Sum,
        tracker.clone(),
        PositionRange::default(),
    )
    .expect("aggregation");
    let _metadata = op.series_metadata(&[], tracker).expect("metadata");
    assert!(op.next_series().is_ok());
}
