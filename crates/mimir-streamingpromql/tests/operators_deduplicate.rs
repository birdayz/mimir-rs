// Upstream: pkg/streamingpromql/operators/deduplicate_and_merge_test.go::TestDeduplicateAndMerge

use std::sync::Arc;

use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_streamingpromql::operators::deduplicate_and_merge::DeduplicateAndMerge;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::pool::{F_POINT_SIZE, H_POINT_SIZE};
use mimir_streamingpromql::types::{
    FPoint, HPoint, InstantVectorOperator, InstantVectorSeriesData, SeriesMetadata, SeriesOperator,
};

fn assert_data_eq(actual: &[InstantVectorSeriesData], expected: &[InstantVectorSeriesData]) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.floats, expected.floats);
        assert_eq!(actual.histograms, expected.histograms);
    }
}
use mimir_streamingpromql::types::Operator;
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn labels(value: &str) -> Labels {
    Labels::from_pairs([("foo", value)])
}

fn float_data(points: &[(i64, f64)]) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: points.iter().map(|(t, f)| FPoint::new(*t, *f)).collect(),
        histograms: Vec::new(),
    }
}

fn histogram_data(points: &[(i64, f64)]) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: Vec::new(),
        histograms: points
            .iter()
            .map(|(t, sum)| {
                HPoint::new(
                    *t,
                    Some(Arc::new(FloatHistogram {
                        count: 1.0,
                        sum: *sum,
                        ..FloatHistogram::default()
                    })),
                )
            })
            .collect(),
    }
}

fn account(data: &[InstantVectorSeriesData], tracker: &MemoryConsumptionTracker) {
    for series in data {
        for (bytes, source) in [
            (
                series.floats.capacity() as u64 * F_POINT_SIZE,
                MemoryConsumptionSource::FPointSlices,
            ),
            (
                series.histograms.capacity() as u64 * H_POINT_SIZE,
                MemoryConsumptionSource::HPointSlices,
            ),
        ] {
            tracker
                .increase_memory_consumption_by_source(bytes, source)
                .expect("no limit");
        }
    }
}

fn run_dedupe(
    series: Vec<Labels>,
    data: Vec<InstantVectorSeriesData>,
) -> Result<(Vec<SeriesMetadata>, Vec<InstantVectorSeriesData>), String> {
    let tracker = tracker();
    account(&data, &tracker);
    let inner = TestOperator::new(series, data, Arc::clone(&tracker));
    let mut dedupe = DeduplicateAndMerge::new(Box::new(inner), Arc::clone(&tracker));
    let metadata = dedupe
        .series_metadata(&[], Arc::clone(&tracker))
        .map_err(|error| error.to_string())?;
    let mut output = Vec::new();
    loop {
        match dedupe.next_series() {
            Ok(data) => output.push(data),
            Err(error) if error.is_eos() => break,
            Err(error) => return Err(error.to_string()),
        }
    }
    dedupe.close();
    Ok((metadata, output))
}

#[test]
fn deduplicate_no_series() {
    let (metadata, data) = run_dedupe(Vec::new(), Vec::new()).expect("dedupe succeeds");
    assert!(metadata.is_empty());
    assert!(data.is_empty());
}

#[test]
fn deduplicate_one_series() {
    let (metadata, data) = run_dedupe(vec![labels("1")], vec![float_data(&[(0, 0.0), (1, 1.0)])])
        .expect("dedupe succeeds");
    assert_eq!(
        metadata,
        vec![SeriesMetadata {
            labels: labels("1"),
            drop_name: false
        }]
    );
    assert_data_eq(&data, &[float_data(&[(0, 0.0), (1, 1.0)])]);
}

#[test]
fn deduplicate_many_series_without_duplicates_passthrough() {
    let input = vec![
        float_data(&[(0, 0.0), (1, 1.0)]),
        float_data(&[(0, 10.0), (1, 11.0)]),
        float_data(&[(0, 20.0), (1, 21.0)]),
    ];
    let (metadata, data) = run_dedupe(vec![labels("1"), labels("2"), labels("3")], input.clone())
        .expect("dedupe succeeds");
    assert_eq!(metadata.len(), 3);
    assert_data_eq(&data, &input);
}

#[test]
fn deduplicate_merges_duplicates_without_conflicts_in_order() {
    let input = vec![
        float_data(&[(0, 10.0)]),
        float_data(&[(0, 20.0)]),
        float_data(&[(1, 30.0)]),
        float_data(&[(1, 40.0)]),
        float_data(&[(0, 50.0)]),
        float_data(&[(0, 60.0)]),
    ];
    let (metadata, data) = run_dedupe(
        vec![
            labels("1"),
            labels("2"),
            labels("3"),
            labels("1"),
            labels("4"),
            labels("3"),
        ],
        input,
    )
    .expect("dedupe succeeds");

    assert_eq!(
        metadata
            .iter()
            .map(|metadata| metadata.labels.get("foo").to_string())
            .collect::<Vec<_>>(),
        vec!["2", "1", "4", "3"]
    );
    assert_data_eq(
        &data,
        &[
            float_data(&[(0, 20.0)]),
            float_data(&[(0, 10.0), (1, 40.0)]),
            float_data(&[(0, 50.0)]),
            float_data(&[(0, 60.0), (1, 30.0)]),
        ],
    );
}

#[test]
fn deduplicate_conflicting_floats_at_same_timestamp() {
    let error = run_dedupe(
        vec![labels("1"), labels("2"), labels("1")],
        vec![
            float_data(&[(0, 0.0), (2, 1.0)]),
            float_data(&[(0, 10.0), (1, 11.0)]),
            float_data(&[(1, 20.0), (2, 21.0)]),
        ],
    )
    .expect_err("conflict expected");
    assert_eq!(
        error,
        "vector cannot contain metrics with the same labelset"
    );
}

#[test]
fn deduplicate_conflicting_histograms_at_same_timestamp() {
    let error = run_dedupe(
        vec![labels("1"), labels("2"), labels("1")],
        vec![
            histogram_data(&[(0, 1.0), (2, 2.0)]),
            float_data(&[(0, 10.0), (1, 11.0)]),
            histogram_data(&[(1, 3.0), (2, 4.0)]),
        ],
    )
    .expect_err("conflict expected");
    assert_eq!(
        error,
        "vector cannot contain metrics with the same labelset"
    );
}

#[test]
fn deduplicate_conflicting_float_and_histogram_at_same_timestamp() {
    let error = run_dedupe(
        vec![labels("1"), labels("2"), labels("1")],
        vec![
            histogram_data(&[(0, 1.0), (2, 2.0)]),
            float_data(&[(0, 10.0), (1, 11.0)]),
            float_data(&[(1, 20.0), (2, 21.0)]),
        ],
    )
    .expect_err("conflict expected");
    assert_eq!(
        error,
        "vector cannot contain metrics with the same labelset"
    );
}
