// Upstream: pkg/streamingpromql/operators/series_merging_test.go::TestMergeSeries

use std::sync::Arc;

use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_streamingpromql::operators::series_merging::{merge_series, MergeConflict};
use mimir_streamingpromql::types::pool::{F_POINT_SIZE, H_POINT_SIZE};
use mimir_streamingpromql::types::{Error, FPoint, HPoint, InstantVectorSeriesData};
use mimir_tsdb::chunkenc::FloatHistogram;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn floats(points: &[(i64, f64)]) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: points.iter().map(|(t, f)| FPoint::new(*t, *f)).collect(),
        histograms: Vec::new(),
    }
}

fn histograms(points: &[(i64, f64)]) -> InstantVectorSeriesData {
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

fn merge(
    input: Vec<InstantVectorSeriesData>,
    indices: Vec<usize>,
    tracker: &MemoryConsumptionTracker,
) -> Result<(InstantVectorSeriesData, Option<MergeConflict>), Error> {
    account(&input, tracker);
    let result = merge_series(input, indices, tracker)?;
    let output_bytes = result.0.floats.capacity() as u64 * F_POINT_SIZE
        + result.0.histograms.capacity() as u64 * H_POINT_SIZE;
    assert_eq!(
        output_bytes,
        tracker.current_estimated_memory_consumption_bytes(),
        "every input slice must be returned"
    );
    Ok(result)
}

fn assert_merge(
    input: Vec<InstantVectorSeriesData>,
    indices: Vec<usize>,
    expected: InstantVectorSeriesData,
) {
    let (actual, conflict) = merge(input, indices, &tracker()).expect("merge succeeds");
    assert!(conflict.is_none());
    assert_eq!(actual.floats, expected.floats);
    assert_eq!(actual.histograms, expected.histograms);
}

#[test]
fn merge_series_cases() {
    assert_merge(Vec::new(), Vec::new(), InstantVectorSeriesData::default());

    let single = floats(&[(1, 10.0), (2, 20.0), (3, 30.0)]);
    assert_merge(vec![single.clone()], vec![0], single);

    let single_histogram = histograms(&[(1, 10.0), (2, 20.0), (3, 30.0)]);
    assert_merge(vec![single_histogram.clone()], vec![0], single_histogram);

    assert_merge(
        vec![
            floats(&[(1, 10.0), (2, 20.0), (3, 30.0)]),
            floats(&[(4, 40.0), (5, 50.0), (6, 60.0)]),
        ],
        vec![0, 1],
        floats(&[
            (1, 10.0),
            (2, 20.0),
            (3, 30.0),
            (4, 40.0),
            (5, 50.0),
            (6, 60.0),
        ]),
    );

    assert_merge(
        vec![
            floats(&[(4, 40.0), (5, 50.0), (6, 60.0)]),
            floats(&[(1, 10.0), (2, 20.0), (3, 30.0)]),
        ],
        vec![0, 1],
        floats(&[
            (1, 10.0),
            (2, 20.0),
            (3, 30.0),
            (4, 40.0),
            (5, 50.0),
            (6, 60.0),
        ]),
    );

    assert_merge(
        vec![
            floats(&[(1, 10.0), (3, 30.0), (5, 50.0)]),
            floats(&[(2, 20.0), (4, 40.0), (6, 60.0)]),
        ],
        vec![0, 1],
        floats(&[
            (1, 10.0),
            (2, 20.0),
            (3, 30.0),
            (4, 40.0),
            (5, 50.0),
            (6, 60.0),
        ]),
    );

    assert_merge(
        vec![
            floats(&[(1, 10.0), (4, 40.0)]),
            floats(&[(2, 20.0), (5, 50.0)]),
            floats(&[(3, 30.0), (6, 60.0)]),
        ],
        vec![0, 1, 2],
        floats(&[
            (1, 10.0),
            (2, 20.0),
            (3, 30.0),
            (4, 40.0),
            (5, 50.0),
            (6, 60.0),
        ]),
    );

    assert_merge(
        vec![
            floats(&[(1, 10.0), (3, 30.0)]),
            histograms(&[(2, 2.0), (4, 4.0)]),
        ],
        vec![0, 1],
        InstantVectorSeriesData {
            floats: floats(&[(1, 10.0), (3, 30.0)]).floats,
            histograms: histograms(&[(2, 2.0), (4, 4.0)]).histograms,
        },
    );

    let (output, conflict) = merge(
        vec![
            floats(&[(2, 20.0)]),
            floats(&[(2, 20.0), (3, 30.0), (5, 50.0)]),
        ],
        vec![3, 2],
        &tracker(),
    )
    .expect("merge succeeds");
    assert!(output.floats.is_empty());
    assert!(output.histograms.is_empty());
    let conflict = conflict.expect("conflict expected");
    assert_eq!(conflict.first_conflicting_series_index, 3);
    assert_eq!(conflict.second_conflicting_series_index, Some(2));
    assert_eq!(conflict.description, "duplicate series");
    assert_eq!(conflict.timestamp, 2);

    let (output, conflict) = merge(
        vec![
            floats(&[(1, 10.0), (2, 20.0), (5, 50.0)]),
            floats(&[(6, 60.0)]),
            floats(&[(2, 20.0), (4, 40.0)]),
        ],
        vec![6, 9, 4],
        &tracker(),
    )
    .expect("merge succeeds");
    assert!(output.floats.is_empty());
    assert!(output.histograms.is_empty());
    let conflict = conflict.expect("conflict expected");
    assert_eq!(conflict.first_conflicting_series_index, 6);
    assert_eq!(conflict.second_conflicting_series_index, Some(4));
    assert_eq!(conflict.timestamp, 2);

    let (output, conflict) = merge(
        vec![floats(&[(2, 20.0)]), histograms(&[(2, 2.0)])],
        vec![5, 1],
        &tracker(),
    )
    .expect("merge succeeds");
    assert!(output.floats.is_empty());
    assert!(output.histograms.is_empty());
    let conflict = conflict.expect("conflict expected");
    assert_eq!(conflict.first_conflicting_series_index, 1);
    assert_eq!(conflict.second_conflicting_series_index, None);
    assert_eq!(conflict.description, "both float and histogram samples");
    assert_eq!(conflict.timestamp, 2);

    assert_merge(
        vec![
            InstantVectorSeriesData::default(),
            InstantVectorSeriesData::default(),
        ],
        vec![0, 1],
        InstantVectorSeriesData::default(),
    );
}
