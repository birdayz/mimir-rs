//! Upstream tests for pkg/storage/series.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::compat::{
    from_float_histogram_to_histogram_proto, from_histogram_to_histogram_proto, PromFloatHistogram,
    PromHistogram, PromSpan,
};
use mimir_proto::cortexpb;
use mimir_storage::series::{
    labels_to_series_set, matrix_to_series_set, new_concrete_series,
    new_concrete_series_set_from_unsorted_series, new_memory_tracking_series_set, ConcreteSeries,
    Matrix, Series, ValueType,
};

fn labels(names: &[&str]) -> mimir_storage::series::Labels {
    mimir_storage::series::Labels::from_strings(names)
}

fn generate_test_histogram(i: i64) -> PromHistogram {
    PromHistogram {
        count: (12 + i * 9) as u64,
        zero_count: (2 + i) as u64,
        zero_threshold: 0.001,
        sum: 18.4 * (i + 1) as f64,
        schema: 1,
        positive_spans: vec![
            PromSpan {
                offset: 0,
                length: 2,
            },
            PromSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_buckets: vec![i + 1, 1, -1, 0],
        negative_spans: vec![
            PromSpan {
                offset: 0,
                length: 2,
            },
            PromSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_buckets: vec![i + 1, 1, -1, 0],
        custom_values: Vec::new(),
        counter_reset_hint: 0,
    }
}

fn generate_test_float_histogram(i: i64) -> PromFloatHistogram {
    PromFloatHistogram {
        count: (12 + i * 9) as f64,
        zero_count: (2 + i) as f64,
        zero_threshold: 0.001,
        sum: 18.4 * (i + 1) as f64,
        schema: 1,
        positive_spans: vec![
            PromSpan {
                offset: 0,
                length: 2,
            },
            PromSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_buckets: vec![
            (i + 1) as f64,
            (i + 2) as f64,
            (i + 1) as f64,
            (i + 1) as f64,
        ],
        negative_spans: vec![
            PromSpan {
                offset: 0,
                length: 2,
            },
            PromSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_buckets: vec![
            (i + 1) as f64,
            (i + 2) as f64,
            (i + 1) as f64,
            (i + 1) as f64,
        ],
        custom_values: Vec::new(),
        counter_reset_hint: 0,
    }
}

fn histogram_proto(timestamp: i64, i: i64) -> cortexpb::Histogram {
    from_histogram_to_histogram_proto(timestamp, &generate_test_histogram(i))
}

fn float_histogram_proto(timestamp: i64, i: i64) -> cortexpb::Histogram {
    from_float_histogram_to_histogram_proto(timestamp, &generate_test_float_histogram(i))
}

// Upstream: pkg/storage/series/series_set_test.go::TestConcreteSeriesSet
#[test]
fn test_concrete_series_set() {
    let series1 = Arc::new(ConcreteSeries::new(
        labels(&["foo", "bar"]),
        vec![mimir_storage::series::SamplePair {
            timestamp: 1,
            value: 2.0,
        }],
        Vec::new(),
    )) as Arc<dyn Series>;
    let series2 = Arc::new(ConcreteSeries::new(
        labels(&["foo", "baz"]),
        vec![mimir_storage::series::SamplePair {
            timestamp: 3,
            value: 4.0,
        }],
        Vec::new(),
    )) as Arc<dyn Series>;
    let series3 = Arc::new(ConcreteSeries::new(
        labels(&["foo", "bay"]),
        Vec::new(),
        vec![histogram_proto(5, 6)],
    )) as Arc<dyn Series>;

    let mut set = new_concrete_series_set_from_unsorted_series(vec![
        Arc::clone(&series3),
        Arc::clone(&series2),
        Arc::clone(&series1),
    ]);

    assert!(set.next());
    assert_eq!(set.at().unwrap().labels(), series1.labels());
    assert!(set.next());
    assert_eq!(set.at().unwrap().labels(), series3.labels());
    assert!(set.next());
    assert_eq!(set.at().unwrap().labels(), series2.labels());
    assert!(!set.next());
}

// Upstream: pkg/storage/series/series_set_test.go::TestMatrixToSeriesSetSortsMetricLabels
#[test]
fn test_matrix_to_series_set_sorts_metric_labels() {
    let mut metric = BTreeMap::new();
    metric.insert("__name__".to_string(), "testmetric".to_string());
    metric.insert("e".to_string(), "f".to_string());
    metric.insert("a".to_string(), "b".to_string());
    metric.insert("g".to_string(), "h".to_string());
    metric.insert("c".to_string(), "d".to_string());
    let matrix = Matrix {
        metric,
        values: vec![mimir_storage::series::SamplePair {
            timestamp: 0,
            value: 0.0,
        }],
    };

    let mut set = matrix_to_series_set(&[matrix]);
    assert!(set.next());
    assert!(set.err().is_none());
    assert_eq!(
        set.at().unwrap().labels(),
        labels(&[
            "__name__",
            "testmetric",
            "a",
            "b",
            "c",
            "d",
            "e",
            "f",
            "g",
            "h",
        ])
    );
}

// Upstream: pkg/storage/series/series_set_test.go::TestConcreteSeriesSetIterator
#[test]
fn test_concrete_series_set_iterator() {
    let series = ConcreteSeries::new(
        labels(&["foo", "bar"]),
        vec![
            mimir_storage::series::SamplePair {
                timestamp: 1,
                value: 2.0,
            },
            mimir_storage::series::SamplePair {
                timestamp: 5,
                value: 6.0,
            },
            mimir_storage::series::SamplePair {
                timestamp: 9,
                value: 10.0,
            },
        ],
        vec![
            histogram_proto(3, 4),
            float_histogram_proto(7, 8),
            histogram_proto(11, 12),
        ],
    );

    let mut it = series.iterator();
    assert_eq!(it.next(), ValueType::Float);
    assert_eq!(it.at(), (1, 2.0));
    assert_eq!(it.next(), ValueType::Histogram);
    let (ts, h) = it.at_histogram();
    assert_eq!(ts, 3);
    assert_eq!(h, generate_test_histogram(4));
    assert_eq!(it.next(), ValueType::Float);
    assert_eq!(it.at(), (5, 6.0));
    assert_eq!(it.next(), ValueType::FloatHistogram);
    let (ts, fh) = it.at_float_histogram();
    assert_eq!(ts, 7);
    assert_eq!(fh, generate_test_float_histogram(8));
    assert_eq!(it.next(), ValueType::Float);
    assert_eq!(it.at(), (9, 10.0));
    assert_eq!(it.next(), ValueType::Histogram);
    let (ts, h) = it.at_histogram();
    assert_eq!(ts, 11);
    assert_eq!(h, generate_test_histogram(12));
    // AtFloatHistogram also accepts integer histogram values.
    let (ts, fh) = it.at_float_histogram();
    assert_eq!(ts, 11);
    let expected = generate_test_histogram(12);
    assert_eq!(fh.count, expected.count as f64);
    assert_eq!(fh.sum, expected.sum);
    assert_eq!(fh.schema, expected.schema);
    assert_eq!(fh.zero_count, expected.zero_count as f64);
    assert_eq!(fh.zero_threshold, expected.zero_threshold);
    assert_eq!(fh.positive_buckets, vec![13.0, 14.0, 13.0, 13.0]);
    assert_eq!(it.next(), ValueType::None);

    // Seek to middle, then same timestamp.
    let mut it = series.iterator();
    assert_eq!(it.seek(3), ValueType::Histogram);
    assert_eq!(it.at_histogram().0, 3);
    assert_eq!(it.seek(3), ValueType::Histogram);
    assert_eq!(it.at_histogram().0, 3);
    assert_eq!(it.next(), ValueType::Float);
    assert_eq!(it.at(), (5, 6.0));

    // Seek earlier must not rewind; seek later advances.
    let mut it = series.iterator();
    assert_eq!(it.seek(3), ValueType::Histogram);
    assert_eq!(it.seek(1), ValueType::Histogram);
    assert_eq!(it.at_histogram().0, 3);
    assert_eq!(it.next(), ValueType::Float);
    assert_eq!(it.at(), (5, 6.0));
    assert_eq!(it.seek(7), ValueType::FloatHistogram);
    assert_eq!(it.at_float_histogram().0, 7);
    assert_eq!(it.next(), ValueType::Float);
    assert_eq!(it.at(), (9, 10.0));
    assert_eq!(it.seek(11), ValueType::Histogram);
    assert_eq!(it.at_histogram().0, 11);
    assert_eq!(it.seek(13), ValueType::None);
    assert_eq!(it.seek(13), ValueType::None);
}

fn three_series() -> (
    Vec<Arc<dyn Series>>,
    Arc<MemoryConsumptionTracker>,
    mimir_storage::series::Labels,
) {
    let series1 = Arc::new(ConcreteSeries::new(
        labels(&["foo", "bar"]),
        vec![mimir_storage::series::SamplePair {
            timestamp: 1,
            value: 2.0,
        }],
        Vec::new(),
    )) as Arc<dyn Series>;
    let series2 = Arc::new(ConcreteSeries::new(
        labels(&["foo", "baz"]),
        vec![mimir_storage::series::SamplePair {
            timestamp: 3,
            value: 4.0,
        }],
        Vec::new(),
    )) as Arc<dyn Series>;
    let series3 = Arc::new(ConcreteSeries::new(
        labels(&["foo", "bay"]),
        vec![mimir_storage::series::SamplePair {
            timestamp: 5,
            value: 6.0,
        }],
        Vec::new(),
    )) as Arc<dyn Series>;

    let tracker = Arc::new(MemoryConsumptionTracker::new_with_details(
        0,
        None,
        "test query",
        None,
    ));
    let sorted_labels = labels(&["foo", "bar"]);
    (vec![series1, series2, series3], tracker, sorted_labels)
}

fn increase_for(tracker: &MemoryConsumptionTracker, series: &[Arc<dyn Series>]) {
    for s in series {
        tracker
            .increase_memory_consumption_for_labels(&mimir_proto::compat::PromLabels {
                labels: s
                    .labels()
                    .iter()
                    .map(|(name, value)| mimir_proto::compat::PromLabel {
                        name: name.to_string(),
                        value: value.to_string(),
                    })
                    .collect(),
            })
            .unwrap();
    }
}

// Upstream: pkg/storage/series/memory_tracking_series_set_test.go::TestMemoryTrackingSeriesSet
#[test]
fn test_memory_tracking_series_set() {
    let (series, tracker, sorted_labels) = three_series();
    increase_for(&tracker, &series);
    let inner = new_concrete_series_set_from_unsorted_series(series);
    let mut set = new_memory_tracking_series_set(inner, Arc::clone(&tracker));

    let initial = tracker.current_estimated_memory_consumption_bytes();
    assert!(initial > 0);

    assert!(set.next());
    let first = set.at().unwrap();
    assert_eq!(first.labels(), sorted_labels);
    let after_first = tracker.current_estimated_memory_consumption_bytes();
    assert!(after_first < initial);

    assert!(set.next());
    let second = set.at().unwrap();
    assert_eq!(second.labels(), labels(&["foo", "bay"]));
    let after_second = tracker.current_estimated_memory_consumption_bytes();
    assert!(after_second < after_first);

    assert!(set.next());
    let third = set.at().unwrap();
    assert_eq!(third.labels(), labels(&["foo", "baz"]));
    let after_third = tracker.current_estimated_memory_consumption_bytes();
    assert!(after_third < after_second);

    assert!(!set.next());
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

// Upstream: pkg/storage/series/memory_tracking_series_set_test.go::TestMemoryTrackingSeriesSet_MultipleAtCalls
#[test]
fn test_memory_tracking_series_set_multiple_at_calls() {
    let series1 = Arc::new(ConcreteSeries::new(
        labels(&["foo", "bar"]),
        vec![mimir_storage::series::SamplePair {
            timestamp: 1,
            value: 2.0,
        }],
        Vec::new(),
    )) as Arc<dyn Series>;
    let series2 = Arc::new(ConcreteSeries::new(
        labels(&["foo", "baz"]),
        vec![mimir_storage::series::SamplePair {
            timestamp: 3,
            value: 4.0,
        }],
        Vec::new(),
    )) as Arc<dyn Series>;

    let tracker = Arc::new(MemoryConsumptionTracker::new_with_details(
        0,
        None,
        "test query",
        None,
    ));
    let series = vec![Arc::clone(&series1), Arc::clone(&series2)];
    increase_for(&tracker, &series);
    let inner = new_concrete_series_set_from_unsorted_series(series);
    let mut set = new_memory_tracking_series_set(inner, Arc::clone(&tracker));

    let initial = tracker.current_estimated_memory_consumption_bytes();

    assert!(set.next());
    assert_eq!(set.at().unwrap().labels(), series1.labels());
    let after_first_at = tracker.current_estimated_memory_consumption_bytes();
    assert!(after_first_at < initial);

    assert_eq!(set.at().unwrap().labels(), series1.labels());
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes(),
        after_first_at
    );

    assert_eq!(set.at().unwrap().labels(), series1.labels());
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes(),
        after_first_at
    );

    assert!(set.next());
    assert_eq!(set.at().unwrap().labels(), series2.labels());
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
    assert!(!set.next());
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

// Upstream: pkg/storage/series/memory_tracking_series_set_test.go::TestMemoryTrackingSeriesSet_EmptySet
#[test]
fn test_memory_tracking_series_set_empty_set() {
    let tracker = Arc::new(MemoryConsumptionTracker::new_with_details(
        0,
        None,
        "test query",
        None,
    ));
    let inner = new_concrete_series_set_from_unsorted_series(Vec::new());
    let mut set = new_memory_tracking_series_set(inner, Arc::clone(&tracker));
    assert!(!set.next());
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

// Extra internal checks for upstream-visible helper behavior.
#[test]
fn labels_to_series_set_sorts_and_preserves_empty_series() {
    let mut set = labels_to_series_set(&[
        labels(&["b", "2"]),
        labels(&["a", "1"]),
        labels(&["c", "3"]),
    ]);
    let mut got = Vec::new();
    while set.next() {
        got.push(set.at().unwrap().labels());
    }
    assert_eq!(
        got,
        vec![
            labels(&["a", "1"]),
            labels(&["b", "2"]),
            labels(&["c", "3"])
        ]
    );
}

#[test]
fn new_concrete_series_constructor_matches_struct() {
    let labels = labels(&["foo", "bar"]);
    let samples = vec![mimir_storage::series::SamplePair {
        timestamp: 1,
        value: 2.0,
    }];
    let series = new_concrete_series(labels.clone(), samples.clone(), Vec::new());
    assert_eq!(series.labels(), labels);
    assert_eq!(series.samples(), samples.as_slice());
}
