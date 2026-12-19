//! Unit tests for the merged series set k-way merge.

use std::sync::{Arc, Mutex};

use mimir_querier::blocks_store_queryable::MergedSeriesSet;
use mimir_storage::series::{
    Annotations, ConcreteSeries, Labels, SamplePair, Series, SeriesSet, ValueType,
};

fn labels(pairs: &[(&str, &str)]) -> Labels {
    Labels::from_pairs(pairs.iter().copied())
}

fn series(labels: Labels, tag: u64) -> Arc<dyn Series> {
    Arc::new(ConcreteSeries::new(
        labels,
        vec![SamplePair::new(1, tag as f64)],
        Vec::new(),
    ))
}

struct RecordingSeries {
    labels: Labels,
    tag: u64,
    calls: Arc<Mutex<Vec<u64>>>,
}

impl Series for RecordingSeries {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }

    fn iterator(&self) -> Box<dyn mimir_storage::series::SeriesIterator> {
        self.calls.lock().unwrap().push(self.tag);
        mimir_storage::series::new_concrete_series_iterator(ConcreteSeries::new(
            self.labels.clone(),
            Vec::new(),
            Vec::new(),
        ))
    }
}

fn recording_series(labels: Labels, tag: u64, calls: &Arc<Mutex<Vec<u64>>>) -> Arc<dyn Series> {
    Arc::new(RecordingSeries {
        labels,
        tag,
        calls: Arc::clone(calls),
    })
}

struct TestSeriesSet {
    series: Vec<Arc<dyn Series>>,
    index: isize,
    err: Option<String>,
    warnings: Annotations,
}

impl SeriesSet for TestSeriesSet {
    fn next(&mut self) -> bool {
        self.index += 1;
        self.index < self.series.len() as isize
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.series.get(self.index.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.err.clone().map(Into::into)
    }

    fn warnings(&self) -> Annotations {
        self.warnings.clone()
    }
}

fn test_set(
    items: Vec<Arc<dyn Series>>,
    err: Option<&str>,
    warnings: &[&str],
) -> Box<dyn SeriesSet> {
    let mut annotations = Annotations::new();
    for warning in warnings {
        annotations.add(*warning);
    }
    Box::new(TestSeriesSet {
        series: items,
        index: -1,
        err: err.map(str::to_string),
        warnings: annotations,
    })
}

fn label_key(series: &Arc<dyn Series>) -> String {
    let mut out = String::new();
    for (name, value) in series.labels().iter() {
        out.push_str(name);
        out.push('=');
        out.push_str(value);
        out.push(',');
    }
    out
}

fn merged(sets: Vec<Box<dyn SeriesSet>>) -> MergedSeriesSet {
    MergedSeriesSet::new(sets, Annotations::new())
}

fn merged_keys(sets: Vec<Box<dyn SeriesSet>>) -> (Vec<String>, Vec<usize>) {
    let mut merged = merged(sets);
    let mut keys = Vec::new();
    let mut sample_counts = Vec::new();
    while merged.next() {
        let current = merged.at().unwrap();
        keys.push(label_key(&current));
        let mut it = current.iterator();
        let mut count = 0;
        while it.next() != ValueType::None {
            count += 1;
        }
        assert_eq!(it.err(), None);
        sample_counts.push(count);
    }
    assert_eq!(merged.err(), None);
    (keys, sample_counts)
}

#[test]
fn empty_and_single_sorted_set_fast_paths_match_sorted_merge() {
    assert!(merged_keys(Vec::new()).0.is_empty());
    let one = test_set(
        vec![
            series(labels(&[("__name__", "a")]), 1),
            series(labels(&[("__name__", "b")]), 2),
        ],
        None,
        &[],
    );
    assert_eq!(merged_keys(vec![one]).0, vec!["__name__=a,", "__name__=b,"]);
}

#[test]
fn merges_two_and_eight_sorted_sets_with_overlap_and_disjoint_labels() {
    for set_count in [2usize, 8] {
        let sets: Vec<Box<dyn SeriesSet>> = (0..set_count)
            .map(|set_idx| {
                let items = (0..100)
                    .map(|i| {
                        let shared = i % 50;
                        series(
                            labels(&[
                                ("__name__", "metric"),
                                ("set", &set_idx.to_string()),
                                ("shared", &shared.to_string()),
                            ]),
                            (set_idx * 1000 + i) as u64,
                        )
                    })
                    .collect();
                test_set(items, None, &[])
            })
            .collect();
        let (keys, _) = merged_keys(sets);
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
        // Two samples per label per set share a label set, so 100 input series
        // per set collapse to 50 merged series per set.
        assert_eq!(keys.len(), set_count * 50);
    }
}

#[test]
fn duplicate_labels_within_one_set_are_grouped_in_input_order() {
    let dup = labels(&[("__name__", "dup")]);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let set = test_set(
        vec![
            recording_series(dup.clone(), 1, &calls),
            recording_series(dup.clone(), 2, &calls),
            recording_series(dup.clone(), 3, &calls),
        ],
        None,
        &[],
    );
    let mut merged = merged(vec![set]);
    assert!(merged.next());
    assert_eq!(merged.at().unwrap().labels(), dup);
    let mut it = merged.at().unwrap().iterator();
    while it.next() != ValueType::None {}
    assert_eq!(*calls.lock().unwrap(), vec![1, 2, 3]);
    assert!(!merged.next());
}

#[test]
fn out_of_order_set_falls_back_to_stable_sorted_order() {
    let items = vec![
        series(labels(&[("__name__", "b")]), 1),
        series(labels(&[("__name__", "a")]), 2),
        series(labels(&[("__name__", "c")]), 3),
    ];
    let (keys, counts) = merged_keys(vec![test_set(items, None, &[])]);
    assert_eq!(keys, vec!["__name__=a,", "__name__=b,", "__name__=c,"]);
    assert_eq!(counts, vec![1, 1, 1]);
}

#[test]
fn error_and_warning_propagation_match_previous_behavior() {
    let first = test_set(
        vec![series(labels(&[("__name__", "a")]), 1)],
        Some("boom"),
        &["w1"],
    );
    let second = test_set(
        vec![series(labels(&[("__name__", "b")]), 2)],
        Some("ignored"),
        &["w2", "w1"],
    );
    let mut merged = MergedSeriesSet::new(vec![first, second], Annotations::from("seed"));
    assert_eq!(merged.err().map(|e| e.to_string()).as_deref(), Some("boom"));
    assert_eq!(
        merged.warnings().as_strings(),
        vec!["seed".to_string(), "w1".to_string(), "w2".to_string()]
    );
    assert!(merged.next());
    assert!(merged.next());
    assert!(!merged.next());
}

#[test]
fn ties_across_sets_preserve_input_set_order_like_stable_label_sort() {
    let same = labels(&[("__name__", "same")]);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let sets: Vec<Box<dyn SeriesSet>> = (0..3u64)
        .map(|tag| {
            test_set(
                vec![recording_series(same.clone(), tag + 1, &calls)],
                None,
                &[],
            )
        })
        .collect();
    let mut merged = merged(sets);
    assert!(merged.next());
    let mut it = merged.at().unwrap().iterator();
    while it.next() != ValueType::None {}
    assert_eq!(*calls.lock().unwrap(), vec![1, 2, 3]);
    assert!(!merged.next());
}

#[test]
fn out_of_order_ties_keep_flattened_stable_order() {
    let same = labels(&[("__name__", "same")]);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let unsorted = test_set(
        vec![
            recording_series(labels(&[("__name__", "z")]), 99, &calls),
            recording_series(same.clone(), 20, &calls),
            recording_series(same.clone(), 21, &calls),
        ],
        None,
        &[],
    );
    let other = test_set(vec![recording_series(same.clone(), 10, &calls)], None, &[]);
    let mut merged = merged(vec![unsorted, other]);
    assert!(merged.next());
    assert_eq!(merged.at().unwrap().labels(), same);
    let mut it = merged.at().unwrap().iterator();
    while it.next() != ValueType::None {}
    assert_eq!(*calls.lock().unwrap(), vec![20, 21, 10]);
    assert!(merged.next());
    assert_eq!(label_key(&merged.at().unwrap()), "__name__=z,");
    assert!(!merged.next());
}

#[test]
fn mixed_sorted_and_unsorted_sets_fall_back_without_losing_series() {
    let sorted = test_set(
        vec![
            series(labels(&[("__name__", "a")]), 1),
            series(labels(&[("__name__", "c")]), 2),
        ],
        None,
        &[],
    );
    let unsorted = test_set(
        vec![
            series(labels(&[("__name__", "d")]), 3),
            series(labels(&[("__name__", "b")]), 4),
        ],
        None,
        &[],
    );
    let (keys, _) = merged_keys(vec![sorted, unsorted]);
    assert_eq!(
        keys,
        vec!["__name__=a,", "__name__=b,", "__name__=c,", "__name__=d,",]
    );
}
