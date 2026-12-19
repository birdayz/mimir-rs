#![allow(warnings)]

//! Tests for pkg/querier/labelaccess/queryable.go.

use mimir_querier::labelaccess::*;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

#[derive(Clone)]
struct MockQuerier {
    series: Vec<Labels>,
    err: Option<String>,
}

impl LabelQuerier for MockQuerier {
    fn label_values(&self, name: &str, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        if let Some(err) = &self.err {
            return Err(err.clone());
        }
        assert_unique(matchers);
        let mut values = Vec::new();
        for series in &self.series {
            let target = series.get(name);
            if !target.is_empty() && matches_all(series, matchers) {
                values.push(target.to_string());
            }
        }
        Ok(values)
    }

    fn label_names(&self, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        if let Some(err) = &self.err {
            return Err(err.clone());
        }
        assert_unique(matchers);
        let mut names = Vec::new();
        for series in &self.series {
            if !matches_all(series, matchers) {
                continue;
            }
            series.range(|name, _| {
                if !names.iter().any(|existing| existing == name) {
                    names.push(name.to_string());
                }
            });
        }
        names.sort();
        Ok(names)
    }
}

fn assert_unique(matchers: &[LabelMatcher]) {
    for (idx, matcher) in matchers.iter().enumerate() {
        assert!(
            !matchers[..idx].contains(matcher),
            "duplicate matcher {matcher}"
        );
    }
}

fn matches_all(series: &Labels, matchers: &[LabelMatcher]) -> bool {
    matchers
        .iter()
        .all(|matcher| matcher.matches(series.get(&matcher.name)))
}

fn matcher(match_type: MatchType, name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(match_type, name, value).unwrap()
}

fn policy(matchers: Vec<LabelMatcher>) -> LabelPolicy {
    LabelPolicy { selector: matchers }
}

fn policies(entries: &[(&str, Vec<LabelPolicy>)]) -> LabelPolicySet {
    let mut set = LabelPolicySet::new();
    for (tenant, policies) in entries {
        set.insert(*tenant, policies.clone());
    }
    set
}

fn upstream() -> MockQuerier {
    MockQuerier {
        series: vec![
            Labels::from_strings(&[
                "env", "dev", "class", "open", "foo", "bar", "series1", "value1",
            ]),
            Labels::from_strings(&[
                "env", "prd", "class", "secret", "foo", "bar", "series2", "value2",
            ]),
            Labels::from_strings(&[
                "env", "stg", "class", "secret", "foo", "bar", "series3", "value2",
            ]),
        ],
        err: None,
    }
}

// Upstream: pkg/querier/labelaccess/queryable_test.go::TestLabelAccessQuerier_Select
#[test]
fn test_label_access_querier_select() {
    let select_matcher = matcher(MatchType::Equal, "env", "prd");
    let lbac_matcher = matcher(MatchType::NotEqual, "class", "secret");
    let duplicate = matcher(MatchType::Equal, "env", "prd");
    let merged = merge_matchers(
        std::slice::from_ref(&select_matcher),
        &[lbac_matcher.clone(), duplicate],
    );
    assert_eq!(merged, vec![select_matcher, lbac_matcher]);

    let selector = PromSelector {
        matchers: vec![matcher(MatchType::Equal, "env", "dev")],
    };
    let mut set = LabelAccessSeriesSet::new(vec![selector], upstream().series);
    let mut seen = Vec::new();
    while set.next(|series| series.clone()) {
        seen.push(set.at().unwrap().get("env").to_string());
    }
    assert_eq!(seen, vec!["dev"]);
}

// Upstream: pkg/querier/labelaccess/queryable_test.go::TestLabelAccessChunkQuerier_Select
#[test]
fn test_label_access_chunk_querier_select() {
    let selector = PromSelector {
        matchers: vec![matcher(MatchType::Equal, "class", "secret")],
    };
    let mut set = LabelAccessSeriesSet::new(vec![selector], upstream().series);
    let mut count = 0;
    while set.next(|series| series.clone()) {
        count += 1;
    }
    assert_eq!(count, 2);
}

// Upstream: pkg/querier/labelaccess/queryable_test.go::TestPromSelector_Matches
#[test]
fn test_prom_selector_matches() {
    let selector = PromSelector {
        matchers: vec![
            matcher(MatchType::Equal, "method", "GET"),
            matcher(MatchType::Equal, "path", "/"),
        ],
    };
    assert!(!selector.matches(&Labels::from_strings(&["method", "GET", "path", "/login"])));
    assert!(selector.matches(&Labels::from_strings(&["method", "GET", "path", "/"])));
}

// Upstream: pkg/querier/labelaccess/queryable_test.go::TestLabelPoliciesToPromSelectors
#[test]
fn test_label_policies_to_prom_selectors() {
    let selectors = label_policies_to_prom_selectors(&[
        policy(vec![matcher(MatchType::Equal, "status_code", "200")]),
        policy(vec![matcher(MatchType::Equal, "method", "GET")]),
    ]);
    assert_eq!(selectors.len(), 2);
    assert_eq!(
        selectors[0].matchers[0],
        matcher(MatchType::Equal, "status_code", "200")
    );
    assert_eq!(
        selectors[1].matchers[0],
        matcher(MatchType::Equal, "method", "GET")
    );
}

// Upstream: pkg/querier/labelaccess/queryable_test.go::TestMockQuerier_LabelValues
#[test]
fn test_mock_querier_label_values() {
    let q = upstream();
    let foo = matcher(MatchType::Equal, "foo", "bar");
    let class = matcher(MatchType::Equal, "class", "open");
    assert_eq!(
        q.label_values("env", std::slice::from_ref(&foo)).unwrap(),
        vec!["dev", "prd", "stg"]
    );
    assert_eq!(q.label_values("env", &[foo, class]).unwrap(), vec!["dev"]);
}

// Upstream: pkg/querier/labelaccess/queryable_test.go::TestMockQuerier_LabelNames
#[test]
fn test_mock_querier_label_names() {
    let q = upstream();
    let foo = matcher(MatchType::Equal, "foo", "bar");
    let class = matcher(MatchType::Equal, "class", "open");
    assert_eq!(
        q.label_names(std::slice::from_ref(&foo)).unwrap(),
        vec!["class", "env", "foo", "series1", "series2", "series3"]
    );
    assert_eq!(
        q.label_names(&[foo, class]).unwrap(),
        vec!["class", "env", "foo", "series1"]
    );
}

// Upstream: pkg/querier/labelaccess/queryable_test.go::TestLabelAccessQuerier_LabelValues
#[test]
fn test_label_access_querier_label_values() {
    let tenant = "test-instance";
    let q = LabelAccessQuerier::new(upstream(), policies(&[(tenant, vec![])]), tenant);
    let mut values = q.label_values("class", &[]).unwrap();
    values.sort();
    values.dedup();
    assert_eq!(values, vec!["open", "secret"]);

    let q = LabelAccessQuerier::new(
        upstream(),
        policies(&[(
            tenant,
            vec![policy(vec![matcher(
                MatchType::NotEqual,
                "class",
                "secret",
            )])],
        )]),
        tenant,
    );
    assert_eq!(q.label_values("env", &[]).unwrap(), vec!["dev"]);
    assert_eq!(
        q.label_values("env", &[matcher(MatchType::Equal, "env", "dev")])
            .unwrap(),
        vec!["dev"]
    );
    assert!(q
        .label_values("foo", &[matcher(MatchType::Equal, "env", "prd")])
        .unwrap()
        .is_empty());

    let two_series = MockQuerier {
        series: upstream().series[..2].to_vec(),
        err: None,
    };
    let q = LabelAccessQuerier::new(
        two_series,
        policies(&[(
            tenant,
            vec![
                policy(vec![matcher(MatchType::Equal, "env", "prd")]),
                policy(vec![matcher(MatchType::NotEqual, "class", "secret")]),
            ],
        )]),
        tenant,
    );
    assert_eq!(q.label_values("env", &[]).unwrap(), vec!["dev", "prd"]);
    assert_eq!(
        q.label_values(
            "class",
            &[
                matcher(MatchType::Equal, "env", "dev"),
                matcher(MatchType::NotEqual, "class", "secret"),
            ]
        )
        .unwrap(),
        vec!["open"]
    );

    let failing = MockQuerier {
        series: vec![],
        err: Some("something bad".into()),
    };
    let q = LabelAccessQuerier::new(
        failing,
        policies(&[(
            tenant,
            vec![
                policy(vec![matcher(MatchType::NotEqual, "env", "")]),
                policy(vec![matcher(MatchType::NotEqual, "class", "secret")]),
            ],
        )]),
        tenant,
    );
    assert!(q.label_values("env", &[]).is_err());
}

// Upstream: pkg/querier/labelaccess/queryable_test.go::TestLabelAccessQuerier_LabelNames
#[test]
fn test_label_access_querier_label_names() {
    let tenant = "test-instance";
    let q = LabelAccessQuerier::new(upstream(), policies(&[(tenant, vec![])]), tenant);
    assert_eq!(
        q.label_names(&[]).unwrap(),
        vec!["class", "env", "foo", "series1", "series2", "series3"]
    );

    let q = LabelAccessQuerier::new(
        upstream(),
        policies(&[(
            tenant,
            vec![policy(vec![matcher(
                MatchType::NotEqual,
                "class",
                "secret",
            )])],
        )]),
        tenant,
    );
    assert_eq!(
        q.label_names(&[]).unwrap(),
        vec!["class", "env", "foo", "series1"]
    );

    let q = LabelAccessQuerier::new(
        upstream(),
        policies(&[(
            tenant,
            vec![
                policy(vec![matcher(MatchType::Equal, "env", "prd")]),
                policy(vec![matcher(MatchType::NotEqual, "class", "secret")]),
            ],
        )]),
        tenant,
    );
    assert_eq!(
        q.label_names(&[]).unwrap(),
        vec!["class", "env", "foo", "series1", "series2"]
    );
    assert_eq!(
        q.label_names(&[matcher(MatchType::Equal, "env", "dev")])
            .unwrap(),
        vec!["class", "env", "foo", "series1"]
    );
}

#[test]
fn test_label_access_storage_series_set_defers_skip_until_iteration() {
    use mimir_storage::series::{Annotations, Series, SeriesIterator, SeriesSet, ValueType};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct StrictStreamState {
        next_expected_idx: AtomicUsize,
    }

    struct StrictStreamSeries {
        labels: Labels,
        idx: usize,
        val: f64,
        state: Arc<StrictStreamState>,
    }

    struct OneFloatIter {
        ts: i64,
        val: f64,
        done: bool,
        err: Option<String>,
    }

    impl SeriesIterator for OneFloatIter {
        fn next(&mut self) -> ValueType {
            if self.err.is_some() || self.done {
                return ValueType::None;
            }
            self.done = true;
            ValueType::Float
        }
        fn seek(&mut self, _: i64) -> ValueType {
            self.next()
        }
        fn at(&self) -> (i64, f64) {
            (self.ts, self.val)
        }
        fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
            (0, Default::default())
        }
        fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
            (0, Default::default())
        }
        fn at_t(&self) -> i64 {
            self.ts
        }
        fn at_st(&self) -> i64 {
            0
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            self.err.clone().map(Into::into)
        }
    }

    impl Series for StrictStreamSeries {
        fn labels(&self) -> Labels {
            self.labels.clone()
        }

        fn iterator(&self) -> Box<dyn SeriesIterator> {
            let expected = self.state.next_expected_idx.fetch_add(1, Ordering::SeqCst);
            if expected != self.idx {
                return Box::new(OneFloatIter {
                    ts: 0,
                    val: 0.0,
                    done: true,
                    err: Some(format!(
                        "out-of-order stream read: expected index {expected}, got {}",
                        self.idx
                    )),
                });
            }
            Box::new(OneFloatIter {
                ts: 1000 + self.idx as i64,
                val: self.val,
                done: false,
                err: None,
            })
        }
    }

    struct StrictStreamSeriesSet {
        items: Vec<Arc<dyn Series>>,
        pos: isize,
    }

    impl SeriesSet for StrictStreamSeriesSet {
        fn next(&mut self) -> bool {
            self.pos += 1;
            (self.pos as usize) < self.items.len()
        }
        fn at(&mut self) -> Option<Arc<dyn Series>> {
            self.items.get(self.pos as usize).cloned()
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
        fn warnings(&self) -> Annotations {
            Annotations::new()
        }
    }

    let state = Arc::new(StrictStreamState {
        next_expected_idx: AtomicUsize::new(0),
    });
    let items: Vec<Arc<dyn Series>> = vec![
        Arc::new(StrictStreamSeries {
            labels: Labels::from_strings(&["env", "dev", "id", "0"]),
            idx: 0,
            val: 10.0,
            state: Arc::clone(&state),
        }),
        Arc::new(StrictStreamSeries {
            labels: Labels::from_strings(&["env", "secret", "id", "1"]),
            idx: 1,
            val: 20.0,
            state: Arc::clone(&state),
        }),
        Arc::new(StrictStreamSeries {
            labels: Labels::from_strings(&["env", "secret", "id", "2"]),
            idx: 2,
            val: 30.0,
            state: Arc::clone(&state),
        }),
        Arc::new(StrictStreamSeries {
            labels: Labels::from_strings(&["env", "dev", "id", "3"]),
            idx: 3,
            val: 40.0,
            state: Arc::clone(&state),
        }),
    ];

    let upstream = Box::new(StrictStreamSeriesSet { items, pos: -1 });
    let selectors = vec![PromSelector {
        matchers: vec![matcher(MatchType::Equal, "env", "dev")],
    }];
    let mut set = LabelAccessStorageSeriesSet::new(upstream, selectors);

    // Advance next() across all accepted & rejected series BEFORE calling iterator() on any of them.
    let mut accepted = Vec::new();
    while set.next() {
        accepted.push(set.at().unwrap());
    }
    assert_eq!(set.err(), None);
    assert_eq!(accepted.len(), 2);
    assert_eq!(
        state.next_expected_idx.load(Ordering::SeqCst),
        0,
        "next() must not eagerly iterate rejected series"
    );

    // Now iterate accepted series in order: 0 -> (skip 1, skip 2) -> 3.
    let mut values = Vec::new();
    for s in accepted {
        let mut iter = s.iterator();
        assert_eq!(iter.next(), ValueType::Float);
        values.push(iter.at().1);
        assert_eq!(iter.next(), ValueType::None);
        assert_eq!(iter.err(), None);
    }
    assert_eq!(values, vec![10.0, 40.0]);
    assert_eq!(state.next_expected_idx.load(Ordering::SeqCst), 4);
}

#[test]
fn test_label_access_storage_series_set_propagates_skipped_series_iterator_error() {
    use mimir_storage::series::{
        new_concrete_series, new_concrete_series_set_from_sorted_series, new_err_iterator,
        SamplePair, Series, SeriesIterator, SeriesSet, ValueType,
    };
    use std::sync::Arc;

    struct FailingSeries {
        labels: Labels,
        err: String,
    }

    impl Series for FailingSeries {
        fn labels(&self) -> Labels {
            self.labels.clone()
        }

        fn iterator(&self) -> Box<dyn SeriesIterator> {
            new_err_iterator(self.err.clone())
        }
    }

    let rejected: Arc<dyn Series> = Arc::new(FailingSeries {
        labels: Labels::from_strings(&["env", "secret", "id", "0"]),
        err: "chunk limit exceeded while draining skipped series".into(),
    });
    let accepted: Arc<dyn Series> = Arc::new(new_concrete_series(
        Labels::from_strings(&["env", "dev", "id", "1"]),
        vec![SamplePair::new(1000, 42.0)],
        Vec::new(),
    ));

    let upstream = new_concrete_series_set_from_sorted_series(vec![rejected, accepted]);
    let selectors = vec![PromSelector {
        matchers: vec![matcher(MatchType::Equal, "env", "dev")],
    }];
    let mut set = LabelAccessStorageSeriesSet::new(upstream, selectors);

    assert!(set.next());
    let series = set.at().unwrap();
    assert_eq!(series.labels().get("env"), "dev");
    let mut iter = series.iterator();
    assert_eq!(iter.next(), ValueType::None);
    assert_eq!(
        iter.err().map(|err| err.to_string()).as_deref(),
        Some("chunk limit exceeded while draining skipped series")
    );
    assert!(!set.next());
}
