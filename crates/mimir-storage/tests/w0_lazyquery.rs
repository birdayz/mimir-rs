//! Upstream tests for pkg/storage/lazyquery.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use mimir_proto::cortexpb::MetricMetadata;
use mimir_storage::lazyquery::{
    copy_params, Annotations, Context, LabelHints, LabelMatcher, LazyQuerier, LazySeriesSet,
    MetricMetadataFetcher, Querier, SearchParams, SearchQuerier, SearchResult, SearchResultSet,
    SelectHints, VecSearchResultSet,
};
use mimir_storage::series::{labels_to_series_set, Labels, SeriesSet};
use mimir_tsdb::matcher::{LabelMatcher as TsdbLabelMatcher, MatchType};

fn empty_set() -> Box<dyn SeriesSet> {
    labels_to_series_set(&[])
}

fn result_set(results: Vec<SearchResult>) -> Box<dyn SearchResultSet> {
    Box::new(VecSearchResultSet::from_slice(results, Annotations::new()))
}

#[derive(Default)]
struct PassThroughSearchQuerier {
    search_names_results: Vec<SearchResult>,
    search_values_results: Vec<SearchResult>,
    search_values_name: Mutex<String>,
    search_names_calls: AtomicUsize,
    search_values_calls: AtomicUsize,
    selected: AtomicUsize,
}

impl Querier for PassThroughSearchQuerier {
    fn select(
        &self,
        _ctx: &Context,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.selected.fetch_add(1, Ordering::SeqCst);
        empty_set()
    }

    fn label_values(
        &self,
        _ctx: &Context,
        _name: &str,
        _hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        Ok((Vec::new(), Annotations::new()))
    }

    fn label_names(
        &self,
        _ctx: &Context,
        _hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        Ok((Vec::new(), Annotations::new()))
    }

    fn close(&self) -> Result<(), String> {
        Ok(())
    }
}

impl SearchQuerier for PassThroughSearchQuerier {
    fn search_label_names(
        &self,
        _ctx: &Context,
        _params: Option<&SearchParams>,
        _hints: Option<&mimir_storage::lazyquery::SearchHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.search_names_calls.fetch_add(1, Ordering::SeqCst);
        result_set(self.search_names_results.clone())
    }

    fn search_label_values(
        &self,
        _ctx: &Context,
        name: &str,
        _params: Option<&SearchParams>,
        _hints: Option<&mimir_storage::lazyquery::SearchHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.search_values_calls.fetch_add(1, Ordering::SeqCst);
        *self.search_values_name.lock().unwrap() = name.to_string();
        result_set(self.search_values_results.clone())
    }
}

impl MetricMetadataFetcher for PassThroughSearchQuerier {
    fn fetch_metric_metadata(
        &self,
        _ctx: &Context,
        _names: &[String],
        _matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<BTreeMap<String, MetricMetadata>, String> {
        Ok(BTreeMap::new())
    }
}

#[derive(Default)]
struct NonSearcherQuerier {
    selected: AtomicUsize,
    hints_seen: Mutex<Option<SelectHints>>,
}

impl Querier for NonSearcherQuerier {
    fn select(
        &self,
        _ctx: &Context,
        _sort_series: bool,
        hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.selected.fetch_add(1, Ordering::SeqCst);
        *self.hints_seen.lock().unwrap() = hints.cloned();
        empty_set()
    }

    fn label_values(
        &self,
        _ctx: &Context,
        _name: &str,
        _hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        Ok((Vec::new(), Annotations::new()))
    }

    fn label_names(
        &self,
        _ctx: &Context,
        _hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        Ok((Vec::new(), Annotations::new()))
    }

    fn close(&self) -> Result<(), String> {
        Ok(())
    }
}

fn lazy_plain(inner: NonSearcherQuerier) -> LazyQuerier {
    LazyQuerier::from_plain_querier(inner)
}

fn lazy_search(inner: PassThroughSearchQuerier) -> LazyQuerier {
    LazyQuerier::from_search_querier(inner)
}

// Upstream: pkg/storage/lazyquery/lazyquery_test.go::TestCopyParamsDeepCopy
#[test]
fn test_copy_params_deep_copy() {
    let original = SelectHints {
        start: 1000,
        end: 2000,
        step: 10,
        range: 3600,
        func: "rate".to_string(),
        grouping: vec!["label1".to_string(), "label2".to_string()],
        projection_labels: vec!["instance".to_string()],
        ..SelectHints::default()
    };

    let copied = copy_params(Some(&original)).unwrap();
    assert_eq!(copied, original);

    // Reference-bearing fields must not share backing storage.
    let mut copied = copied;
    copied.grouping[0].push_str("-changed");
    copied.projection_labels[0].push_str("-changed");
    assert_eq!(original.grouping, vec!["label1", "label2"]);
    assert_eq!(original.projection_labels, vec!["instance"]);
    assert_eq!(copy_params(None), None);
}

// Upstream: pkg/storage/lazyquery/lazyquery_test.go::TestLazyQuerier_SearchLabelNames_PassesThrough
#[test]
fn test_lazy_querier_search_label_names_passes_through() {
    let inner = PassThroughSearchQuerier {
        search_names_results: vec![SearchResult {
            value: "foo".to_string(),
            score: 1.0,
            metadata: None,
        }],
        ..PassThroughSearchQuerier::default()
    };
    let lq = lazy_search(inner);
    let mut rs = lq.search_label_names(&Context::background(), None, None, &[]);
    let mut got = Vec::new();
    while rs.next() {
        got.push(rs.at().value);
    }
    assert!(rs.err().is_none());
    assert_eq!(got, vec!["foo"]);
    rs.close().unwrap();
}

// Upstream: pkg/storage/lazyquery/lazyquery_test.go::TestLazyQuerier_SearchLabelValues_PassesThroughLabelName
#[test]
fn test_lazy_querier_search_label_values_passes_through_label_name() {
    let inner = PassThroughSearchQuerier {
        search_values_results: vec![SearchResult {
            value: "prod".to_string(),
            score: 1.0,
            metadata: None,
        }],
        ..PassThroughSearchQuerier::default()
    };
    let lq = lazy_search(inner);
    let mut rs = lq.search_label_values(&Context::background(), "env", None, None, &[]);
    let mut got = Vec::new();
    while rs.next() {
        got.push(rs.at().value);
    }
    assert!(rs.err().is_none());
    assert_eq!(got, vec!["prod"]);
    rs.close().unwrap();
}

// Upstream: pkg/storage/lazyquery/lazyquery_test.go::TestLazyQuerier_SearchLabelNames_WrappedWithoutSearchReturnsErr
#[test]
fn test_lazy_querier_search_label_names_wrapped_without_search_returns_err() {
    let lq = lazy_plain(NonSearcherQuerier::default());
    let mut rs = lq.search_label_names(&Context::background(), None, None, &[]);
    assert!(!rs.next());
    assert!(rs.err().is_some());
    rs.close().unwrap();
}

// Upstream: pkg/storage/lazyquery/lazyquery_test.go::TestLazyQuerier_SearchLabelValues_WrappedWithoutSearchReturnsErr
#[test]
fn test_lazy_querier_search_label_values_wrapped_without_search_returns_err() {
    let lq = lazy_plain(NonSearcherQuerier::default());
    let mut rs = lq.search_label_values(&Context::background(), "env", None, None, &[]);
    assert!(!rs.next());
    assert!(rs.err().is_some());
    rs.close().unwrap();
}

// Upstream: pkg/storage/lazyquery/lazyquery_test.go::TestLazyQuerier_SearchLabelNames_CloseBeforeNextIsSafe
#[test]
fn test_lazy_querier_search_label_names_close_before_next_is_safe() {
    let inner = PassThroughSearchQuerier {
        search_names_results: vec![SearchResult {
            value: "foo".to_string(),
            score: 1.0,
            metadata: None,
        }],
        ..PassThroughSearchQuerier::default()
    };
    let lq = lazy_search(inner);
    let mut rs = lq.search_label_names(&Context::background(), None, None, &[]);
    assert!(rs.close().is_ok());
}

#[test]
fn lazy_select_runs_in_background_and_copies_hints() {
    let inner = Arc::new(NonSearcherQuerier::default());
    let lq = LazyQuerier::from_plain_querier(SharedPlain(Arc::clone(&inner)));
    let hints = SelectHints {
        start: 1,
        end: 2,
        grouping: vec!["a".to_string()],
        ..SelectHints::default()
    };
    let mut lazy = lq.select(&Context::background(), true, Some(&hints), &[]);
    assert!(!lazy.next());
    assert!(lazy.err().is_none());
    assert!(lazy.warnings().is_empty());
    let seen = inner.hints_seen.lock().unwrap().clone().unwrap();
    assert_eq!(seen, hints);
    assert_eq!(inner.selected.load(Ordering::SeqCst), 1);
}

struct SharedPlain(Arc<NonSearcherQuerier>);

impl Querier for SharedPlain {
    fn select(
        &self,
        ctx: &Context,
        sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.0.select(ctx, sort_series, hints, matchers)
    }

    fn label_values(
        &self,
        ctx: &Context,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        self.0.label_values(ctx, name, hints, matchers)
    }

    fn label_names(
        &self,
        ctx: &Context,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        self.0.label_names(ctx, hints, matchers)
    }

    fn close(&self) -> Result<(), String> {
        self.0.close()
    }
}

#[test]
fn lazy_series_set_implements_series_set_trait() {
    let inner = Arc::new(NonSearcherQuerier::default());
    let lq = LazyQuerier::from_plain_querier(SharedPlain(inner));
    let mut set: Box<dyn SeriesSet> = lq.select(
        &Context::background(),
        false,
        None,
        &[TsdbLabelMatcher::new(MatchType::Equal, "__name__", "up").unwrap()],
    );
    assert!(!set.next());
    assert!(set.at().is_none());
    assert!(set.err().is_none());
    assert!(set.warnings().is_empty());
}

#[test]
fn lazy_queryable_wraps_querier() {
    struct Q;
    impl mimir_storage::lazyquery::Queryable for Q {
        fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
            Ok(Box::new(NonSearcherQuerier::default()))
        }
    }
    let lazy = LazyQuerier::from_plain_querier(NonSearcherQuerier::default());
    let _ = lazy;
    let queryable = mimir_storage::lazyquery::new_lazy_queryable(Arc::new(Q));
    let querier = queryable.querier(0, 1).unwrap();
    let _ = querier
        .label_names(&Context::background(), None, &[])
        .unwrap();
}

#[test]
fn lazy_series_set_is_send() {
    fn assert_send<T: Send>() {}
    assert_send::<LazySeriesSet>();
    assert_send::<Labels>();
}
