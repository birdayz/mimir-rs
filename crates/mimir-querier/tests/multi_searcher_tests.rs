//! Tests for pkg/querier/multi_searcher.go.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use mimir_proto::cortexpb::metric_metadata::MetricType;
use mimir_proto::cortexpb::MetricMetadata;
use mimir_querier::multi_searcher::*;
use mimir_storage::lazyquery::{
    new_search_result_set_from_slice, Annotations, Context, LabelHints, Querier, SearchHints,
    SearchOrdering, SearchParams, SearchQuerier, SearchResult, SearchResultSet, SelectHints,
    VecSearchResultSet,
};
use mimir_storage::series::{ConcreteSeriesSet, SeriesSet};
use mimir_tsdb::matcher::LabelMatcher;

fn result(value: &str, score: f64) -> SearchResult {
    SearchResult {
        value: value.into(),
        score,
        metadata: None,
    }
}

fn md(help: &str) -> MetricMetadata {
    MetricMetadata {
        r#type: MetricType::Counter as i32,
        metric_family_name: String::new(),
        help: help.into(),
        unit: "s".into(),
    }
}

fn inner(warn: &str, values: &[&str]) -> Box<dyn SearchResultSet> {
    let mut warns = Annotations::new();
    if !warn.is_empty() {
        warns.add(warn);
    }
    new_search_result_set_from_slice(values.iter().map(|v| result(v, 1.0)).collect(), warns)
}

type Calls = Arc<Mutex<Vec<Vec<String>>>>;

fn recording_fetch(
    calls: &Calls,
    answer: impl Fn(&[String]) -> Result<BTreeMap<String, MetricMetadata>, String>
        + Send
        + Sync
        + 'static,
) -> MetadataFetch<'static> {
    let calls = Arc::clone(calls);
    Box::new(move |names| {
        calls.lock().unwrap().push(names.to_vec());
        answer(names)
    })
}

fn all_help(names: &[String]) -> Result<BTreeMap<String, MetricMetadata>, String> {
    Ok(names
        .iter()
        .map(|n| (n.clone(), md(&format!("help {n}"))))
        .collect())
}

fn drain(rs: &dyn SearchResultSet) -> Vec<SearchResult> {
    let mut got = Vec::new();
    while rs.next() {
        let a = rs.at();
        assert_eq!(a, rs.at(), "At() must be idempotent between Next() calls");
        got.push(a);
    }
    got
}

// Upstream: pkg/querier/multi_searcher_test.go::TestMetadataEnrichingSearchResultSet_Next
#[test]
fn test_metadata_enriching_empty_inner_never_fetches() {
    let calls = Calls::default();
    let rs = MetadataEnrichingSearchResultSet::new(
        inner("", &[]),
        recording_fetch(&calls, all_help),
        10,
        0,
    );
    assert_eq!(
        rs.at(),
        SearchResult::default(),
        "At() before Next() must be the zero value"
    );
    assert!(!rs.next());
    assert!(
        calls.lock().unwrap().is_empty(),
        "an empty inner must not trigger a metadata fetch"
    );
}

#[test]
fn test_metadata_enriching_attaches_metadata_by_value() {
    let calls = Calls::default();
    let fetch = recording_fetch(&calls, |_| {
        Ok(BTreeMap::from([("a".to_string(), md("help a"))]))
    });
    let rs = MetadataEnrichingSearchResultSet::new(inner("", &["a", "b"]), fetch, 10, 0);
    let got = drain(&rs);
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].value, "a");
    assert_eq!(got[0].metadata.as_ref().unwrap().help, "help a");
    assert_eq!(got[1].value, "b");
    assert!(
        got[1].metadata.is_none(),
        "values missing from the fetch result stay un-enriched"
    );
}

#[test]
fn test_metadata_enriching_fetches_once_per_batch() {
    let calls = Calls::default();
    let rs = MetadataEnrichingSearchResultSet::new(
        inner("", &["a", "b", "c", "d", "e"]),
        recording_fetch(&calls, all_help),
        2,
        0,
    );
    let got = drain(&rs);
    let values: Vec<&str> = got.iter().map(|r| r.value.as_str()).collect();
    assert_eq!(values, vec!["a", "b", "c", "d", "e"]);
    for r in &got {
        assert_eq!(
            r.metadata.as_ref().unwrap().help,
            format!("help {}", r.value)
        );
    }
    assert_eq!(
        *calls.lock().unwrap(),
        vec![vec!["a", "b"], vec!["c", "d"], vec!["e"]]
    );
}

#[test]
fn test_metadata_enriching_fetches_each_value_and_family_once() {
    for (vals, want) in [
        (vec!["x_bucket", "x"], vec!["x_bucket", "x"]),
        (vec!["x", "x_bucket"], vec!["x", "x_bucket"]),
        (
            vec!["x_bucket", "x_sum", "x"],
            vec!["x_bucket", "x", "x_sum"],
        ),
    ] {
        let calls = Calls::default();
        let rs = MetadataEnrichingSearchResultSet::new(
            inner("", &vals),
            recording_fetch(&calls, |_| Ok(BTreeMap::new())),
            10,
            0,
        );
        drain(&rs);
        assert_eq!(*calls.lock().unwrap(), vec![want]);
    }
}

#[test]
fn test_metadata_enriching_each_result_gets_its_own_metadata() {
    let calls = Calls::default();
    let fetch = recording_fetch(&calls, |_| {
        Ok(["b", "c", "d"]
            .iter()
            .map(|v| (v.to_string(), md(&format!("help {v}"))))
            .collect())
    });
    let rs = MetadataEnrichingSearchResultSet::new(inner("", &["a", "b", "c", "d"]), fetch, 10, 0);
    let got = drain(&rs);
    assert!(got[0].metadata.is_none());
    for (i, v) in ["b", "c", "d"].iter().enumerate() {
        assert_eq!(
            got[i + 1].metadata.as_ref().unwrap().help,
            format!("help {v}")
        );
    }
}

#[test]
fn test_metadata_enriching_results_past_the_limit_are_not_enriched() {
    for batch_size in [2, 10] {
        let calls = Calls::default();
        let rs = MetadataEnrichingSearchResultSet::new(
            inner("", &["a", "b", "c"]),
            recording_fetch(&calls, all_help),
            batch_size,
            2,
        );
        let got = drain(&rs);
        assert_eq!(got.len(), 3, "results past the limit must still be emitted");
        assert!(got[0].metadata.is_some());
        assert!(got[1].metadata.is_some());
        assert_eq!(got[2].value, "c");
        assert!(got[2].metadata.is_none());
        assert_eq!(*calls.lock().unwrap(), vec![vec!["a", "b"]]);
    }
}

#[test]
fn test_metadata_enriching_fetch_error_is_best_effort() {
    let calls = Calls::default();
    let fetch = recording_fetch(&calls, |_| Err("ingesters unavailable".to_string()));
    let rs = MetadataEnrichingSearchResultSet::new(inner("", &["a", "b"]), fetch, 10, 0);
    let got = drain(&rs);
    assert_eq!(got.len(), 2);
    assert!(got.iter().all(|r| r.metadata.is_none()));
    assert!(
        rs.warnings().is_empty(),
        "a fetch error is best-effort and not surfaced as a warning"
    );
    assert!(rs.err().is_none());
}

#[test]
fn test_metadata_enriching_per_batch_fetch_error_only_de_enriches_that_batch() {
    let calls = Calls::default();
    let fetch = recording_fetch(&calls, |names| {
        if names[0] == "a" {
            return Err("boom".to_string());
        }
        all_help(names)
    });
    let rs = MetadataEnrichingSearchResultSet::new(inner("", &["a", "b", "c", "d"]), fetch, 2, 0);
    let got = drain(&rs);
    assert!(got[0].metadata.is_none(), "first batch failed the fetch");
    assert!(got[1].metadata.is_none());
    assert!(
        got[2].metadata.is_some(),
        "second batch fetched successfully"
    );
    assert!(got[3].metadata.is_some());
}

#[test]
fn test_metadata_enriching_propagates_inner_warnings_and_error() {
    let calls = Calls::default();
    let rs = MetadataEnrichingSearchResultSet::new(
        inner("inner warn", &["a"]),
        recording_fetch(&calls, |_| Ok(BTreeMap::new())),
        10,
        0,
    );
    drain(&rs);
    assert_eq!(rs.warnings().as_strings(), vec!["inner warn"]);

    let failing: Box<dyn SearchResultSet> = Box::new(VecSearchResultSet::new(
        vec![result("a", 1.0)],
        Annotations::new(),
        Some(mimir_storage::series::StorageError::msg("source failed")),
    ));
    let rs =
        MetadataEnrichingSearchResultSet::new(failing, recording_fetch(&calls, all_help), 10, 0);
    let got = drain(&rs);
    assert_eq!(got.len(), 1);
    assert!(
        got[0].metadata.is_some(),
        "partial results before the error are still enriched"
    );
    assert_eq!(
        rs.err().map(|e| e.to_string()).as_deref(),
        Some("source failed")
    );
    assert!(rs.close().is_ok());
}

#[test]
fn test_metadata_for_metric_family_suffixes() {
    let typed = |t: MetricType| MetricMetadata {
        r#type: t as i32,
        ..md("")
    };
    let metadata = BTreeMap::from([("x".to_string(), typed(MetricType::Histogram))]);
    assert!(metadata_for_metric(&metadata, "x_bucket").is_some());
    assert!(metadata_for_metric(&metadata, "x_count").is_some());
    assert!(metadata_for_metric(&metadata, "x_total").is_none());
    let metadata = BTreeMap::from([("x_total".to_string(), typed(MetricType::Counter))]);
    assert!(metadata_for_metric(&metadata, "x_total").is_some());
    assert!(metadata_for_metric(&metadata, "x_total_total").is_none());
}

#[test]
fn test_clamp_search_hints_limit() {
    let flag = mimir_querier::querier::MAX_LABEL_NAMES_LIMIT_FLAG;
    let hints = SearchHints {
        order_by: SearchOrdering::ValueDesc,
        limit: 10_000,
        ..SearchHints::default()
    };
    let (clamped, warn) = clamp_search_hints_limit(Some(&hints), 100, flag);
    assert_eq!(clamped.limit, 100);
    assert_eq!(clamped.order_by, SearchOrdering::ValueDesc);
    assert_eq!(
        warn.as_strings(),
        vec!["results may be truncated due to querier.max-label-names-limit (requested limit: 10000, enforced: 100)"]
    );
    let (clamped, warn) = clamp_search_hints_limit(
        Some(&SearchHints {
            limit: 50,
            ..hints.clone()
        }),
        100,
        flag,
    );
    assert_eq!(clamped.limit, 50);
    assert!(warn.is_empty());
    let (clamped, warn) = clamp_search_hints_limit(None, 0, flag);
    assert_eq!(
        clamped,
        SearchHints::default(),
        "a nil hints becomes zero hints"
    );
    assert!(warn.is_empty());
}

struct Plain;

impl Querier for Plain {
    fn select(
        &self,
        _: &Context,
        _: bool,
        _: Option<&SelectHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
    }
    fn label_values(
        &self,
        _: &Context,
        _: &str,
        _: Option<&LabelHints>,
        _: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }
    fn label_names(
        &self,
        _: &Context,
        _: Option<&LabelHints>,
        _: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }
    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

struct Searching(Plain);

impl Querier for Searching {
    fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
        Some(self)
    }
    fn select(
        &self,
        c: &Context,
        s: bool,
        h: Option<&SelectHints>,
        m: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.0.select(c, s, h, m)
    }
    fn label_values(
        &self,
        c: &Context,
        n: &str,
        h: Option<&LabelHints>,
        m: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.0.label_values(c, n, h, m)
    }
    fn label_names(
        &self,
        c: &Context,
        h: Option<&LabelHints>,
        m: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.0.label_names(c, h, m)
    }
    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

impl SearchQuerier for Searching {
    fn search_label_names(
        &self,
        _: &Context,
        _: Option<&SearchParams>,
        _: Option<&SearchHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        new_search_result_set_from_slice(vec![result("a", 1.0)], Annotations::new())
    }
    fn search_label_values(
        &self,
        _: &Context,
        _: &str,
        _: Option<&SearchParams>,
        _: Option<&SearchHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        new_search_result_set_from_slice(Vec::new(), Annotations::new())
    }
}

#[test]
fn test_fan_out_search_wraps_non_searchers_and_appends_the_clamp_warning() {
    let queriers: Vec<Box<dyn Querier>> = vec![Box::new(Searching(Plain)), Box::new(Plain)];
    let mut warn = Annotations::new();
    warn.add("clamped");
    let sets = fan_out_search(&queriers, warn, |s| {
        s.search_label_names(&Context::default(), None, None, &[])
    });
    assert_eq!(sets.len(), 3);
    assert!(sets[0].next());
    assert_eq!(sets[0].at().value, "a");
    assert!(!sets[1].next());
    assert_eq!(
        sets[1].err().map(|e| e.to_string()).as_deref(),
        Some("querier does not implement search")
    );
    assert!(!sets[2].next());
    assert_eq!(sets[2].warnings().as_strings(), vec!["clamped"]);

    let sets = fan_out_search(&queriers, Annotations::new(), |s| {
        s.search_label_names(&Context::default(), None, None, &[])
    });
    assert_eq!(sets.len(), 2, "no clamp warning, no extra set");
    assert!(find_metadata_fetcher(&queriers).is_none());
}
