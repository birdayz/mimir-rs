//! Tests for storage.MergeSearchResultSets (prometheus/storage/generic.go).

use mimir_storage::lazyquery::{
    merge_search_result_sets, new_empty_search_result_set, new_err_search_result_set,
    new_search_result_set_from_slice, Annotations, SearchHints, SearchOrdering, SearchResult,
    SearchResultSet, VecSearchResultSet,
};

fn r(value: &str, score: f64) -> SearchResult {
    SearchResult {
        value: value.into(),
        score,
        metadata: None,
    }
}

fn set(values: &[(&str, f64)]) -> Box<dyn SearchResultSet> {
    new_search_result_set_from_slice(
        values.iter().map(|(v, s)| r(v, *s)).collect(),
        Annotations::new(),
    )
}

fn hints(order_by: SearchOrdering, limit: usize) -> SearchHints {
    SearchHints {
        order_by,
        limit,
        ..SearchHints::default()
    }
}

fn drain(rs: &dyn SearchResultSet) -> Vec<(String, f64)> {
    let mut out = Vec::new();
    while rs.next() {
        let at = rs.at();
        out.push((at.value, at.score));
    }
    out
}

#[test]
fn merge_of_no_sets_is_empty() {
    let rs = merge_search_result_sets(Vec::new(), None);
    assert!(!rs.next());
    assert!(rs.err().is_none());
}

#[test]
fn merge_dedups_by_value_keeping_the_highest_score_under_value_order() {
    let rs = merge_search_result_sets(
        vec![
            set(&[("bar", 1.0), ("foo", 0.7)]),
            set(&[("baz", 1.0), ("foo", 0.9)]),
        ],
        Some(&hints(SearchOrdering::ValueAsc, 0)),
    );
    assert_eq!(
        drain(rs.as_ref()),
        vec![
            ("bar".into(), 1.0),
            ("baz".into(), 1.0),
            ("foo".into(), 0.9)
        ]
    );
}

#[test]
fn merge_respects_value_desc_and_score_desc_orderings() {
    let rs = merge_search_result_sets(
        vec![
            set(&[("c", 1.0), ("a", 1.0)]),
            set(&[("d", 1.0), ("b", 1.0)]),
        ],
        Some(&hints(SearchOrdering::ValueDesc, 0)),
    );
    let values: Vec<String> = drain(rs.as_ref()).into_iter().map(|(v, _)| v).collect();
    assert_eq!(values, vec!["d", "c", "b", "a"]);

    let rs = merge_search_result_sets(
        vec![
            set(&[("alpha", 0.95), ("delta", 0.5)]),
            set(&[("beta", 0.9), ("gamma", 0.6)]),
        ],
        Some(&hints(SearchOrdering::ScoreDesc, 0)),
    );
    let values: Vec<String> = drain(rs.as_ref()).into_iter().map(|(v, _)| v).collect();
    assert_eq!(values, vec!["alpha", "beta", "gamma", "delta"]);
}

#[test]
fn merge_stops_after_the_limit_also_for_a_single_set() {
    let rs = merge_search_result_sets(
        vec![
            set(&[("a", 1.0), ("c", 1.0)]),
            set(&[("b", 1.0), ("d", 1.0)]),
            set(&[("e", 1.0)]),
        ],
        Some(&hints(SearchOrdering::ValueAsc, 3)),
    );
    let values: Vec<String> = drain(rs.as_ref()).into_iter().map(|(v, _)| v).collect();
    assert_eq!(values, vec!["a", "b", "c"]);

    let rs = merge_search_result_sets(
        vec![set(&[("a", 1.0), ("b", 1.0), ("c", 1.0)])],
        Some(&hints(SearchOrdering::ValueAsc, 2)),
    );
    assert_eq!(drain(rs.as_ref()).len(), 2);
}

#[test]
fn merge_drains_the_surviving_side_and_joins_errors() {
    let rs = merge_search_result_sets(
        vec![new_err_search_result_set("boom a"), set(&[("b", 1.0)])],
        Some(&hints(SearchOrdering::ValueAsc, 0)),
    );
    assert_eq!(drain(rs.as_ref()), vec![("b".into(), 1.0)]);
    assert_eq!(rs.err().map(|e| e.to_string()).as_deref(), Some("boom a"));

    let rs = merge_search_result_sets(
        vec![
            new_err_search_result_set("boom a"),
            new_err_search_result_set("boom b"),
        ],
        None,
    );
    assert!(!rs.next());
    assert_eq!(
        rs.err().map(|e| e.to_string()).as_deref(),
        Some("boom a\nboom b")
    );
}

#[test]
fn merge_unions_warnings_of_every_set() {
    let mut warn = Annotations::new();
    warn.add("clamped");
    let rs = merge_search_result_sets(
        vec![
            set(&[("a", 1.0)]),
            Box::new(VecSearchResultSet::new(Vec::new(), warn, None)),
            new_empty_search_result_set(),
        ],
        None,
    );
    assert_eq!(drain(rs.as_ref()).len(), 1);
    assert_eq!(rs.warnings().as_strings(), vec!["clamped"]);
}
