//! Search tests of pkg/querier/tenantfederation/merge_queryable_test.go.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use mimir_proto::cortexpb::metric_metadata::MetricType;
use mimir_proto::cortexpb::MetricMetadata;
use mimir_querier::tenantfederation::merge_queryable::FederatedMergeQueryable;
use mimir_querier::tenantfederation::DEFAULT_TENANT_LABEL;
use mimir_storage::lazyquery::{
    new_search_result_set_from_slice, Annotations, Context, LabelHints, MetricMetadataFetcher,
    Querier, Queryable, SearchFuzzAlg, SearchHints, SearchOrdering, SearchParams, SearchQuerier,
    SearchResult, SearchResultSet, SelectHints,
};
use mimir_storage::series::{ConcreteSeriesSet, SeriesSet};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

#[derive(Default)]
struct Source {
    results_by_tenant: BTreeMap<String, Vec<SearchResult>>,
    metadata_by_tenant: BTreeMap<String, BTreeMap<String, MetricMetadata>>,
    value_names_by_tenant: Mutex<BTreeMap<String, Vec<String>>>,
}

impl Source {
    fn observed_value_names(&self, tenant: &str) -> Vec<String> {
        self.value_names_by_tenant
            .lock()
            .unwrap()
            .get(tenant)
            .cloned()
            .unwrap_or_default()
    }
}

struct SearchableQueryable(Arc<Source>);

impl Queryable for SearchableQueryable {
    fn querier(
        &self,
        _: i64,
        _: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(SearchableQuerier(Arc::clone(&self.0))))
    }
}

struct SearchableQuerier(Arc<Source>);

fn tenant(ctx: &Context) -> String {
    ctx.tenant_id.clone().unwrap_or_default()
}

impl Querier for SearchableQuerier {
    fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
        Some(self)
    }
    fn as_metadata_fetcher(&self) -> Option<&dyn MetricMetadataFetcher> {
        Some(self)
    }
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

impl SearchQuerier for SearchableQuerier {
    fn search_label_names(
        &self,
        ctx: &Context,
        _: Option<&SearchParams>,
        _: Option<&SearchHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        let results = self
            .0
            .results_by_tenant
            .get(&tenant(ctx))
            .cloned()
            .unwrap_or_default();
        new_search_result_set_from_slice(results, Annotations::new())
    }
    fn search_label_values(
        &self,
        ctx: &Context,
        name: &str,
        _: Option<&SearchParams>,
        _: Option<&SearchHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.0
            .value_names_by_tenant
            .lock()
            .unwrap()
            .entry(tenant(ctx))
            .or_default()
            .push(name.to_string());
        let results = self
            .0
            .results_by_tenant
            .get(&tenant(ctx))
            .cloned()
            .unwrap_or_default();
        new_search_result_set_from_slice(results, Annotations::new())
    }
}

impl MetricMetadataFetcher for SearchableQuerier {
    fn fetch_metric_metadata(
        &self,
        ctx: &Context,
        names: &[String],
        _: &[Vec<LabelMatcher>],
    ) -> Result<BTreeMap<String, MetricMetadata>, String> {
        let tenant_md = self
            .0
            .metadata_by_tenant
            .get(&tenant(ctx))
            .cloned()
            .unwrap_or_default();
        Ok(names
            .iter()
            .filter_map(|n| tenant_md.get(n).map(|m| (n.clone(), m.clone())))
            .collect())
    }
}

fn r(value: &str) -> SearchResult {
    SearchResult {
        value: value.into(),
        score: 1.0,
        metadata: None,
    }
}

fn source(results: &[(&str, &[&str])]) -> Arc<Source> {
    Arc::new(Source {
        results_by_tenant: results
            .iter()
            .map(|(t, values)| (t.to_string(), values.iter().map(|v| r(v)).collect()))
            .collect(),
        ..Source::default()
    })
}

fn federated(src: &Arc<Source>) -> Box<dyn Querier> {
    FederatedMergeQueryable::new(
        Arc::new(SearchableQueryable(Arc::clone(src))),
        DEFAULT_TENANT_LABEL,
        0,
    )
    .querier(0, 1000)
    .unwrap()
}

fn ctx(org: &str) -> Context {
    Context {
        tenant_id: Some(org.into()),
        ..Context::default()
    }
}

fn hints(order_by: SearchOrdering, limit: usize) -> SearchHints {
    SearchHints {
        order_by,
        limit,
        ..SearchHints::default()
    }
}

fn drain(rs: Box<dyn SearchResultSet>) -> Vec<String> {
    let mut got = Vec::new();
    while rs.next() {
        got.push(rs.at().value);
    }
    assert!(rs.err().is_none(), "{:?}", rs.err());
    let _ = rs.close();
    got
}

// Upstream: TestMergeQueryable_SearchLabelNames_MultiTenantFanout
#[test]
fn test_merge_queryable_search_label_names_multi_tenant_fanout() {
    let src = source(&[("t1", &["alpha", "beta"]), ("t2", &["beta", "gamma"])]);
    let q = federated(&src);
    let s = q
        .as_search_querier()
        .expect("mergeQuerier must satisfy the search interface");
    let got = drain(s.search_label_names(
        &ctx("t1|t2"),
        None,
        Some(&hints(SearchOrdering::ValueAsc, 0)),
        &[],
    ));
    assert_eq!(got, vec!["alpha", "beta", "gamma"]);
}

// Upstream: TestMergeQueryable_SearchLabelValues_MultiTenantFanout
#[test]
fn test_merge_queryable_search_label_values_multi_tenant_fanout() {
    let src = source(&[("t1", &["alpha", "beta"]), ("t2", &["beta", "gamma"])]);
    let q = federated(&src);
    let s = q.as_search_querier().unwrap();
    let got = drain(s.search_label_values(
        &ctx("t1|t2"),
        "instance",
        None,
        Some(&hints(SearchOrdering::ValueAsc, 0)),
        &[],
    ));
    assert_eq!(got, vec!["alpha", "beta", "gamma"]);
}

// Upstream: TestMergeQueryable_SearchLabelNames_SingleTenantBypass / SearchLabelValues_SingleTenantBypass
#[test]
fn test_merge_queryable_search_single_tenant_bypass() {
    let src = source(&[("only", &["x", "y"])]);
    let q = federated(&src);
    let s = q.as_search_querier().unwrap();
    let h = hints(SearchOrdering::ValueAsc, 0);
    assert_eq!(
        drain(s.search_label_names(&ctx("only"), None, Some(&h), &[])),
        vec!["x", "y"]
    );
    assert_eq!(
        drain(s.search_label_values(&ctx("only"), "instance", None, Some(&h), &[])),
        vec!["x", "y"]
    );
}

// Upstream: TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_ReturnsTenantIDs
#[test]
fn test_merge_queryable_search_label_values_synthetic_id_label_returns_tenant_ids() {
    let src = Arc::new(Source::default());
    let q = federated(&src);
    let s = q.as_search_querier().unwrap();
    let c = ctx("team-c|team-a|team-b");
    assert_eq!(
        drain(s.search_label_values(
            &c,
            DEFAULT_TENANT_LABEL,
            None,
            Some(&hints(SearchOrdering::ValueAsc, 0)),
            &[]
        )),
        vec!["team-a", "team-b", "team-c"]
    );
    assert_eq!(
        drain(s.search_label_values(
            &c,
            DEFAULT_TENANT_LABEL,
            None,
            Some(&hints(SearchOrdering::ValueDesc, 0)),
            &[]
        )),
        vec!["team-c", "team-b", "team-a"]
    );
    for id in ["team-a", "team-b", "team-c"] {
        assert!(
            src.observed_value_names(id).is_empty(),
            "synthetic search must not fan out to {id}"
        );
    }
}

// Upstream: TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_FilteredByParams
#[test]
fn test_merge_queryable_search_label_values_synthetic_id_label_filtered_by_params() {
    let src = Arc::new(Source::default());
    let q = federated(&src);
    let s = q.as_search_querier().unwrap();
    let params = SearchParams {
        terms: vec!["team".into()],
        case_sensitive: false,
        fuzz_alg: SearchFuzzAlg::Subsequence,
        fuzz_threshold: 0,
    };
    let got = drain(s.search_label_values(
        &ctx("team-a|team-b|other"),
        DEFAULT_TENANT_LABEL,
        Some(&params),
        Some(&hints(SearchOrdering::ValueAsc, 0)),
        &[],
    ));
    assert_eq!(got, vec!["team-a", "team-b"]);
}

// Upstream: TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_RespectsTenantMatcher
#[test]
fn test_merge_queryable_search_label_values_synthetic_id_label_respects_tenant_matcher() {
    let src = Arc::new(Source::default());
    let q = federated(&src);
    let s = q.as_search_querier().unwrap();
    let matcher =
        LabelMatcher::new(MatchType::RegexMatch, DEFAULT_TENANT_LABEL, "team-(a|c)").unwrap();
    let got = drain(s.search_label_values(
        &ctx("team-a|team-b|team-c"),
        DEFAULT_TENANT_LABEL,
        None,
        Some(&hints(SearchOrdering::ValueAsc, 0)),
        &[matcher],
    ));
    assert_eq!(got, vec!["team-a", "team-c"]);
}

// Upstream: TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_RespectsLimit
#[test]
fn test_merge_queryable_search_label_values_synthetic_id_label_respects_limit() {
    let src = Arc::new(Source::default());
    let q = federated(&src);
    let s = q.as_search_querier().unwrap();
    let got = drain(s.search_label_values(
        &ctx("team-a|team-b|team-c|team-d"),
        DEFAULT_TENANT_LABEL,
        None,
        Some(&hints(SearchOrdering::ValueAsc, 2)),
        &[],
    ));
    assert_eq!(got, vec!["team-a", "team-b"]);
}

// Upstream: TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_BypassNotInjected
#[test]
fn test_merge_queryable_search_label_values_synthetic_id_label_bypass_not_injected() {
    let src = Arc::new(Source::default());
    let q = federated(&src);
    let s = q.as_search_querier().unwrap();
    let got = drain(s.search_label_values(
        &ctx("only"),
        DEFAULT_TENANT_LABEL,
        None,
        Some(&hints(SearchOrdering::ValueAsc, 0)),
        &[],
    ));
    assert!(
        got.is_empty(),
        "bypass mode must not inject the synthetic __tenant_id__ value"
    );
    assert_eq!(src.observed_value_names("only"), vec![DEFAULT_TENANT_LABEL]);
}

// Upstream: TestMergeQueryable_SearchLabelValues_RetainExistingPrefix_RewritesToIDLabel
#[test]
fn test_merge_queryable_search_label_values_retain_existing_prefix_rewrites_to_id_label() {
    let src = source(&[("t1", &["real-1"]), ("t2", &["real-2"])]);
    let q = federated(&src);
    let s = q.as_search_querier().unwrap();
    let original = format!("original_{DEFAULT_TENANT_LABEL}");
    let got = drain(s.search_label_values(
        &ctx("t1|t2"),
        &original,
        None,
        Some(&hints(SearchOrdering::ValueAsc, 0)),
        &[],
    ));
    assert_eq!(got, vec!["real-1", "real-2"]);
    for id in ["t1", "t2"] {
        assert_eq!(src.observed_value_names(id), vec![DEFAULT_TENANT_LABEL]);
    }
}

fn typed(t: MetricType, help: &str) -> MetricMetadata {
    MetricMetadata {
        r#type: t as i32,
        help: help.into(),
        ..MetricMetadata::default()
    }
}

// Upstream: TestMergeQueryable_FetchMetricMetadata
#[test]
fn test_merge_queryable_fetch_metric_metadata() {
    let src = Arc::new(Source {
        metadata_by_tenant: BTreeMap::from([
            (
                "t1".to_string(),
                BTreeMap::from([("shared".to_string(), typed(MetricType::Counter, "from t1"))]),
            ),
            (
                "t2".to_string(),
                BTreeMap::from([
                    ("shared".to_string(), typed(MetricType::Gauge, "from t2")),
                    ("only_t2".to_string(), typed(MetricType::Gauge, "t2 only")),
                ]),
            ),
        ]),
        ..Source::default()
    });
    let q = federated(&src);
    let f = q
        .as_metadata_fetcher()
        .expect("mergeQuerier must satisfy the metadata fetcher interface");
    let got = f
        .fetch_metric_metadata(&ctx("t1|t2"), &["shared".into(), "only_t2".into()], &[])
        .unwrap();
    assert_eq!(
        got,
        BTreeMap::from([
            ("shared".to_string(), typed(MetricType::Counter, "from t1")),
            ("only_t2".to_string(), typed(MetricType::Gauge, "t2 only")),
        ])
    );

    let src = Arc::new(Source {
        metadata_by_tenant: BTreeMap::from([(
            "only".to_string(),
            BTreeMap::from([("a".to_string(), typed(MetricType::Counter, "h"))]),
        )]),
        ..Source::default()
    });
    let q = federated(&src);
    let got = q
        .as_metadata_fetcher()
        .unwrap()
        .fetch_metric_metadata(&ctx("only"), &["a".into(), "missing".into()], &[])
        .unwrap();
    assert_eq!(
        got,
        BTreeMap::from([("a".to_string(), typed(MetricType::Counter, "h"))])
    );
}

// Upstream: TestMergeQueryable_FetchMetricMetadata_HonorsTenantScope
#[test]
fn test_merge_queryable_fetch_metric_metadata_honors_tenant_scope() {
    let src = Arc::new(Source {
        metadata_by_tenant: BTreeMap::from([
            (
                "t1".to_string(),
                BTreeMap::from([("shared".to_string(), typed(MetricType::Counter, "from t1"))]),
            ),
            (
                "t2".to_string(),
                BTreeMap::from([("shared".to_string(), typed(MetricType::Gauge, "from t2"))]),
            ),
            (
                "t3".to_string(),
                BTreeMap::from([("shared".to_string(), typed(MetricType::Gauge, "from t3"))]),
            ),
        ]),
        ..Source::default()
    });
    let q = federated(&src);
    let f = q.as_metadata_fetcher().unwrap();
    let only_t2 = vec![vec![LabelMatcher::new(
        MatchType::Equal,
        DEFAULT_TENANT_LABEL,
        "t2",
    )
    .unwrap()]];
    let got = f
        .fetch_metric_metadata(&ctx("t1|t2|t3|t4"), &["shared".into()], &only_t2)
        .unwrap();
    assert_eq!(got["shared"].help, "from t2");
    let not_t1 = vec![vec![LabelMatcher::new(
        MatchType::NotEqual,
        DEFAULT_TENANT_LABEL,
        "t1",
    )
    .unwrap()]];
    let got = f
        .fetch_metric_metadata(&ctx("t1|t2|t3|t4"), &["shared".into()], &not_t1)
        .unwrap();
    assert_eq!(got["shared"].help, "from t2");
    let unscoped = f
        .fetch_metric_metadata(&ctx("t1|t2|t3|t4"), &["shared".into()], &[])
        .unwrap();
    assert_eq!(unscoped["shared"].help, "from t1");
}
