//! Tests for pkg/querier/distributor_queryable_search.go.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_distributor::query::{CombinedQueryStreamResponse, QueryError};
use mimir_proto::client::compat::PromLabelMatcher;
use mimir_proto::client::streaming::QueryMetrics;
use mimir_proto::compat::PromLabels;
use mimir_proto::cortexpb::metric_metadata::MetricType;
use mimir_querier::distributor_queryable::{
    Distributor, DistributorConfigProvider, DistributorQueryable, MetricsMetadataRequest,
    ScrapeMetadata,
};
use mimir_querier::stats::SafeStats;
use mimir_storage::lazyquery::{
    new_empty_search_result_set, new_search_result_set_from_slice, Annotations, Context,
    LabelHints, Queryable, SearchHints, SearchParams, SearchResult, SearchResultSet, SelectHints,
};

#[derive(Default)]
struct State {
    search_from: Mutex<Vec<i64>>,
    search_names_calls: Mutex<usize>,
    search_values_calls: Mutex<Vec<String>>,
    metadata_requests: Mutex<Vec<MetricsMetadataRequest>>,
}

#[derive(Default)]
struct MockDistributor {
    state: Arc<State>,
    metadata: Vec<ScrapeMetadata>,
    metadata_err: Option<String>,
}

impl Distributor for MockDistributor {
    fn query_stream(
        &self,
        _: &Context,
        _: &QueryMetrics,
        _: i64,
        _: i64,
        _: &[PromLabelMatcher],
    ) -> Result<CombinedQueryStreamResponse, QueryError> {
        Err(QueryError::message("unused"))
    }

    fn metrics_for_label_matchers(
        &self,
        _: &Context,
        _: i64,
        _: i64,
        _: Option<&SelectHints>,
        _: &[PromLabelMatcher],
    ) -> Result<Vec<PromLabels>, QueryError> {
        Err(QueryError::message("unused"))
    }

    fn label_values(
        &self,
        _: &Context,
        _: i64,
        _: i64,
        _: &str,
        _: Option<&LabelHints>,
        _: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        Err(QueryError::message("unused"))
    }

    fn label_names(
        &self,
        _: &Context,
        _: i64,
        _: i64,
        _: Option<&LabelHints>,
        _: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        Err(QueryError::message("unused"))
    }

    fn search_label_names(
        &self,
        _: &Context,
        from: i64,
        _: i64,
        _: Option<&SearchParams>,
        _: Option<&SearchHints>,
        _: &[PromLabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        *self.state.search_names_calls.lock().unwrap() += 1;
        self.state.search_from.lock().unwrap().push(from);
        new_empty_search_result_set()
    }

    fn search_label_values(
        &self,
        _: &Context,
        from: i64,
        _: i64,
        name: &str,
        _: Option<&SearchParams>,
        _: Option<&SearchHints>,
        _: &[PromLabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.state
            .search_values_calls
            .lock()
            .unwrap()
            .push(name.to_string());
        self.state.search_from.lock().unwrap().push(from);
        new_search_result_set_from_slice(
            vec![SearchResult {
                value: "prod".into(),
                score: 1.0,
                metadata: None,
            }],
            Annotations::new(),
        )
    }

    fn metrics_metadata(
        &self,
        _: &Context,
        request: &MetricsMetadataRequest,
    ) -> Result<Vec<ScrapeMetadata>, QueryError> {
        self.state
            .metadata_requests
            .lock()
            .unwrap()
            .push(request.clone());
        match &self.metadata_err {
            Some(err) => Err(QueryError::message(err.clone())),
            None => Ok(self.metadata.clone()),
        }
    }
}

struct Within(Duration);

impl DistributorConfigProvider for Within {
    fn query_ingesters_within(&self, _: &str) -> Duration {
        self.0
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

const HOUR_MS: i64 = 3_600_000;

fn queryable(dist: MockDistributor, within: Duration) -> DistributorQueryable<MockDistributor> {
    DistributorQueryable::new(
        dist,
        Arc::new(Within(within)),
        Arc::new(QueryMetrics::new(None)),
        Arc::new(SafeStats::default()),
    )
}

fn ctx() -> Context {
    Context {
        tenant_id: Some("user-1".into()),
        ..Context::default()
    }
}

type Invoke = fn(&dyn mimir_storage::lazyquery::SearchQuerier) -> Box<dyn SearchResultSet>;

fn invocations() -> Vec<(&'static str, Invoke)> {
    vec![
        ("SearchLabelNames", |q| {
            q.search_label_names(&ctx(), None, None, &[])
        }),
        ("SearchLabelValues", |q| {
            q.search_label_values(&ctx(), "env", None, None, &[])
        }),
    ]
}

fn new_querier(
    dist: MockDistributor,
    within: Duration,
    mint: i64,
    maxt: i64,
) -> Box<dyn mimir_storage::lazyquery::Querier> {
    queryable(dist, within).querier(mint, maxt).unwrap()
}

// Upstream: pkg/querier/distributor_queryable_search_test.go::TestDistributorQuerier_Search_OutOfRetentionWindow
#[test]
fn test_distributor_querier_search_out_of_retention_window() {
    let now = now_ms();
    for (name, invoke) in invocations() {
        let dist = MockDistributor::default();
        let state = Arc::clone(&dist.state);
        let q = new_querier(
            dist,
            Duration::from_secs(3600),
            now - 3 * HOUR_MS,
            now - 2 * HOUR_MS,
        );
        let rs = invoke(
            q.as_search_querier()
                .expect("distributorQuerier implements search"),
        );
        assert!(!rs.next(), "{name}");
        assert!(rs.err().is_none(), "{name}");
        assert!(
            state.search_from.lock().unwrap().is_empty(),
            "{name}: distributor must not be called when outside retention"
        );
    }
}

// Upstream: pkg/querier/distributor_queryable_search_test.go::TestDistributorQuerier_Search_ClampsMinTime
#[test]
fn test_distributor_querier_search_clamps_min_time() {
    let now = now_ms();
    let expected = now - HOUR_MS;
    for (name, invoke) in invocations() {
        let dist = MockDistributor::default();
        let state = Arc::clone(&dist.state);
        let q = new_querier(
            dist,
            Duration::from_secs(3600),
            now - 3 * HOUR_MS,
            now + HOUR_MS,
        );
        let rs = invoke(q.as_search_querier().unwrap());
        let _ = rs.next();
        let from = state.search_from.lock().unwrap().clone();
        assert_eq!(from.len(), 1, "{name}");
        assert!(
            (from[0] - expected).abs() <= 1000,
            "{name}: minT must be clamped upward to now-QueryIngestersWithin"
        );
    }
}

// Upstream: pkg/querier/distributor_queryable_search_test.go::TestDistributorQuerier_SearchLabelValues_PassesLabelName
#[test]
fn test_distributor_querier_search_label_values_passes_label_name() {
    let dist = MockDistributor::default();
    let state = Arc::clone(&dist.state);
    let q = new_querier(dist, Duration::from_secs(3600), 0, now_ms());
    let hints = SearchHints {
        limit: 10,
        ..SearchHints::default()
    };
    let rs =
        q.as_search_querier()
            .unwrap()
            .search_label_values(&ctx(), "env", None, Some(&hints), &[]);
    let mut got = Vec::new();
    while rs.next() {
        got.push(rs.at());
    }
    assert!(rs.err().is_none());
    assert_eq!(
        *state.search_values_calls.lock().unwrap(),
        vec!["env".to_string()]
    );
    assert_eq!(
        got,
        vec![SearchResult {
            value: "prod".into(),
            score: 1.0,
            metadata: None
        }]
    );
}

#[test]
fn test_distributor_querier_search_requires_a_tenant() {
    let q = new_querier(
        MockDistributor::default(),
        Duration::from_secs(3600),
        0,
        now_ms(),
    );
    let rs =
        q.as_search_querier()
            .unwrap()
            .search_label_names(&Context::default(), None, None, &[]);
    assert!(!rs.next());
    assert_eq!(
        rs.err().map(|e| e.to_string()).as_deref(),
        Some("no org id")
    );
}

// Upstream: pkg/querier/distributor_queryable_search_test.go::TestDistributorQuerier_FetchMetricMetadata
#[test]
fn test_distributor_querier_fetch_metric_metadata() {
    let entry = |family: &str, metric_type: &str, help: &str, unit: &str| ScrapeMetadata {
        metric_family: family.into(),
        metric_type: metric_type.into(),
        help: help.into(),
        unit: unit.into(),
    };
    let dist = MockDistributor {
        metadata: vec![
            entry("a", "counter", "help a", "s"),
            entry("a", "gauge", "second a", ""),
            entry("b", "gauge", "help b", ""),
        ],
        ..MockDistributor::default()
    };
    let state = Arc::clone(&dist.state);
    let q = new_querier(dist, Duration::from_secs(3600), 0, now_ms());
    let got = q
        .as_metadata_fetcher()
        .expect("distributorQuerier fetches metadata")
        .fetch_metric_metadata(&ctx(), &["a".into(), "b".into()], &[])
        .unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got["a"].r#type, MetricType::Counter as i32);
    assert_eq!(got["a"].help, "help a");
    assert_eq!(got["a"].unit, "s");
    assert_eq!(got["b"].r#type, MetricType::Gauge as i32);
    assert_eq!(got["b"].help, "help b");
    let requests = state.metadata_requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].metric_names, vec!["a", "b"]);
    assert_eq!(
        requests[0].limit, 2,
        "Limit bounds the response to the number of requested names"
    );
    assert_eq!(requests[0].limit_per_metric, 1);
    assert!(requests[0].metric.is_empty());

    let failing = MockDistributor {
        metadata_err: Some("boom".into()),
        ..MockDistributor::default()
    };
    let q = new_querier(failing, Duration::from_secs(3600), 0, now_ms());
    let err = q
        .as_metadata_fetcher()
        .unwrap()
        .fetch_metric_metadata(&ctx(), &["a".into()], &[])
        .unwrap_err();
    assert_eq!(err, "boom");
}
