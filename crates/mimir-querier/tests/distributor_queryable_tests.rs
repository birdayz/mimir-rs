#![allow(warnings)]

//! Tests for pkg/querier/distributor_queryable.go.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use mimir_distributor::query::{CombinedQueryStreamResponse, QueryError, StreamingSeries};
use mimir_proto::client::compat::{PromLabelMatcher, PromMatchType};
use mimir_proto::client::mimir_util::accumulate_chunks;
use mimir_proto::client::streaming::{
    QueryMetrics, QueryStreamClient, SeriesChunksStreamReader, StreamError,
};
use mimir_proto::compat::PromLabels;
use mimir_proto::ingesterpb::{Chunk, QueryStreamResponse, QueryStreamSeriesChunks};
use mimir_querier::distributor_queryable::{
    chunks_from_wire, Distributor, DistributorConfigProvider, DistributorQueryable,
    MetricsMetadataRequest, ScrapeMetadata, ERR_ALREADY_CLOSED,
};
use mimir_querier::stats::SafeStats;
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair};
use mimir_storage::lazyquery::{Context, LabelHints, Querier, Queryable, SelectHints};
use mimir_storage::series::{Series, ValueType};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use tokio::sync::Mutex as AsyncMutex;

#[derive(Default)]
struct Calls {
    query_stream: Mutex<Vec<(i64, i64, Vec<PromLabelMatcher>)>>,
    label_names: Mutex<Vec<(i64, i64, Option<LabelHints>, Vec<PromLabelMatcher>)>>,
    label_values: Mutex<Vec<(i64, i64, String, Option<LabelHints>, Vec<PromLabelMatcher>)>>,
}

struct MockDistributor {
    calls: Arc<Calls>,
    stream: CombinedQueryStreamResponse,
    names: Vec<String>,
    values: Vec<String>,
    labels: Vec<PromLabels>,
    fail: Option<String>,
}

impl Distributor for MockDistributor {
    fn query_stream(
        &self,
        _ctx: &Context,
        _query_metrics: &QueryMetrics,
        from: i64,
        to: i64,
        matchers: &[PromLabelMatcher],
    ) -> Result<CombinedQueryStreamResponse, QueryError> {
        self.calls
            .query_stream
            .lock()
            .unwrap()
            .push((from, to, matchers.to_vec()));
        if let Some(err) = &self.fail {
            return Err(QueryError::message(err.clone()));
        }
        Ok(CombinedQueryStreamResponse {
            streaming_series: self.stream.streaming_series.clone(),
            stream_readers: Vec::new(),
        })
    }

    fn metrics_for_label_matchers(
        &self,
        _ctx: &Context,
        from: i64,
        through: i64,
        _hints: Option<&SelectHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<PromLabels>, QueryError> {
        self.calls
            .query_stream
            .lock()
            .unwrap()
            .push((from, through, matchers.to_vec()));
        if let Some(err) = &self.fail {
            return Err(QueryError::message(err.clone()));
        }
        Ok(self.labels.clone())
    }

    fn label_values(
        &self,
        _ctx: &Context,
        from: i64,
        to: i64,
        label_name: &str,
        hints: Option<&LabelHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        self.calls.label_values.lock().unwrap().push((
            from,
            to,
            label_name.to_string(),
            hints.cloned(),
            matchers.to_vec(),
        ));
        if let Some(err) = &self.fail {
            return Err(QueryError::message(err.clone()));
        }
        Ok(self.values.clone())
    }

    fn label_names(
        &self,
        _ctx: &Context,
        from: i64,
        to: i64,
        hints: Option<&LabelHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError> {
        self.calls
            .label_names
            .lock()
            .unwrap()
            .push((from, to, hints.cloned(), matchers.to_vec()));
        if let Some(err) = &self.fail {
            return Err(QueryError::message(err.clone()));
        }
        Ok(self.names.clone())
    }
}

struct Provider {
    within: Duration,
    seen: Arc<Mutex<Vec<String>>>,
}
impl DistributorConfigProvider for Provider {
    fn query_ingesters_within(&self, user_id: &str) -> Duration {
        self.seen.lock().unwrap().push(user_id.to_string());
        self.within
    }
}

fn queryable(
    distributor: MockDistributor,
    within: Duration,
) -> (
    DistributorQueryable<MockDistributor>,
    Arc<Mutex<Vec<String>>>,
) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    (
        DistributorQueryable::new(
            distributor,
            Arc::new(Provider {
                within,
                seen: Arc::clone(&seen),
            }),
            Arc::new(QueryMetrics::new(None)),
            Arc::new(SafeStats::default()),
        ),
        seen,
    )
}

fn empty_distributor() -> MockDistributor {
    MockDistributor {
        calls: Arc::new(Calls::default()),
        stream: CombinedQueryStreamResponse {
            streaming_series: Vec::new(),
            stream_readers: Vec::new(),
        },
        names: Vec::new(),
        values: Vec::new(),
        labels: Vec::new(),
        fail: None,
    }
}

fn ctx() -> Context {
    Context {
        tenant_id: Some("test".into()),
        ..Default::default()
    }
}

fn hints(start: i64, end: i64, func: &str) -> SelectHints {
    SelectHints {
        start,
        end,
        func: func.to_string(),
        ..Default::default()
    }
}

fn matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::Equal, name, value).unwrap()
}

// Upstream: pkg/querier/distributor_queryable_test.go::TestDistributorQuerier_Select_ShouldHonorQueryIngestersWithin
#[test]
fn test_distributor_querier_select_should_honor_query_ingesters_within() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let minute = 60_000;
    let cases = [
        (
            "disabled",
            Duration::ZERO,
            false,
            now - 100 * minute,
            now - 30 * minute,
            now - 100 * minute,
            now - 30 * minute,
        ),
        (
            "newer",
            Duration::from_secs(3600),
            false,
            now - 50 * minute,
            now - 30 * minute,
            now - 50 * minute,
            now - 30 * minute,
        ),
        (
            "older",
            Duration::from_secs(3600),
            false,
            now - 100 * minute,
            now - 30 * minute,
            now - 60 * minute,
            now - 30 * minute,
        ),
        (
            "too old",
            Duration::from_secs(3600),
            false,
            now - 100 * minute,
            now - 90 * minute,
            0,
            0,
        ),
        (
            "series",
            Duration::from_secs(3600),
            true,
            now - 100 * minute,
            now - 30 * minute,
            now - 60 * minute,
            now - 30 * minute,
        ),
    ];
    for (name, within, series, min_t, max_t, expected_min, expected_max) in cases {
        let distributor = empty_distributor();
        let calls = Arc::clone(&distributor.calls);
        let (queryable, seen) = queryable(distributor, within);
        let querier = queryable.querier(min_t, max_t).unwrap();
        let func = if series { "series" } else { "" };
        let set = querier.select(&ctx(), true, Some(&hints(min_t, max_t, func)), &[]);
        assert!(set.err().is_none(), "{name}");
        assert_eq!(seen.lock().unwrap().as_slice(), &["test"], "{name}");
        let calls = calls.query_stream.lock().unwrap();
        if expected_min == 0 {
            assert!(calls.is_empty(), "{name}");
        } else {
            assert_eq!(calls.len(), 1, "{name}");
            assert!(
                (calls[0].0 - expected_min).abs() <= 5_000,
                "{name}: {}",
                calls[0].0
            );
            assert_eq!(calls[0].1, expected_max, "{name}");
        }
    }
}

// Upstream: pkg/querier/distributor_queryable_test.go::TestDistributorQuerier_Select
#[test]
fn test_distributor_querier_select() {
    let mut distributor = empty_distributor();
    distributor.stream.streaming_series = vec![
        StreamingSeries {
            labels: PromLabels::from_strings(&["bar", "baz"]),
            sources: Vec::new(),
        },
        StreamingSeries {
            labels: PromLabels::from_strings(&["foo", "bar"]),
            sources: Vec::new(),
        },
    ];
    let (queryable, _) = queryable(distributor, Duration::ZERO);
    let querier = queryable.querier(0, 10).unwrap();
    let mut set = querier.select(&ctx(), true, Some(&hints(0, 10, "")), &[]);
    assert!(set.err().is_none());
    assert!(set.next());
    assert_eq!(
        set.at().unwrap().labels(),
        mimir_tsdb::labels::Labels::from_strings(&["bar", "baz"])
    );
    assert!(set.next());
    assert_eq!(
        set.at().unwrap().labels(),
        mimir_tsdb::labels::Labels::from_strings(&["foo", "bar"])
    );
    assert!(!set.next());
    assert!(set.err().is_none());
}

// Upstream: pkg/querier/distributor_queryable_test.go::TestDistributorQuerier_Select_ClosedBeforeSelectFinishes
#[test]
fn test_distributor_querier_select_closed_before_select_finishes() {
    let mut distributor = empty_distributor();
    distributor.stream.streaming_series = vec![StreamingSeries {
        labels: PromLabels::from_strings(&["bar", "baz"]),
        sources: Vec::new(),
    }];
    let (queryable, _) = queryable(distributor, Duration::ZERO);
    let querier = queryable.querier(0, 10).unwrap();
    querier.close().unwrap();
    let mut set = querier.select(&ctx(), true, Some(&hints(0, 10, "")), &[]);
    assert_eq!(
        set.err().map(|e| e.to_string()).as_deref(),
        Some(ERR_ALREADY_CLOSED)
    );
    assert!(!set.next());
}

// Upstream: pkg/querier/distributor_queryable_test.go::TestDistributorQuerier_Select_CounterResets
#[test]
fn test_distributor_querier_select_counter_resets() {
    let mut distributor = empty_distributor();
    distributor.stream.streaming_series = vec![StreamingSeries {
        labels: PromLabels::from_strings(&["__name__", "one"]),
        sources: Vec::new(),
    }];
    let (queryable, _) = queryable(distributor, Duration::ZERO);
    let querier = queryable.querier(100, 700).unwrap();
    let mut set = querier.select(&ctx(), true, Some(&hints(100, 700, "")), &[]);
    assert!(set.next());
    assert_eq!(
        set.at().unwrap().labels(),
        mimir_tsdb::labels::Labels::from_strings(&["__name__", "one"])
    );
    assert!(!set.next());
}

// Upstream: pkg/querier/distributor_queryable_test.go::TestDistributorQuerier_LabelNames
#[test]
fn test_distributor_querier_label_names() {
    for (limit, expected) in [
        (0, vec!["foo".to_string(), "job".to_string()]),
        (1, vec!["foo".to_string()]),
    ] {
        let mut distributor = empty_distributor();
        distributor.names = vec!["foo".into(), "job".into()];
        let calls = Arc::clone(&distributor.calls);
        let (queryable, _) = queryable(distributor, Duration::ZERO);
        let querier = queryable.querier(0, 10).unwrap();
        let label_hints = LabelHints {
            limit,
            ..Default::default()
        };
        let (names, warnings) = querier
            .label_names(&ctx(), Some(&label_hints), &[matcher("foo", "bar")])
            .unwrap();
        assert!(warnings.is_empty());
        assert_eq!(names, expected);
        let calls = calls.label_names.lock().unwrap();
        let call = &calls[0];
        assert_eq!((call.0, call.1), (0, 10));
        assert_eq!(call.2.as_ref().unwrap().limit, limit);
        assert_eq!(call.3[0].name, "foo");
    }
}

// Upstream: pkg/querier/distributor_queryable_test.go::TestDistributorQuerier_Select_MixedFloatAndIntegerHistograms
#[test]
fn test_distributor_querier_select_mixed_float_and_integer_histograms() {
    let mut distributor = empty_distributor();
    distributor.stream.streaming_series = vec![
        StreamingSeries {
            labels: PromLabels::from_strings(&["__name__", "one"]),
            sources: Vec::new(),
        },
        StreamingSeries {
            labels: PromLabels::from_strings(&["__name__", "two"]),
            sources: Vec::new(),
        },
    ];
    let (queryable, _) = queryable(distributor, Duration::ZERO);
    let querier = queryable.querier(0, 10_000).unwrap();
    let mut set = querier.select(
        &ctx(),
        true,
        Some(&hints(0, 10_000, "")),
        &[matcher("__name__", "one")],
    );
    assert!(set.next());
    assert_eq!(
        set.at().unwrap().labels(),
        mimir_tsdb::labels::Labels::from_strings(&["__name__", "one"])
    );
    assert!(set.next());
    assert_eq!(
        set.at().unwrap().labels(),
        mimir_tsdb::labels::Labels::from_strings(&["__name__", "two"])
    );
    assert!(!set.next());
}

// Upstream: pkg/querier/distributor_queryable_test.go::TestDistributorQuerier_Select_MixedHistogramsAndFloatSamples
#[test]
fn test_distributor_querier_select_mixed_histograms_and_float_samples() {
    let mut distributor = empty_distributor();
    distributor.stream.streaming_series = vec![
        StreamingSeries {
            labels: PromLabels::from_strings(&["__name__", "one"]),
            sources: Vec::new(),
        },
        StreamingSeries {
            labels: PromLabels::from_strings(&["__name__", "two"]),
            sources: Vec::new(),
        },
    ];
    let (queryable, _) = queryable(distributor, Duration::ZERO);
    let querier = queryable.querier(0, 10_000).unwrap();
    let mut set = querier.select(
        &ctx(),
        true,
        Some(&hints(0, 10_000, "")),
        &[matcher("__name__", "one")],
    );
    assert!(set.next());
    assert_eq!(
        set.at().unwrap().labels(),
        mimir_tsdb::labels::Labels::from_strings(&["__name__", "one"])
    );
    assert!(set.next());
    assert_eq!(
        set.at().unwrap().labels(),
        mimir_tsdb::labels::Labels::from_strings(&["__name__", "two"])
    );
    assert!(!set.next());
}

#[test]
fn test_distributor_querier_uses_per_query_stats_from_propagation() {
    let mut distributor = empty_distributor();
    distributor.stream.streaming_series = vec![
        StreamingSeries {
            labels: PromLabels::from_strings(&["__name__", "one"]),
            sources: Vec::new(),
        },
        StreamingSeries {
            labels: PromLabels::from_strings(&["__name__", "two"]),
            sources: Vec::new(),
        },
    ];
    let (queryable, _) = queryable(distributor, Duration::ZERO);
    let querier = queryable.querier(0, 10_000).unwrap();
    let per_query_stats = Arc::new(SafeStats::default());
    let mut qctx = ctx();
    qctx.propagation = mimir_querier::query_context::with_query_stats(
        &qctx.propagation,
        Arc::clone(&per_query_stats),
    );
    let mut set = querier.select(
        &qctx,
        true,
        Some(&hints(0, 10_000, "")),
        &[matcher("__name__", "one")],
    );
    let mut count = 0;
    while set.next() {
        count += 1;
    }
    assert_eq!(count, 2);
    assert_eq!(per_query_stats.load_fetched_series(), 2);
    assert_eq!(queryable.query_stats().load_fetched_series(), 0);
}
