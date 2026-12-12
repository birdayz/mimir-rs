//! Ported from pkg/distributor/distributor_search_test.go.

#[path = "../src/distributor_search_test_support.rs"]
mod support;

use std::sync::Arc;
use std::time::Duration;

use mimir_distributor::distributor_search::{
    build_search_label_names_request, build_search_label_values_request,
    collect_or_cleanup_search_sets, new_ingester_search_result_set, ordering_to_proto,
    params_to_proto, FuzzAlg, SearchHints, SearchOrdering, SearchParams, SearchResult,
    SearchResultSet, FUZZ_ALG_JARO_WINKLER, FUZZ_ALG_SUBSEQUENCE, FUZZ_ALG_SUBSTRING,
    FUZZ_ALG_SUBSTRING_LEFT,
};
use mimir_distributor::query::{QueryContext, QueryError};
use mimir_proto::client::compat::{PromLabelMatcher, PromMatchType};
use mimir_proto::ingesterpb;
use mimir_ring::ring::replication_set_tracker::{ContextError, RingContext};
use support::*;

// Upstream: pkg/distributor/distributor_search_test.go::TestParamsToProto
#[tokio::test]
async fn test_params_to_proto() {
    let cases = vec![
        ("nil", None, None),
        ("empty terms", Some(SearchParams::default()), None),
        (
            "case-sensitive inverts polarity",
            Some(SearchParams::new(
                vec!["foo".into()],
                true,
                FUZZ_ALG_SUBSEQUENCE,
                0,
            )),
            Some(ingesterpb::SearchFilter {
                terms: vec!["foo".into()],
                case_insensitive: false,
                fuzz_alg: ingesterpb::search_filter::FuzzAlg::Subsequence as i32,
                fuzz_threshold: 0,
            }),
        ),
        (
            "case-insensitive inverts polarity",
            Some(SearchParams::new(
                vec!["foo".into()],
                false,
                FUZZ_ALG_SUBSEQUENCE,
                0,
            )),
            Some(ingesterpb::SearchFilter {
                terms: vec!["foo".into()],
                case_insensitive: true,
                fuzz_alg: ingesterpb::search_filter::FuzzAlg::Subsequence as i32,
                fuzz_threshold: 0,
            }),
        ),
        (
            "JaroWinkler",
            Some(SearchParams::new(
                vec!["foo".into()],
                true,
                FUZZ_ALG_JARO_WINKLER,
                70,
            )),
            Some(ingesterpb::SearchFilter {
                terms: vec!["foo".into()],
                case_insensitive: false,
                fuzz_alg: ingesterpb::search_filter::FuzzAlg::JaroWinkler as i32,
                fuzz_threshold: 70,
            }),
        ),
        (
            "SubstringLeft",
            Some(SearchParams::new(
                vec!["foo".into()],
                true,
                FUZZ_ALG_SUBSTRING_LEFT,
                0,
            )),
            Some(ingesterpb::SearchFilter {
                terms: vec!["foo".into()],
                case_insensitive: false,
                fuzz_alg: ingesterpb::search_filter::FuzzAlg::SubstringLeft as i32,
                fuzz_threshold: 0,
            }),
        ),
        (
            "Substring",
            Some(SearchParams::new(
                vec!["foo".into()],
                true,
                FUZZ_ALG_SUBSTRING,
                100,
            )),
            Some(ingesterpb::SearchFilter {
                terms: vec!["foo".into()],
                case_insensitive: false,
                fuzz_alg: ingesterpb::search_filter::FuzzAlg::Substring as i32,
                fuzz_threshold: 100,
            }),
        ),
        (
            "subsequence is default",
            Some(SearchParams::new(vec!["foo".into()], true, 0, 50)),
            Some(ingesterpb::SearchFilter {
                terms: vec!["foo".into()],
                case_insensitive: false,
                fuzz_alg: ingesterpb::search_filter::FuzzAlg::Subsequence as i32,
                fuzz_threshold: 50,
            }),
        ),
    ];
    for (name, input, want) in cases {
        let got = params_to_proto(input.as_ref()).expect(name);
        assert_eq!(got, want, "{name}");
    }
}

// Upstream: pkg/distributor/distributor_search_test.go::TestParamsToProtoEncodesEveryValidFuzzAlg
#[tokio::test]
async fn test_params_to_proto_encodes_every_valid_fuzz_alg() {
    for alg in 0..=u8::MAX {
        let params = SearchParams::new(vec!["foo".into()], true, alg, 0);
        let Ok(params) = SearchParams::validated(params) else {
            continue;
        };
        params_to_proto(Some(&params)).expect("validated algorithm must encode");
    }
}

// Upstream: pkg/distributor/distributor_search_test.go::TestBuildSearchRequestsRejectUnknownFuzzAlg
#[tokio::test]
async fn test_build_search_requests_reject_unknown_fuzz_alg() {
    let params = SearchParams::new(vec!["foo".into()], false, 99, 0);
    let err = build_search_label_names_request(0, 1, Some(&params), None, &[])
        .expect_err("unknown algorithm must fail");
    assert_eq!(err.to_string(), "unknown fuzz algorithm 99");
    let err = build_search_label_values_request(0, 1, "env", Some(&params), None, &[])
        .expect_err("unknown algorithm must fail");
    assert_eq!(err.to_string(), "unknown fuzz algorithm 99");
}

// Upstream: pkg/distributor/distributor_search_test.go::TestOrderingToProto
#[tokio::test]
async fn test_ordering_to_proto() {
    let hint = |order_by| SearchHints {
        order_by,
        ..Default::default()
    };
    assert_eq!(
        ordering_to_proto(None),
        ingesterpb::SearchOrdering::OrderByValueAsc
    );
    assert_eq!(
        ordering_to_proto(Some(&hint(SearchOrdering::ValueAsc))),
        ingesterpb::SearchOrdering::OrderByValueAsc
    );
    assert_eq!(
        ordering_to_proto(Some(&hint(SearchOrdering::ValueDesc))),
        ingesterpb::SearchOrdering::OrderByValueDesc
    );
    assert_eq!(
        ordering_to_proto(Some(&hint(SearchOrdering::ScoreDesc))),
        ingesterpb::SearchOrdering::OrderByScoreDesc
    );
}

// Upstream: pkg/distributor/distributor_search_test.go::TestIngesterSearchResultSet_AtIsIdempotent
#[tokio::test]
async fn test_ingester_search_result_set_at_is_idempotent() {
    let stream = support::batch(&[("a", 1.0), ("b", 0.9)], &[]);
    let mut rs = new_ingester_search_result_set(
        mimir_distributor::query::VecResponseStream::new(vec![stream]),
        None,
        None,
    );
    assert!(rs.next().await);
    let first = rs.at();
    let second = rs.at();
    assert_eq!(first, second);
    assert_eq!(first.value, "a");
    assert!(rs.next().await);
    assert_eq!(rs.at().value, "b");
}

struct CloseCountingSet {
    closed: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl SearchResultSet for CloseCountingSet {
    async fn next(&mut self) -> bool {
        false
    }
    fn at(&self) -> SearchResult {
        SearchResult {
            value: String::new(),
            score: 0.0,
        }
    }
    fn warnings(&self) -> Vec<String> {
        Vec::new()
    }
    fn err(&self) -> Option<QueryError> {
        None
    }
    fn close(&mut self) -> Result<(), QueryError> {
        self.closed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

// Upstream: pkg/distributor/distributor_search_test.go::TestCollectOrCleanupSearchSets_ClosesSurvivorsOnAnyError
#[tokio::test]
async fn test_collect_or_cleanup_search_sets_closes_survivors_on_any_error() {
    let closed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let make = {
        let closed = std::sync::Arc::clone(&closed);
        move || CloseCountingSet {
            closed: std::sync::Arc::clone(&closed),
        }
    };
    let result = collect_or_cleanup_search_sets(&RingContext::background(), 2, move |_ctx, idx| {
        let make = make.clone();
        async move {
            if idx == 0 {
                Ok(vec![make(), make(), make()])
            } else {
                Err(QueryError::message("boom"))
            }
        }
    })
    .await;
    assert!(result.is_err());
    assert_eq!(closed.load(std::sync::atomic::Ordering::SeqCst), 3);
}

// Upstream: pkg/distributor/distributor_search_test.go::TestCollectOrCleanupSearchSets_NoCloseOnSuccess
#[tokio::test]
async fn test_collect_or_cleanup_search_sets_no_close_on_success() {
    let closed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let got = collect_or_cleanup_search_sets(&RingContext::background(), 2, {
        let closed = std::sync::Arc::clone(&closed);
        move |_ctx, _idx| {
            let closed = std::sync::Arc::clone(&closed);
            async move { Ok(vec![CloseCountingSet { closed }]) }
        }
    })
    .await
    .expect("all jobs succeed");
    assert_eq!(got.len(), 2);
    assert_eq!(closed.load(std::sync::atomic::Ordering::SeqCst), 0);
}

// Upstream: pkg/distributor/distributor_search_test.go::TestCollectOrCleanupSearchSets_AllJobsErrorBeforeOpening
#[tokio::test]
async fn test_collect_or_cleanup_search_sets_all_jobs_error_before_opening() {
    let result = collect_or_cleanup_search_sets::<CloseCountingSet, _, _>(
        &RingContext::background(),
        3,
        |_ctx, _idx| async { Err(QueryError::message("nothing opened")) },
    )
    .await;
    assert!(result.is_err());
}

// Upstream: pkg/distributor/distributor_search_test.go::TestDistributor_SearchLabelNames_FanOutAndMerge
#[tokio::test]
async fn test_distributor_search_label_names_fan_out_and_merge() {
    let clients = vec![
        names_client(|_| Ok(vec![batch(&[("foo", 1.0), ("footer", 1.0)], &[])])),
        names_client(|_| Ok(vec![batch(&[("foo", 1.0), ("foobar", 1.0)], &[])])),
        names_client(|_| Ok(vec![batch(&[("foobar", 1.0)], &[])])),
    ];
    let dq = make_distributor(TestRing::Set(replication_set(3, 0)), clients);
    let hints = SearchHints {
        terms: vec!["fo".into()],
        case_sensitive: true,
        fuzz_alg: FuzzAlg::JaroWinkler,
        order_by: SearchOrdering::ValueAsc,
        limit: 100,
        fuzz_threshold: 0,
    };
    let mut rs = dq
        .search_label_names_result_set(
            &QueryContext::new("user-1"),
            i64::MIN,
            i64::MAX,
            None,
            Some(&hints),
            &[PromLabelMatcher::must_new(
                PromMatchType::MatchEqual,
                "__name__",
                "metric",
            )],
        )
        .await;
    let got = drain(&mut rs).await;
    assert!(rs.err().is_none());
    assert_results(&got, &[("foo", 1.0), ("foobar", 1.0), ("footer", 1.0)]);
}

// Upstream: pkg/distributor/distributor_search_test.go::TestDistributor_SearchLabelNames_PreservesLeafScores
#[tokio::test]
async fn test_distributor_search_label_names_preserves_leaf_scores() {
    let clients = vec![
        names_client(|_| Ok(vec![batch(&[("alpha", 0.7), ("beta", 1.0)], &[])])),
        names_client(|_| Ok(vec![batch(&[("alpha", 0.7), ("beta", 1.0)], &[])])),
    ];
    let dq = make_distributor(TestRing::Set(replication_set(2, 0)), clients);
    let hints = SearchHints {
        order_by: SearchOrdering::ValueAsc,
        limit: 10,
        ..Default::default()
    };
    let mut rs = dq
        .search_label_names_result_set(&QueryContext::new("user-1"), 0, 1, None, Some(&hints), &[])
        .await;
    let got = drain(&mut rs).await;
    assert!(rs.err().is_none());
    assert_results(&got, &[("alpha", 0.7), ("beta", 1.0)]);
}

// Upstream: pkg/distributor/distributor_search_test.go::TestDistributor_SearchLabelNames_AllReplicasFail
#[tokio::test]
async fn test_distributor_search_label_names_all_replicas_fail() {
    let clients = vec![
        names_client(|_| Err(QueryError::message("replica unavailable"))),
        names_client(|_| Err(QueryError::message("replica unavailable"))),
        names_client(|_| Err(QueryError::message("replica unavailable"))),
    ];
    let dq = make_distributor(TestRing::Set(replication_set(3, 1)), clients);
    let mut rs = dq
        .search_label_names_result_set(
            &QueryContext::new("user-1"),
            0,
            1,
            None,
            Some(&SearchHints {
                limit: 10,
                ..Default::default()
            }),
            &[],
        )
        .await;
    assert!(!rs.next().await);
    assert!(rs.err().is_some());
    let _ = rs.close();
}

// Upstream: pkg/distributor/distributor_search_test.go::TestDistributor_SearchLabelNames_WarningsPropagated
#[tokio::test]
async fn test_distributor_search_label_names_warnings_propagated() {
    let clients = vec![names_client(|_| {
        Ok(vec![batch(&[("x", 0.0)], &["replica-warn"])])
    })];
    let dq = make_distributor(TestRing::Set(replication_set(1, 0)), clients);
    let mut rs = dq
        .search_label_names_result_set(
            &QueryContext::new("user-1"),
            0,
            1,
            None,
            Some(&SearchHints {
                limit: 10,
                ..Default::default()
            }),
            &[],
        )
        .await;
    while rs.next().await {}
    assert!(rs.err().is_none());
    assert_eq!(rs.warnings(), vec!["replica-warn".to_string()]);
    let _ = rs.close();
}

// Upstream: pkg/distributor/distributor_search_test.go::TestDistributor_SearchLabelNames_QuorumShortCircuit
#[tokio::test]
async fn test_distributor_search_label_names_quorum_short_circuit() {
    let shared = ["alpha", "beta", "gamma"];
    let clients = (0..3)
        .map(|_| {
            names_client(move |_| {
                let values = shared.iter().map(|value| (*value, 1.0)).collect::<Vec<_>>();
                Ok(vec![batch(&values, &[])])
            })
        })
        .collect();
    let dq = make_distributor(TestRing::Set(replication_set(3, 1)), clients);
    let mut rs = dq
        .search_label_names_result_set(
            &QueryContext::new("user-1"),
            0,
            1,
            None,
            Some(&SearchHints {
                order_by: SearchOrdering::ValueAsc,
                limit: 100,
                ..Default::default()
            }),
            &[],
        )
        .await;
    let got = drain(&mut rs).await;
    assert!(rs.err().is_none());
    assert_results(&got, &[("alpha", 1.0), ("beta", 1.0), ("gamma", 1.0)]);
}

// Upstream: pkg/distributor/distributor_search_test.go::TestDistributor_SearchLabelNames_WarningsPreservedUnderLimit
#[tokio::test]
async fn test_distributor_search_label_names_warnings_preserved_under_limit() {
    let total = 1024usize;
    let clients = vec![names_client(move |_| {
        let values = (0..total)
            .map(|idx| (format!("v{idx:04}"), 1.0))
            .collect::<Vec<_>>();
        let mut result = scored_values_batch(&values);
        result.warnings = vec!["replica-warn".into()];
        Ok(vec![result])
    })];
    let dq = make_distributor(TestRing::Set(replication_set(1, 0)), clients);
    let mut rs = dq
        .search_label_names_result_set(
            &QueryContext::new("user-1"),
            0,
            1,
            None,
            Some(&SearchHints {
                order_by: SearchOrdering::ValueAsc,
                limit: 5,
                ..Default::default()
            }),
            &[],
        )
        .await;
    let got = drain(&mut rs).await;
    assert!(rs.err().is_none());
    assert_eq!(got.len(), 5);
    assert_eq!(rs.warnings(), vec!["replica-warn".to_string()]);
    let _ = rs.close();
}

// Upstream: pkg/distributor/distributor_search_test.go::TestDistributor_SearchLabelNames_ContextCancelledMidStream
#[tokio::test]
async fn test_distributor_search_label_names_context_cancelled_mid_stream() {
    let total = 1024usize;
    let clients = vec![names_client(move |_| {
        let values = (0..total)
            .map(|idx| (format!("v{idx:04}"), 1.0))
            .collect::<Vec<_>>();
        Ok(vec![scored_values_batch(&values)])
    })];
    let dq = make_distributor(TestRing::Set(replication_set(1, 0)), clients);
    let (ring, cancel) = RingContext::background().with_cancel_cause();
    let ctx = QueryContext::with_ring("user-1", ring);
    let mut rs = dq
        .search_label_names_result_set(
            &ctx,
            0,
            1,
            None,
            Some(&SearchHints {
                order_by: SearchOrdering::ValueAsc,
                limit: total + 1,
                ..Default::default()
            }),
            &[],
        )
        .await;
    for _ in 0..5 {
        assert!(rs.next().await);
    }
    cancel.cancel(Some(Arc::new(ContextError::Canceled)));
    let done =
        tokio::time::timeout(Duration::from_secs(5), async { while rs.next().await {} }).await;
    assert!(done.is_ok(), "iteration did not stop after cancellation");
    let closed = tokio::time::timeout(Duration::from_secs(5), async { rs.close() }).await;
    assert!(closed.is_ok(), "close hung after cancellation");
}

// Upstream: pkg/distributor/distributor_search_test.go::TestDistributor_SearchLabelValues_FanOutAndMerge
#[tokio::test]
async fn test_distributor_search_label_values_fan_out_and_merge() {
    let clients = vec![
        values_client(|_| Ok(vec![batch(&[("prod-a", 1.0), ("prod-b", 1.0)], &[])])),
        values_client(|_| Ok(vec![batch(&[("prod-b", 1.0)], &[])])),
        values_client(|_| Ok(vec![batch(&[("prod-c", 1.0)], &[])])),
    ];
    let dq = make_distributor(TestRing::Set(replication_set(3, 0)), clients);
    let hints = SearchHints {
        terms: vec!["prod".into()],
        case_sensitive: true,
        order_by: SearchOrdering::ValueAsc,
        limit: 100,
        ..Default::default()
    };
    let mut rs = dq
        .search_label_values_result_set(
            &QueryContext::new("user-1"),
            0,
            1,
            "env",
            None,
            Some(&hints),
            &[PromLabelMatcher::must_new(
                PromMatchType::MatchEqual,
                "__name__",
                "metric",
            )],
        )
        .await;
    let got = drain(&mut rs).await;
    assert!(rs.err().is_none());
    assert_results(&got, &[("prod-a", 1.0), ("prod-b", 1.0), ("prod-c", 1.0)]);
}

// Upstream: pkg/distributor/distributor_search_test.go::TestDistributor_SearchLabelValues_PassesLabelName
#[tokio::test]
async fn test_distributor_search_label_values_passes_label_name() {
    let observed = std::sync::Arc::new(std::sync::Mutex::new(None::<String>));
    let observed_by_client = std::sync::Arc::clone(&observed);
    let clients = vec![values_client(move |req| {
        *observed_by_client.lock().expect("lock observed name") = Some(req.name.clone());
        Ok(Vec::new())
    })];
    let dq = make_distributor(TestRing::Set(replication_set(1, 0)), clients);
    let mut rs = dq
        .search_label_values_result_set(
            &QueryContext::new("user-1"),
            0,
            1,
            "env",
            None,
            Some(&SearchHints {
                limit: 10,
                ..Default::default()
            }),
            &[],
        )
        .await;
    while rs.next().await {}
    assert!(rs.err().is_none());
    let observed = observed.lock().expect("lock observed name").clone();
    assert_eq!(observed.as_deref(), Some("env"));
    let _ = rs.close();
}
