#![allow(warnings)]

//! Tests for pkg/querier/blocks_store_queryable.go.

mod support;

use std::error::Error as _;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::errors::{wrap_error_with_grpc_status, ContextError, ErrorCause, ErrorDetails};
use mimir_querier::blocks_store_queryable::{
    can_block_with_compactor_shard_index_contain_query_shard, create_series_request,
    filter_blocks_by_shard, new_store_consistency_check_failed_error, should_retry,
    StoreConsistencyCheckFailedErr, ERR_ALREADY_CLOSED,
};
use mimir_storage::lazyquery::SelectHints;
use mimir_storage::series::{Labels, SeriesSet};
use mimir_storage::sharding::parse_shard_id_label_value;
use mimir_storage::tsdb_blocks::bucketindex::{Block, Blocks};
use mimir_tsdb::chunkenc::FloatHistogram;
use prometheus::Registry;
use ulid::Ulid;

fn block(n: u64, min_time: i64, max_time: i64, shard: &str) -> Block {
    Block {
        id: Ulid::from_parts(n, 0),
        min_time,
        max_time,
        compactor_shard_id: shard.to_string(),
        ..Block::default()
    }
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestStoreConsistencyCheckFailedErr
#[test]
fn test_store_consistency_check_failed_err() {
    let err = new_store_consistency_check_failed_error(&[Ulid::from_parts(1, 0)]);
    assert_eq!(
        err.to_string(),
        "failed to fetch some blocks (err-mimir-store-consistency-check-failed). The failed blocks are: 00000000010000000000000000"
    );

    let target = StoreConsistencyCheckFailedErr::new(&[]);
    assert!(err.is(&target));

    let wrapped = WrappedError(Box::new(err));
    let source = wrapped.source().unwrap();
    assert!(source.is::<StoreConsistencyCheckFailedErr>());
    assert!(source
        .downcast_ref::<StoreConsistencyCheckFailedErr>()
        .unwrap()
        .is(&target));
}

#[derive(Debug)]
struct WrappedError(Box<dyn std::error::Error>);

impl std::fmt::Display for WrappedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "wrapped: {}", self.0)
    }
}

impl std::error::Error for WrappedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestShouldRetry
#[test]
fn test_should_retry() {
    assert!(!should_retry(&ContextError::Canceled));
    assert!(!should_retry(&ContextError::DeadlineExceeded));
    assert!(!should_retry(&WrappedError(Box::new(
        ContextError::Canceled
    ))));
    let status_422 = mimir_proto::grpcutilpb::status_with_http_response(
        &mimir_proto::httpgrpcpb::HttpResponse {
            code: 422,
            ..Default::default()
        },
        "test",
    );
    assert!(!should_retry(&status_422));
    assert!(!should_retry(&WrappedError(Box::new(status_422))));
    assert!(should_retry(&tonic::Status::new(
        tonic::Code::Unknown,
        "transient unknown error"
    )));
    assert!(should_retry(&tonic::Status::new(
        tonic::Code::Internal,
        "test"
    )));
    assert!(should_retry(&WrappedError(Box::new(tonic::Status::new(
        tonic::Code::Internal,
        "test"
    )))));
    assert!(should_retry(&SimpleError(
        mimir_common::errors::GRPC_CLIENT_CONNECTION_IS_CLOSING_ERR
    )));
    assert!(should_retry(&SimpleError("test")));
    for cause in [
        ErrorCause::InstanceLimit,
        ErrorCause::TooBusy,
        ErrorCause::Unknown,
    ] {
        let err = wrap_error_with_grpc_status(
            SimpleError("instance limit"),
            tonic::Code::Internal,
            Some(ErrorDetails {
                cause,
                ..ErrorDetails::default()
            }),
        );
        assert!(should_retry(&err));
    }
}

#[derive(Debug)]
struct SimpleError(&'static str);
impl std::fmt::Display for SimpleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for SimpleError {}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestCanBlockWithCompactorShardIdContainQueryShard
#[test]
fn test_can_block_with_compactor_shard_id_contain_query_shard() {
    // Deterministic LCG replaces the random series hashes used upstream.
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    for compactor_shards in 1..=64u64 {
        for query_shards in 1..=64u64 {
            for _ in 0..100 {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let query_shard_index = state % query_shards;
                let compactor_shard_index = state % compactor_shards;
                let (contains, _) = can_block_with_compactor_shard_index_contain_query_shard(
                    query_shard_index,
                    query_shards,
                    compactor_shard_index,
                    compactor_shards,
                );
                assert!(contains);
            }
        }
    }
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestFilterBlocksByShard
#[test]
fn test_filter_blocks_by_shard() {
    let all = vec![
        block(1, 0, 100, "1_of_4"),
        block(2, 0, 100, "2_of_4"),
        block(3, 0, 100, "3_of_4"),
        block(4, 0, 100, "4_of_4"),
        block(5, 100, 200, "1_of_4"),
        block(6, 100, 200, "2_of_4"),
        block(7, 100, 200, "3_of_4"),
        block(8, 100, 200, "4_of_4"),
    ];
    let cases = [
        ("1_of_4", vec![0, 4], 0),
        ("1_of_2", vec![0, 2, 4, 6], 0),
        ("2_of_2", vec![1, 3, 5, 7], 0),
        ("3_of_8", vec![2, 6], 0),
        ("5_of_8", vec![0, 4], 0),
        ("3_of_7", vec![0, 1, 2, 3, 4, 5, 6, 7], 8),
        ("3_of_9", vec![0, 1, 2, 3, 4, 5, 6, 7], 8),
        ("5_of_12", vec![0, 4], 0),
        ("14_of_20", vec![1, 5], 0),
    ];

    for (shard, expected_indexes, expected_incompatible) in cases {
        let (index, count) = parse_shard_id_label_value(shard).unwrap();
        let (actual, incompatible) = filter_blocks_by_shard(Blocks(all.clone()), index, count);
        let expected = Blocks(
            expected_indexes
                .into_iter()
                .map(|i| all[i].clone())
                .collect(),
        );
        assert_eq!(actual, expected, "{shard}");
        assert_eq!(incompatible, expected_incompatible, "{shard}");
    }
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestCreateSeriesRequest_Limit
#[test]
fn test_create_series_request_limit() {
    let cases = [
        (None, 0),
        (
            Some(SelectHints {
                limit: 0,
                ..Default::default()
            }),
            0,
        ),
        (
            Some(SelectHints {
                limit: 100,
                ..Default::default()
            }),
            100,
        ),
    ];
    for (hints, expected) in cases {
        let req =
            create_series_request(0, 1000, Vec::new(), true, hints.as_ref(), &[], 256).unwrap();
        assert_eq!(req.limit, expected);
    }
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestBlocksStoreQuerier_SelectSortedShouldHonorQueryStoreAfter
#[test]
fn test_blocks_store_querier_select_sorted_should_honor_query_store_after() {
    let now_ms = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64
    };
    let now = now_ms();
    let min = |m: i64| now + m * 60_000;
    let cases = [
        (
            Duration::ZERO,
            min(-100),
            min(-30),
            Some((min(-100), min(-30))),
        ),
        (
            Duration::from_secs(3600),
            min(-100),
            min(-70),
            Some((min(-100), min(-70))),
        ),
        (
            Duration::from_secs(3600),
            min(-100),
            min(-30),
            Some((min(-100), min(-60))),
        ),
        (Duration::from_secs(3600), min(-50), min(-20), None),
    ];
    for (query_store_after, min_t, max_t, expected) in cases {
        let finder = Arc::new(support::MockFinder::new(Ok((
            Blocks::default(),
            Some(support::meta()),
        ))));
        let mut q = support::mock_querier(
            finder.clone(),
            Arc::new(support::MockStore::new(Vec::new())),
            None,
            min_t,
            max_t,
            query_store_after,
            Duration::ZERO,
        );
        let hints = SelectHints {
            start: min_t,
            end: max_t,
            ..SelectHints::default()
        };
        let set = q.select(&support::ctx(), Some(&hints), &[]);
        assert_eq!(set.err(), None);
        let calls = finder.calls.lock().unwrap();
        match expected {
            None => assert!(calls.is_empty(), "{calls:?}"),
            Some((expected_min, expected_max)) => {
                assert_eq!(calls.len(), 1, "{calls:?}");
                assert_eq!(calls[0].1, expected_min);
                assert!(
                    (calls[0].2 - expected_max).abs() <= 5_000,
                    "{} vs {expected_max}",
                    calls[0].2
                );
            }
        }
    }
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestBlocksStoreQuerier_MaxLabelsQueryRange
#[test]
fn test_blocks_store_querier_max_labels_query_range() {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    let days = |d: i64| d * 24 * 3600 * 1000;
    const MIN_TIME: i64 = mimir_frontend::querymiddleware::model_extra::MIN_TIME_MS;
    const MAX_TIME: i64 = mimir_frontend::querymiddleware::model_extra::MAX_TIME_MS;
    let cases = [
        (Duration::ZERO, now - days(30), now, now - days(30), now),
        (
            Duration::from_secs(7 * 24 * 3600),
            now - 100 * 60_000,
            now - 30 * 60_000,
            now - 100 * 60_000,
            now - 30 * 60_000,
        ),
        (
            Duration::from_secs(7 * 24 * 3600),
            now - days(30),
            now,
            now - days(7),
            now,
        ),
        (
            Duration::from_secs(30 * 24 * 3600),
            now - days(30) - 100 * 3_600_000,
            now,
            now - days(30),
            now,
        ),
        (
            Duration::from_secs(30 * 24 * 3600),
            MIN_TIME,
            now,
            now - days(30),
            now,
        ),
        (
            Duration::from_secs(30 * 24 * 3600),
            now - 3_600_000,
            MAX_TIME,
            now - 3_600_000,
            MAX_TIME,
        ),
        (
            Duration::from_secs(30 * 24 * 3600),
            MIN_TIME,
            MAX_TIME,
            now - days(30),
            MAX_TIME,
        ),
    ];
    for (max_len, min_t, max_t, expected_min, expected_max) in cases {
        let finder = Arc::new(support::MockFinder::new(Ok((
            Blocks::default(),
            Some(support::meta()),
        ))));
        let mut q = support::mock_querier(
            finder.clone(),
            Arc::new(support::MockStore::new(Vec::new())),
            None,
            min_t,
            max_t,
            Duration::ZERO,
            max_len,
        );
        q.label_names(&support::ctx(), 0, &[]).unwrap();
        q.label_values(&support::ctx(), "foo", 0, &[]).unwrap();
        let calls = finder.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "{calls:?}");
        for call in calls.iter() {
            assert!(
                (call.1 - expected_min).abs() <= 5_000,
                "{call:?} vs min {expected_min}"
            );
            assert!(
                (call.2 - expected_max).abs() <= 5_000,
                "{call:?} vs max {expected_max}"
            );
        }
    }
}

fn test_querier(
    finder: Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder>,
    stores: Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>,
    registry: Option<&Registry>,
) -> mimir_querier::blocks_store_queryable::BlocksStoreQuerier {
    let mut q = support::single_querier(finder, stores, registry);
    q.min_t = 10;
    q.max_t = 20;
    q
}

fn series_responses(
    lbls: &[(&str, &str)],
    values: &[(i64, f64)],
    block_ids: &[Ulid],
) -> Vec<mimir_proto::storepb::SeriesResponse> {
    vec![
        support::streaming_series(lbls, false),
        support::streaming_chunks(0, vec![support::xor_chunk(values)]),
        support::hints_response(block_ids),
    ]
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestBlocksStoreQuerier_Select_ClosedBeforeSelectFinishes
#[test]
fn test_blocks_store_querier_select_closed_before_select_finishes() {
    let block = Ulid::from_parts(1, 0);
    let finder = Arc::new(support::MockFinder::new(Ok((
        Blocks(vec![support::block(1)]),
        Some(support::meta()),
    ))));
    let client = Arc::new(support::MockClient {
        series: series_responses(&[("__name__", "some_metric")], &[(10, 1.0)], &[block]),
        ..Default::default()
    });
    let stores = Arc::new(support::MockStore::new(vec![support::store_clients(vec![
        (client, vec![vec![block]]),
    ])]));
    let registry = Registry::new();
    let mut q = test_querier(finder, stores, Some(&registry));
    q.close().unwrap();
    let hints = SelectHints {
        start: 10,
        end: 20,
        ..SelectHints::default()
    };
    let mut set = q.select(
        &support::ctx(),
        Some(&hints),
        &[support::regex("__name__", ".*")],
    );
    assert_eq!(set.err().map(|e| e.to_string()).as_deref(), Some(ERR_ALREADY_CLOSED));
    assert!(!set.next());
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestBlocksStoreQuerier_Select_cancelledContext
#[test]
fn test_blocks_store_querier_select_cancelled_context() {
    for produce_series in [false, true] {
        let block = Ulid::from_parts(1, 0);
        let finder = Arc::new(support::MockFinder::new(Ok((
            Blocks(vec![support::block(1)]),
            Some(support::meta()),
        ))));
        let client = Arc::new(support::MockClient {
            series: if produce_series {
                series_responses(&[("__name__", "test_metric")], &[(10, 1.0)], &[block])
            } else {
                Vec::new()
            },
            ..Default::default()
        });
        let stores = Arc::new(support::MockStore::new(vec![
            support::store_clients(vec![(client, vec![vec![block]])]),
            support::StoreReply::Err("no store-gateway remaining after exclude".into()),
        ]));
        let ctx = support::ctx();
        ctx.cancellation.cancel();
        let mut q = test_querier(finder, stores, None);
        let hints = SelectHints {
            start: 10,
            end: 20,
            ..SelectHints::default()
        };
        let set = q.select(
            &ctx,
            Some(&hints),
            &[support::eq("__name__", "test_metric")],
        );
        let err = set.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(err.contains("context canceled"), "{err}");
    }
}

// W8-E0-D: Go removes the post-query_fn cancellation shortcut; a query_fn that
// finishes (even with cancellation already latched) goes through the normal
// consistency check and complete() bookkeeping.
#[test]
fn consistency_check_counts_complete_even_if_ctx_cancelled_after_query_fn() {
    use mimir_querier::blocks_store_queryable::{BlocksStoreQueryContext, QueryError};

    for (queried_blocks, expect_ok) in [(vec![Ulid::from_parts(1, 0)], true), (vec![], false)] {
        let block = Ulid::from_parts(1, 0);
        let finder = Arc::new(support::MockFinder::new(Ok((
            Blocks(vec![support::block(1)]),
            Some(support::meta()),
        ))));
        let stores = Arc::new(support::MockStore::new(vec![support::store_clients(vec![(
            Arc::new(support::MockClient::default()),
            vec![vec![block]],
        )])]));
        let registry = Registry::new();
        let q = test_querier(finder, stores, Some(&registry));
        let mut ctx: BlocksStoreQueryContext = support::ctx();
        ctx.cancellation = support::ctx().cancellation;
        let finder: Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder> =
            Arc::new(support::MockFinder::new(Ok((
                Blocks(vec![support::block(1)]),
                Some(support::meta()),
            ))));
        let stores: Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet> =
            Arc::new(support::MockStore::new(vec![support::store_clients(vec![(
                Arc::new(support::MockClient::default()),
                vec![vec![block]],
            )])]));
        let result = q.query_with_consistency_check(
            &ctx,
            &finder,
            &stores,
            10,
            20,
            "user-1",
            None,
            |ctx, _clients, _, _, _| {
                ctx.cancellation.cancel();
                Ok(queried_blocks.clone())
            },
        );
        if expect_ok {
            assert!(result.is_ok(), "{result:?}");
            assert_eq!(
                support::metric_value(
                    &registry,
                    "cortex_querier_blocks_consistency_checks_total"
                ),
                1.0
            );
            assert_eq!(
                support::metric_value(
                    &registry,
                    "cortex_querier_blocks_consistency_checks_failed_total"
                ),
                0.0
            );
        } else {
            let err = result.unwrap_err();
            assert!(err.to_string().contains("store-consistency-check-failed"), "{err}");
            assert_eq!(
                support::metric_value(
                    &registry,
                    "cortex_querier_blocks_consistency_checks_total"
                ),
                1.0
            );
            assert_eq!(
                support::metric_value(
                    &registry,
                    "cortex_querier_blocks_consistency_checks_failed_total"
                ),
                1.0
            );
        }
        let _ = QueryError::new("");
    }
}
