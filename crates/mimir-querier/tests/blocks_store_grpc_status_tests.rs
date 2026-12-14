#![allow(warnings)]

//! Store-gateway gRPC statuses keep their HTTP-in-gRPC code and fail the query fast.

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_querier::blocks_store_queryable::{should_retry, BlocksStoreClient, QueryError};
use mimir_querier::error_translate_queryable::classify_error_string;
use mimir_storage::lazyquery::SelectHints;
use mimir_storage::series::SeriesSet;
use mimir_storage::tsdb_blocks::bucketindex::Blocks;
use support::{MockClient, MockStore, StoreReply};

fn status_422(message: &str) -> tonic::Status {
    mimir_proto::grpcutilpb::status_with_http_response(
        &mimir_proto::httpgrpcpb::HttpResponse {
            code: 422,
            ..Default::default()
        },
        message,
    )
}

fn counting_client(
    calls: &Arc<AtomicUsize>,
    series_err: Option<QueryError>,
) -> Arc<dyn BlocksStoreClient> {
    let calls = Arc::clone(calls);
    Arc::new(MockClient {
        series_err,
        on_series: Some(Arc::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
        })),
        ..Default::default()
    })
}

#[test]
fn http_in_grpc_status_keeps_its_code_and_fails_fast_across_replicas() {
    for message in [
        "the query exceeded the maximum number of chunks (err-mimir-max-chunks-per-query)",
        "limit exceeded",
    ] {
        let err = QueryError::from_status(status_422(message));
        assert_eq!(
            err.message(),
            format!("rpc error: code = Code(422) desc = {message}")
        );
        assert!(!should_retry(&err), "{message}");

        let block = support::block(1).id;
        let first_calls = Arc::new(AtomicUsize::new(0));
        let second_calls = Arc::new(AtomicUsize::new(0));
        let stores: Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet> =
            Arc::new(MockStore::new(vec![
                StoreReply::Clients(vec![(
                    counting_client(&first_calls, Some(err.clone())),
                    vec![vec![block]],
                )]),
                StoreReply::Clients(vec![(
                    counting_client(&second_calls, None),
                    vec![vec![block]],
                )]),
            ]));
        let finder: Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder> = Arc::new(
            support::MockFinder::new(Ok((Blocks(vec![support::block(1)]), Some(support::meta())))),
        );
        let querier = support::mock_querier(
            finder,
            stores,
            None,
            10,
            20,
            Duration::ZERO,
            Duration::ZERO,
        );
        let hints = SelectHints {
            start: 10,
            end: 20,
            ..SelectHints::default()
        };
        let mut set = querier.select(
            &support::ctx(),
            Some(&hints),
            &[support::eq("__name__", "test_metric")],
        );
        let mut found = set.err();
        if found.is_none() {
            while set.next() {}
            found = set.err();
        }
        let found = found.expect("422 from the store-gateway must fail the query");
        assert!(found.contains("Code(422)"), "{found}");
        assert!(found.contains(message), "{found}");
        assert_eq!(classify_error_string(&found).status_code(), 422, "{found}");
        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 0, "{message}");
    }
}

#[test]
fn blocks_store_querier_uses_per_query_stats_from_lazy_context() {
    use mimir_storage::lazyquery::{Context as LazyContext, Querier as LazyQuerier};

    let block = support::block(1).id;
    let metric = mimir_storage::series::Labels::from_pairs([("__name__", "up")]);
    let client: Arc<dyn BlocksStoreClient> = Arc::new(MockClient {
        series: support::SeriesResponseBuilder::default()
            .add_value(metric, 10, 1.0)
            .add_blocks(&[block])
            .add_fetched_index_bytes(512)
            .build(),
        ..Default::default()
    });
    let stores: Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet> =
        Arc::new(MockStore::new(vec![StoreReply::Clients(vec![(
            client,
            vec![vec![block]],
        )])]));
    let finder: Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder> = Arc::new(
        support::MockFinder::new(Ok((Blocks(vec![support::block(1)]), Some(support::meta())))),
    );
    let querier = support::mock_querier(finder, stores, None, 10, 20, Duration::ZERO, Duration::ZERO);
    let stats = Arc::new(mimir_querier::stats::SafeStats::default());
    let mut ctx = LazyContext {
        tenant_id: Some("user-1".to_string()),
        ..LazyContext::default()
    };
    ctx.propagation =
        mimir_querier::query_context::with_query_stats(&ctx.propagation, Arc::clone(&stats));
    let hints = SelectHints {
        start: 10,
        end: 20,
        ..SelectHints::default()
    };
    let mut set = LazyQuerier::select(
        &querier,
        &ctx,
        true,
        Some(&hints),
        &[support::eq("__name__", "up")],
    );
    assert!(set.next());
    let mut iter = set.at().unwrap().iterator();
    assert_eq!(iter.next(), mimir_storage::series::ValueType::Float);
    assert_eq!(set.err(), None);
    assert_eq!(stats.load_fetched_series(), 1);
    assert_eq!(stats.load_fetched_index_bytes(), 512);
    assert!(stats.load_fetched_chunks() > 0);
    assert!(stats.load_fetched_chunk_bytes() > 0);
}
