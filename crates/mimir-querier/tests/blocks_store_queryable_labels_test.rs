#![allow(warnings)]

//! Tests for pkg/querier/blocks_store_queryable_test.go (labels/cancel).

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use mimir_querier::blocks_store_queryable::{BlocksStoreClient, BlocksStoreQuerier, QueryError};
use mimir_storage::tsdb_blocks::bucketindex::Blocks;
use prometheus::Registry;
use support::{MockClient, MockFinder, MockStore, StoreReply};
use ulid::Ulid;

const MIN_T: i64 = 10;
const MAX_T: i64 = 20;

struct LabelCase {
    name: &'static str,
    finder_blocks: Blocks,
    finder_err: Option<&'static str>,
    stores: Box<dyn Fn(&Fixture) -> Vec<StoreReply> + Send + Sync>,
    expected_names: Vec<&'static str>,
    expected_values: Vec<&'static str>,
    expected_err: Option<&'static str>,
    metrics: Option<LabelMetrics>,
}

#[derive(Clone, Copy, Debug)]
struct LabelMetrics {
    stores_hit: u64,
    stores_sum: f64,
    refetches: u64,
    refetches_sum: f64,
}

#[derive(Clone)]
struct Fixture {
    block1: Ulid,
    block2: Ulid,
    block3: Ulid,
    block4: Ulid,
    series1: mimir_tsdb::labels::Labels,
    series2: mimir_tsdb::labels::Labels,
}

fn fixture() -> Fixture {
    Fixture {
        block1: Ulid::from_parts(1, 0),
        block2: Ulid::from_parts(2, 0),
        block3: Ulid::from_parts(3, 0),
        block4: Ulid::from_parts(4, 0),
        series1: mimir_tsdb::labels::Labels::from_pairs([
            ("__name__", "test_metric_1"),
            ("series1", "1"),
        ]),
        series2: mimir_tsdb::labels::Labels::from_pairs([
            ("__name__", "test_metric_2"),
            ("series2", "1"),
        ]),
    }
}

fn names_of(series: &[&mimir_tsdb::labels::Labels]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for labels in series {
        for (name, _) in labels.iter() {
            if !out.iter().any(|existing| existing == name) {
                out.push(name.to_string());
            }
        }
    }
    out.sort();
    out
}

fn values_of(name: &str, series: &[&mimir_tsdb::labels::Labels]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for labels in series {
        let value = labels.get(name);
        if !value.is_empty() && !out.iter().any(|existing| existing == value) {
            out.push(value.to_string());
        }
    }
    out.sort();
    out
}

fn client(addr: &str, names: &[String], values: &[String], blocks: &[Ulid]) -> Arc<MockClient> {
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let values: Vec<&str> = values.iter().map(String::as_str).collect();
    Arc::new(MockClient {
        label_names: support::label_names_response(&names, blocks),
        label_values: support::label_values_response(&values, blocks),
        ..MockClient::new(addr)
    })
}

fn client_error(message: &str) -> Arc<MockClient> {
    Arc::new(MockClient {
        label_names_err: Some(QueryError::new(message)),
        label_values_err: Some(QueryError::new(message)),
        ..MockClient::new("1.1.1.1")
    })
}

fn store(entries: Vec<(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)>) -> StoreReply {
    support::store_clients(entries)
}

fn case(
    name: &'static str,
    finder_blocks: Blocks,
    finder_err: Option<&'static str>,
    stores: impl Fn(&Fixture) -> Vec<StoreReply> + Send + Sync + 'static,
    expected_names: Vec<&'static str>,
    expected_values: Vec<&'static str>,
    expected_err: Option<&'static str>,
    metrics: Option<LabelMetrics>,
) -> LabelCase {
    LabelCase {
        name,
        finder_blocks,
        finder_err,
        stores: Box::new(stores),
        expected_names,
        expected_values,
        expected_err,
        metrics,
    }
}

fn label_client(
    addr: &str,
    f: &Fixture,
    series: &[&mimir_tsdb::labels::Labels],
    blocks: &[Ulid],
) -> Arc<MockClient> {
    let names = names_of(series);
    let values = values_of("__name__", series);
    client(addr, &names, &values, blocks)
}

fn one_client_store(
    f: &Fixture,
    series: &[&mimir_tsdb::labels::Labels],
    blocks: &[Ulid],
) -> StoreReply {
    store(vec![(
        label_client("1.1.1.1", f, series, blocks),
        vec![blocks.to_vec()],
    )])
}

fn two_client_store(
    f: &Fixture,
    first: (&str, &[&mimir_tsdb::labels::Labels], Ulid),
    second: (&str, &[&mimir_tsdb::labels::Labels], Ulid),
) -> StoreReply {
    store(vec![
        (
            label_client(first.0, f, first.1, &[first.2]),
            vec![vec![first.2]],
        ),
        (
            label_client(second.0, f, second.1, &[second.2]),
            vec![vec![second.2]],
        ),
    ])
}

fn labels_cases() -> Vec<LabelCase> {
    vec![
        case(
            "no block in the storage matching the query time range",
            Blocks::default(),
            None,
            |_| vec![store(vec![])],
            vec![],
            vec![],
            None,
            None,
        ),
        case(
            "error while finding blocks matching the query time range",
            Blocks::default(),
            Some("unable to find blocks"),
            |_| vec![store(vec![])],
            vec![],
            vec![],
            Some("unable to find blocks"),
            None,
        ),
        case(
            "error while getting clients to query the store-gateway",
            Blocks(vec![support::block(1), support::block(2)]),
            None,
            |_| vec![StoreReply::Err("no client found".into())],
            vec![],
            vec![],
            Some("no client found"),
            None,
        ),
        case(
            "a single store-gateway instance holds the required blocks",
            Blocks(vec![support::block(1), support::block(2)]),
            None,
            |f| vec![one_client_store(f, &[&f.series1, &f.series2], &[f.block1, f.block2])],
            vec!["__name__", "series1", "series2"],
            vec!["test_metric_1", "test_metric_2"],
            None,
            None,
        ),
        case(
            "a single store-gateway instance holds the required blocks split into multiple partitions",
            Blocks(vec![support::block(1), support::block(2)]),
            None,
            |f| {
                vec![store(vec![(
                    label_client("1.1.1.1", f, &[&f.series1, &f.series2], &[f.block1, f.block2]),
                    vec![vec![f.block1], vec![f.block2]],
                )])]
            },
            vec!["__name__", "series1", "series2"],
            vec!["test_metric_1", "test_metric_2"],
            None,
            None,
        ),
        case(
            "a single store-gateway instance holds the required blocks with only non-opaque response hints",
            Blocks(vec![support::block(1), support::block(2)]),
            None,
            |f| vec![one_client_store(f, &[&f.series1, &f.series2], &[f.block1, f.block2])],
            vec!["__name__", "series1", "series2"],
            vec!["test_metric_1", "test_metric_2"],
            None,
            None,
        ),
        case(
            "multiple store-gateway instances holds the required blocks without overlapping series",
            Blocks(vec![support::block(1), support::block(2)]),
            None,
            |f| {
                vec![two_client_store(
                    f,
                    ("1.1.1.1", &[&f.series1], f.block1),
                    ("2.2.2.2", &[&f.series2], f.block2),
                )]
            },
            vec!["__name__", "series1", "series2"],
            vec!["test_metric_1", "test_metric_2"],
            None,
            None,
        ),
        case(
            "multiple store-gateway instances holds the required blocks with overlapping series (single returned series)",
            Blocks(vec![support::block(1), support::block(2)]),
            None,
            |f| {
                vec![two_client_store(
                    f,
                    ("1.1.1.1", &[&f.series1], f.block1),
                    ("2.2.2.2", &[&f.series1], f.block2),
                )]
            },
            vec!["__name__", "series1"],
            vec!["test_metric_1"],
            None,
            None,
        ),
        case(
            "multiple store-gateway instances holds the required blocks with overlapping series (multiple returned series)",
            Blocks(vec![support::block(1), support::block(2), support::block(3)]),
            None,
            |f| {
                vec![store(vec![
                    (
                        label_client("1.1.1.1", f, &[&f.series1, &f.series2], &[f.block1]),
                        vec![vec![f.block1]],
                    ),
                    (
                        label_client("2.2.2.2", f, &[&f.series1], &[f.block2]),
                        vec![vec![f.block2]],
                    ),
                    (
                        label_client("3.3.3.3", f, &[&f.series2], &[f.block3]),
                        vec![vec![f.block3]],
                    ),
                ])]
            },
            vec!["__name__", "series1", "series2"],
            vec!["test_metric_1", "test_metric_2"],
            None,
            Some(LabelMetrics {
                stores_hit: 1,
                stores_sum: 3.0,
                refetches: 1,
                refetches_sum: 0.0,
            }),
        ),
        case(
            "a single store-gateway instance has some missing blocks (consistency check failed)",
            Blocks(vec![support::block(1), support::block(2)]),
            None,
            |f| {
                vec![
                    one_client_store(f, &[&f.series1], &[f.block1]),
                    StoreReply::Err("no store-gateway remaining after exclude".into()),
                ]
            },
            vec![],
            vec![],
            Some("failed to fetch some blocks (err-mimir-store-consistency-check-failed)"),
            None,
        ),
        case(
            "multiple store-gateway instances have some missing blocks (consistency check failed)",
            Blocks(vec![
                support::block(1),
                support::block(2),
                support::block(3),
                support::block(4),
            ]),
            None,
            |f| {
                vec![
                    two_client_store(
                        f,
                        ("1.1.1.1", &[&f.series1], f.block1),
                        ("2.2.2.2", &[&f.series2], f.block2),
                    ),
                    StoreReply::Err("no store-gateway remaining after exclude".into()),
                ]
            },
            vec![],
            vec![],
            Some("failed to fetch some blocks (err-mimir-store-consistency-check-failed)"),
            None,
        ),
        case(
            "multiple store-gateway instances have some missing blocks but queried from a replica during subsequent attempts",
            Blocks(vec![
                support::block(1),
                support::block(2),
                support::block(3),
                support::block(4),
            ]),
            None,
            |f| {
                vec![
                    store(vec![
                        (
                            label_client("1.1.1.1", f, &[&f.series1], &[f.block1]),
                            vec![vec![f.block1, f.block3]],
                        ),
                        (
                            label_client("2.2.2.2", f, &[&f.series2], &[f.block2]),
                            vec![vec![f.block2, f.block4]],
                        ),
                    ]),
                    store(vec![(
                        label_client("3.3.3.3", f, &[&f.series1, &f.series2], &[f.block3]),
                        vec![vec![f.block3, f.block4]],
                    )]),
                    store(vec![(
                        label_client("4.4.4.4", f, &[], &[f.block4]),
                        vec![vec![f.block4]],
                    )]),
                ]
            },
            vec!["__name__", "series1", "series2"],
            vec!["test_metric_1", "test_metric_2"],
            None,
            Some(LabelMetrics {
                stores_hit: 1,
                stores_sum: 4.0,
                refetches: 1,
                refetches_sum: 2.0,
            }),
        ),
        case(
            "multiple store-gateways have the block, but one of them fails to return",
            Blocks(vec![support::block(1)]),
            None,
            |f| {
                vec![
                    store(vec![(
                        client_error("failed to receive from store-gateway"),
                        vec![vec![f.block1]],
                    )]),
                    store(vec![(
                        label_client("2.2.2.2", f, &[&f.series1], &[f.block1]),
                        vec![vec![f.block1]],
                    )]),
                ]
            },
            vec!["__name__", "series1"],
            vec!["test_metric_1"],
            None,
            Some(LabelMetrics {
                stores_hit: 1,
                stores_sum: 2.0,
                refetches: 1,
                refetches_sum: 1.0,
            }),
        ),
        case(
            "unprocessable entity from store-gateway",
            Blocks(vec![support::block(1), support::block(2)]),
            None,
            |_| {
                let client = Arc::new(MockClient {
                    label_names_err: Some(QueryError::from_status(
                        mimir_proto::grpcutilpb::status_with_http_response(
                            &mimir_proto::httpgrpcpb::HttpResponse {
                                code: 422,
                                ..Default::default()
                            },
                            "limit exceeded",
                        ),
                    )),
                    label_values_err: Some(QueryError::from_status(
                        mimir_proto::grpcutilpb::status_with_http_response(
                            &mimir_proto::httpgrpcpb::HttpResponse {
                                code: 422,
                                ..Default::default()
                            },
                            "limit exceeded",
                        ),
                    )),
                    ..MockClient::new("1.1.1.1")
                });
                vec![store(vec![(
                    client,
                    vec![vec![fixture().block1, fixture().block2]],
                )])]
            },
            vec![],
            vec![],
            Some("non-retriable error while fetching label"),
            None,
        ),
    ]
}

fn make_querier(case: &LabelCase, registry: &Registry) -> BlocksStoreQuerier {
    let finder = Arc::new(MockFinder::new(match case.finder_err {
        Some(err) => Err(err.to_string()),
        None => Ok((case.finder_blocks.clone(), Some(support::meta()))),
    }));
    let stores = Arc::new(MockStore::new((case.stores)(&fixture())));
    let mut q = support::single_querier(finder, stores, Some(registry));
    q.min_t = MIN_T;
    q.max_t = MAX_T;
    q
}

fn check_labels_metrics(registry: &Registry, expected: LabelMetrics) {
    let (count, sum) = support::metric_histogram(
        registry,
        "cortex_querier_storegateway_instances_hit_per_query",
    );
    assert_eq!(count, expected.stores_hit);
    assert_eq!(sum, expected.stores_sum);
    let (count, sum) =
        support::metric_histogram(registry, "cortex_querier_storegateway_refetches_per_query");
    assert_eq!(count, expected.refetches);
    assert_eq!(sum, expected.refetches_sum);
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestBlocksStoreQuerier_Labels
#[test]
fn test_blocks_store_querier_labels() {
    for case in labels_cases() {
        for label_values in [false, true] {
            let registry = Registry::new();
            let q = make_querier(&case, &registry);
            let result = if label_values {
                q.label_values(&support::ctx(), "__name__", 0, &[])
            } else {
                q.label_names(&support::ctx(), 0, &[])
            };
            let expected = if label_values {
                &case.expected_values
            } else {
                &case.expected_names
            };
            if let Some(expected_err) = case.expected_err {
                let err = result.err().map(|err| err.to_string()).unwrap_or_default();
                assert!(err.contains(expected_err), "{}: {err}", case.name);
                continue;
            }
            let (actual, warnings) = result.unwrap_or_else(|err| panic!("{}: {err}", case.name));
            assert!(warnings.is_empty(), "{}: {warnings:?}", case.name);
            let expected: Vec<String> = expected.iter().map(|value| (*value).to_string()).collect();
            assert_eq!(
                actual, expected,
                "{} label_values={label_values}",
                case.name
            );
            if let Some(metrics) = case.metrics {
                check_labels_metrics(&registry, metrics);
            }
        }
    }
}

fn cancel_test_querier(
    on_call: Arc<dyn Fn() + Send + Sync>,
    counter: Arc<AtomicUsize>,
) -> (
    BlocksStoreQuerier,
    Registry,
    Arc<mimir_querier::block_streaming::StreamContext>,
) {
    let block = Ulid::from_parts(1, 0);
    let finder = Arc::new(MockFinder::new(Ok((
        Blocks(vec![support::block(1)]),
        Some(support::meta()),
    ))));
    let callback = {
        let on_call = Arc::clone(&on_call);
        let counter = Arc::clone(&counter);
        Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            on_call();
        }) as Arc<dyn Fn() + Send + Sync>
    };
    let client = Arc::new(MockClient {
        remote_addr: "1.1.1.1".into(),
        series: support::SeriesResponseBuilder::default()
            .add_value(support::labels(&[("__name__", "test_metric")]), 10, 1.0)
            .add_blocks(&[block])
            .build(),
        label_names: support::label_names_response(&["__name__"], &[block]),
        label_values: support::label_values_response(&["test_metric"], &[block]),
        on_series: Some(Arc::clone(&callback)),
        on_label_names: Some(Arc::clone(&callback)),
        on_label_values: Some(callback),
        ..MockClient::default()
    });
    let stores = Arc::new(MockStore::new(vec![store(vec![(
        client,
        vec![vec![block]],
    )])]));
    let registry = Registry::new();
    let q = support::single_querier(finder, stores, Some(&registry));
    (
        q,
        registry,
        Arc::new(mimir_querier::block_streaming::StreamContext::background()),
    )
}

fn run_cancel_case(kind: &str) {
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let counter = Arc::new(AtomicUsize::new(0));
    let entered_cb = Arc::clone(&entered);
    let release_cb = Arc::clone(&release);
    let (q, registry, cancellation) = cancel_test_querier(
        Arc::new(move || {
            entered_cb.wait();
            release_cb.wait();
        }),
        Arc::clone(&counter),
    );
    let cancel_thread = {
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        let cancellation = Arc::clone(&cancellation);
        thread::spawn(move || {
            entered.wait();
            cancellation.cancel();
            release.wait();
        })
    };
    let mut ctx = support::ctx();
    ctx.cancellation = cancellation.as_ref().clone();
    let result: Option<String> = match kind {
        "Series" => q
            .select(
                &ctx,
                Some(&support::select_hints()),
                &[support::eq("__name__", "test_metric")],
            )
            .err()
            .map(|err| err.to_string()),
        "LabelNames" => q
            .label_names(&ctx, 0, &[support::eq("__name__", "test_metric")])
            .err()
            .map(|err| err.to_string()),
        "LabelValues" => q
            .label_values(&ctx, "__name__", 0, &[])
            .err()
            .map(|err| err.to_string()),
        _ => panic!("unknown case"),
    };
    cancel_thread.join().unwrap();
    let result = result.unwrap_or_default();
    assert!(result.contains("context canceled"), "{kind}: {result}");
    assert_eq!(counter.load(Ordering::SeqCst), 1, "{kind}");
    assert_eq!(
        support::metric_value(
            &registry,
            "cortex_querier_blocks_consistency_checks_failed_total"
        ),
        0.0,
        "{kind}"
    );
    assert_eq!(
        support::metric_value(&registry, "cortex_querier_blocks_consistency_checks_total"),
        0.0,
        "{kind}"
    );
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestBlocksStoreQuerier_ShouldReturnContextCanceledIfContextWasCanceledWhileRunningRequestOnStoreGateway
#[test]
fn test_blocks_store_querier_should_return_context_canceled_if_context_was_canceled_while_running_request_on_store_gateway(
) {
    for kind in ["Series", "LabelNames", "LabelValues"] {
        run_cancel_case(kind);
    }
}
