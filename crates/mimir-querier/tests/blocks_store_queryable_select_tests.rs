#![allow(warnings)]

//! Tests for pkg/querier/blocks_store_queryable_test.go (Select).

mod support;

use std::sync::Arc;
use std::time::Duration;

use mimir_proto::compat::PromFloatHistogram;
use mimir_querier::blocks_store_queryable::new_store_consistency_check_failed_error;
use mimir_storage::lazyquery::SelectHints;
use mimir_storage::series::{Labels, SeriesSet};
use mimir_storage::tsdb_blocks::bucketindex::{Block, Blocks};
use mimir_tsdb::chunkenc::FloatHistogram;
use prometheus::Registry;
use support::{MockClient, StoreReply};
use ulid::Ulid;

#[derive(Clone, Debug, PartialEq)]
enum ExpectedValue {
    Float(i64, f64),
    FloatHistogram(i64, PromFloatHistogram),
}

#[derive(Clone, Debug, PartialEq)]
struct ExpectedSeries {
    labels: Labels,
    values: Vec<ExpectedValue>,
}

fn read_series(set: &mut dyn SeriesSet) -> Vec<ExpectedSeries> {
    let mut out = Vec::new();
    while set.next() {
        let Some(series) = set.at() else { continue };
        let mut iter = series.iterator();
        let mut values = Vec::new();
        loop {
            match iter.next() {
                mimir_storage::series::ValueType::None => break,
                mimir_storage::series::ValueType::Float => {
                    values.push(ExpectedValue::Float(iter.at().0, iter.at().1));
                }
                mimir_storage::series::ValueType::FloatHistogram => {
                    let (t, h) = iter.at_float_histogram();
                    values.push(ExpectedValue::FloatHistogram(t, h));
                }
                other => panic!("unexpected value type {other:?}"),
            }
        }
        assert_eq!(iter.err(), None);
        out.push(ExpectedSeries {
            labels: series.labels(),
            values,
        });
    }
    out
}

fn series_labels(metric: &str, series: Option<&str>) -> Labels {
    match series {
        Some(series) => Labels::from_pairs([("__name__", metric), ("series", series)]),
        None => Labels::from_pairs([("__name__", metric)]),
    }
}

fn float_series(labels: Labels, values: &[(i64, f64)]) -> ExpectedSeries {
    ExpectedSeries {
        labels,
        values: values
            .iter()
            .map(|(t, v)| ExpectedValue::Float(*t, *v))
            .collect(),
    }
}

fn metric_value(registry: &Registry, name: &str) -> f64 {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == name)
        .and_then(|family| family.get_metric().first())
        .map(|metric| metric.get_counter().get_value())
        .unwrap_or(0.0)
}

fn consistency_counts(registry: &Registry) -> (f64, f64) {
    (
        metric_value(registry, "cortex_querier_blocks_consistency_checks_total"),
        metric_value(
            registry,
            "cortex_querier_blocks_consistency_checks_failed_total",
        ),
    )
}

fn generate_test_histogram(i: i64) -> FloatHistogram {
    mimir_tsdb::chunkenc::Histogram {
        count: (12 + i * 9) as u64,
        zero_count: (2 + i) as u64,
        zero_threshold: 0.001,
        sum: 18.4 * (i + 1) as f64,
        schema: 1,
        positive_spans: vec![
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            },
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_buckets: vec![i + 1, 1, -1, 0],
        negative_spans: vec![
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            },
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_buckets: vec![i + 1, 1, -1, 0],
        ..Default::default()
    }
    .to_float()
}

fn prom_fh(h: &FloatHistogram) -> PromFloatHistogram {
    PromFloatHistogram {
        counter_reset_hint: h.counter_reset_hint as i32,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|span| mimir_proto::compat::PromSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|span| mimir_proto::compat::PromSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

struct SelectCase {
    name: &'static str,
    finder_blocks: Blocks,
    finder_err: Option<&'static str>,
    stores: Vec<StoreReply>,
    limiter: (usize, usize, usize, usize),
    expected: Result<Vec<ExpectedSeries>, String>,
    expected_err_contains: Option<String>,
    expected_series_count: u64,
    expected_chunks_count: u64,
    query_shard: Option<&'static str>,
    metrics: Option<SelectMetrics>,
}

#[derive(Clone, Debug)]
struct SelectMetrics {
    found: f64,
    queried: f64,
    incompatible: f64,
    chunks: f64,
    stores_hit_count: u64,
    stores_hit_sum: f64,
    refetches_count: u64,
    refetches_sum: f64,
    checks: (f64, f64),
}

fn mock_client(
    addr: &str,
    responses: Vec<mimir_proto::storepb::SeriesResponse>,
) -> Arc<MockClient> {
    Arc::new(MockClient {
        remote_addr: addr.to_string(),
        series: responses,
        ..Default::default()
    })
}

fn store_with(
    clients: Vec<(
        Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreClient>,
        Vec<Vec<Ulid>>,
    )>,
) -> StoreReply {
    support::store_clients(clients)
}

fn select_case() -> SelectCase {
    SelectCase {
        name: "",
        finder_blocks: Blocks::default(),
        finder_err: None,
        stores: Vec::new(),
        limiter: (0, 0, 0, 0),
        expected: Ok(Vec::new()),
        expected_err_contains: None,
        expected_series_count: 0,
        expected_chunks_count: 0,
        query_shard: None,
        metrics: None,
    }
}

fn metric_name_labels(name: &str) -> Labels {
    Labels::from_pairs([("__name__", name)])
}

fn run_select_case(case: SelectCase) {
    let registry = Registry::new();
    let finder = Arc::new(support::MockFinder::new(match case.finder_err {
        Some(err) => Err(err.to_string()),
        None => Ok((case.finder_blocks.clone(), Some(support::meta()))),
    }));
    let mut ctx = support::ctx_with_limiter(
        case.limiter.0,
        case.limiter.1,
        case.limiter.2,
        case.limiter.3,
    );
    ctx.stats = Arc::new(mimir_querier::stats::SafeStats::default());
    let mut q = support::mock_querier(
        finder,
        Arc::new(support::MockStore::new(case.stores)),
        Some(&registry),
        10,
        20,
        Duration::ZERO,
        Duration::ZERO,
    );
    q.dynamic_replication =
        Arc::new(mimir_storegateway::dynamic_replication::NopDynamicReplication::new(15));
    let mut matchers = vec![support::eq("__name__", "test_metric")];
    if let Some(shard) = case.query_shard {
        matchers.push(support::eq("__query_shard__", shard));
    }
    let hints = SelectHints {
        start: 10,
        end: 20,
        ..SelectHints::default()
    };
    let mut set = q.select(&ctx, Some(&hints), &matchers);
    match &case.expected {
        Ok(expected) => {
            assert_eq!(set.err(), None, "{}", case.name);
            assert!(set.warnings().is_empty(), "{}", case.name);
            let actual = read_series(set.as_mut());
            assert_eq!(&actual, expected, "{}", case.name);
            assert_eq!(
                ctx.stats.load_fetched_series(),
                case.expected_series_count,
                "{}: series",
                case.name
            );
            assert_eq!(
                ctx.stats.load_fetched_chunks(),
                case.expected_chunks_count,
                "{}: chunks",
                case.name
            );
        }
        Err(expected_err) => {
            if let Some(err) = set.err() {
                let err = err.to_string();
                assert!(err.contains(expected_err.as_str()), "{}: {err}", case.name);
                if let Some(expected) = &case.expected_err_contains {
                    assert!(err.contains(expected.as_str()), "{}: {err}", case.name);
                }
                assert!(!set.next(), "{}", case.name);
                assert!(set.warnings().is_empty(), "{}", case.name);
            } else {
                // In case of streaming, the error can happen during iteration
                // (mirrors Go blocks_store_queryable_test.go:1776-1789).
                let mut err = String::new();
                while set.next() {
                    if let Some(series) = set.at() {
                        let mut iter = series.iterator();
                        while iter.next() != mimir_storage::series::ValueType::None {}
                        if let Some(iter_err) = iter.err() {
                            err = iter_err.to_string();
                            break;
                        }
                    }
                }
                assert!(
                    err.to_string().contains(expected_err.as_str()),
                    "{}: {err}",
                    case.name
                );
                if let Some(expected) = &case.expected_err_contains {
                    assert!(
                        err.to_string().contains(expected.as_str()),
                        "{}: {err}",
                        case.name
                    );
                }
            }
        }
    }
    if let Some(metrics) = case.metrics {
        let actual = (
            metric_value(&registry, "cortex_querier_blocks_found_total"),
            metric_value(&registry, "cortex_querier_blocks_queried_total"),
            metric_value(
                &registry,
                "cortex_querier_blocks_with_compactor_shard_but_incompatible_query_shard_total",
            ),
            metric_value(&registry, "cortex_querier_query_storegateway_chunks_total"),
            support::metric_histogram(
                &registry,
                "cortex_querier_storegateway_instances_hit_per_query",
            ),
            support::metric_histogram(&registry, "cortex_querier_storegateway_refetches_per_query"),
            consistency_counts(&registry),
        );
        let expected = (
            metrics.found,
            metrics.queried,
            metrics.incompatible,
            metrics.chunks,
            (metrics.stores_hit_count, metrics.stores_hit_sum),
            (metrics.refetches_count, metrics.refetches_sum),
            metrics.checks,
        );
        assert_eq!(actual, expected, "{}", case.name);
    }
}

fn add_metrics(
    found: f64,
    queried: f64,
    incompatible: f64,
    chunks: f64,
    stores_hit: (u64, f64),
    refetches: (u64, f64),
    checks: (f64, f64),
) -> Option<SelectMetrics> {
    Some(SelectMetrics {
        found,
        queried,
        incompatible,
        chunks,
        stores_hit_count: stores_hit.0,
        stores_hit_sum: stores_hit.1,
        refetches_count: refetches.0,
        refetches_sum: refetches.1,
        checks,
    })
}

// Upstream: pkg/querier/blocks_store_queryable_test.go::TestBlocksStoreQuerier_Select
#[test]
fn test_blocks_store_querier_select() {
    let block1 = Ulid::from_parts(1, 0);
    let block2 = Ulid::from_parts(2, 0);
    let block3 = Ulid::from_parts(3, 0);
    let block4 = Ulid::from_parts(4, 0);
    let metric = metric_name_labels("test_metric");
    let series1 = series_labels("test_metric", Some("1"));
    let series2 = series_labels("test_metric", Some("2"));
    let min = 10;
    let max = 20;
    let hints = SelectHints {
        start: min,
        end: max,
        ..SelectHints::default()
    };
    let _ = hints;

    let mut cases: Vec<SelectCase> = Vec::new();
    cases.push(SelectCase {
        name: "no block in the storage matching the query time range",
        ..select_case()
    });
    cases.push(SelectCase {
        name: "error while finding blocks matching the query time range",
        finder_err: Some("unable to find blocks"),
        expected: Err("unable to find blocks".to_string()),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "error while getting clients to query the store-gateway",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![support::StoreReply::Err("no client found".into())],
        expected: Err("no client found".to_string()),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "a single store-gateway instance holds the required blocks (single returned series)",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                support::SeriesResponseBuilder::default()
                    .add_value(metric.clone(), min, 1.0)
                    .add_value(metric.clone(), min + 1, 2.0)
                    .add_blocks(&[block1, block2])
                    .add_fetched_index_bytes(50)
                    .build(),
            ),
            vec![vec![block1, block2]],
        )])],
        expected: Ok(vec![float_series(
            metric.clone(),
            &[(min, 1.0), (min + 1, 2.0)],
        )]),
        expected_series_count: 2,
        expected_chunks_count: 2,
        metrics: add_metrics(2.0, 2.0, 0.0, 2.0, (1, 1.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "a single store-gateway instance holds the required blocks split into multiple partitions",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client("1.1.1.1", support::SeriesResponseBuilder::default()
                .add_value(metric.clone(), min, 1.0)
                .add_value(metric.clone(), min + 1, 2.0)
                .add_blocks(&[block1, block2])
                .add_fetched_index_bytes(50)
                .build()),
            vec![vec![block1], vec![block2]],
        )])],
        expected: Ok(vec![float_series(metric.clone(), &[(min, 1.0), (min + 1, 2.0)])]),
        expected_series_count: 4,
        expected_chunks_count: 4,
        ..select_case()
    });
    cases.push(SelectCase {
        name: "a single store-gateway instance holds the required blocks (single returned series) - multiple chunks per series for stats",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client("1.1.1.1", support::SeriesResponseBuilder::default()
                .add_chunks(metric.clone(), vec![
                    support::xor_chunk(&[(min, 1.0)]),
                    support::xor_chunk(&[(min + 1, 2.0)]),
                ])
                .add_blocks(&[block1, block2])
                .add_fetched_index_bytes(50)
                .build()),
            vec![vec![block1, block2]],
        )])],
        expected: Ok(vec![float_series(metric.clone(), &[(min, 1.0), (min + 1, 2.0)])]),
        expected_series_count: 1,
        expected_chunks_count: 2,
        metrics: add_metrics(2.0, 2.0, 0.0, 2.0, (1, 1.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });
    cases.push(SelectCase {
        name:
            "a single store-gateway instance holds the required blocks (multiple returned series)",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                support::SeriesResponseBuilder::default()
                    .add_value(series1.clone(), min, 1.0)
                    .add_value(series1.clone(), min + 1, 2.0)
                    .add_value(series2.clone(), min, 3.0)
                    .add_blocks(&[block1, block2])
                    .build(),
            ),
            vec![vec![block1, block2]],
        )])],
        expected: Ok(vec![
            float_series(series1.clone(), &[(min, 1.0), (min + 1, 2.0)]),
            float_series(series2.clone(), &[(min, 3.0)]),
        ]),
        expected_series_count: 3,
        expected_chunks_count: 3,
        metrics: add_metrics(2.0, 2.0, 0.0, 3.0, (1, 1.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "multiple store-gateway instances holds the required blocks without overlapping series (single returned series)",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![
            (mock_client("1.1.1.1", support::SeriesResponseBuilder::default()
                .add_value(metric.clone(), min, 1.0).add_blocks(&[block1]).build()), vec![vec![block1]]),
            (mock_client("2.2.2.2", support::SeriesResponseBuilder::default()
                .add_value(metric.clone(), min + 1, 2.0).add_blocks(&[block2]).build()), vec![vec![block2]]),
        ])],
        expected: Ok(vec![float_series(metric.clone(), &[(min, 1.0), (min + 1, 2.0)])]),
        expected_series_count: 2,
        expected_chunks_count: 2,
        metrics: add_metrics(2.0, 2.0, 0.0, 2.0, (1, 2.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });

    cases.push(SelectCase {
        name: "multiple store-gateway instances holds the required blocks with overlapping series (single returned series)",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![
            (mock_client("1.1.1.1", support::SeriesResponseBuilder::default()
                .add_value(metric.clone(), min + 1, 2.0).add_blocks(&[block1]).build()), vec![vec![block1]]),
            (mock_client("2.2.2.2", support::SeriesResponseBuilder::default()
                .add_value(metric.clone(), min, 1.0)
                .add_value(metric.clone(), min + 1, 2.0).add_blocks(&[block2]).build()), vec![vec![block2]]),
        ])],
        expected: Ok(vec![float_series(metric.clone(), &[(min, 1.0), (min + 1, 2.0)])]),
        expected_series_count: 3,
        expected_chunks_count: 3,
        metrics: add_metrics(2.0, 2.0, 0.0, 3.0, (1, 2.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "multiple store-gateway instances holds the required blocks with overlapping series (multiple returned series)",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![
            (mock_client("1.1.1.1", support::SeriesResponseBuilder::default()
                .add_value(series1.clone(), min + 1, 2.0)
                .add_value(series2.clone(), min, 1.0).add_blocks(&[block1]).build()), vec![vec![block1]]),
            (mock_client("2.2.2.2", support::SeriesResponseBuilder::default()
                .add_value(series1.clone(), min, 1.0)
                .add_value(series1.clone(), min + 1, 2.0).add_blocks(&[block2]).build()), vec![vec![block2]]),
            (mock_client("3.3.3.3", support::SeriesResponseBuilder::default()
                .add_value(series2.clone(), min, 1.0)
                .add_value(series2.clone(), min + 1, 3.0).add_blocks(&[block3]).build()), vec![vec![block3]]),
        ])],
        expected: Ok(vec![
            float_series(series1.clone(), &[(min, 1.0), (min + 1, 2.0)]),
            float_series(series2.clone(), &[(min, 1.0), (min + 1, 3.0)]),
        ]),
        expected_series_count: 6,
        expected_chunks_count: 6,
        metrics: add_metrics(2.0, 2.0, 0.0, 6.0, (1, 3.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "a single store-gateway instance returns no response implies querying another instance for the same blocks (consistency check passed)",
        finder_blocks: Blocks(vec![support::block(1)]),
        stores: vec![
            store_with(vec![(mock_client("1.1.1.1", Vec::new()), vec![vec![block1]])]),
            store_with(vec![(mock_client("2.2.2.2", vec![
                support::hints_response(&[block1]),
                support::end_of_series_stream(),
                support::streaming_chunks_estimate(0),
            ]), vec![vec![block1]])]),
        ],
        expected: Ok(Vec::new()),
        expected_series_count: 0,
        expected_chunks_count: 0,
        metrics: add_metrics(1.0, 1.0, 0.0, 0.0, (1, 2.0), (1, 1.0), (1.0, 0.0)),
        ..select_case()
    });
    let consistency_err = new_store_consistency_check_failed_error(&[block1]).to_string();
    cases.push(SelectCase {
        name: "two store-gateway instances returning no response causes consistency check to fail",
        finder_blocks: Blocks(vec![support::block(1)]),
        stores: vec![
            store_with(vec![(
                mock_client("1.1.1.1", Vec::new()),
                vec![vec![block1]],
            )]),
            store_with(vec![(
                mock_client("2.2.2.2", Vec::new()),
                vec![vec![block1]],
            )]),
            support::StoreReply::Err("no store-gateway remaining after exclude".into()),
        ],
        expected: Err("failed to fetch some blocks".to_string()),
        expected_err_contains: Some(consistency_err),
        metrics: add_metrics(1.0, 1.0, 0.0, 0.0, (0, 0.0), (0, 0.0), (1.0, 1.0)),
        ..select_case()
    });
    let consistency_err = new_store_consistency_check_failed_error(&[block2]).to_string();
    cases.push(SelectCase {
        name: "a single store-gateway instance has some missing blocks (consistency check failed)",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![
            store_with(vec![(
                mock_client(
                    "1.1.1.1",
                    support::SeriesResponseBuilder::default()
                        .add_value(series1.clone(), min, 1.0)
                        .add_value(series1.clone(), min + 1, 2.0)
                        .add_blocks(&[block1])
                        .build(),
                ),
                vec![vec![block1]],
            )]),
            support::StoreReply::Err("no store-gateway remaining after exclude".into()),
        ],
        expected: Err("failed to fetch some blocks".to_string()),
        expected_err_contains: Some(consistency_err),
        metrics: add_metrics(2.0, 2.0, 0.0, 0.0, (0, 0.0), (0, 0.0), (1.0, 1.0)),
        ..select_case()
    });
    let consistency_err = new_store_consistency_check_failed_error(&[block3, block4]).to_string();
    cases.push(SelectCase {
        name:
            "multiple store-gateway instances have some missing blocks (consistency check failed)",
        finder_blocks: Blocks(vec![
            support::block(1),
            support::block(2),
            support::block(3),
            support::block(4),
        ]),
        stores: vec![
            store_with(vec![
                (
                    mock_client(
                        "1.1.1.1",
                        support::SeriesResponseBuilder::default()
                            .add_value(metric.clone(), min + 1, 2.0)
                            .add_blocks(&[block1])
                            .build(),
                    ),
                    vec![vec![block1]],
                ),
                (
                    mock_client(
                        "2.2.2.2",
                        support::SeriesResponseBuilder::default()
                            .add_value(metric.clone(), min + 1, 2.0)
                            .add_blocks(&[block2])
                            .build(),
                    ),
                    vec![vec![block2]],
                ),
            ]),
            support::StoreReply::Err("no store-gateway remaining after exclude".into()),
        ],
        expected: Err("failed to fetch some blocks".to_string()),
        expected_err_contains: Some(consistency_err),
        metrics: add_metrics(4.0, 4.0, 0.0, 0.0, (0, 0.0), (0, 0.0), (1.0, 1.0)),
        ..select_case()
    });

    cases.push(SelectCase {
        name: "multiple store-gateway instances have some missing blocks but queried from a replica during subsequent attempts",
        finder_blocks: Blocks(vec![support::block(1), support::block(2), support::block(3), support::block(4)]),
        stores: vec![
            store_with(vec![
                (mock_client("1.1.1.1", support::SeriesResponseBuilder::default()
                    .add_value(series1.clone(), min, 1.0).add_blocks(&[block1]).build()), vec![vec![block1, block3]]),
                (mock_client("2.2.2.2", support::SeriesResponseBuilder::default()
                    .add_value(series2.clone(), min, 2.0).add_blocks(&[block2]).build()), vec![vec![block2, block4]]),
            ]),
            store_with(vec![(mock_client("3.3.3.3", support::SeriesResponseBuilder::default()
                .add_value(series1.clone(), min + 1, 2.0).add_blocks(&[block3]).build()), vec![vec![block3, block4]])]),
            store_with(vec![(mock_client("4.4.4.4", support::SeriesResponseBuilder::default()
                .add_value(series2.clone(), min + 1, 3.0).add_blocks(&[block4]).build()), vec![vec![block4]])]),
        ],
        expected: Ok(vec![
            float_series(series1.clone(), &[(min, 1.0), (min + 1, 2.0)]),
            float_series(series2.clone(), &[(min, 2.0), (min + 1, 3.0)]),
        ]),
        expected_series_count: 4,
        expected_chunks_count: 4,
        metrics: add_metrics(4.0, 4.0, 0.0, 4.0, (1, 4.0), (1, 2.0), (1.0, 0.0)),
        ..select_case()
    });
    let failing_client = |addr: &str| {
        Arc::new(support::MockClient {
            remote_addr: addr.to_string(),
            series_err: Some(mimir_querier::blocks_store_queryable::QueryError::new(
                "failed to receive from store-gateway",
            )),
            ..Default::default()
        })
    };
    cases.push(SelectCase {
        name: "more than 3 store-gateway instances have some missing blocks but queried from a replica during subsequent attempts",
        finder_blocks: Blocks(vec![support::block(1)]),
        stores: vec![
            store_with(vec![(failing_client("1.1.1.1"), vec![vec![block1]])]),
            store_with(vec![(failing_client("2.2.2.2"), vec![vec![block1]])]),
            store_with(vec![(failing_client("3.3.3.3"), vec![vec![block1]])]),
            store_with(vec![(failing_client("4.4.4.4"), vec![vec![block1]])]),
            store_with(vec![(failing_client("5.5.5.5"), vec![vec![block1]])]),
            store_with(vec![(mock_client("6.6.6.6", support::SeriesResponseBuilder::default()
                .add_value(series1.clone(), min, 2.0).add_blocks(&[block1]).build()), vec![vec![block1]])]),
        ],
        expected: Ok(vec![float_series(series1.clone(), &[(min, 2.0)])]),
        expected_series_count: 1,
        expected_chunks_count: 1,
        metrics: add_metrics(1.0, 1.0, 0.0, 1.0, (1, 6.0), (1, 5.0), (1.0, 0.0)),
        ..select_case()
    });

    let many = |labels: Labels, t: i64, v: f64| {
        support::SeriesResponseBuilder::default().add_value(labels, t, v)
    };
    cases.push(SelectCase {
        name: "max chunks per query limit greater then the number of chunks fetched",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                many(series1.clone(), min, 1.0)
                    .add_value(series1.clone(), min + 1, 2.0)
                    .add_blocks(&[block1, block2])
                    .build(),
            ),
            vec![vec![block1, block2]],
        )])],
        expected: Ok(vec![float_series(
            series1.clone(),
            &[(min, 1.0), (min + 1, 2.0)],
        )]),
        expected_series_count: 2,
        expected_chunks_count: 2,
        metrics: add_metrics(2.0, 2.0, 0.0, 2.0, (1, 1.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "max chunks per query limit hit while fetching chunks at first attempt",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                many(series1.clone(), min, 1.0)
                    .add_value(series1.clone(), min + 1, 2.0)
                    .add_blocks(&[block1, block2])
                    .build(),
            ),
            vec![vec![block1, block2]],
        )])],
        limiter: (0, 0, 1, 0),
        expected: Err("the query exceeded the maximum number of chunks".to_string()),
        expected_series_count: 1,
        expected_chunks_count: 0,
        metrics: add_metrics(2.0, 2.0, 0.0, 2.0, (1, 1.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "max estimated chunks per query limit hit while fetching chunks",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                many(series1.clone(), min, 1.0)
                    .add_value(series1.clone(), min + 1, 2.0)
                    .add_blocks(&[block1, block2])
                    .build(),
            ),
            vec![vec![block1, block2]],
        )])],
        limiter: (0, 0, 0, 1),
        expected: Err(
            "the estimated number of chunks for the query exceeded the maximum allowed".to_string(),
        ),
        expected_series_count: 1,
        expected_chunks_count: 0,
        metrics: add_metrics(2.0, 2.0, 0.0, 0.0, (1, 1.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "max chunks per query limit hit while fetching chunks during subsequent attempts",
        finder_blocks: Blocks(vec![
            support::block(1),
            support::block(2),
            support::block(3),
            support::block(4),
        ]),
        stores: vec![
            store_with(vec![
                (
                    mock_client(
                        "1.1.1.1",
                        support::SeriesResponseBuilder::default()
                            .add_value(series1.clone(), min, 1.0)
                            .add_blocks(&[block1])
                            .build(),
                    ),
                    vec![vec![block1, block3]],
                ),
                (
                    mock_client(
                        "2.2.2.2",
                        support::SeriesResponseBuilder::default()
                            .add_value(series2.clone(), min, 2.0)
                            .add_blocks(&[block2])
                            .build(),
                    ),
                    vec![vec![block2, block4]],
                ),
            ]),
            store_with(vec![(
                mock_client(
                    "3.3.3.3",
                    support::SeriesResponseBuilder::default()
                        .add_value(series1.clone(), min + 1, 2.0)
                        .add_blocks(&[block3])
                        .build(),
                ),
                vec![vec![block3, block4]],
            )]),
            store_with(vec![(
                mock_client(
                    "4.4.4.4",
                    support::SeriesResponseBuilder::default()
                        .add_value(series2.clone(), min + 1, 3.0)
                        .add_blocks(&[block4])
                        .build(),
                ),
                vec![vec![block4]],
            )]),
        ],
        limiter: (0, 0, 3, 0),
        expected: Err("the query exceeded the maximum number of chunks".to_string()),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "max series per query limit hit while fetching chunks",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                support::SeriesResponseBuilder::default()
                    .add_value(series1.clone(), min, 1.0)
                    .add_value(series2.clone(), min + 1, 2.0)
                    .add_blocks(&[block1, block2])
                    .build(),
            ),
            vec![vec![block1, block2]],
        )])],
        limiter: (1, 0, 0, 0),
        expected: Err("the query exceeded the maximum number of series".to_string()),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "max chunk bytes per query limit hit while fetching chunks",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                many(series1.clone(), min, 1.0)
                    .add_value(series1.clone(), min + 1, 2.0)
                    .add_blocks(&[block1, block2])
                    .build(),
            ),
            vec![vec![block1, block2]],
        )])],
        limiter: (0, 8, 0, 0),
        expected: Err("the query exceeded the aggregated chunks size limit".to_string()),
        ..select_case()
    });

    let histogram_series = |metric: &str| metric_name_labels(metric);
    let _ = histogram_series;
    cases.push(SelectCase {
        name: "blocks with non-matching shard are filtered out",
        finder_blocks: Blocks(vec![
            Block {
                compactor_shard_id: "1_of_4".into(),
                ..support::block(1)
            },
            Block {
                compactor_shard_id: "2_of_4".into(),
                ..support::block(2)
            },
            Block {
                compactor_shard_id: "3_of_4".into(),
                ..support::block(3)
            },
            Block {
                compactor_shard_id: "4_of_4".into(),
                ..support::block(4)
            },
        ]),
        query_shard: Some("2_of_4"),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                many(metric.clone(), min, 1.0)
                    .add_value(metric.clone(), min + 1, 2.0)
                    .add_blocks(&[block2])
                    .build(),
            ),
            vec![vec![block2]],
        )])],
        expected: Ok(vec![float_series(
            metric.clone(),
            &[(min, 1.0), (min + 1, 2.0)],
        )]),
        expected_series_count: 2,
        expected_chunks_count: 2,
        metrics: add_metrics(4.0, 1.0, 0.0, 2.0, (1, 1.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });
    cases.push(SelectCase {
        name: "all blocks are queried if shards don't match",
        finder_blocks: Blocks(vec![
            Block {
                compactor_shard_id: "1_of_4".into(),
                ..support::block(1)
            },
            Block {
                compactor_shard_id: "2_of_4".into(),
                ..support::block(2)
            },
            Block {
                compactor_shard_id: "3_of_4".into(),
                ..support::block(3)
            },
            Block {
                compactor_shard_id: "4_of_4".into(),
                ..support::block(4)
            },
        ]),
        query_shard: Some("3_of_5"),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                many(metric.clone(), min, 1.0)
                    .add_value(metric.clone(), min + 1, 2.0)
                    .add_blocks(&[block1, block2, block3, block4])
                    .build(),
            ),
            vec![vec![block1, block2, block3, block4]],
        )])],
        expected: Ok(vec![float_series(
            metric.clone(),
            &[(min, 1.0), (min + 1, 2.0)],
        )]),
        expected_series_count: 2,
        expected_chunks_count: 2,
        metrics: add_metrics(4.0, 4.0, 4.0, 2.0, (1, 1.0), (1, 0.0), (1.0, 0.0)),
        ..select_case()
    });
    let failing_client = |addr: &str| {
        Arc::new(support::MockClient {
            remote_addr: addr.to_string(),
            series_err: Some(mimir_querier::blocks_store_queryable::QueryError::new(
                "failed to receive from store-gateway",
            )),
            ..Default::default()
        })
    };
    cases.push(SelectCase {
        name: "multiple store-gateways have the block, but one of them fails to return",
        finder_blocks: Blocks(vec![support::block(1)]),
        stores: vec![
            store_with(vec![(failing_client("1.1.1.1"), vec![vec![block1]])]),
            store_with(vec![(
                mock_client(
                    "2.2.2.2",
                    support::SeriesResponseBuilder::default()
                        .add_value(series1.clone(), min, 2.0)
                        .add_blocks(&[block1])
                        .build(),
                ),
                vec![vec![block1]],
            )]),
        ],
        expected: Ok(vec![float_series(series1.clone(), &[(min, 2.0)])]),
        expected_series_count: 1,
        expected_chunks_count: 1,
        metrics: add_metrics(1.0, 1.0, 0.0, 1.0, (1, 2.0), (1, 1.0), (1.0, 0.0)),
        ..select_case()
    });
    let fh = |i: i64| generate_test_histogram(i);
    let set_not_counter_reset = |mut h: FloatHistogram| {
        h.counter_reset_hint = mimir_tsdb::chunkenc::CounterResetHint::NotCounterReset;
        h
    };
    let _ = (&fh, &set_not_counter_reset);
    cases.push(SelectCase {
        name: "histograms with counter resets in overlapping chunks",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                support::SeriesResponseBuilder::default()
                    .add_float_histogram_samples(
                        metric.clone(),
                        &[(min + 1, fh(40)), (min + 7, fh(50))],
                    )
                    .add_float_histogram_samples(
                        metric.clone(),
                        &[
                            (min + 2, fh(20)),
                            (min + 3, fh(60)),
                            (min + 4, fh(70)),
                            (min + 5, fh(80)),
                            (min + 6, fh(90)),
                        ],
                    )
                    .add_blocks(&[block1, block2])
                    .add_fetched_index_bytes(50)
                    .build(),
            ),
            vec![vec![block1, block2]],
        )])],
        expected: Ok(vec![ExpectedSeries {
            labels: metric.clone(),
            values: vec![
                ExpectedValue::FloatHistogram(min + 1, prom_fh(&fh(40))),
                ExpectedValue::FloatHistogram(min + 2, prom_fh(&fh(20))),
                ExpectedValue::FloatHistogram(min + 3, prom_fh(&set_not_counter_reset(fh(60)))),
                ExpectedValue::FloatHistogram(min + 4, prom_fh(&set_not_counter_reset(fh(70)))),
                ExpectedValue::FloatHistogram(min + 5, prom_fh(&set_not_counter_reset(fh(80)))),
                ExpectedValue::FloatHistogram(min + 6, prom_fh(&set_not_counter_reset(fh(90)))),
                ExpectedValue::FloatHistogram(min + 7, prom_fh(&fh(50))),
            ],
        }]),
        expected_series_count: 2,
        expected_chunks_count: 2,
        ..select_case()
    });
    cases.push(SelectCase {
        name: "histograms with counter resets with partially matching chunks",
        finder_blocks: Blocks(vec![support::block(1), support::block(2)]),
        stores: vec![store_with(vec![(
            mock_client(
                "1.1.1.1",
                support::SeriesResponseBuilder::default()
                    .add_float_histogram_samples(metric.clone(), &[(min + 1, fh(40))])
                    .add_float_histogram_samples(metric.clone(), &[(min + 3, fh(20))])
                    .add_float_histogram_samples(metric.clone(), &[(min + 1, fh(40))])
                    .add_float_histogram_samples(metric.clone(), &[(min + 2, fh(30))])
                    .add_float_histogram_samples(metric.clone(), &[(min + 3, fh(20))])
                    .add_blocks(&[block1, block2])
                    .add_fetched_index_bytes(50)
                    .build(),
            ),
            vec![vec![block1, block2]],
        )])],
        expected: Ok(vec![ExpectedSeries {
            labels: metric.clone(),
            values: vec![
                ExpectedValue::FloatHistogram(min + 1, prom_fh(&fh(40))),
                ExpectedValue::FloatHistogram(min + 2, prom_fh(&fh(30))),
                ExpectedValue::FloatHistogram(min + 3, prom_fh(&fh(20))),
            ],
        }]),
        expected_series_count: 5,
        expected_chunks_count: 5,
        ..select_case()
    });

    for case in cases {
        run_select_case(case);
    }
}

#[test]
fn test_blocks_store_querier_multi_selector_starts_each_stream_reader_once() {
    use std::collections::{HashSet, VecDeque};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::thread::ThreadId;

    use mimir_proto::storepb::{
        LabelNamesRequest, LabelNamesResponse, LabelValuesRequest, LabelValuesResponse,
        SearchLabelNamesRequest, SearchLabelValuesRequest, SeriesRequest, SeriesResponse,
    };
    use mimir_querier::blocks_store_queryable::{
        BlocksStoreClient, BlocksStoreQueryContext, QueryError, SearchStream, SeriesStream,
    };
    use mimir_tsdb::matcher::{LabelMatcher, MatchType};

    struct CountingStream {
        responses: VecDeque<SeriesResponse>,
        post_eos: bool,
        in_flight: Arc<AtomicUsize>,
        bg_threads: Arc<Mutex<HashSet<ThreadId>>>,
    }

    impl SeriesStream for CountingStream {
        fn recv(&mut self) -> Result<Option<SeriesResponse>, QueryError> {
            if self.post_eos {
                let prev = self.in_flight.fetch_add(1, Ordering::SeqCst);
                assert_eq!(prev, 0, "duplicate background thread polled same stream");
                self.bg_threads
                    .lock()
                    .unwrap()
                    .insert(std::thread::current().id());
                std::thread::sleep(Duration::from_millis(5));
                let next = self.responses.pop_front();
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                return Ok(next);
            }
            let next = self.responses.pop_front();
            if let Some(mimir_proto::storepb::SeriesResponse {
                result:
                    Some(mimir_proto::storepb::series_response::Result::StreamingSeries(ref batch)),
            }) = next
            {
                if batch.is_end_of_series_stream {
                    self.post_eos = true;
                }
            }
            Ok(next)
        }
    }

    struct MultiSelectorClient {
        block_id: Ulid,
        per_call_threads: Arc<Mutex<Vec<Arc<Mutex<HashSet<ThreadId>>>>>>,
        call_count: AtomicUsize,
    }

    impl BlocksStoreClient for MultiSelectorClient {
        fn series(
            &self,
            _request: SeriesRequest,
            _ctx: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<Box<dyn SeriesStream>, QueryError> {
            let call = self.call_count.fetch_add(1, Ordering::SeqCst);
            let label = series_labels(&format!("metric_{call}"), None);
            let responses: VecDeque<_> = support::SeriesResponseBuilder::default()
                .add_value(label.clone(), support::MIN_T, 10.0 + call as f64)
                .add_value(label, support::MIN_T + 1, 20.0 + call as f64)
                .add_blocks(&[self.block_id])
                .build()
                .into();
            let threads = Arc::new(Mutex::new(HashSet::new()));
            self.per_call_threads
                .lock()
                .unwrap()
                .push(Arc::clone(&threads));
            Ok(Box::new(CountingStream {
                responses,
                post_eos: false,
                in_flight: Arc::new(AtomicUsize::new(0)),
                bg_threads: threads,
            }))
        }

        fn label_names(
            &self,
            _: LabelNamesRequest,
            _: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<LabelNamesResponse, QueryError> {
            Ok(LabelNamesResponse::default())
        }

        fn label_values(
            &self,
            _: LabelValuesRequest,
            _: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<LabelValuesResponse, QueryError> {
            Ok(LabelValuesResponse::default())
        }

        fn search_label_names(
            &self,
            _: SearchLabelNamesRequest,
            _: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<Box<dyn SearchStream>, QueryError> {
            Err(QueryError::new("unimplemented"))
        }

        fn search_label_values(
            &self,
            _: SearchLabelValuesRequest,
            _: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<Box<dyn SearchStream>, QueryError> {
            Err(QueryError::new("unimplemented"))
        }

        fn remote_address(&self) -> String {
            "1.1.1.1".into()
        }

        fn remote_zone(&self) -> String {
            "zone-a".into()
        }
    }

    let block1 = support::block(1).id;
    let per_call_threads = Arc::new(Mutex::new(Vec::new()));
    let client: Arc<dyn BlocksStoreClient> = Arc::new(MultiSelectorClient {
        block_id: block1,
        per_call_threads: Arc::clone(&per_call_threads),
        call_count: AtomicUsize::new(0),
    });
    let stores: Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet> =
        Arc::new(support::MockStore::new(vec![
            StoreReply::Clients(vec![(Arc::clone(&client), vec![vec![block1]])]),
            StoreReply::Clients(vec![(Arc::clone(&client), vec![vec![block1]])]),
        ]));
    let finder: Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder> = Arc::new(
        support::MockFinder::new(Ok((Blocks(vec![support::block(1)]), Some(support::meta())))),
    );
    let registry = Registry::new();
    let mut querier = support::querier_with_compartments(
        vec![finder],
        vec![stores],
        mimir_config::CompartmentsConfig::default(),
        Some(&registry),
        support::MIN_T,
        support::MAX_T,
    );

    let ctx = BlocksStoreQueryContext::for_tenant("user-1");
    let hints = SelectHints {
        start: support::MIN_T,
        end: support::MAX_T,
        ..SelectHints::default()
    };
    let m0 = [LabelMatcher::new(MatchType::Equal, "__name__", "metric_0").unwrap()];
    let m1 = [LabelMatcher::new(MatchType::Equal, "__name__", "metric_1").unwrap()];

    // Issue two select() calls before iterating either SeriesSet (multi-selector query pattern).
    let mut set0 = querier.select(&ctx, Some(&hints), &m0);
    let mut set1 = querier.select(&ctx, Some(&hints), &m1);

    let series0 = read_series(set0.as_mut());
    let series1 = read_series(set1.as_mut());
    assert_eq!(series0.len(), 1);
    assert_eq!(series1.len(), 1);

    let thread_sets = per_call_threads.lock().unwrap();
    assert_eq!(thread_sets.len(), 2);
    for (idx, threads) in thread_sets.iter().enumerate() {
        assert_eq!(
            threads.lock().unwrap().len(),
            1,
            "selector {idx}'s stream reader must be polled by exactly one thread"
        );
    }
    querier.close().unwrap();
}

#[test]
fn test_blocks_store_querier_limit_rejection_exits_reader_thread_promptly() {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use mimir_proto::client::streaming::QueryLimiter;
    use mimir_proto::storepb::{
        LabelNamesRequest, LabelNamesResponse, LabelValuesRequest, LabelValuesResponse,
        SearchLabelNamesRequest, SearchLabelValuesRequest, SeriesRequest, SeriesResponse,
    };
    use mimir_querier::blocks_store_queryable::{
        BlocksStoreClient, BlocksStoreQueryContext, QueryError, SearchStream, SeriesStream,
    };
    use mimir_tsdb::matcher::{LabelMatcher, MatchType};

    struct DropTrackedStream {
        responses: VecDeque<SeriesResponse>,
        dropped_tx: Option<std::sync::mpsc::Sender<()>>,
    }

    impl Drop for DropTrackedStream {
        fn drop(&mut self) {
            if let Some(tx) = self.dropped_tx.take() {
                let _ = tx.send(());
            }
        }
    }

    impl SeriesStream for DropTrackedStream {
        fn recv(&mut self) -> Result<Option<SeriesResponse>, QueryError> {
            Ok(self.responses.pop_front())
        }
    }

    struct LimitRejectionClient {
        block_id: Ulid,
        dropped_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    }

    impl BlocksStoreClient for LimitRejectionClient {
        fn series(
            &self,
            _request: SeriesRequest,
            _ctx: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<Box<dyn SeriesStream>, QueryError> {
            let mut builder = support::SeriesResponseBuilder::default();
            for i in 0..5 {
                let lbl = series_labels("test_metric", Some(&format!("s{i}")));
                builder = builder.add_value(lbl, support::MIN_T + i, i as f64);
            }
            let responses: VecDeque<_> = builder.add_blocks(&[self.block_id]).build().into();
            Ok(Box::new(DropTrackedStream {
                responses,
                dropped_tx: self.dropped_tx.lock().unwrap().take(),
            }))
        }

        fn label_names(
            &self,
            _: LabelNamesRequest,
            _: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<LabelNamesResponse, QueryError> {
            Ok(LabelNamesResponse::default())
        }

        fn label_values(
            &self,
            _: LabelValuesRequest,
            _: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<LabelValuesResponse, QueryError> {
            Ok(LabelValuesResponse::default())
        }

        fn search_label_names(
            &self,
            _: SearchLabelNamesRequest,
            _: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<Box<dyn SearchStream>, QueryError> {
            Err(QueryError::new("unimplemented"))
        }

        fn search_label_values(
            &self,
            _: SearchLabelValuesRequest,
            _: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<Box<dyn SearchStream>, QueryError> {
            Err(QueryError::new("unimplemented"))
        }

        fn remote_address(&self) -> String {
            "1.1.1.1".into()
        }

        fn remote_zone(&self) -> String {
            "zone-a".into()
        }
    }

    let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
    let block1 = support::block(1).id;
    let client: Arc<dyn BlocksStoreClient> = Arc::new(LimitRejectionClient {
        block_id: block1,
        dropped_tx: Mutex::new(Some(dropped_tx)),
    });
    let stores: Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet> =
        Arc::new(support::MockStore::new(vec![StoreReply::Clients(vec![(
            client,
            vec![vec![block1]],
        )])]));
    let finder: Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder> = Arc::new(
        support::MockFinder::new(Ok((Blocks(vec![support::block(1)]), Some(support::meta())))),
    );
    let registry = Registry::new();
    let querier = support::querier_with_compartments(
        vec![finder],
        vec![stores],
        mimir_config::CompartmentsConfig::default(),
        Some(&registry),
        support::MIN_T,
        support::MAX_T,
    );

    let mut ctx = BlocksStoreQueryContext::for_tenant("user-1");
    ctx.query_limiter = Arc::new(QueryLimiter::new(0, 0, 0, 1));
    let hints = SelectHints {
        start: support::MIN_T,
        end: support::MAX_T,
        ..SelectHints::default()
    };
    let matchers = [LabelMatcher::new(MatchType::Equal, "__name__", "test_metric").unwrap()];
    let set = querier.select(&ctx, Some(&hints), &matchers);
    let err = set.err().expect("expected estimated chunks limit error");
    assert!(
        err.to_string().contains("the estimated number of chunks"),
        "unexpected error: {err}"
    );
    drop(set);

    dropped_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("background reader thread must exit and drop stream promptly on limit rejection");
}
