#![allow(warnings)]

//! Tests for pkg/querier/blocks_store_queryable_compartments_test.go (Select/Search).

mod support;

use std::sync::Arc;

use mimir_common::compartments::Router;
use mimir_config::{CompartmentsConfig, CompartmentsReadConfig};
use mimir_querier::blocks_store_queryable::{
    BlocksStoreCompartment, BlocksStoreQuerier, BlocksStoreQueryableMetrics,
};
use mimir_storage::tsdb_blocks::bucketindex::Blocks;
use prometheus::Registry;
use support::{MockClient, MockFinder, MockStore};

const TENANT: &str = "user-1";

fn metric_name_for_compartment(router: &Router, compartment: usize) -> String {
    for i in 0..100_000 {
        let name = format!("metric_{i}");
        if router.compartment_for_metric(TENANT, &name) == compartment {
            return name;
        }
    }
    panic!("no metric name maps to compartment {compartment}");
}

fn compartments_config(num: usize) -> CompartmentsConfig {
    CompartmentsConfig {
        enabled: true,
        read: CompartmentsReadConfig {
            num_compartments: num as i64,
        },
        write: Default::default(),
    }
}

fn test_querier(
    finders: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder>>,
    stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>>,
    registry: &Registry,
    min_t: i64,
    max_t: i64,
) -> BlocksStoreQuerier {
    support::querier_with_compartments(
        finders,
        stores,
        compartments_config(2),
        Some(registry),
        min_t,
        max_t,
    )
}

fn assert_compartments_hit(registry: &Registry, expected: usize) {
    let (count, sum) =
        support::metric_histogram(registry, "cortex_querier_compartments_hit_per_query");
    assert_eq!(count, 1);
    assert_eq!(sum, expected as f64);
}

fn assert_store_gateway_instances_hit(registry: &Registry, expected_count: u64, expected_sum: f64) {
    let (count, sum) = support::metric_histogram(
        registry,
        "cortex_querier_storegateway_instances_hit_per_query",
    );
    assert_eq!(count, expected_count);
    assert_eq!(sum, expected_sum);
}

fn meta() -> mimir_storage::tsdb_blocks::bucketindex::Metadata {
    support::meta()
}

fn empty_finder() -> Arc<MockFinder> {
    Arc::new(MockFinder::new(Ok((Blocks::default(), Some(meta())))))
}

// Upstream: pkg/querier/blocks_store_queryable_compartments_test.go::TestBlocksStoreQuerier_Compartments_Select
#[test]
fn test_blocks_store_querier_compartments_select() {
    let min_t = 10;
    let max_t = 20;
    let router = Router::new(2);

    {
        let block0 = ulid::Ulid::from_parts(1, 0);
        let block1 = ulid::Ulid::from_parts(2, 0);
        let f0 = Arc::new(MockFinder::new(Ok((
            Blocks(vec![support::block(1)]),
            Some(meta()),
        ))));
        let f1 = Arc::new(MockFinder::new(Ok((
            Blocks(vec![support::block(2)]),
            Some(meta()),
        ))));
        let client0 = Arc::new(MockClient {
            remote_addr: "1.1.1.1".into(),
            series: vec![
                support::streaming_series(&[("__name__", "metric_a")], false),
                support::streaming_chunks(0, vec![support::xor_chunk(&[(min_t, 1.0)])]),
                support::hints_response(&[block0]),
            ],
            ..Default::default()
        });
        let client1 = Arc::new(MockClient {
            remote_addr: "2.2.2.2".into(),
            series: vec![
                support::streaming_series(&[("__name__", "metric_b")], false),
                support::streaming_chunks(0, vec![support::xor_chunk(&[(min_t, 2.0)])]),
                support::hints_response(&[block1]),
            ],
            ..Default::default()
        });
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![support::store_clients(vec![(
                client0,
                vec![vec![block0]],
            )])])),
            Arc::new(MockStore::new(vec![support::store_clients(vec![(
                client1,
                vec![vec![block1]],
            )])])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(vec![f0, f1], stores, &registry, min_t, max_t);
        let mut set = q.select(
            &support::ctx(),
            Some(&support::select_hints()),
            &[support::eq("job", "test")],
        );
        assert_eq!(set.err(), None);
        let mut got = Vec::new();
        while set.next() {
            let series = set.at().unwrap();
            got.push(series.labels().to_string());
        }
        assert_eq!(
            got,
            vec![
                support::labels(&[("__name__", "metric_a")]).to_string(),
                support::labels(&[("__name__", "metric_b")]).to_string()
            ]
        );
        assert_compartments_hit(&registry, 2);
        assert_store_gateway_instances_hit(&registry, 1, 2.0);
    }

    {
        let block0 = ulid::Ulid::from_parts(1, 0);
        let block1 = ulid::Ulid::from_parts(2, 0);
        let f0 = Arc::new(MockFinder::new(Ok((
            Blocks(vec![support::block(1)]),
            Some(meta()),
        ))));
        let f1 = Arc::new(MockFinder::new(Ok((
            Blocks(vec![support::block(2)]),
            Some(meta()),
        ))));
        let client0 = Arc::new(MockClient {
            remote_addr: "1.1.1.1".into(),
            series: vec![
                support::streaming_series(&[("__name__", "metric_a")], false),
                support::streaming_chunks(0, vec![support::xor_chunk(&[(min_t, 1.0)])]),
                support::hints_response(&[block0]),
            ],
            ..Default::default()
        });
        let client1 = Arc::new(MockClient {
            remote_addr: "2.2.2.2".into(),
            series: vec![
                support::streaming_series(&[("__name__", "metric_b")], false),
                support::streaming_chunks(0, vec![support::xor_chunk(&[(min_t, 2.0)])]),
                support::hints_response(&[block1]),
            ],
            ..Default::default()
        });
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![support::store_clients(vec![(
                client0,
                vec![vec![block0]],
            )])])),
            Arc::new(MockStore::new(vec![support::store_clients(vec![(
                client1,
                vec![vec![block1]],
            )])])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(vec![f0, f1], stores, &registry, min_t, max_t);
        let mut set = q.select(
            &support::ctx(),
            Some(&support::select_hints()),
            &[support::eq("job", "test")],
        );
        assert_eq!(set.err(), None);
        let mut got = Vec::new();
        while set.next() {
            let series = set.at().unwrap();
            let mut iter = series.iterator();
            loop {
                match iter.next() {
                    mimir_storage::series::ValueType::None => break,
                    _ => {}
                }
            }
            assert_eq!(iter.err(), None);
            got.push(series.labels().to_string());
        }
        assert_eq!(
            got,
            vec![
                support::labels(&[("__name__", "metric_a")]).to_string(),
                support::labels(&[("__name__", "metric_b")]).to_string()
            ]
        );
    }

    for failing in 0..2 {
        for use_metric_name in [true, false] {
            let matcher = if use_metric_name {
                support::eq("__name__", &metric_name_for_compartment(&router, failing))
            } else {
                support::eq("job", "test")
            };
            let expected = format!("read compartment {failing}: finder failed");

            let f0 = if failing == 0 {
                Arc::new(MockFinder::new(Err("finder failed".to_string())))
                    as Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder>
            } else {
                empty_finder()
            };
            let f1 = if failing == 1 {
                Arc::new(MockFinder::new(Err("finder failed".to_string())))
                    as Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder>
            } else {
                empty_finder()
            };
            let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
                Arc::new(MockStore::new(vec![])),
                Arc::new(MockStore::new(vec![])),
            ];
            let registry = Registry::new();
            let mut q = test_querier(vec![f0, f1], stores, &registry, min_t, max_t);
            let err = q
                .label_names(&support::ctx(), 0, std::slice::from_ref(&matcher))
                .unwrap_err();
            assert_eq!(err.to_string(), expected);
            assert_store_gateway_instances_hit(&registry, 0, 0.0);

            let f0 = if failing == 0 {
                Arc::new(MockFinder::new(Err("finder failed".to_string())))
                    as Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder>
            } else {
                empty_finder()
            };
            let f1 = if failing == 1 {
                Arc::new(MockFinder::new(Err("finder failed".to_string())))
                    as Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder>
            } else {
                empty_finder()
            };
            let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
                Arc::new(MockStore::new(vec![])),
                Arc::new(MockStore::new(vec![])),
            ];
            let registry = Registry::new();
            let mut q = test_querier(vec![f0, f1], stores, &registry, min_t, max_t);
            let set = q.select(
                &support::ctx(),
                Some(&support::select_hints()),
                std::slice::from_ref(&matcher),
            );
            assert_eq!(
                set.err().map(|e| e.to_string()).as_deref(),
                Some(expected.as_str())
            );
            assert_store_gateway_instances_hit(&registry, 0, 0.0);
        }
    }
}

// Upstream: pkg/querier/blocks_store_queryable_compartments_test.go::TestBlocksStoreQuerier_Compartments_SearchLabelNames
#[test]
fn test_blocks_store_querier_compartments_search_label_names() {
    let block0 = ulid::Ulid::from_parts(1, 0);
    let block1 = ulid::Ulid::from_parts(2, 0);
    let f0 = Arc::new(MockFinder::new(Ok((
        Blocks(vec![support::block(1)]),
        Some(meta()),
    ))));
    let f1 = Arc::new(MockFinder::new(Ok((
        Blocks(vec![support::block(2)]),
        Some(meta()),
    ))));
    let client0 = Arc::new(MockClient {
        remote_addr: "1.1.1.1".into(),
        search_names: vec![
            support::search_header(&[block0]),
            support::search_batch(&[("__name__", 1.0), ("instance", 0.9), ("job", 0.8)], &[]),
        ],
        ..Default::default()
    });
    let client1 = Arc::new(MockClient {
        remote_addr: "2.2.2.2".into(),
        search_names: vec![
            support::search_header(&[block1]),
            support::search_batch(&[("instance", 0.9), ("job", 0.8), ("namespace", 0.7)], &[]),
        ],
        ..Default::default()
    });
    let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
        Arc::new(MockStore::new(vec![support::store_clients(vec![(
            client0,
            vec![vec![block0]],
        )])])),
        Arc::new(MockStore::new(vec![support::store_clients(vec![(
            client1,
            vec![vec![block1]],
        )])])),
    ];
    let registry = Registry::new();
    let q = test_querier(vec![f0, f1], stores, &registry, 10, 20);
    let set = q.search_label_names(&support::ctx(), None, None, &[]);
    let got: Vec<String> = support::collect_search(set.as_ref())
        .into_iter()
        .map(|result| result.value)
        .collect();
    assert_eq!(got, vec!["__name__", "instance", "job", "namespace"]);
    assert_compartments_hit(&registry, 2);
    assert_store_gateway_instances_hit(&registry, 1, 2.0);
}

// Upstream: pkg/querier/blocks_store_queryable_compartments_test.go::TestBlocksStoreQuerier_Compartments_SearchLabelValues
#[test]
fn test_blocks_store_querier_compartments_search_label_values() {
    let block0 = ulid::Ulid::from_parts(1, 0);
    let block1 = ulid::Ulid::from_parts(2, 0);
    let f0 = Arc::new(MockFinder::new(Ok((
        Blocks(vec![support::block(1)]),
        Some(meta()),
    ))));
    let f1 = Arc::new(MockFinder::new(Ok((
        Blocks(vec![support::block(2)]),
        Some(meta()),
    ))));
    let client0 = Arc::new(MockClient {
        remote_addr: "1.1.1.1".into(),
        search_values: vec![
            support::search_header(&[block0]),
            support::search_batch(&[("dev", 1.0), ("prod", 0.9), ("staging", 0.8)], &[]),
        ],
        ..Default::default()
    });
    let client1 = Arc::new(MockClient {
        remote_addr: "2.2.2.2".into(),
        search_values: vec![
            support::search_header(&[block1]),
            support::search_batch(&[("prod", 0.9), ("staging", 0.8), ("test", 0.7)], &[]),
        ],
        ..Default::default()
    });
    let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
        Arc::new(MockStore::new(vec![support::store_clients(vec![(
            client0,
            vec![vec![block0]],
        )])])),
        Arc::new(MockStore::new(vec![support::store_clients(vec![(
            client1,
            vec![vec![block1]],
        )])])),
    ];
    let registry = Registry::new();
    let q = test_querier(vec![f0, f1], stores, &registry, 10, 20);
    let set = q.search_label_values(&support::ctx(), "env", None, None, &[]);
    let got: Vec<String> = support::collect_search(set.as_ref())
        .into_iter()
        .map(|result| result.value)
        .collect();
    assert_eq!(got, vec!["dev", "prod", "staging", "test"]);
    assert_compartments_hit(&registry, 2);
    assert_store_gateway_instances_hit(&registry, 1, 2.0);
}
