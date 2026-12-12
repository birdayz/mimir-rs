//! Ported from github.com/grafana/mimir/pkg/queue/tree/multi_algorithm_tree_queue_test.go

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::{
    multi_algorithm_tree_queue::multi_algorithm_tree_queue_delete_node, DequeueArgs,
    MultiAlgorithmTreeQueue, NewRoundRobinState, QueuePath, RoundRobinState,
    TenantConsumerQueuingAlgorithm, Tree, NEW_CONSUMER_TENANT_INDEX,
};

pub(super) fn dequeue_string(
    tree: &MultiAlgorithmTreeQueue,
    args: Option<&DequeueArgs>,
) -> (QueuePath, Option<String>) {
    let (path, item) = tree.dequeue(args);
    let item = item.and_then(|item| item.downcast::<String>().ok().map(|value| *value));
    (path, item)
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_NewTree
#[test]
fn test_new_tree() {
    let round_robin = NewRoundRobinState();
    assert!(MultiAlgorithmTreeQueue::new(vec![round_robin]).is_ok());
    assert!(
        MultiAlgorithmTreeQueue::new(vec![Arc::new(TenantConsumerQueuingAlgorithm::new())]).is_ok()
    );
    assert!(MultiAlgorithmTreeQueue::new(Vec::new()).is_ok());
    assert!(MultiAlgorithmTreeQueue::new_from_options(vec![None]).is_err());
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_EnqueueBackByPath
#[test]
fn test_enqueue_back_by_path() {
    struct Case {
        name: &'static str,
        algos: Vec<Arc<dyn super::QueuingAlgorithm>>,
        paths: Vec<QueuePath>,
        expect_err: bool,
    }
    let cases = vec![
        Case {
            name: "enqueue round-robin node to round-robin node",
            algos: vec![Arc::new(RoundRobinState::new())],
            paths: vec![vec!["child-1".to_string()]],
            expect_err: false,
        },
        Case {
            name: "enqueue tenant-consumer node to round-robin node",
            algos: vec![
                Arc::new(RoundRobinState::new()),
                Arc::new(TenantConsumerQueuingAlgorithm::new()),
            ],
            paths: vec![
                vec!["tenant-consumer-1".to_string(), "child-1".to_string()],
                vec!["tenant-consumer-2".to_string(), "child-2".to_string()],
                vec!["tenant-consumer-1".to_string(), "child-2".to_string()],
            ],
            expect_err: false,
        },
        Case {
            name: "enqueue round-robin node to tenant-consumer node",
            algos: vec![Arc::new(TenantConsumerQueuingAlgorithm::new())],
            paths: vec![vec!["child-1".to_string()], vec!["child-2".to_string()]],
            expect_err: false,
        },
        Case {
            name: "enqueue tenant-consumer node to tenant-consumer node",
            algos: vec![
                Arc::new(TenantConsumerQueuingAlgorithm::new()),
                Arc::new(TenantConsumerQueuingAlgorithm::new()),
            ],
            paths: vec![vec!["child".to_string(), "grandchild".to_string()]],
            expect_err: false,
        },
        Case {
            name: "fail to enqueue to a node at depth 1 in tree with max-depth of 2",
            algos: vec![
                Arc::new(TenantConsumerQueuingAlgorithm::new()),
                Arc::new(RoundRobinState::new()),
                Arc::new(TenantConsumerQueuingAlgorithm::new()),
            ],
            paths: vec![vec!["child".to_string()]],
            expect_err: true,
        },
        Case {
            name: "fail to enqueue beyond max-depth",
            algos: vec![Arc::new(RoundRobinState::new())],
            paths: vec![vec!["child".to_string(), "grandchild".to_string()]],
            expect_err: true,
        },
    ];
    for case in cases {
        let tree = MultiAlgorithmTreeQueue::new(case.algos).unwrap();
        let mut last = Ok(());
        for path in &case.paths {
            last = tree.enqueue_back_by_path(path.clone(), Box::new("some-object".to_string()));
        }
        if case.expect_err {
            assert!(last.is_err(), "{}", case.name);
        } else {
            assert!(last.is_ok(), "{}: {last:?}", case.name);
            assert_eq!(case.paths.len(), tree.item_count(), "{}", case.name);
        }
    }
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_EnqueueFrontByPath
#[test]
fn test_enqueue_front_by_path() {
    let tree = MultiAlgorithmTreeQueue::new(Vec::new()).unwrap();
    tree.enqueue_front_by_path(Vec::new(), Box::new("query-1".to_string()))
        .unwrap();
    tree.enqueue_front_by_path(Vec::new(), Box::new("query-2".to_string()))
        .unwrap();
    let args = DequeueArgs {
        consumer_id: "placeholder".to_string(),
        worker_id: 0,
        last_tenant_index: 0,
    };
    assert_eq!(
        Some("query-2".to_string()),
        dequeue_string(&tree, Some(&args)).1
    );
    assert_eq!(
        Some("query-1".to_string()),
        dequeue_string(&tree, Some(&args)).1
    );
    assert_eq!(None, dequeue_string(&tree, Some(&args)).1);

    let tree = MultiAlgorithmTreeQueue::new(vec![Arc::new(TenantConsumerQueuingAlgorithm::new())])
        .unwrap();
    let path = vec!["tq-1".to_string()];
    tree.enqueue_front_by_path(path.clone(), Box::new("query-1".to_string()))
        .unwrap();
    tree.enqueue_front_by_path(path, Box::new("query-2".to_string()))
        .unwrap();
    assert_eq!(
        Some("query-2".to_string()),
        dequeue_string(&tree, Some(&args)).1
    );
    assert_eq!(
        Some("query-1".to_string()),
        dequeue_string(&tree, Some(&args)).1
    );
    assert_eq!(None, dequeue_string(&tree, Some(&args)).1);
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_Dequeue_SingleAlgo
#[test]
fn test_dequeue_single_algo() {
    struct Case {
        name: &'static str,
        algos: Vec<Arc<dyn super::QueuingAlgorithm>>,
        enqueue: Vec<(QueuePath, Option<&'static str>)>,
        args: Option<DequeueArgs>,
        expect_nil: bool,
    }
    let placeholder = DequeueArgs {
        consumer_id: "placeholder".to_string(),
        worker_id: 0,
        last_tenant_index: NEW_CONSUMER_TENANT_INDEX,
    };
    let cases = vec![
        Case {
            name: "dequeue from empty leaf node",
            algos: Vec::new(),
            enqueue: Vec::new(),
            args: None,
            expect_nil: false,
        },
        Case {
            name: "dequeue from empty round-robin root node",
            algos: vec![Arc::new(RoundRobinState::new())],
            enqueue: Vec::new(),
            args: None,
            expect_nil: false,
        },
        Case {
            name: "dequeue from empty tenant-consumer root node",
            algos: vec![Arc::new(TenantConsumerQueuingAlgorithm::new())],
            enqueue: Vec::new(),
            args: Some(placeholder.clone()),
            expect_nil: false,
        },
        Case {
            name: "dequeue from non-empty leaf node",
            algos: Vec::new(),
            enqueue: vec![(Vec::new(), Some("something-in-root"))],
            args: None,
            expect_nil: false,
        },
        Case {
            name: "dequeue from non-empty round-robin root node",
            algos: vec![Arc::new(RoundRobinState::new())],
            enqueue: vec![(
                vec!["round-robin-child".to_string()],
                Some("round-robin-child-object"),
            )],
            args: None,
            expect_nil: false,
        },
        Case {
            name: "dequeue from non-empty tenant-consumer root node",
            algos: vec![Arc::new(TenantConsumerQueuingAlgorithm::new())],
            enqueue: vec![(vec!["tqa-child".to_string()], Some("tqa-child-object"))],
            args: Some(placeholder.clone()),
            expect_nil: false,
        },
        Case {
            name: "dequeue from non-empty tenant-consumer root node with no current consumer",
            algos: vec![Arc::new(TenantConsumerQueuingAlgorithm::new())],
            enqueue: vec![(vec!["tqa-child".to_string()], Some("tqa-child-object"))],
            args: None,
            expect_nil: true,
        },
    ];
    for case in cases {
        let tree = MultiAlgorithmTreeQueue::new(case.algos).unwrap();
        for (path, item) in &case.enqueue {
            match item {
                Some(item) => tree
                    .enqueue_back_by_path(path.clone(), Box::new((*item).to_string()))
                    .unwrap(),
                None => super::multi_algorithm_tree_queue::enqueue_back_nil(&tree, path.clone())
                    .unwrap(),
            }
        }
        for (expected_path, expected_item) in &case.enqueue {
            let (path, item) = dequeue_string(&tree, case.args.as_ref());
            if case.expect_nil {
                assert!(path.is_empty(), "{}", case.name);
                assert_eq!(None, item, "{}", case.name);
            } else {
                assert_eq!(*expected_path, path, "{}", case.name);
                assert_eq!(expected_item.map(str::to_string), item, "{}", case.name);
            }
        }
        let (path, item) = dequeue_string(&tree, case.args.as_ref());
        assert!(path.is_empty(), "{}", case.name);
        assert_eq!(None, item, "{}", case.name);
    }
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_RoundRobinDequeue
#[test]
fn test_round_robin_dequeue() {
    struct Case {
        name: &'static str,
        depth: usize,
        enqueue: Vec<(QueuePath, Option<&'static str>)>,
        expected: Vec<&'static str>,
    }
    let cases = vec![
        Case {
            name: "dequeue from round-robin child",
            depth: 2,
            enqueue: vec![(vec!["child-1".to_string()], Some("child-1:some-object"))],
            expected: vec!["child-1:some-object"],
        },
        Case {
            name: "dequeue from second round-robin child when first child is empty",
            depth: 2,
            enqueue: vec![
                (vec!["child-1".to_string()], None),
                (vec!["cihld-2".to_string()], Some("child-2:some-object")),
            ],
            expected: vec!["child-2:some-object"],
        },
        Case {
            name: "dequeue from round-robin grandchild",
            depth: 3,
            enqueue: vec![
                (
                    vec!["child-1".to_string(), "grandchild-1".to_string()],
                    Some("grandchild-1:object-1"),
                ),
                (
                    vec!["child-1".to_string(), "grandchild-1".to_string()],
                    Some("grandchild-1:object-2"),
                ),
                (
                    vec!["child-2".to_string(), "grandchild-2".to_string()],
                    Some("grandchild-2:object-1"),
                ),
            ],
            expected: vec![
                "grandchild-1:object-1",
                "grandchild-2:object-1",
                "grandchild-1:object-2",
            ],
        },
    ];
    for case in cases {
        let mut algos: Vec<Arc<dyn super::QueuingAlgorithm>> = Vec::new();
        for _ in 0..case.depth - 1 {
            algos.push(Arc::new(RoundRobinState::new()));
        }
        let tree = MultiAlgorithmTreeQueue::new(algos).unwrap();
        for (path, item) in case.enqueue {
            match item {
                Some(item) => tree
                    .enqueue_back_by_path(path, Box::new(item.to_string()))
                    .unwrap(),
                None => super::multi_algorithm_tree_queue::enqueue_back_nil(&tree, path).unwrap(),
            }
        }
        for expected in case.expected {
            let (_, item) = dequeue_string(&tree, None);
            assert_eq!(Some(expected.to_string()), item, "{}", case.name);
        }
    }
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_DequeueOrderAfterEnqueue
#[test]
fn test_dequeue_order_after_enqueue() {
    #[derive(Clone, Copy)]
    enum Kind {
        Enqueue,
        Dequeue,
    }
    struct Op {
        kind: Kind,
        path: QueuePath,
        object: Option<&'static str>,
    }
    let placeholder = DequeueArgs {
        consumer_id: "some-consumer".to_string(),
        worker_id: 0,
        last_tenant_index: 0,
    };
    let cases = vec![
        (
            "round-robin node should dequeue from first child one more time after new node added",
            vec![Arc::new(RoundRobinState::new()) as Arc<dyn super::QueuingAlgorithm>],
            vec![
                Op {
                    kind: Kind::Enqueue,
                    path: vec!["child-1".to_string()],
                    object: Some("obj-1"),
                },
                Op {
                    kind: Kind::Enqueue,
                    path: vec!["child-1".to_string()],
                    object: Some("obj-2"),
                },
                Op {
                    kind: Kind::Dequeue,
                    path: vec!["child-1".to_string()],
                    object: Some("obj-1"),
                },
                Op {
                    kind: Kind::Enqueue,
                    path: vec!["child-2".to_string()],
                    object: Some("obj-3"),
                },
                Op {
                    kind: Kind::Dequeue,
                    path: vec!["child-1".to_string()],
                    object: Some("obj-2"),
                },
                Op {
                    kind: Kind::Dequeue,
                    path: vec!["child-2".to_string()],
                    object: Some("obj-3"),
                },
                Op {
                    kind: Kind::Dequeue,
                    path: Vec::new(),
                    object: None,
                },
            ],
        ),
        (
            "should dequeue from new tenant-consumer child before repeat-dequeueing",
            vec![
                Arc::new(TenantConsumerQueuingAlgorithm::new()) as Arc<dyn super::QueuingAlgorithm>
            ],
            vec![
                Op {
                    kind: Kind::Enqueue,
                    path: vec!["child-1".to_string()],
                    object: Some("obj-1"),
                },
                Op {
                    kind: Kind::Enqueue,
                    path: vec!["child-1".to_string()],
                    object: Some("obj-2"),
                },
                Op {
                    kind: Kind::Dequeue,
                    path: vec!["child-1".to_string()],
                    object: Some("obj-1"),
                },
                Op {
                    kind: Kind::Enqueue,
                    path: vec!["child-2".to_string()],
                    object: Some("obj-3"),
                },
                Op {
                    kind: Kind::Dequeue,
                    path: vec!["child-2".to_string()],
                    object: Some("obj-3"),
                },
                Op {
                    kind: Kind::Dequeue,
                    path: vec!["child-1".to_string()],
                    object: Some("obj-2"),
                },
                Op {
                    kind: Kind::Dequeue,
                    path: Vec::new(),
                    object: None,
                },
            ],
        ),
    ];
    for (name, algos, operations) in cases {
        let tree = MultiAlgorithmTreeQueue::new(algos).unwrap();
        for operation in operations {
            match operation.kind {
                Kind::Enqueue => tree
                    .enqueue_back_by_path(
                        operation.path,
                        Box::new(operation.object.unwrap().to_string()),
                    )
                    .unwrap(),
                Kind::Dequeue => {
                    let (path, item) = dequeue_string(&tree, Some(&placeholder));
                    assert_eq!(operation.path, path, "{name}");
                    assert_eq!(operation.object.map(str::to_string), item, "{name}");
                }
            }
        }
    }
}

fn tenant_algorithm(entries: &[(&str, Option<&[&str]>)]) -> Arc<TenantConsumerQueuingAlgorithm> {
    let mut map = HashMap::new();
    for (tenant, consumers) in entries {
        let set = consumers.map(|consumers| {
            consumers
                .iter()
                .map(|consumer| (*consumer).to_string())
                .collect::<HashSet<_>>()
        });
        map.insert((*tenant).to_string(), set);
    }
    Arc::new(TenantConsumerQueuingAlgorithm::new_with_state_for_tests(
        map,
        HashMap::new(),
        String::new(),
    ))
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_TenantConsumerAssignmentsDequeue
#[test]
fn test_tenant_consumer_assignments_dequeue() {
    struct Case {
        name: &'static str,
        algos: Vec<Arc<dyn super::QueuingAlgorithm>>,
        consumers: Vec<&'static str>,
        enqueues: Vec<(QueuePath, &'static str)>,
        expected: Vec<Option<&'static str>>,
    }
    let cases = vec![
        Case {
            name: "happy path - tenant found in tenant-consumer map under first child",
            algos: vec![
                Arc::new(RoundRobinState::new()),
                tenant_algorithm(&[("tenant-1", Some(&["consumer-1"]))]),
            ],
            consumers: vec!["consumer-1"],
            enqueues: vec![(
                vec!["query-component-1".to_string(), "tenant-1".to_string()],
                "query-1",
            )],
            expected: vec![Some("query-1")],
        },
        Case {
            name: "tenant exists, but not for consumer",
            algos: vec![
                Arc::new(RoundRobinState::new()),
                tenant_algorithm(&[("tenant-1", Some(&["consumer-2"]))]),
            ],
            consumers: vec!["consumer-1"],
            enqueues: vec![(
                vec!["query-component-1".to_string(), "tenant-1".to_string()],
                "query-1",
            )],
            expected: vec![None],
        },
        Case {
            name: "1 of 3 tenants exist for consumer",
            algos: vec![
                Arc::new(RoundRobinState::new()),
                tenant_algorithm(&[
                    ("tenant-1", Some(&["consumer-2"])),
                    ("tenant-2", Some(&["consumer-2"])),
                    ("tenant-3", Some(&["consumer-1"])),
                ]),
            ],
            consumers: vec!["consumer-1", "consumer-1"],
            enqueues: vec![
                (
                    vec!["query-component-1".to_string(), "tenant-1".to_string()],
                    "query-1",
                ),
                (
                    vec!["query-component-1".to_string(), "tenant-2".to_string()],
                    "query-2",
                ),
                (
                    vec!["query-component-1".to_string(), "tenant-3".to_string()],
                    "query-3",
                ),
            ],
            expected: vec![Some("query-3"), None],
        },
        Case {
            name: "tenant exists for consumer on next parent node",
            algos: vec![
                Arc::new(RoundRobinState::new()),
                tenant_algorithm(&[
                    ("tenant-1", Some(&["consumer-2"])),
                    ("tenant-2", Some(&["consumer-2"])),
                    ("tenant-3", Some(&["consumer-1"])),
                ]),
            ],
            consumers: vec!["consumer-1", "consumer-1", "consumer-1"],
            enqueues: vec![
                (
                    vec!["query-component-1".to_string(), "tenant-1".to_string()],
                    "query-1",
                ),
                (
                    vec!["query-component-1".to_string(), "tenant-2".to_string()],
                    "query-2",
                ),
                (
                    vec!["query-component-2".to_string(), "tenant-3".to_string()],
                    "query-3",
                ),
                (
                    vec!["query-component-1".to_string(), "tenant-3".to_string()],
                    "query-4",
                ),
            ],
            expected: vec![Some("query-4"), Some("query-3"), None],
        },
        Case {
            name: "2 of 3 tenants exist for consumer",
            algos: vec![
                Arc::new(RoundRobinState::new()),
                tenant_algorithm(&[
                    ("tenant-1", Some(&["consumer-1"])),
                    ("tenant-2", Some(&["consumer-2"])),
                    ("tenant-3", Some(&["consumer-1"])),
                ]),
            ],
            consumers: vec!["consumer-1", "consumer-1", "consumer-1"],
            enqueues: vec![
                (
                    vec!["query-component-1".to_string(), "tenant-1".to_string()],
                    "query-1",
                ),
                (
                    vec!["query-component-2".to_string(), "tenant-3".to_string()],
                    "query-3",
                ),
            ],
            expected: vec![Some("query-1"), Some("query-3"), None],
        },
        Case {
            name: "root node is tenant-consumer node",
            algos: vec![
                tenant_algorithm(&[("tenant-1", Some(&["consumer-1"])), ("tenant-2", Some(&[]))]),
                Arc::new(RoundRobinState::new()),
            ],
            consumers: vec!["consumer-1", "consumer-1", "consumer-1"],
            enqueues: vec![
                (
                    vec!["tenant-2".to_string(), "query-component-1".to_string()],
                    "query-1",
                ),
                (
                    vec!["tenant-1".to_string(), "query-component-2".to_string()],
                    "query-2",
                ),
                (
                    vec!["tenant-1".to_string(), "query-component-1".to_string()],
                    "query-3",
                ),
            ],
            expected: vec![Some("query-2"), Some("query-3"), None],
        },
        Case {
            name:
                "dequeuing for one consumer returns nil, but does return for a different consumer",
            algos: vec![
                tenant_algorithm(&[("tenant-1", Some(&["consumer-1"]))]),
                Arc::new(RoundRobinState::new()),
            ],
            consumers: vec!["consumer-2", "consumer-1"],
            enqueues: vec![(
                vec!["tenant-1".to_string(), "query-component-1".to_string()],
                "query-1",
            )],
            expected: vec![None, Some("query-1")],
        },
        Case {
            name: "no consumer set in state",
            algos: vec![
                tenant_algorithm(&[("tenant-1", Some(&["consumer-1"]))]),
                tenant_algorithm(&[("tenant-1", Some(&["consumer-1"]))]),
            ],
            consumers: vec![""],
            enqueues: vec![(
                vec!["tenant-1".to_string(), "query-component-1".to_string()],
                "query-1",
            )],
            expected: vec![None],
        },
        Case {
            name: "dequeue from a tenant with a nil tenant-consumer map",
            algos: vec![
                tenant_algorithm(&[("tenant-1", Some(&["consumer-1"])), ("tenant-2", None)]),
                Arc::new(RoundRobinState::new()),
            ],
            consumers: vec!["consumer-1", "consumer-1", "consumer-1"],
            enqueues: vec![
                (
                    vec!["tenant-1".to_string(), "query-component-1".to_string()],
                    "query-1",
                ),
                (
                    vec!["tenant-2".to_string(), "query-component-1".to_string()],
                    "query-2",
                ),
                (
                    vec!["tenant-3".to_string(), "query-component-1".to_string()],
                    "query-3",
                ),
            ],
            expected: vec![Some("query-1"), Some("query-2"), Some("query-3")],
        },
    ];
    for case in cases {
        let tree = MultiAlgorithmTreeQueue::new(case.algos).unwrap();
        for (path, item) in case.enqueues {
            tree.enqueue_back_by_path(path, Box::new(item.to_string()))
                .unwrap();
        }
        assert_eq!(case.consumers.len(), case.expected.len(), "{}", case.name);
        for (index, expected) in case.expected.into_iter().enumerate() {
            let args = DequeueArgs {
                consumer_id: case.consumers[index].to_string(),
                worker_id: 0,
                last_tenant_index: index as i64 - 1,
            };
            let (_, item) = dequeue_string(&tree, Some(&args));
            assert_eq!(expected.map(str::to_string), item, "{}", case.name);
        }
    }
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_ChangeTenantConsumerAssignments
#[test]
fn test_change_tenant_consumer_assignments() {
    let tqa = tenant_algorithm(&[
        ("tenant-1", Some(&["consumer-1"])),
        ("tenant-2", Some(&["consumer-2"])),
    ]);
    let tree =
        MultiAlgorithmTreeQueue::new(vec![tqa.clone(), Arc::new(RoundRobinState::new())]).unwrap();
    for (path, item) in [
        (
            vec!["tenant-1".to_string(), "query-component-1".to_string()],
            "query-1",
        ),
        (
            vec!["tenant-2".to_string(), "query-component-1".to_string()],
            "query-2",
        ),
        (
            vec!["tenant-2".to_string(), "query-component-1".to_string()],
            "query-3",
        ),
        (
            vec!["tenant-2".to_string(), "query-component-1".to_string()],
            "query-4",
        ),
        (
            vec!["tenant-3".to_string(), "query-component-1".to_string()],
            "query-5",
        ),
    ] {
        tree.enqueue_back_by_path(path, Box::new(item.to_string()))
            .unwrap();
    }
    let args = |consumer: &str| DequeueArgs {
        consumer_id: consumer.to_string(),
        worker_id: 0,
        last_tenant_index: NEW_CONSUMER_TENANT_INDEX,
    };
    assert_eq!(
        Some("query-2".to_string()),
        dequeue_string(&tree, Some(&args("consumer-2"))).1
    );
    assert_eq!(
        Some("query-1".to_string()),
        dequeue_string(&tree, Some(&args("consumer-1"))).1
    );
    tqa.set_consumers_for_tenant("tenant-2", Some(HashSet::from(["consumer-3".to_string()])));
    assert_eq!(
        Some("query-3".to_string()),
        dequeue_string(&tree, Some(&args("consumer-3"))).1
    );
    tqa.set_consumers_for_tenant("tenant-2", Some(HashSet::new()));
    let args_without_index = DequeueArgs {
        consumer_id: "consumer-3".to_string(),
        worker_id: 0,
        last_tenant_index: 0,
    };
    assert_eq!(
        Some("query-5".to_string()),
        dequeue_string(&tree, Some(&args_without_index)).1
    );
    assert_eq!(None, dequeue_string(&tree, Some(&args_without_index)).1);
}

fn make_item_for_child_queue(
    parent_name: &str,
    child_path: &[String],
    cache: &mut HashSet<String>,
) -> String {
    let mut path = vec![parent_name.to_string()];
    path.extend_from_slice(child_path);
    let mut index = 0;
    loop {
        let item = format!("{}:val{index}", path.join(":"));
        if cache.insert(item.clone()) {
            return item;
        }
        index += 1;
    }
}

fn node_count(node: &super::NodeRef) -> usize {
    let guard = node.lock();
    1 + guard.queue_map.values().map(node_count).sum::<usize>()
}

fn node_queue_order(node: &super::NodeRef) -> Vec<String> {
    node.lock().queue_order.clone()
}

fn node_queue_position(node: &super::NodeRef) -> usize {
    node.lock().queue_position
}

fn make_balanced_round_robin_tree() -> MultiAlgorithmTreeQueue {
    let tree = MultiAlgorithmTreeQueue::new(vec![
        Arc::new(RoundRobinState::new()),
        Arc::new(RoundRobinState::new()),
    ])
    .unwrap();
    let root = tree.root_node();
    assert_eq!(1, node_count(&root));
    assert_eq!(0, root.lock().item_count());
    let mut cache = HashSet::new();
    for first in ["0", "1", "2"] {
        for second in ["a", "b", "c"] {
            for _ in 0..5 {
                let path = vec![first.to_string(), second.to_string()];
                let item = make_item_for_child_queue("root", &path, &mut cache);
                tree.enqueue_back_by_path(path, Box::new(item)).unwrap();
            }
        }
    }
    tree
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_DequeueBalancedRoundRobinTree
#[test]
fn test_dequeue_balanced_round_robin_tree() {
    let tree = make_balanced_round_robin_tree();
    let rotations_before_repeat = 3 * 3 - 1;
    let mut cache = Vec::<QueuePath>::new();
    let mut count = 0;
    while !tree.is_empty() {
        let (path, _) = tree.dequeue(None);
        assert!(!cache.contains(&path), "path {path:?} repeated too soon");
        if cache.len() == rotations_before_repeat {
            cache.remove(0);
        }
        cache.push(path);
        count += 1;
    }
    assert_eq!(3 * 3 * 5, count);
}

fn make_unbalanced_round_robin_tree() -> MultiAlgorithmTreeQueue {
    let tree = MultiAlgorithmTreeQueue::new(vec![
        Arc::new(RoundRobinState::new()),
        Arc::new(RoundRobinState::new()),
    ])
    .unwrap();
    let root = tree.root_node();
    let mut cache = HashSet::new();
    for (path, expected_nodes, expected_items) in [
        (vec!["0".to_string(), "a".to_string()], 3, 1),
        (vec!["1".to_string(), "a".to_string()], 5, 2),
        (vec!["1".to_string(), "a".to_string()], 5, 3),
        (vec!["2".to_string(), "a".to_string()], 7, 4),
        (vec!["2".to_string(), "a".to_string()], 7, 5),
        (vec!["2".to_string(), "b".to_string()], 8, 6),
        (vec!["2".to_string(), "b".to_string()], 8, 7),
        (vec!["2".to_string(), "b".to_string()], 8, 8),
    ] {
        let item = make_item_for_child_queue("root", &path, &mut cache);
        tree.enqueue_back_by_path(path, Box::new(item)).unwrap();
        assert_eq!(expected_nodes, node_count(&root));
        assert_eq!(expected_items, root.lock().item_count());
    }
    tree
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_DequeueUnbalancedRoundRobinTree
#[test]
fn test_dequeue_unbalanced_round_robin_tree() {
    let tree = make_unbalanced_round_robin_tree();
    for expected in [
        "root:0:a:val0",
        "root:1:a:val0",
        "root:2:a:val0",
        "root:1:a:val1",
        "root:2:b:val0",
        "root:2:a:val1",
        "root:2:b:val1",
        "root:2:b:val2",
    ] {
        let (_, item) = dequeue_string(&tree, None);
        assert_eq!(Some(expected.to_string()), item);
    }
    let root = tree.root_node();
    assert_eq!(0, root.lock().item_count());
    assert_eq!(1, node_count(&root));
    assert!(tree.is_empty());
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_EnqueueDuringDequeueRespectsRoundRobin
#[test]
fn test_enqueue_during_dequeue_respects_round_robin() {
    let tree = MultiAlgorithmTreeQueue::new(vec![Arc::new(RoundRobinState::new())]).unwrap();
    let root = tree.root_node();
    let mut cache = HashSet::new();
    for path in [
        vec!["0".to_string()],
        vec!["0".to_string()],
        vec!["1".to_string()],
        vec!["2".to_string()],
        vec!["2".to_string()],
    ] {
        let item = make_item_for_child_queue("root", &path, &mut cache);
        tree.enqueue_back_by_path(path, Box::new(item)).unwrap();
    }
    assert_eq!(
        vec!["1".to_string(), "2".to_string(), "0".to_string()],
        node_queue_order(&root)
    );
    let (path, _) = tree.dequeue(None);
    assert_eq!(vec!["0".to_string()], path);
    let (path, _) = tree.dequeue(None);
    assert_eq!(vec!["1".to_string()], path);
    assert!(root.lock().get_node(&["1".to_string()]).is_none());
    assert_eq!(
        vec!["2".to_string(), "0".to_string()],
        node_queue_order(&root)
    );
    let (path, _) = tree.dequeue(None);
    assert_eq!(vec!["2".to_string()], path);

    let path = vec!["1".to_string()];
    let item = make_item_for_child_queue("root", &path, &mut cache);
    tree.enqueue_back_by_path(path, Box::new(item)).unwrap();
    assert!(root.lock().get_node(&["1".to_string()]).is_some());
    assert_eq!(
        vec!["2".to_string(), "1".to_string(), "0".to_string()],
        node_queue_order(&root)
    );
    for expected in ["0", "2", "1"] {
        let (path, _) = tree.dequeue(None);
        assert_eq!(vec![expected.to_string()], path);
    }
    assert_eq!(0, root.lock().item_count());
    assert_eq!(1, node_count(&root));
    assert!(tree.is_empty());
    let _ = node_queue_position(&root);
}

// Upstream: pkg/queue/tree/multi_algorithm_tree_queue_test.go::Test_NodeCannotDeleteItself
#[test]
fn test_node_cannot_delete_itself() {
    let cases: Vec<(&str, Vec<Arc<dyn super::QueuingAlgorithm>>)> = vec![
        ("root node is leaf node", Vec::new()),
        ("round robin", vec![Arc::new(RoundRobinState::new())]),
        (
            "tenant consumer assignment",
            vec![Arc::new(TenantConsumerQueuingAlgorithm::new())],
        ),
    ];
    for (name, algos) in cases {
        let tree = MultiAlgorithmTreeQueue::new(algos).unwrap();
        let _ = tree.dequeue(None);
        let root = tree.root_node();
        assert!(
            root.lock().is_leaf() || root.lock().queue_map.is_empty(),
            "{name}"
        );
        assert!(
            root.lock()
                .local_queue
                .as_ref()
                .is_none_or(|q| q.is_empty()),
            "{name}"
        );
        assert!(
            !multi_algorithm_tree_queue_delete_node(&root, &[]),
            "{name}"
        );
    }
}
