//! Ported from github.com/grafana/mimir/pkg/queue/tree/tree_queue_algo_consumer_worker_queue_priority_test.go

use super::tests::*;
use super::*;

// Upstream: pkg/queue/tree/tree_queue_algo_consumer_worker_queue_priority_test.go::TestConsumerWorkerQueuePriority_SingleWorkerBehavior
#[test]
fn test_consumer_worker_queue_priority_single_worker_behavior() {
    #[derive(Clone, Copy)]
    enum Kind {
        Enqueue,
        Dequeue,
    }
    let priority = Arc::new(super::ConsumerWorkerQueuePriorityAlgo::new());
    let tree = MultiAlgorithmTreeQueue::new(vec![priority.clone()]).unwrap();
    let ops = [
        (Kind::Enqueue, vec!["child-1".to_string()], Some("obj-1")),
        (Kind::Enqueue, vec!["child-2".to_string()], Some("obj-2")),
        (Kind::Enqueue, vec!["child-3".to_string()], Some("obj-3")),
        (Kind::Enqueue, vec!["child-3".to_string()], Some("obj-4")),
        (Kind::Enqueue, vec!["child-2".to_string()], Some("obj-5")),
        (Kind::Enqueue, vec!["child-1".to_string()], Some("obj-6")),
        (Kind::Dequeue, vec!["child-1".to_string()], Some("obj-1")),
        (Kind::Dequeue, vec!["child-1".to_string()], Some("obj-6")),
        (Kind::Dequeue, vec!["child-2".to_string()], Some("obj-2")),
        (Kind::Dequeue, vec!["child-2".to_string()], Some("obj-5")),
        (Kind::Dequeue, vec!["child-3".to_string()], Some("obj-3")),
        (Kind::Enqueue, vec!["child-1".to_string()], Some("obj-7")),
        (Kind::Dequeue, vec!["child-3".to_string()], Some("obj-4")),
        (Kind::Dequeue, vec!["child-1".to_string()], Some("obj-7")),
        (Kind::Dequeue, Vec::new(), None),
    ];
    for (kind, path, item) in ops {
        match kind {
            Kind::Enqueue => tree
                .enqueue_back_by_path(path, Box::new(item.unwrap().to_string()))
                .unwrap(),
            Kind::Dequeue => {
                let (actual_path, actual_item) = dequeue_string(&tree, None);
                assert_eq!(path, actual_path);
                assert_eq!(item.map(str::to_string), actual_item);
            }
        }
    }
}

// Upstream: pkg/queue/tree/tree_queue_algo_consumer_worker_queue_priority_test.go::TestConsumerWorkerQueuePriority_StartPositionByWorker
#[test]
fn test_consumer_worker_queue_priority_start_position_by_worker() {
    let priority = Arc::new(super::ConsumerWorkerQueuePriorityAlgo::new());
    let tree = MultiAlgorithmTreeQueue::new(vec![priority.clone()]).unwrap();
    for (path, item) in [
        ("ingester", "obj-1"),
        ("store-gateway", "obj-2"),
        ("ingester-and-store-gateway", "obj-3"),
        ("ingester", "obj-4"),
        ("store-gateway", "obj-5"),
        ("ingester-and-store-gateway", "obj-6"),
        ("ingester", "obj-7"),
        ("store-gateway", "obj-8"),
        ("ingester-and-store-gateway", "obj-9"),
    ] {
        tree.enqueue_back_by_path(vec![path.to_string()], Box::new(item.to_string()))
            .unwrap();
    }
    assert_eq!(
        vec![
            "ingester".to_string(),
            "store-gateway".to_string(),
            "ingester-and-store-gateway".to_string()
        ],
        priority.node_order()
    );
    for (worker, path, item) in [
        (0, "ingester", "obj-1"),
        (1, "store-gateway", "obj-2"),
        (2, "ingester-and-store-gateway", "obj-3"),
        (5, "ingester-and-store-gateway", "obj-6"),
        (3, "ingester", "obj-4"),
        (4, "store-gateway", "obj-5"),
        (0, "ingester", "obj-7"),
        (1, "ingester-and-store-gateway", "obj-9"),
        (999, "store-gateway", "obj-8"),
    ] {
        let args = DequeueArgs {
            consumer_id: String::new(),
            worker_id: worker,
            last_tenant_index: 0,
        };
        let (actual_path, actual_item) = dequeue_string(&tree, Some(&args));
        assert_eq!(vec![path.to_string()], actual_path);
        assert_eq!(Some(item.to_string()), actual_item);
    }
    let (path, item) = dequeue_string(&tree, None);
    assert!(path.is_empty());
    assert_eq!(None, item);
}

// Upstream: pkg/queue/tree/tree_queue_algo_consumer_worker_queue_priority_test.go::TestConsumerWorkerQueuePriority_StartPositionByWorker_MultipleNodeCountsInTree
#[test]
fn test_consumer_worker_queue_priority_start_position_by_worker_multiple_node_counts_in_tree() {
    let priority = Arc::new(super::ConsumerWorkerQueuePriorityAlgo::new());
    let tree =
        MultiAlgorithmTreeQueue::new(vec![Arc::new(RoundRobinState::new()), priority.clone()])
            .unwrap();
    for (path, item) in [
        (vec!["a", "ingester"], "obj-a-i-1"),
        (vec!["b", "store-gateway"], "obj-b-sg-1"),
        (vec!["b", "ingester-and-store-gateway"], "obj-b-isg-1"),
        (vec!["b", "ingester"], "obj-b-i-1"),
        (vec!["a", "store-gateway"], "obj-a-sg-1"),
        (vec!["a", "ingester-and-store-gateway"], "obj-a-isg-1"),
        (vec!["a", "ingester"], "obj-a-i-2"),
        (vec!["a", "store-gateway"], "obj-a-sg-2"),
        (vec!["a", "ingester-and-store-gateway"], "obj-a-isg-2"),
        (vec!["b", "ingester"], "obj-b-i-2"),
        (vec!["b", "store-gateway"], "obj-b-sg-2"),
        (vec!["b", "ingester-and-store-gateway"], "obj-b-isg-2"),
    ] {
        let path = path.into_iter().map(str::to_string).collect();
        tree.enqueue_back_by_path(path, Box::new(item.to_string()))
            .unwrap();
    }
    assert_eq!(
        vec![
            "ingester".to_string(),
            "store-gateway".to_string(),
            "ingester-and-store-gateway".to_string()
        ],
        priority.node_order()
    );
    for (worker, path, item, expected_order) in [
        (
            0,
            vec!["a", "ingester"],
            "obj-a-i-1",
            vec!["ingester", "store-gateway", "ingester-and-store-gateway"],
        ),
        (
            1,
            vec!["b", "store-gateway"],
            "obj-b-sg-1",
            vec!["ingester", "store-gateway", "ingester-and-store-gateway"],
        ),
        (
            2,
            vec!["a", "ingester-and-store-gateway"],
            "obj-a-isg-1",
            vec!["ingester", "store-gateway", "ingester-and-store-gateway"],
        ),
        (
            5,
            vec!["b", "ingester-and-store-gateway"],
            "obj-b-isg-1",
            vec!["ingester", "store-gateway", "ingester-and-store-gateway"],
        ),
        (
            4,
            vec!["a", "store-gateway"],
            "obj-a-sg-1",
            vec!["ingester", "store-gateway", "ingester-and-store-gateway"],
        ),
        (
            3,
            vec!["b", "ingester"],
            "obj-b-i-1",
            vec!["ingester", "store-gateway", "ingester-and-store-gateway"],
        ),
        (
            0,
            vec!["a", "ingester"],
            "obj-a-i-2",
            vec!["ingester", "store-gateway", "ingester-and-store-gateway"],
        ),
        (
            3,
            vec!["b", "ingester"],
            "obj-b-i-2",
            vec!["store-gateway", "ingester-and-store-gateway"],
        ),
        (
            1,
            vec!["a", "ingester-and-store-gateway"],
            "obj-a-isg-2",
            vec!["store-gateway", "ingester-and-store-gateway"],
        ),
        (
            2,
            vec!["b", "store-gateway"],
            "obj-b-sg-2",
            vec!["store-gateway", "ingester-and-store-gateway"],
        ),
        (
            1,
            vec!["b", "ingester-and-store-gateway"],
            "obj-b-isg-2",
            vec!["store-gateway"],
        ),
    ] {
        let args = DequeueArgs {
            consumer_id: String::new(),
            worker_id: worker,
            last_tenant_index: 0,
        };
        let (actual_path, actual_item) = dequeue_string(&tree, Some(&args));
        let expected_path: Vec<String> = path.into_iter().map(str::to_string).collect();
        assert_eq!(expected_path, actual_path);
        assert_eq!(Some(item.to_string()), actual_item);
        let expected_order: Vec<String> = expected_order.into_iter().map(str::to_string).collect();
        assert_eq!(expected_order, priority.node_order());
    }
    let (path, item) = dequeue_string(&tree, None);
    assert_eq!(vec!["a".to_string(), "store-gateway".to_string()], path);
    assert_eq!(Some("obj-a-sg-2".to_string()), item);
    assert!(priority.node_order().is_empty());
    let (path, item) = dequeue_string(&tree, None);
    assert!(path.is_empty());
    assert_eq!(None, item);
    let _ = EMPTY_TENANT_ID;
}
