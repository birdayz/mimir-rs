//! Queue broker and shard assignment tests.
//! Ported from github.com/grafana/mimir/pkg/queue/{queue_broker_test.go, tenant_consumer_shards_test.go}

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::queue::consumer_connections::{ConsumerContext, ConsumerWorkerDequeueRequest};
use crate::queue::queue_broker::UNKNOWN_DIMENSION;
use crate::queue::tenant_consumer_shards::QueueTenant;
use crate::queue::tree::{DeleteNode, GetOrAddNode, RootNode, TenantQueueCount, Tree};
use crate::queue::{
    first_tenant, ConsumerWorkerConn, QueueBroker, QueueError, ReservationRejectedError,
    TenantIndex,
};

use super::{
    new_queue_broker, TestItem, INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION,
    INGESTER_QUEUE_DIMENSION, STORE_GATEWAY_QUEUE_DIMENSION,
};
use rand::Rng;

fn expected_object(tenant_id: &str, num: usize) -> TestItem {
    TestItem::simple(tenant_id, Vec::new()).with_object_index(num)
}

trait TestItemObjectExt {
    fn with_object_index(self, num: usize) -> Self;
}

impl TestItemObjectExt for TestItem {
    fn with_object_index(mut self, num: usize) -> Self {
        self.url = format!("{}: object-{num}", self.user_id);
        self
    }
}

fn expected_object_item(tenant_id: &str, num: usize) -> crate::queue::queue_broker::TenantItem {
    let item = expected_object(tenant_id, num);
    crate::queue::queue_broker::TenantItem::new(
        tenant_id.to_string(),
        String::new(),
        Box::new(item),
        None,
    )
}

fn enqueue_objects_for_tests_matching_go(
    qb: &mut QueueBroker,
    tenant_id: &str,
    num_objects: usize,
) -> Result<(), QueueError> {
    for i in 0..num_objects {
        let item = expected_object_item(tenant_id, i);
        let path = qb.queue_path(&item);
        qb.tree
            .enqueue_back_by_path(path, Box::new(item))
            .map_err(QueueError::Other)?;
    }
    Ok(())
}

#[derive(Debug)]
struct DequeueVal {
    tenant_id: String,
    queue_dimension: String,
    item: TestItem,
    tenant: QueueTenant,
}

fn dequeue_val(item: crate::queue::queue_broker::TenantItem, tenant: QueueTenant) -> DequeueVal {
    let item = *item.item.downcast::<TestItem>().unwrap();
    DequeueVal {
        tenant_id: item.user_id.clone(),
        queue_dimension: item.expected_query_component_name(),
        item,
        tenant,
    }
}

fn assert_dequeue(
    qb: &mut QueueBroker,
    last_tenant_index: &mut i64,
    consumer_id: &str,
    expected: &[DequeueVal],
) {
    for expected in expected {
        let (actual, tenant, index, result) =
            qb.dequeue_item_for_consumer(&ConsumerWorkerDequeueRequest::new(
                registered_conn_for_consumer(qb, consumer_id),
                TenantIndex {
                    last: *last_tenant_index,
                },
            ));
        assert!(result.is_ok(), "{result:?}");
        let actual = dequeue_val(actual.unwrap(), tenant.unwrap());
        assert_eq!(expected.tenant_id, actual.tenant_id);
        assert_eq!(expected.queue_dimension, actual.queue_dimension);
        assert_eq!(expected.item.url, actual.item.url);
        assert_eq!(expected.tenant.tenant_id, actual.tenant.tenant_id);
        assert_eq!(expected.tenant.max_consumers, actual.tenant.max_consumers);
        assert_eq!(
            expected.tenant.shuffle_shard_seed,
            actual.tenant.shuffle_shard_seed
        );
        assert_eq!(expected.tenant.order_index, actual.tenant.order_index);
        *last_tenant_index = index;
    }
}

fn get_tenants_by_consumer(broker: &QueueBroker, consumer_id: &str) -> Vec<String> {
    let mut tenant_ids = Vec::new();
    for tenant_id in broker
        .tenant_consumer_assignments
        .queuing_algorithm
        .tenant_id_order()
    {
        match broker
            .tenant_consumer_assignments
            .consumers_for_tenant(&tenant_id)
        {
            None => tenant_ids.push(tenant_id),
            Some(consumers) if consumers.contains(consumer_id) => tenant_ids.push(tenant_id),
            _ => {}
        }
    }
    tenant_ids
}

fn get_or_add_tenant_queue(
    qb: &mut QueueBroker,
    tenant_id: &str,
    max_consumers: usize,
) -> Result<(), QueueError> {
    qb.tenant_consumer_assignments
        .create_or_update_tenant(tenant_id, max_consumers)?;
    GetOrAddNode(make_queue_path_for_tests(tenant_id), &qb.tree).map_err(QueueError::Other)
}

fn make_queue_path_for_tests(tenant_id: &str) -> Vec<String> {
    vec![UNKNOWN_DIMENSION.to_string(), tenant_id.to_string()]
}

fn remove_tenant_queue(qb: &mut QueueBroker, tenant_id: &str) {
    qb.tenant_consumer_assignments.remove_tenant(tenant_id);
    DeleteNode(&RootNode(&qb.tree), &make_queue_path_for_tests(tenant_id));
}

fn is_consistent(qb: &QueueBroker) -> Result<(), String> {
    if qb.tenant_consumer_assignments.consumer_ids_sorted.len() != qb.consumer_connections.len() {
        return Err("inconsistent number of sorted consumers and consumer connections".to_string());
    }
    let mut tenant_count = 0;
    for (index, tenant_id) in qb
        .tenant_consumer_assignments
        .queuing_algorithm
        .tenant_id_order()
        .iter()
        .enumerate()
    {
        let node = qb.tree.get_node(&make_queue_path_for_tests(tenant_id));
        if !tenant_id.is_empty() && node.is_none() {
            return Err(format!("tenant {tenant_id} doesn't have queue"));
        }
        if tenant_id.is_empty() && node.is_some() {
            return Err("tenant  shouldn't have queue".to_string());
        }
        if tenant_id.is_empty() {
            continue;
        }
        tenant_count += 1;
        let tenant = qb
            .tenant_consumer_assignments
            .tenants_by_id
            .get(tenant_id)
            .unwrap();
        let consumer_set = qb
            .tenant_consumer_assignments
            .consumers_for_tenant(tenant_id);
        if tenant.order_index != index as isize {
            return Err(format!(
                "invalid tenant's index, expected={index}, got={}",
                tenant.order_index
            ));
        }
        if tenant.max_consumers == 0 && consumer_set.is_some() {
            return Err(format!(
                "tenant {tenant_id} has consumers, but maxConsumers=0"
            ));
        }
        if tenant.max_consumers > 0
            && qb.tenant_consumer_assignments.consumer_ids_sorted.len() <= tenant.max_consumers
            && consumer_set.is_some()
        {
            return Err(format!(
                "tenant {tenant_id} has consumers set despite not enough consumers available"
            ));
        }
        if tenant.max_consumers > 0
            && qb.tenant_consumer_assignments.consumer_ids_sorted.len() > tenant.max_consumers
            && consumer_set.as_ref().map_or(0, HashSet::len) != tenant.max_consumers
        {
            return Err(format!(
                "tenant {tenant_id} has incorrect number of consumers, expected={}, got={}",
                tenant.max_consumers,
                consumer_set.as_ref().map_or(0, HashSet::len)
            ));
        }
    }
    if TenantQueueCount(&qb.tree) != tenant_count {
        return Err("inconsistent number of tenants list and tenant queues".to_string());
    }
    Ok(())
}

fn get_next_tenant_for_consumer(
    qb: &QueueBroker,
    last_tenant_index: i64,
    consumer_id: &str,
) -> i64 {
    if !qb.consumer_connections.consumer_is_available(consumer_id) {
        return last_tenant_index;
    }
    let order = qb
        .tenant_consumer_assignments
        .queuing_algorithm
        .tenant_id_order();
    let mut tenant_order_index = last_tenant_index;
    for _ in 0..order.len() {
        tenant_order_index += 1;
        if tenant_order_index >= order.len() as i64 {
            tenant_order_index = 0;
        }
        let tenant_id = &order[tenant_order_index as usize];
        if tenant_id.is_empty() {
            continue;
        }
        match qb
            .tenant_consumer_assignments
            .consumers_for_tenant(tenant_id)
        {
            None => return tenant_order_index,
            Some(consumers) if consumers.contains(consumer_id) => return tenant_order_index,
            _ => {}
        }
    }
    last_tenant_index
}

fn generate_tenant(rng: &mut impl rand::Rng) -> String {
    format!("tenant-{}", rng.gen::<usize>() % 5)
}

fn generate_consumer(rng: &mut impl rand::Rng) -> String {
    format!("consumer-{}", rng.gen::<usize>() % 5)
}

fn new_conn(consumer_id: &str) -> ConsumerWorkerConn {
    ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), consumer_id)
}

fn registered_conn_for_consumer(qb: &QueueBroker, consumer_id: &str) -> ConsumerWorkerConn {
    let conn = new_conn(consumer_id);
    conn.set_worker_id(qb.consumer_connections_worker_id(consumer_id));
    conn
}

fn dequeue_for_test(
    qb: &mut QueueBroker,
    conn: &ConsumerWorkerConn,
) -> Option<crate::queue::queue_broker::TenantItem> {
    let (item, _, _, result) = qb.dequeue_item_for_consumer(&ConsumerWorkerDequeueRequest::new(
        conn.clone(),
        first_tenant(),
    ));
    assert!(result.is_ok(), "{result:?}");
    item
}

fn require_reserved_enqueue(qb: &mut QueueBroker, item: crate::queue::queue_broker::TenantItem) {
    let leaked = qb.enqueue_reserved_item_back(item, 0).unwrap();
    assert!(!leaked);
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueues_NoShuffleSharding
#[test]
fn TestQueues_NoShuffleSharding() {
    let mut qb = new_queue_broker(0, Duration::ZERO);
    assert!(is_consistent(&qb).is_ok());

    qb.add_consumer_worker_conn(&mut new_conn("consumer-1"));
    qb.add_consumer_worker_conn(&mut new_conn("consumer-2"));

    let (item, tenant, mut last_tenant_index, result) =
        qb.dequeue_item_for_consumer(&ConsumerWorkerDequeueRequest::new(
            registered_conn_for_consumer(&qb, "consumer-1"),
            TenantIndex { last: -1 },
        ));
    assert!(item.is_none());
    assert!(tenant.is_none());
    assert!(result.is_ok());

    qb.tenant_consumer_assignments
        .create_or_update_tenant("one", 0)
        .unwrap();
    let tenant_one = qb.tenant_consumer_assignments.tenants_by_id["one"].clone();
    enqueue_objects_for_tests_matching_go(&mut qb, &tenant_one.tenant_id, 10).unwrap();
    assert!(is_consistent(&qb).is_ok());

    let expected = vec![
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 0),
            tenant: tenant_one.clone(),
        },
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 1),
            tenant: tenant_one.clone(),
        },
    ];
    assert_dequeue(&mut qb, &mut last_tenant_index, "consumer-1", &expected);

    qb.tenant_consumer_assignments
        .create_or_update_tenant("two", 0)
        .unwrap();
    let tenant_two = qb.tenant_consumer_assignments.tenants_by_id["two"].clone();
    enqueue_objects_for_tests_matching_go(&mut qb, &tenant_two.tenant_id, 10).unwrap();
    assert!(is_consistent(&qb).is_ok());

    let expected = vec![
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 0),
            tenant: tenant_two.clone(),
        },
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 2),
            tenant: tenant_one.clone(),
        },
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 1),
            tenant: tenant_two.clone(),
        },
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 3),
            tenant: tenant_one.clone(),
        },
    ];
    assert_dequeue(&mut qb, &mut last_tenant_index, "consumer-1", &expected);

    let mut last_tenant_index_two = -1;
    let expected = vec![
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 4),
            tenant: tenant_one.clone(),
        },
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 2),
            tenant: tenant_two.clone(),
        },
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 5),
            tenant: tenant_one.clone(),
        },
    ];
    assert_dequeue(&mut qb, &mut last_tenant_index_two, "consumer-2", &expected);

    qb.tenant_consumer_assignments
        .create_or_update_tenant("three", 0)
        .unwrap();
    let tenant_three = qb.tenant_consumer_assignments.tenants_by_id["three"].clone();
    enqueue_objects_for_tests_matching_go(&mut qb, &tenant_three.tenant_id, 10).unwrap();
    assert!(is_consistent(&qb).is_ok());

    let expected = vec![
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 3),
            tenant: tenant_two.clone(),
        },
        DequeueVal {
            tenant_id: "three".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("three", 0),
            tenant: tenant_three.clone(),
        },
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 6),
            tenant: tenant_one.clone(),
        },
    ];
    assert_dequeue(&mut qb, &mut last_tenant_index, "consumer-1", &expected);

    remove_tenant_queue(&mut qb, "one");
    assert!(is_consistent(&qb).is_ok());
    let expected = vec![
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 4),
            tenant: tenant_two.clone(),
        },
        DequeueVal {
            tenant_id: "three".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("three", 1),
            tenant: tenant_three.clone(),
        },
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 5),
            tenant: tenant_two.clone(),
        },
    ];
    assert_dequeue(&mut qb, &mut last_tenant_index, "consumer-1", &expected);

    qb.tenant_consumer_assignments
        .create_or_update_tenant("four", 0)
        .unwrap();
    let tenant_four = qb.tenant_consumer_assignments.tenants_by_id["four"].clone();
    enqueue_objects_for_tests_matching_go(&mut qb, &tenant_four.tenant_id, 10).unwrap();
    assert!(is_consistent(&qb).is_ok());

    let expected = vec![
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 6),
            tenant: tenant_two.clone(),
        },
        DequeueVal {
            tenant_id: "three".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("three", 2),
            tenant: tenant_three.clone(),
        },
        DequeueVal {
            tenant_id: "four".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("four", 0),
            tenant: tenant_four.clone(),
        },
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 7),
            tenant: tenant_two.clone(),
        },
    ];
    assert_dequeue(&mut qb, &mut last_tenant_index_two, "consumer-2", &expected);

    remove_tenant_queue(&mut qb, "two");
    assert!(is_consistent(&qb).is_ok());
    let expected = vec![
        DequeueVal {
            tenant_id: "three".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("three", 3),
            tenant: tenant_three.clone(),
        },
        DequeueVal {
            tenant_id: "four".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("four", 1),
            tenant: tenant_four.clone(),
        },
        DequeueVal {
            tenant_id: "three".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("three", 4),
            tenant: tenant_three.clone(),
        },
    ];
    assert_dequeue(&mut qb, &mut last_tenant_index, "consumer-1", &expected);

    remove_tenant_queue(&mut qb, "three");
    assert!(is_consistent(&qb).is_ok());
    remove_tenant_queue(&mut qb, "four");
    assert!(is_consistent(&qb).is_ok());

    let (item, tenant, _, result) =
        qb.dequeue_item_for_consumer(&ConsumerWorkerDequeueRequest::new(
            registered_conn_for_consumer(&qb, "consumer-1"),
            TenantIndex {
                last: last_tenant_index,
            },
        ));
    assert!(item.is_none());
    assert!(tenant.is_none());
    assert!(result.is_ok());
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueuesRespectMaxTenantQueueSizeWithSubQueues
#[test]
fn TestQueuesRespectMaxTenantQueueSizeWithSubQueues() {
    let max_tenant_queue_size = 100;
    let mut qb = new_queue_broker(max_tenant_queue_size, Duration::ZERO);
    let additional_queue_dimensions = [
        vec![UNKNOWN_DIMENSION.to_string()],
        vec![INGESTER_QUEUE_DIMENSION.to_string()],
        vec![STORE_GATEWAY_QUEUE_DIMENSION.to_string()],
        vec![INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION.to_string()],
    ];

    for dimensions in &additional_queue_dimensions {
        for _ in 0..max_tenant_queue_size / additional_queue_dimensions.len() {
            let req = TestItem::simple("tenant-1", dimensions.clone());
            let item = crate::queue::queue_broker::TenantItem::new(
                "tenant-1".to_string(),
                req.expected_query_component_name(),
                Box::new(req),
                None,
            );
            assert!(qb.enqueue_item_back(item, 0).is_ok());
        }
    }

    let mut item_count = 0;
    for dimensions in &additional_queue_dimensions {
        let mut path = dimensions.clone();
        path.push("tenant-1".to_string());
        if dimensions == &vec![UNKNOWN_DIMENSION.to_string()] {
            path = make_queue_path_for_tests("tenant-1");
        }
        item_count += qb.tree.get_node(&path).unwrap().lock().item_count();
    }
    assert_eq!(max_tenant_queue_size, item_count);

    for dimensions in &additional_queue_dimensions {
        let mut path = dimensions.clone();
        path.push("tenant-1".to_string());
        assert_eq!(
            max_tenant_queue_size / additional_queue_dimensions.len(),
            qb.tree.get_node(&path).unwrap().lock().item_count()
        );
    }

    for dimensions in &additional_queue_dimensions {
        let req = TestItem::simple("tenant-1", dimensions.clone());
        let item = crate::queue::queue_broker::TenantItem::new(
            "tenant-1".to_string(),
            req.expected_query_component_name(),
            Box::new(req),
            None,
        );
        assert!(matches!(
            qb.enqueue_item_back(item, 0),
            Err(QueueError::TooManyRequests)
        ));
    }

    qb.add_consumer_worker_conn(&mut new_conn("consumer-1"));
    let (item, _, _, result) = qb.dequeue_item_for_consumer(&ConsumerWorkerDequeueRequest::new(
        registered_conn_for_consumer(&qb, "consumer-1"),
        TenantIndex { last: -1 },
    ));
    assert!(result.is_ok());
    assert!(item.is_some());

    let req = TestItem::simple("tenant-1", Vec::new());
    let item = crate::queue::queue_broker::TenantItem::new(
        "tenant-1".to_string(),
        req.expected_query_component_name(),
        Box::new(req),
        None,
    );
    assert!(qb.enqueue_item_back(item, 0).is_ok());
    let req = TestItem::simple("tenant-1", Vec::new());
    let item = crate::queue::queue_broker::TenantItem::new(
        "tenant-1".to_string(),
        req.expected_query_component_name(),
        Box::new(req),
        None,
    );
    assert!(matches!(
        qb.enqueue_item_back(item, 0),
        Err(QueueError::TooManyRequests)
    ));
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueuesOnTerminatingConsumer
#[test]
fn TestQueuesOnTerminatingConsumer() {
    let mut qb = new_queue_broker(0, Duration::ZERO);
    assert!(is_consistent(&qb).is_ok());
    qb.add_consumer_worker_conn(&mut new_conn("consumer-1"));
    qb.add_consumer_worker_conn(&mut new_conn("consumer-2"));

    qb.tenant_consumer_assignments
        .create_or_update_tenant("one", 0)
        .unwrap();
    qb.tenant_consumer_assignments
        .create_or_update_tenant("two", 0)
        .unwrap();
    enqueue_objects_for_tests_matching_go(&mut qb, "one", 10).unwrap();
    let tenant_one = qb.tenant_consumer_assignments.tenants_by_id["one"].clone();
    enqueue_objects_for_tests_matching_go(&mut qb, "two", 10).unwrap();
    let tenant_two = qb.tenant_consumer_assignments.tenants_by_id["two"].clone();

    let mut q_one_last_tenant_index = -1;
    let expected = vec![
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 0),
            tenant: tenant_one.clone(),
        },
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 0),
            tenant: tenant_two.clone(),
        },
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 1),
            tenant: tenant_one.clone(),
        },
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 1),
            tenant: tenant_two.clone(),
        },
    ];
    assert_dequeue(
        &mut qb,
        &mut q_one_last_tenant_index,
        "consumer-1",
        &expected,
    );

    let mut q_two_last_tenant_index = -1;
    let expected = vec![
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 2),
            tenant: tenant_one.clone(),
        },
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 2),
            tenant: tenant_two.clone(),
        },
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 3),
            tenant: tenant_one.clone(),
        },
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 3),
            tenant: tenant_two.clone(),
        },
    ];
    assert_dequeue(
        &mut qb,
        &mut q_two_last_tenant_index,
        "consumer-2",
        &expected,
    );

    qb.notify_consumer_shutdown("consumer-2");
    let (item, tenant, _, result) =
        qb.dequeue_item_for_consumer(&ConsumerWorkerDequeueRequest::new(
            registered_conn_for_consumer(&qb, "consumer-2"),
            TenantIndex {
                last: q_two_last_tenant_index,
            },
        ));
    assert!(item.is_none());
    assert!(tenant.is_none());
    assert!(matches!(result, Err(QueueError::ConsumerShuttingDown)));

    let expected = vec![
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 4),
            tenant: tenant_one.clone(),
        },
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 4),
            tenant: tenant_two.clone(),
        },
        DequeueVal {
            tenant_id: "one".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("one", 5),
            tenant: tenant_one.clone(),
        },
        DequeueVal {
            tenant_id: "two".into(),
            queue_dimension: UNKNOWN_DIMENSION.into(),
            item: expected_object("two", 5),
            tenant: tenant_two.clone(),
        },
    ];
    assert_dequeue(
        &mut qb,
        &mut q_one_last_tenant_index,
        "consumer-1",
        &expected,
    );

    qb.tenant_consumer_assignments
        .remove_consumers(&["consumer-2".to_string()]);
    let (item, tenant, _, result) =
        qb.dequeue_item_for_consumer(&ConsumerWorkerDequeueRequest::new(
            registered_conn_for_consumer(&qb, "consumer-2"),
            TenantIndex {
                last: q_two_last_tenant_index,
            },
        ));
    assert!(item.is_none());
    assert!(tenant.is_none());
    assert!(matches!(result, Err(QueueError::ConsumerShuttingDown)));
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueues_ConsumerDistribution
#[test]
fn TestQueues_ConsumerDistribution() {
    let mut qb = new_queue_broker(0, Duration::ZERO);
    let consumers = 30;
    let num_tenants = 1000;
    let max_consumers_per_tenant = 5;

    for index in 0..consumers {
        let consumer_id = format!("consumer-{index}");
        qb.add_consumer_worker_conn(&mut new_conn(&consumer_id));
        let (item, tenant, _, result) =
            qb.dequeue_item_for_consumer(&ConsumerWorkerDequeueRequest::new(
                registered_conn_for_consumer(&qb, &consumer_id),
                TenantIndex { last: -1 },
            ));
        assert!(item.is_none());
        assert!(tenant.is_none());
        assert!(result.is_ok());
    }
    assert!(is_consistent(&qb).is_ok());

    for index in 0..num_tenants {
        let tenant_id = format!("tenant-{index}");
        qb.tenant_consumer_assignments
            .create_or_update_tenant(&tenant_id, max_consumers_per_tenant)
            .unwrap();
        enqueue_objects_for_tests_matching_go(&mut qb, &tenant_id, 1).unwrap();
        assert_eq!(
            max_consumers_per_tenant,
            qb.tenant_consumer_assignments
                .consumers_for_tenant(&tenant_id)
                .unwrap()
                .len()
        );
    }

    let mut consumers_map: HashMap<String, usize> = HashMap::new();
    for tenant_id in qb.tenant_consumer_assignments.tenants_by_id.keys() {
        for consumer_id in qb
            .tenant_consumer_assignments
            .consumers_for_tenant(tenant_id)
            .unwrap()
        {
            *consumers_map.entry(consumer_id).or_default() += 1;
        }
    }
    let mean = consumers_map.values().sum::<usize>() as f64 / consumers_map.len() as f64;
    let std_dev = (consumers_map
        .values()
        .map(|count| {
            let diff = *count as f64 - mean;
            diff * diff
        })
        .sum::<f64>()
        / consumers_map.len() as f64)
        .sqrt();
    assert!((num_tenants * max_consumers_per_tenant / consumers) as f64 - mean <= 1.0);
    assert!(std_dev <= mean * 0.2);
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueuesConsistency
#[test]
fn TestQueuesConsistency() {
    use rand::SeedableRng;
    for (name, forget_delay) in [
        ("without forget delay", Duration::ZERO),
        ("with forget delay", Duration::from_secs(60)),
    ] {
        let mut qb = new_queue_broker(0, forget_delay);
        assert!(is_consistent(&qb).is_ok(), "{name}");
        let mut rng = rand::rngs::StdRng::seed_from_u64(0x5eed);
        let mut last_tenant_indexes: HashMap<String, i64> = HashMap::new();
        let mut conns: HashMap<String, Vec<ConsumerWorkerConn>> = HashMap::new();
        for i in 0..100 {
            match rng.gen::<usize>() % 6 {
                0 => {
                    get_or_add_tenant_queue(&mut qb, &generate_tenant(&mut rng), 3).unwrap();
                }
                1 => {
                    let consumer_id = generate_consumer(&mut rng);
                    let index = get_next_tenant_for_consumer(
                        &qb,
                        *last_tenant_indexes.get(&consumer_id).unwrap_or(&0),
                        &consumer_id,
                    );
                    last_tenant_indexes.insert(consumer_id, index);
                }
                2 => remove_tenant_queue(&mut qb, &generate_tenant(&mut rng)),
                3 => {
                    let consumer_id = generate_consumer(&mut rng);
                    let mut conn = new_conn(&consumer_id);
                    qb.add_consumer_worker_conn(&mut conn);
                    conns.entry(consumer_id).or_default().push(conn);
                }
                4 => {
                    let consumer_id = generate_consumer(&mut rng);
                    if let Some(conns) = conns.get_mut(&consumer_id) {
                        if let Some(mut conn) = conns.pop() {
                            qb.remove_consumer_worker_conn(&mut conn, Instant::now());
                        }
                    }
                }
                5 => {
                    let consumer_id = generate_consumer(&mut rng);
                    qb.notify_consumer_shutdown(&consumer_id);
                }
                _ => unreachable!(),
            }
            assert!(is_consistent(&qb).is_ok(), "{name}: iteration {i}");
        }
    }
}

fn setup_forget_delay_broker(
    forget_delay: Duration,
    now: Instant,
    num_tenants: usize,
) -> (QueueBroker, Vec<String>, Vec<ConsumerWorkerConn>) {
    let mut qb = new_queue_broker(0, forget_delay);
    assert!(is_consistent(&qb).is_ok());
    let mut consumer1_conns = Vec::new();
    for consumer_id in ["consumer-1", "consumer-2", "consumer-3"] {
        for _ in 0..2 {
            let mut conn = new_conn(consumer_id);
            qb.add_consumer_worker_conn(&mut conn);
            if consumer_id == "consumer-1" {
                consumer1_conns.push(conn.clone());
            }
        }
    }
    for index in 0..num_tenants {
        let tenant_id = format!("tenant-{index}");
        qb.tenant_consumer_assignments
            .create_or_update_tenant(&tenant_id, 1)
            .unwrap();
        enqueue_objects_for_tests_matching_go(&mut qb, &tenant_id, 1).unwrap();
    }
    let consumer1_tenants = get_tenants_by_consumer(&qb, "consumer-1");
    assert!(!consumer1_tenants.is_empty());
    let _ = now;
    (qb, consumer1_tenants, consumer1_conns)
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueues_ForgetDelay
#[test]
fn TestQueues_ForgetDelay() {
    let now = Instant::now();
    let (mut qb, consumer1_tenants, mut consumer1) =
        setup_forget_delay_broker(Duration::from_secs(60), now, 10);

    qb.remove_consumer_worker_conn(&mut consumer1[0], now + Duration::from_secs(20));
    qb.remove_consumer_worker_conn(&mut consumer1[1], now + Duration::from_secs(21));
    qb.notify_consumer_shutdown("consumer-1");

    assert!(!qb.consumer_connections.contains_key("consumer-1"));
    assert!(is_consistent(&qb).is_ok());
    for tenant_id in &consumer1_tenants {
        let others = [
            get_tenants_by_consumer(&qb, "consumer-2"),
            get_tenants_by_consumer(&qb, "consumer-3"),
        ]
        .concat();
        assert!(others.contains(tenant_id));
    }

    qb.add_consumer_worker_conn(&mut consumer1[0]);
    qb.add_consumer_worker_conn(&mut consumer1[1]);
    for tenant_id in &consumer1_tenants {
        assert!(get_tenants_by_consumer(&qb, "consumer-1").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-2").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-3").contains(tenant_id));
    }

    qb.remove_consumer_worker_conn(&mut consumer1[0], now + Duration::from_secs(40));
    qb.remove_consumer_worker_conn(&mut consumer1[1], now + Duration::from_secs(41));
    assert!(qb.consumer_connections.contains_key("consumer-1"));
    assert!(is_consistent(&qb).is_ok());
    for tenant_id in &consumer1_tenants {
        assert!(get_tenants_by_consumer(&qb, "consumer-1").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-2").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-3").contains(tenant_id));
    }

    qb.forget_disconnected_consumers(now + Duration::from_secs(90));
    assert!(qb.consumer_connections.contains_key("consumer-1"));
    assert!(is_consistent(&qb).is_ok());
    for tenant_id in &consumer1_tenants {
        assert!(get_tenants_by_consumer(&qb, "consumer-1").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-2").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-3").contains(tenant_id));
    }

    qb.forget_disconnected_consumers(now + Duration::from_secs(105));
    assert!(!qb.consumer_connections.contains_key("consumer-1"));
    assert!(is_consistent(&qb).is_ok());
    for tenant_id in &consumer1_tenants {
        let others = [
            get_tenants_by_consumer(&qb, "consumer-2"),
            get_tenants_by_consumer(&qb, "consumer-3"),
        ]
        .concat();
        assert!(others.contains(tenant_id));
    }
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueues_ForgetDelay_ShouldCorrectlyHandleConsumerReconnectingBeforeForgetDelayIsPassed
#[test]
fn TestQueues_ForgetDelay_ShouldCorrectlyHandleConsumerReconnectingBeforeForgetDelayIsPassed() {
    let now = Instant::now();
    let (mut qb, consumer1_tenants, mut consumer1) =
        setup_forget_delay_broker(Duration::from_secs(60), now, 100);

    qb.remove_consumer_worker_conn(&mut consumer1[0], now + Duration::from_secs(40));
    qb.remove_consumer_worker_conn(&mut consumer1[1], now + Duration::from_secs(41));
    assert!(qb.consumer_connections.contains_key("consumer-1"));
    assert!(is_consistent(&qb).is_ok());
    for tenant_id in &consumer1_tenants {
        assert!(get_tenants_by_consumer(&qb, "consumer-1").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-2").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-3").contains(tenant_id));
    }

    qb.forget_disconnected_consumers(now + Duration::from_secs(90));
    qb.add_consumer_worker_conn(&mut consumer1[0]);
    qb.add_consumer_worker_conn(&mut consumer1[1]);
    assert!(qb.consumer_connections.contains_key("consumer-1"));
    assert!(is_consistent(&qb).is_ok());
    for tenant_id in &consumer1_tenants {
        assert!(get_tenants_by_consumer(&qb, "consumer-1").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-2").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-3").contains(tenant_id));
    }

    qb.forget_disconnected_consumers(now + Duration::from_secs(200));
    assert!(qb.consumer_connections.contains_key("consumer-1"));
    assert!(is_consistent(&qb).is_ok());
    for tenant_id in &consumer1_tenants {
        assert!(get_tenants_by_consumer(&qb, "consumer-1").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-2").contains(tenant_id));
        assert!(!get_tenants_by_consumer(&qb, "consumer-3").contains(tenant_id));
    }
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueueBroker_ReserveForTenant
#[test]
fn TestQueueBroker_ReserveForTenant() {
    struct Case {
        max_tenant_queue_size: usize,
        queued_items: usize,
        reserved: usize,
        count: i64,
        expected_err: Option<QueueError>,
        expected_idle: usize,
    }
    let cases = [
        Case {
            max_tenant_queue_size: 5,
            queued_items: 0,
            reserved: 5,
            count: 1,
            expected_err: Some(QueueError::TooManyRequests),
            expected_idle: 5,
        },
        Case {
            max_tenant_queue_size: 5,
            queued_items: 1,
            reserved: 4,
            count: 1,
            expected_err: Some(QueueError::TooManyRequests),
            expected_idle: 4,
        },
        Case {
            max_tenant_queue_size: 5,
            queued_items: 0,
            reserved: 0,
            count: 0,
            expected_err: Some(QueueError::InvalidReservationSlots),
            expected_idle: 0,
        },
        Case {
            max_tenant_queue_size: 5,
            queued_items: 0,
            reserved: 0,
            count: -1,
            expected_err: Some(QueueError::InvalidReservationSlots),
            expected_idle: 0,
        },
        Case {
            max_tenant_queue_size: 5,
            queued_items: 0,
            reserved: 0,
            count: 6,
            expected_err: Some(QueueError::ReservationExceedsCap),
            expected_idle: 0,
        },
        Case {
            max_tenant_queue_size: 5,
            queued_items: 1,
            reserved: 0,
            count: i64::MAX,
            expected_err: Some(QueueError::ReservationExceedsCap),
            expected_idle: 0,
        },
        Case {
            max_tenant_queue_size: usize::MAX,
            queued_items: 0,
            reserved: usize::MAX,
            count: 1,
            expected_err: Some(QueueError::TooManyRequests),
            expected_idle: usize::MAX,
        },
    ];

    for case in cases {
        let mut qb = new_queue_broker(case.max_tenant_queue_size, Duration::ZERO);
        for i in 0..case.queued_items {
            let item = crate::queue::queue_broker::TenantItem::new(
                "tenant-a".into(),
                String::new(),
                Box::new(i),
                None,
            );
            qb.enqueue_item_back(item, 0).unwrap();
        }
        if case.reserved > 0 {
            qb.reserve_for_tenant("tenant-a", case.reserved).unwrap();
        }
        if case.count < 0 {
            // Go accepts a signed int and rejects <= 0. Rust rejects negative values at the
            // type boundary, so the equivalent reachable case is the zero case above.
            assert!(matches!(
                case.expected_err,
                Some(QueueError::InvalidReservationSlots)
            ));
            continue;
        }
        let result = qb.reserve_for_tenant("tenant-a", case.count as usize);
        match &case.expected_err {
            Some(QueueError::TooManyRequests) => assert!(
                matches!(
                    result,
                    Err(QueueError::TooManyRequests | QueueError::ReservationRejected(_))
                ),
                "{result:?}"
            ),
            Some(expected) => assert_eq!(
                std::mem::discriminant(expected),
                std::mem::discriminant(&result.unwrap_err())
            ),
            None => assert!(result.is_ok()),
        }
        if case.expected_idle == 0 {
            assert!(!qb.idle_slots_by_tenant.contains_key("tenant-a"));
        } else {
            assert_eq!(case.expected_idle, qb.idle_slots_by_tenant["tenant-a"]);
        }
        assert_eq!(
            case.queued_items > 0,
            qb.tenant_consumer_assignments
                .tenants_by_id
                .contains_key("tenant-a")
        );
    }
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueueBroker_ReserveForTenant_RejectionReportsOccupancy
#[test]
fn TestQueueBroker_ReserveForTenant_RejectionReportsOccupancy() {
    let mut qb = new_queue_broker(6, Duration::ZERO);
    for item in ["plain-1", "plain-2"] {
        let item = crate::queue::queue_broker::TenantItem::new(
            "tenant-a".into(),
            String::new(),
            Box::new(item),
            None,
        );
        qb.enqueue_item_back(item, 0).unwrap();
    }
    qb.reserve_for_tenant("tenant-a", 3).unwrap();

    let error = qb.reserve_for_tenant("tenant-a", 2).unwrap_err();
    let rejected = error.as_reservation_rejected().unwrap();
    assert_eq!(
        &ReservationRejectedError {
            requested: 2,
            queued: 2,
            idle: 3,
            max_tenant_queue_size: 6
        },
        rejected
    );
    assert!(error.is_too_many_requests());
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueueBroker_ReleaseForTenant
#[test]
fn TestQueueBroker_ReleaseForTenant() {
    const MAX_TENANT_QUEUE_SIZE: usize = 5;
    struct Case {
        reserved: usize,
        release: usize,
        expected_leaked: usize,
        expected_remaining: usize,
    }
    let cases = [
        Case {
            reserved: 5,
            release: 5,
            expected_leaked: 0,
            expected_remaining: 0,
        },
        Case {
            reserved: 5,
            release: 2,
            expected_leaked: 0,
            expected_remaining: 3,
        },
        Case {
            reserved: 2,
            release: 5,
            expected_leaked: 3,
            expected_remaining: 0,
        },
        Case {
            reserved: 0,
            release: 3,
            expected_leaked: 3,
            expected_remaining: 0,
        },
    ];
    for case in cases {
        let mut qb = new_queue_broker(MAX_TENANT_QUEUE_SIZE, Duration::ZERO);
        if case.reserved > 0 {
            qb.reserve_for_tenant("tenant-a", case.reserved).unwrap();
        }
        assert_eq!(
            case.expected_leaked,
            qb.release_for_tenant("tenant-a", case.release)
        );
        if case.expected_remaining == 0 {
            assert!(!qb.idle_slots_by_tenant.contains_key("tenant-a"));
        } else {
            assert_eq!(case.expected_remaining, qb.idle_slots_by_tenant["tenant-a"]);
        }
        assert!(!qb
            .tenant_consumer_assignments
            .tenants_by_id
            .contains_key("tenant-a"));
        assert!(!qb
            .tenant_consumer_assignments
            .queuing_algorithm
            .tenant_id_order()
            .contains(&"tenant-a".to_string()));
        qb.reserve_for_tenant("tenant-a", MAX_TENANT_QUEUE_SIZE - case.expected_remaining)
            .unwrap();
    }
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueueBroker_EnqueueItemBack_RejectsWhenReservationsFillCap
#[test]
fn TestQueueBroker_EnqueueItemBack_RejectsWhenReservationsFillCap() {
    for max_tenant_queue_size in [2, usize::MAX] {
        let mut qb = new_queue_broker(max_tenant_queue_size, Duration::ZERO);
        qb.reserve_for_tenant("tenant-a", max_tenant_queue_size)
            .unwrap();
        let item = crate::queue::queue_broker::TenantItem::new(
            "tenant-a".into(),
            String::new(),
            Box::new("plain-1"),
            None,
        );
        assert!(matches!(
            qb.enqueue_item_back(item, 0),
            Err(QueueError::TooManyRequests)
        ));
        assert_eq!(0, qb.item_count());
        assert!(!qb
            .tenant_consumer_assignments
            .tenants_by_id
            .contains_key("tenant-a"));
        assert!(!qb
            .tenant_consumer_assignments
            .queuing_algorithm
            .tenant_id_order()
            .contains(&"tenant-a".to_string()));
    }
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueueBroker_EnqueueItemFront_DoesNotTouchReservations
#[test]
fn TestQueueBroker_EnqueueItemFront_DoesNotTouchReservations() {
    let mut qb = new_queue_broker(2, Duration::ZERO);
    qb.reserve_for_tenant("tenant-a", 1).unwrap();
    let item = crate::queue::queue_broker::TenantItem::new(
        "tenant-a".into(),
        String::new(),
        Box::new("item-1"),
        None,
    );
    qb.enqueue_item_front(item, 0).unwrap();
    assert!(matches!(
        qb.reserve_for_tenant("tenant-a", 1),
        Err(QueueError::ReservationRejected(_))
    ));
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueueBroker_EnqueueReservedItemBackReportsALeak
#[test]
fn TestQueueBroker_EnqueueReservedItemBackReportsALeak() {
    let mut qb = new_queue_broker(4, Duration::ZERO);
    qb.reserve_for_tenant("tenant-a", 1).unwrap();
    require_reserved_enqueue(
        &mut qb,
        crate::queue::queue_broker::TenantItem::new(
            "tenant-a".into(),
            String::new(),
            Box::new("item-1"),
            None,
        ),
    );
    assert!(!qb.idle_slots_by_tenant.contains_key("tenant-a"));

    let leaked = qb
        .enqueue_reserved_item_back(
            crate::queue::queue_broker::TenantItem::new(
                "tenant-a".into(),
                String::new(),
                Box::new("item-2"),
                None,
            ),
            0,
        )
        .unwrap();
    assert!(leaked);
    assert!(!qb.idle_slots_by_tenant.contains_key("tenant-a"));
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueueBroker_ReservedSlotsSurviveTenantQueueDraining
#[test]
fn TestQueueBroker_ReservedSlotsSurviveTenantQueueDraining() {
    let mut qb = new_queue_broker(4, Duration::ZERO);
    let mut conn = new_conn("consumer-1");
    qb.add_consumer_worker_conn(&mut conn);

    qb.reserve_for_tenant("tenant-a", 3).unwrap();
    require_reserved_enqueue(
        &mut qb,
        crate::queue::queue_broker::TenantItem::new(
            "tenant-a".into(),
            String::new(),
            Box::new("item-1"),
            None,
        ),
    );
    let item = dequeue_for_test(&mut qb, &conn).unwrap();
    assert_eq!("item-1", *item.item.downcast::<&str>().unwrap());

    assert!(matches!(
        qb.reserve_for_tenant("tenant-a", 3),
        Err(QueueError::ReservationRejected(_))
    ));
    qb.reserve_for_tenant("tenant-a", 2).unwrap();

    require_reserved_enqueue(
        &mut qb,
        crate::queue::queue_broker::TenantItem::new(
            "tenant-a".into(),
            String::new(),
            Box::new("item-2"),
            None,
        ),
    );
    let item = dequeue_for_test(&mut qb, &conn).unwrap();
    assert_eq!("item-2", *item.item.downcast::<&str>().unwrap());
}

// Upstream: pkg/queue/queue_broker_test.go::TestQueueBroker_RejectedPlainEnqueueDoesNotDuplicateTenantOrderEntry
#[test]
fn TestQueueBroker_RejectedPlainEnqueueDoesNotDuplicateTenantOrderEntry() {
    let mut qb = new_queue_broker(2, Duration::ZERO);
    let mut conn = new_conn("consumer-1");
    qb.add_consumer_worker_conn(&mut conn);

    qb.enqueue_item_back(
        crate::queue::queue_broker::TenantItem::new(
            "tenant-x".into(),
            String::new(),
            Box::new("x-1"),
            None,
        ),
        0,
    )
    .unwrap();
    qb.reserve_for_tenant("tenant-a", 2).unwrap();
    let item = crate::queue::queue_broker::TenantItem::new(
        "tenant-a".into(),
        String::new(),
        Box::new("plain-1"),
        None,
    );
    assert!(matches!(
        qb.enqueue_item_back(item, 0),
        Err(QueueError::TooManyRequests)
    ));
    let item = dequeue_for_test(&mut qb, &conn).unwrap();
    assert_eq!("x-1", *item.item.downcast::<&str>().unwrap());
    require_reserved_enqueue(
        &mut qb,
        crate::queue::queue_broker::TenantItem::new(
            "tenant-a".into(),
            String::new(),
            Box::new("a-1"),
            None,
        ),
    );

    let count = qb
        .tenant_consumer_assignments
        .queuing_algorithm
        .tenant_id_order()
        .iter()
        .filter(|id| *id == "tenant-a")
        .count();
    assert_eq!(1, count);
}
