//! Queue lifecycle and dispatch tests.
//! Ported from github.com/grafana/mimir/pkg/queue/queue_test.go

use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::queue::consumer_connections::{ConsumerContext, ConsumerWorkerDequeueRequest};
use crate::queue::tree::Tree;
use crate::queue::{first_tenant, ConsumerWorkerConn, Queue, QueueError, TenantIndex};
use crate::services::{self, Service, ServiceContext};

use super::{new_unstarted_queue, rand_additional_queue_dimension, TestItem, UNKNOWN_DIMENSION};

fn new_live_queue(max_outstanding: usize, forget_delay: Duration) -> Queue {
    let queue = Queue::new(
        max_outstanding,
        forget_delay,
        super::test_gauge_vec("test_queue_length"),
        None,
        super::test_counter_vec("test_discarded_requests"),
        super::test_histogram("test_enqueue_duration"),
        None,
    )
    .unwrap();
    let queue_for_start = queue.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime
            .block_on(services::start_and_await_running(
                ServiceContext::background(),
                &queue_for_start,
            ))
            .unwrap();
        std::mem::forget(runtime);
    })
    .join()
    .unwrap();
    queue
}

fn register_conn(queue: &Queue, conn: ConsumerWorkerConn) -> ConsumerWorkerConn {
    let queue = queue.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let conn = runtime
            .block_on(queue.await_register_consumer_worker_conn(conn))
            .unwrap();
        std::mem::forget(runtime);
        conn
    })
    .join()
    .unwrap()
}

fn await_item(
    queue: &Queue,
    conn: ConsumerWorkerConn,
    index: TenantIndex,
) -> (
    Option<crate::queue::queue::Item>,
    TenantIndex,
    Result<(), QueueError>,
) {
    let queue = queue.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(
            queue.await_item_for_consumer(ConsumerWorkerDequeueRequest::new(conn, index)),
        );
        std::mem::forget(runtime);
        result
    })
    .join()
    .unwrap()
}

fn stop_queue(queue: &Queue) {
    let queue = queue.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime
            .block_on(services::stop_and_await_terminated(
                ServiceContext::background(),
                &queue,
            ))
            .unwrap();
        std::mem::forget(runtime);
    })
    .join()
    .unwrap();
}

fn empty_queue(queue: &Queue) {
    let consumer =
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "emptying-consumer");
    let consumer = register_conn(queue, consumer);
    let mut index = first_tenant();
    loop {
        if queue.is_empty() {
            break;
        }
        let (item, next, result) = await_item(queue, consumer.clone(), index);
        assert!(result.is_ok(), "{result:?}");
        assert!(item.is_some());
        index = next;
    }
    queue.submit_unregister_consumer_worker_conn(consumer);
}

fn assert_control_flow_error(result: &Result<(), QueueError>) {
    assert!(
        matches!(
            result,
            Err(QueueError::ConsumerWorkerDisconnected
                | QueueError::ConsumerShuttingDown
                | QueueError::Stopped
                | QueueError::Other(_))
        ),
        "{result:?}"
    );
}

// Upstream: pkg/queue/queue_test.go::TestDispatchToWaitingDequeueRequestForUnregisteredConsumerWorker
#[test]
fn TestDispatchToWaitingDequeueRequestForUnregisteredConsumerWorker() {
    let queue = new_live_queue(2, Duration::from_secs(2));
    let consumer1_ctx = ConsumerContext::background();
    let consumer1_conn = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(consumer1_ctx.clone(), "consumer-1"),
    );
    let consumer2_conn = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-2"),
    );
    let consumer3_conn =
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-3");

    for dimension in ["ingester", "store-gateway"] {
        let request = TestItem::simple("user-2", vec![dimension.to_string()]);
        queue
            .submit_item_to_enqueue("user-2", Box::new(request), dimension, 1, None)
            .unwrap();
    }

    let queue_for_wait = queue.clone();
    let wait_conn = consumer1_conn.clone();
    let waiter = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (_, _, result) =
            runtime.block_on(queue_for_wait.await_item_for_consumer(
                ConsumerWorkerDequeueRequest::new(wait_conn, first_tenant()),
            ));
        std::mem::forget(runtime);
        assert_control_flow_error(&result);
    });

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while queue
        .state_for_test()
        .waiting_dequeue_requests_to_dispatch_count
        .load(Ordering::Acquire)
        < 1
    {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(1));
    }

    consumer1_ctx.cancel();
    queue.submit_unregister_consumer_worker_conn(consumer1_conn);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while queue.connected_consumer_workers() > 1 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(1));
    }

    register_conn(&queue, consumer3_conn.clone());
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while queue
        .state_for_test()
        .waiting_dequeue_requests_to_dispatch_count
        .load(Ordering::Acquire)
        != 0
    {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    waiter.join().unwrap();

    queue.submit_unregister_consumer_worker_conn(consumer2_conn);
    queue.submit_unregister_consumer_worker_conn(consumer3_conn);
    empty_queue(&queue);
    stop_queue(&queue);
}

// Upstream: pkg/queue/queue_test.go::TestQueue_RegisterAndUnregisterConsumerWorkerConnections
#[test]
fn TestQueue_RegisterAndUnregisterConsumerWorkerConnections() {
    let queue = new_live_queue(1, Duration::from_secs(3));
    let consumer1_conn1 = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1"),
    );
    assert_eq!(0, consumer1_conn1.worker_id);
    assert_eq!(1, queue.connected_consumer_workers());
    let consumer1_conn2 = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1"),
    );
    assert_eq!(1, consumer1_conn2.worker_id);
    assert_eq!(2, queue.connected_consumer_workers());
    let consumer1_conn3 = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1"),
    );
    assert_eq!(2, consumer1_conn3.worker_id);
    assert_eq!(3, queue.connected_consumer_workers());

    let consumer2_conn1 = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-2"),
    );
    assert_eq!(0, consumer2_conn1.worker_id);
    assert_eq!(4, queue.connected_consumer_workers());
    let mut consumer2_conn2 = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-2"),
    );
    assert_eq!(1, consumer2_conn2.worker_id);
    assert_eq!(5, queue.connected_consumer_workers());
    let consumer2_conn3 = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-2"),
    );
    assert_eq!(2, consumer2_conn3.worker_id);
    assert_eq!(6, queue.connected_consumer_workers());

    queue.submit_unregister_consumer_worker_conn(consumer2_conn2.clone());
    consumer2_conn2 = register_conn(&queue, consumer2_conn2);
    assert_eq!(1, consumer2_conn2.worker_id);
    assert_eq!(6, queue.connected_consumer_workers());

    queue.submit_unregister_consumer_worker_conn(consumer1_conn2.clone());
    let consumer1_conn4 = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1"),
    );
    assert!(!consumer1_conn2.is_registered());
    assert_eq!(1, consumer1_conn4.worker_id);
    assert_eq!(6, queue.connected_consumer_workers());
    let consumer1_conn2 = register_conn(&queue, consumer1_conn2);
    assert_eq!(3, consumer1_conn2.worker_id);
    assert_eq!(7, queue.connected_consumer_workers());

    queue.submit_notify_consumer_shutdown("consumer-1");
    queue.submit_notify_consumer_shutdown("consumer-2");
    empty_queue(&queue);
    stop_queue(&queue);
    let _ = (
        consumer1_conn1,
        consumer1_conn3,
        consumer2_conn1,
        consumer2_conn3,
    );
}

fn exercise_forget_reshard(num_consumers: usize, max_consumers: i64) {
    let queue = new_live_queue(1, Duration::from_secs(3));
    let mut conns = Vec::new();
    for index in 0..num_consumers {
        conns.push(register_conn(
            &queue,
            ConsumerWorkerConn::new_unregistered(
                ConsumerContext::background(),
                format!("consumer-{}", index + 1),
            ),
        ));
    }
    let consumer2_conn = conns[1].clone();
    let queue_for_wait = queue.clone();
    let waiter = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (_, _, result) = runtime.block_on(queue_for_wait.await_item_for_consumer(
            ConsumerWorkerDequeueRequest::new(consumer2_conn, first_tenant()),
        ));
        std::mem::forget(runtime);
        result.unwrap();
    });

    queue.submit_unregister_consumer_worker_conn(conns[0].clone());
    if num_consumers == 3 {
        queue.submit_unregister_consumer_worker_conn(conns[2].clone());
    }
    let request = TestItem::simple("user-1", rand_additional_queue_dimension());
    let dimension = request.expected_query_component_name();
    queue
        .submit_item_to_enqueue("user-1", Box::new(request), dimension, max_consumers, None)
        .unwrap();

    let start = std::time::Instant::now();
    waiter.join().unwrap();
    assert!(start.elapsed() >= Duration::from_secs(3));
    queue.submit_unregister_consumer_worker_conn(conns[1].clone());
    empty_queue(&queue);
    stop_queue(&queue);
}

// Upstream: pkg/queue/queue_test.go::TestQueue_GetNextRequestForConsumer_ShouldGetRequestAfterReshardingBecauseConsumerHasBeenForgotten
#[test]
fn TestQueue_GetNextRequestForConsumer_ShouldGetRequestAfterReshardingBecauseConsumerHasBeenForgotten(
) {
    exercise_forget_reshard(2, 1);
}

// Upstream: pkg/queue/queue_test.go::TestQueue_GetNextRequestForConsumer_ReshardNotifiedCorrectlyForMultipleConsumerForget
#[test]
fn TestQueue_GetNextRequestForConsumer_ReshardNotifiedCorrectlyForMultipleConsumerForget() {
    exercise_forget_reshard(3, 2);
}

// Upstream: pkg/queue/queue_test.go::TestQueue_GetNextRequestForConsumer_ShouldReturnAfterContextCancelled
#[test]
fn TestQueue_GetNextRequestForConsumer_ShouldReturnAfterContextCancelled() {
    let queue = new_live_queue(1, Duration::from_secs(3));
    let consumer_conn = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1"),
    );

    let canceled_ctx = ConsumerContext::background();
    canceled_ctx.cancel();
    let mut canceled_conn = consumer_conn.clone();
    canceled_conn.ctx = canceled_ctx;
    let (item, index, result) = await_item(&queue, canceled_conn, first_tenant());
    assert!(item.is_none());
    assert_eq!(first_tenant(), index);
    assert!(matches!(result, Err(QueueError::Other(_))));

    let live_ctx = ConsumerContext::background();
    let mut live_conn = consumer_conn.clone();
    live_conn.ctx = live_ctx.clone();
    let queue_for_wait = queue.clone();
    let waiter = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result =
            runtime.block_on(queue_for_wait.await_item_for_consumer(
                ConsumerWorkerDequeueRequest::new(live_conn, first_tenant()),
            ));
        std::mem::forget(runtime);
        result.2
    });
    std::thread::sleep(Duration::from_millis(20));
    live_ctx.cancel();
    let result = waiter.join().unwrap();
    assert!(matches!(result, Err(QueueError::Other(_))), "{result:?}");

    queue.submit_notify_consumer_shutdown("consumer-1");
    empty_queue(&queue);
    stop_queue(&queue);
}

// Upstream: pkg/queue/queue_test.go::TestQueue_GetNextRequestForConsumer_ShouldReturnImmediatelyIfConsumerIsAlreadyShuttingDown
#[test]
fn TestQueue_GetNextRequestForConsumer_ShouldReturnImmediatelyIfConsumerIsAlreadyShuttingDown() {
    let queue = new_live_queue(1, Duration::from_secs(3));
    let consumer_conn = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1"),
    );
    queue.submit_notify_consumer_shutdown("consumer-1");
    std::thread::sleep(Duration::from_millis(20));
    let (_, _, result) = await_item(&queue, consumer_conn, first_tenant());
    assert_eq!(
        "consumer has informed the scheduler it is shutting down",
        result.unwrap_err().to_string()
    );
    empty_queue(&queue);
    stop_queue(&queue);
}

// Upstream: pkg/queue/queue_test.go::TestQueue_tryDispatchRequestToConsumer_ShouldReEnqueueAfterFailedSendToConsumer
#[test]
fn TestQueue_tryDispatchRequestToConsumer_ShouldReEnqueueAfterFailedSendToConsumer() {
    let queue = new_unstarted_queue(1);
    let mut qb =
        crate::queue::QueueBroker::new(queue.max_outstanding_per_tenant, queue.forget_delay);
    qb.add_consumer_worker_conn(&mut ConsumerWorkerConn::new_unregistered(
        ConsumerContext::background(),
        "consumer-1",
    ));

    let queue_dim = rand_additional_queue_dimension();
    let request = TestItem::simple("tenant-1", queue_dim.clone());
    let item = crate::queue::queue_broker::TenantItem::new(
        "tenant-1".into(),
        request.expected_query_component_name(),
        Box::new(request),
        None,
    );
    let path = qb.queue_path(&item);
    assert!(qb.tree.get_node(&path).is_none());
    qb.enqueue_item_back(item, 0).unwrap();
    assert!(!qb.tree.get_node(&path).unwrap().lock().is_empty());

    let ctx = ConsumerContext::background();
    let conn = ConsumerWorkerConn {
        ctx: ctx.clone(),
        consumer_id: "consumer-1".into(),
        worker_id: 0.into(),
    };
    let call = ConsumerWorkerDequeueRequest::new(conn, first_tenant());
    ctx.cancel();

    assert!(queue.try_send_next_item_for_consumer(&call));
    assert!(!qb.tree.get_node(&path).unwrap().lock().is_empty());
    let _ = UNKNOWN_DIMENSION;
}

// Upstream: pkg/queue/queue_test.go::TestQueue_ShutdownWithPendingRequests_ShouldDrainRequests
#[test]
fn TestQueue_ShutdownWithPendingRequests_ShouldDrainRequests() {
    let queue = new_live_queue(1, Duration::ZERO);
    let conn = register_conn(
        &queue,
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1"),
    );
    let request = TestItem::simple("testTenant", Vec::new());
    queue
        .submit_item_to_enqueue(
            "testTenant",
            Box::new(request.clone()),
            "",
            1,
            Some(Box::new(|| {})),
        )
        .unwrap();
    assert_eq!(1, queue.state_for_test().queue_broker.item_count());

    let service = queue.service();
    service.stop_async();
    let (item, _, result) = await_item(&queue, conn, first_tenant());
    result.unwrap();
    let item = item.unwrap();
    let request_from_queue = item.downcast::<TestItem>().unwrap();
    assert_eq!(request.url, request_from_queue.url);
    assert_eq!(0, queue.state_for_test().queue_broker.item_count());

    let queue_for_wait = queue.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(service.await_terminated()).unwrap();
        std::mem::forget(runtime);
        queue_for_wait
    })
    .join()
    .unwrap();
}
