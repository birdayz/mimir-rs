//! Reservation tests.
//! Ported from github.com/grafana/mimir/pkg/queue/queue_reservation_test.go

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use prometheus::core::Collector;
use prometheus::{CounterVec, GaugeVec, Histogram, Registry};

use crate::queue::consumer_connections::{ConsumerContext, ConsumerWorkerDequeueRequest};
use crate::queue::queue::{ProducerOpKind, ProducerOperation, QueueError, ReservationOutcome};
use crate::queue::reservation::{ClosedReservation, IdleSlotsGauge, ReservationMetrics};
use crate::queue::{first_tenant, ConsumerWorkerConn, Queue, Reservation, ReservationKey};

use super::{collect_gauge, histogram_count};

struct TestQueueMetrics {
    registry: Registry,
    queue_length: GaugeVec,
    discarded_requests: CounterVec,
    enqueue_duration: Histogram,
    reservation_slots: Histogram,
    rejected_reservations: CounterVec,
    idle_slots: IdleSlotsGauge,
}

impl TestQueueMetrics {
    fn new(
        max_queue_length: Option<crate::queue::MaxQueueLengthGauge>,
    ) -> (Self, Option<crate::queue::MaxQueueLengthGauge>) {
        let registry = Registry::new();
        let queue_length = GaugeVec::new(
            prometheus::Opts::new("test_queue_length", "test queue length"),
            &["user"],
        )
        .unwrap();
        let discarded_requests = CounterVec::new(
            prometheus::Opts::new("test_discarded_requests", "test discarded requests"),
            &["user"],
        )
        .unwrap();
        let enqueue_duration = Histogram::with_opts(prometheus::HistogramOpts::new(
            "test_enqueue_duration",
            "test enqueue duration",
        ))
        .unwrap();
        let reservation_slots = Histogram::with_opts(prometheus::HistogramOpts::new(
            "test_reservation_slots",
            "test reservation slots",
        ))
        .unwrap();
        let rejected_reservations = CounterVec::new(
            prometheus::Opts::new("test_rejected_reservations", "test rejected reservations"),
            &["user"],
        )
        .unwrap();
        let idle_slots = IdleSlotsGauge::new("test_idle_slots", "Idle slots.");
        for collector in [
            Box::new(queue_length.clone()) as Box<dyn Collector>,
            Box::new(discarded_requests.clone()),
            Box::new(enqueue_duration.clone()),
            Box::new(reservation_slots.clone()),
            Box::new(rejected_reservations.clone()),
            Box::new(idle_slots.clone()),
        ] {
            registry.register(collector).unwrap();
        }
        if let Some(max_queue_length) = &max_queue_length {
            registry
                .register(Box::new(max_queue_length.clone()))
                .unwrap();
        }
        (
            Self {
                registry,
                queue_length,
                discarded_requests,
                enqueue_duration,
                reservation_slots,
                rejected_reservations,
                idle_slots,
            },
            max_queue_length,
        )
    }
}

fn new_unstarted_test_queue_with(
    max_outstanding_per_tenant: usize,
    max_queue_length: Option<crate::queue::MaxQueueLengthGauge>,
) -> (Queue, TestQueueMetrics) {
    let (metrics, max_queue_length) = TestQueueMetrics::new(max_queue_length);
    let queue = Queue::new(
        max_outstanding_per_tenant,
        Duration::ZERO,
        metrics.queue_length.clone(),
        max_queue_length,
        metrics.discarded_requests.clone(),
        metrics.enqueue_duration.clone(),
        Some(ReservationMetrics {
            slots: metrics.reservation_slots.clone(),
            rejected: metrics.rejected_reservations.clone(),
            idle_slots: metrics.idle_slots.clone(),
        }),
    )
    .unwrap();
    (queue, metrics)
}

fn new_unstarted_test_queue(max_outstanding_per_tenant: usize) -> Queue {
    new_unstarted_test_queue_with(max_outstanding_per_tenant, None).0
}

fn new_test_queue_with(
    max_outstanding_per_tenant: usize,
    max_queue_length: Option<crate::queue::MaxQueueLengthGauge>,
) -> (Queue, TestQueueMetrics) {
    let (queue, metrics) =
        new_unstarted_test_queue_with(max_outstanding_per_tenant, max_queue_length);
    let queue = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime
            .block_on(crate::services::start_and_await_running(
                crate::services::ServiceContext::background(),
                &queue,
            ))
            .unwrap();
        (queue, runtime)
    })
    .join()
    .unwrap();
    // Keep the runtime alive on this thread for the duration of the test. The queue's spawned
    // dispatcher runs on it, so leak the runtime to match the test-lifetime service ownership.
    std::mem::forget(queue.1);
    (queue.0, metrics)
}

fn new_test_queue(max_outstanding_per_tenant: usize) -> (Queue, TestQueueMetrics) {
    new_test_queue_with(max_outstanding_per_tenant, None)
}

fn register_test_consumer(queue: &Queue) -> ConsumerWorkerConn {
    let conn = ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1");
    let queue = queue.clone();
    let conn = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime
            .block_on(queue.await_register_consumer_worker_conn(conn))
            .unwrap();
        std::mem::forget(runtime);
        result
    })
    .join()
    .unwrap();
    conn
}

fn dequeue_test_item(queue: &Queue, conn: &ConsumerWorkerConn) -> crate::queue::queue::Item {
    let queue = queue.clone();
    let conn = conn.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (item, _, result) = runtime.block_on(
            queue.await_item_for_consumer(ConsumerWorkerDequeueRequest::new(conn, first_tenant())),
        );
        std::mem::forget(runtime);
        result.unwrap();
        item.unwrap()
    })
    .join()
    .unwrap()
}

fn sync_dispatcher(queue: &Queue) {
    let closed = queue
        .submit_abort_reservation(ReservationKey {
            owner: "sync".into(),
            id: "sync".into(),
        })
        .unwrap();
    assert!(closed.is_none());
}

fn require_idle_slots(metrics: &TestQueueMetrics, expected: &[(&str, usize)]) {
    let mut actual = metrics.idle_slots.snapshot();
    actual.sort_by(|left, right| left.0.cmp(&right.0));
    let expected: Vec<(String, usize)> = expected
        .iter()
        .map(|(tenant, slots)| ((*tenant).to_string(), *slots))
        .collect();
    assert_eq!(expected, actual);
}

fn test_key_a() -> ReservationKey {
    ReservationKey {
        owner: "frontend-1".into(),
        id: "reservation-a".into(),
    }
}
fn test_key_b() -> ReservationKey {
    ReservationKey {
        owner: "frontend-1".into(),
        id: "reservation-b".into(),
    }
}
fn test_key_c() -> ReservationKey {
    ReservationKey {
        owner: "frontend-2".into(),
        id: "reservation-c".into(),
    }
}

fn insert_into_reservation_at<T: std::any::Any + Send>(
    queue: &Queue,
    key: ReservationKey,
    tenant_id: &str,
    item: T,
    now: SystemTime,
) -> (Option<Arc<Reservation>>, Result<(), QueueError>) {
    let callback_member = Arc::new(std::sync::Mutex::new(None));
    let callback_member_for_cb = callback_member.clone();
    let result = queue.submit_item_into_reservation(
        key,
        tenant_id,
        Box::new(item),
        "",
        0,
        now,
        Some(Box::new(move |reservation| {
            *callback_member_for_cb.lock().unwrap() = Some(reservation);
        })),
    );
    let member = if result.is_ok() {
        callback_member.lock().unwrap().take()
    } else {
        None
    };
    (member, result)
}

fn insert_into_reservation<T: std::any::Any + Send>(
    queue: &Queue,
    key: ReservationKey,
    tenant_id: &str,
    item: T,
) -> (Option<Arc<Reservation>>, Result<(), QueueError>) {
    insert_into_reservation_at(queue, key, tenant_id, item, SystemTime::now())
}

fn record_occupancy(
    queue: &Queue,
    tenant_id: &str,
    max_occupancy: &std::sync::atomic::AtomicUsize,
    idle_mismatches: &std::sync::atomic::AtomicUsize,
) {
    let state = queue.state_for_test();
    let expected_idle = state
        .reservations
        .values()
        .filter(|reservation| reservation.tenant_id == tenant_id)
        .map(|reservation| reservation.slots - reservation.queued())
        .sum::<usize>();
    let idle = state
        .queue_broker
        .idle_slots_by_tenant
        .get(tenant_id)
        .copied()
        .unwrap_or(0);
    if expected_idle != idle {
        idle_mismatches.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }
    max_occupancy.fetch_max(
        state.queue_broker.tenant_occupancy(tenant_id),
        std::sync::atomic::Ordering::AcqRel,
    );
}

fn counter_value(counter: &CounterVec, tenant: &str) -> f64 {
    for family in counter.collect() {
        for metric in family.get_metric() {
            if metric
                .get_label()
                .iter()
                .any(|label| label.get_name() == "user" && label.get_value() == tenant)
            {
                return metric.get_counter().get_value();
            }
        }
    }
    0.0
}

fn gauge_value(gauge: &GaugeVec, tenant: &str) -> f64 {
    for family in gauge.collect() {
        for metric in family.get_metric() {
            if metric
                .get_label()
                .iter()
                .any(|label| label.get_name() == "user" && label.get_value() == tenant)
            {
                return metric.get_gauge().get_value();
            }
        }
    }
    0.0
}

fn metric_family(
    metrics: &TestQueueMetrics,
    name: &str,
) -> Option<prometheus::proto::MetricFamily> {
    metrics
        .registry
        .gather()
        .into_iter()
        .find(|family| family.get_name() == name)
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_Reservation_DequeueReturnsTheSlotToTheReservation
#[test]
fn TestQueue_Reservation_DequeueReturnsTheSlotToTheReservation() {
    let (queue, metrics) = new_test_queue(5);
    let conn = register_test_consumer(&queue);

    queue
        .submit_open_reservation(test_key_a(), "tenant-a", "root-a", 2, SystemTime::now())
        .unwrap();
    require_idle_slots(&metrics, &[("tenant-a", 2)]);

    for item in ["item-1", "item-2"] {
        let (member, result) = insert_into_reservation(&queue, test_key_a(), "tenant-a", item);
        result.unwrap();
        assert!(member.is_some());
    }
    require_idle_slots(&metrics, &[]);

    assert_eq!(
        "item-1",
        *dequeue_test_item(&queue, &conn).downcast::<&str>().unwrap()
    );
    sync_dispatcher(&queue);
    require_idle_slots(&metrics, &[("tenant-a", 1)]);

    let (_, result) = insert_into_reservation(&queue, test_key_a(), "tenant-a", "item-3");
    result.unwrap();
    require_idle_slots(&metrics, &[]);

    let completed = queue.submit_complete_reservation(test_key_a()).unwrap();
    assert_eq!(
        Some(ClosedReservation {
            id: "reservation-a".into(),
            tenant_id: "tenant-a".into(),
            root_query_id: "root-a".into(),
            inserted: 3,
            released: 0,
            outcome: ReservationOutcome::Completed,
        }),
        completed
    );
    require_idle_slots(&metrics, &[]);

    assert_eq!(
        "item-2",
        *dequeue_test_item(&queue, &conn).downcast::<&str>().unwrap()
    );
    assert_eq!(
        "item-3",
        *dequeue_test_item(&queue, &conn).downcast::<&str>().unwrap()
    );
    sync_dispatcher(&queue);
    require_idle_slots(&metrics, &[]);

    queue
        .submit_open_reservation(test_key_b(), "tenant-a", "", 5, SystemTime::now())
        .unwrap();
    assert_eq!(3, histogram_count(&metrics.enqueue_duration));
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_Reservation_NoIdleSlotIsRejected
#[test]
fn TestQueue_Reservation_NoIdleSlotIsRejected() {
    let (queue, metrics) = new_test_queue(5);
    let conn = register_test_consumer(&queue);

    queue
        .submit_open_reservation(test_key_a(), "tenant-a", "", 1, SystemTime::now())
        .unwrap();
    let (_, result) = insert_into_reservation(&queue, test_key_a(), "tenant-a", "item-1");
    result.unwrap();

    let (member, result) = insert_into_reservation(&queue, test_key_a(), "tenant-a", "item-2");
    assert!(matches!(result, Err(QueueError::ReservationNoIdleSlot)));
    assert!(member.is_none());
    assert_eq!(1.0, gauge_value(&metrics.queue_length, "tenant-a"));
    assert_eq!(0.0, counter_value(&metrics.discarded_requests, "tenant-a"));

    assert_eq!(
        "item-1",
        *dequeue_test_item(&queue, &conn).downcast::<&str>().unwrap()
    );
    let (member, result) = insert_into_reservation(&queue, test_key_a(), "tenant-a", "item-2");
    result.unwrap();
    assert!(member.is_some());
    let completed = queue.submit_complete_reservation(test_key_a()).unwrap();
    assert_eq!(
        Some(ClosedReservation {
            id: "reservation-a".into(),
            tenant_id: "tenant-a".into(),
            root_query_id: String::new(),
            inserted: 2,
            released: 0,
            outcome: ReservationOutcome::Completed,
        }),
        completed
    );
    require_idle_slots(&metrics, &[]);
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_Reservation_NotFoundIsRejected
#[test]
fn TestQueue_Reservation_NotFoundIsRejected() {
    let (queue, metrics) = new_test_queue(5);
    queue
        .submit_open_reservation(test_key_a(), "tenant-a", "", 1, SystemTime::now())
        .unwrap();

    let unknown = ReservationKey {
        owner: "frontend-1".into(),
        id: "unknown".into(),
    };
    let (member, result) = insert_into_reservation(&queue, unknown, "tenant-a", "item-1");
    assert!(matches!(result, Err(QueueError::ReservationNotFound)));
    assert!(member.is_none());
    assert_eq!(0.0, gauge_value(&metrics.queue_length, "tenant-a"));
    assert_eq!(0.0, counter_value(&metrics.discarded_requests, "tenant-a"));
    require_idle_slots(&metrics, &[("tenant-a", 1)]);
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_Reservation_OtherTenantIsRejected
#[test]
fn TestQueue_Reservation_OtherTenantIsRejected() {
    let (queue, metrics) = new_test_queue(2);
    queue
        .submit_open_reservation(test_key_a(), "tenant-a", "", 1, SystemTime::now())
        .unwrap();

    let called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let called_by_callback = called.clone();
    let result = queue.submit_item_into_reservation(
        test_key_a(),
        "tenant-b",
        Box::new("item-1"),
        "",
        0,
        SystemTime::now(),
        Some(Box::new(move |_| {
            called_by_callback.store(true, std::sync::atomic::Ordering::Release)
        })),
    );
    assert!(matches!(result, Err(QueueError::ReservationOtherTenant)));
    assert!(!called.load(std::sync::atomic::Ordering::Acquire));
    assert_eq!(0.0, gauge_value(&metrics.queue_length, "tenant-b"));
    assert_eq!(0.0, counter_value(&metrics.discarded_requests, "tenant-b"));
    require_idle_slots(&metrics, &[("tenant-a", 1)]);

    let (member, result) = insert_into_reservation(&queue, test_key_a(), "tenant-a", "item-2");
    result.unwrap();
    assert!(member.is_some());
    let completed = queue.submit_complete_reservation(test_key_a()).unwrap();
    assert_eq!(
        Some(ClosedReservation {
            id: "reservation-a".into(),
            tenant_id: "tenant-a".into(),
            root_query_id: String::new(),
            inserted: 1,
            released: 0,
            outcome: ReservationOutcome::Completed,
        }),
        completed
    );
}

#[derive(Clone, Copy)]
enum CloseKind {
    Complete,
    Abort,
    Owner,
    Timeout,
}

fn close_reservation(
    queue: &Queue,
    kind: CloseKind,
    start: SystemTime,
    timeout: Duration,
) -> Vec<ClosedReservation> {
    match kind {
        CloseKind::Complete => vec![queue
            .submit_complete_reservation(test_key_a())
            .unwrap()
            .unwrap()],
        CloseKind::Abort => vec![queue
            .submit_abort_reservation(test_key_a())
            .unwrap()
            .unwrap()],
        CloseKind::Owner => queue
            .submit_close_reservations_of_owner(&test_key_a().owner)
            .unwrap(),
        CloseKind::Timeout => queue
            .submit_reap_reservations(start + timeout, timeout)
            .unwrap(),
    }
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_Reservation_CloseReleasesTheIdleSlots
#[test]
fn TestQueue_Reservation_CloseReleasesTheIdleSlots() {
    const TIMEOUT: Duration = Duration::from_secs(1);
    let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);
    let cases = [
        (CloseKind::Complete, ReservationOutcome::Completed, true),
        (CloseKind::Abort, ReservationOutcome::Aborted, true),
        (
            CloseKind::Owner,
            ReservationOutcome::OwnerDisconnected,
            true,
        ),
        (CloseKind::Timeout, ReservationOutcome::TimedOut, false),
    ];

    for (close_kind, expected_outcome, member_queued_at_close) in cases {
        const SLOTS: usize = 3;
        let (queue, metrics) = new_test_queue(5);
        let conn = register_test_consumer(&queue);

        queue
            .submit_open_reservation(test_key_a(), "tenant-a", "", SLOTS, start)
            .unwrap();
        let mut member = None;
        for item in ["item-1", "item-2"] {
            let (next, result) =
                insert_into_reservation_at(&queue, test_key_a(), "tenant-a", item, start);
            result.unwrap();
            member = next;
        }
        assert_eq!(
            "item-1",
            *dequeue_test_item(&queue, &conn).downcast::<&str>().unwrap()
        );
        member.as_ref().unwrap().item_finished(start);
        if !member_queued_at_close {
            assert_eq!(
                "item-2",
                *dequeue_test_item(&queue, &conn).downcast::<&str>().unwrap()
            );
            member.as_ref().unwrap().item_finished(start);
        }
        let queued = if member_queued_at_close { 1 } else { 0 };

        let closed = close_reservation(&queue, close_kind, start, TIMEOUT);
        assert_eq!(
            vec![ClosedReservation {
                id: "reservation-a".into(),
                tenant_id: "tenant-a".into(),
                root_query_id: String::new(),
                inserted: 2,
                released: SLOTS - queued,
                outcome: expected_outcome,
            }],
            closed
        );
        require_idle_slots(&metrics, &[]);

        if member_queued_at_close {
            assert!(matches!(
                queue.submit_open_reservation(test_key_b(), "tenant-a", "", 5, start),
                Err(QueueError::ReservationRejected(_))
            ));
            assert_eq!(
                "item-2",
                *dequeue_test_item(&queue, &conn).downcast::<&str>().unwrap()
            );
            sync_dispatcher(&queue);
            require_idle_slots(&metrics, &[]);
        }
        queue
            .submit_open_reservation(test_key_b(), "tenant-a", "", 5, start)
            .unwrap();
        let (_, result) = insert_into_reservation(&queue, test_key_a(), "tenant-a", "item-3");
        assert!(matches!(result, Err(QueueError::ReservationNotFound)));
    }
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_SubmitCompleteAndAbortReservation_UnknownKeyIsANoOp
#[test]
fn TestQueue_SubmitCompleteAndAbortReservation_UnknownKeyIsANoOp() {
    let (queue, metrics) = new_test_queue(5);
    queue
        .submit_open_reservation(test_key_a(), "tenant-a", "", 2, SystemTime::now())
        .unwrap();

    assert!(queue
        .submit_complete_reservation(test_key_b())
        .unwrap()
        .is_none());
    assert!(queue
        .submit_abort_reservation(test_key_b())
        .unwrap()
        .is_none());
    require_idle_slots(&metrics, &[("tenant-a", 2)]);
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_SubmitCloseReservationsOfOwner_ClosesOnlyThatOwner
#[test]
fn TestQueue_SubmitCloseReservationsOfOwner_ClosesOnlyThatOwner() {
    let (queue, metrics) = new_test_queue(10);
    queue
        .submit_open_reservation(test_key_a(), "tenant-a", "", 2, SystemTime::now())
        .unwrap();
    queue
        .submit_open_reservation(test_key_b(), "tenant-b", "", 3, SystemTime::now())
        .unwrap();
    queue
        .submit_open_reservation(test_key_c(), "tenant-a", "", 4, SystemTime::now())
        .unwrap();

    let mut closed = queue
        .submit_close_reservations_of_owner(&test_key_a().owner)
        .unwrap();
    closed.sort_by(|left, right| left.id.cmp(&right.id));
    assert_eq!(
        vec![
            ClosedReservation {
                id: "reservation-a".into(),
                tenant_id: "tenant-a".into(),
                root_query_id: String::new(),
                inserted: 0,
                released: 2,
                outcome: ReservationOutcome::OwnerDisconnected
            },
            ClosedReservation {
                id: "reservation-b".into(),
                tenant_id: "tenant-b".into(),
                root_query_id: String::new(),
                inserted: 0,
                released: 3,
                outcome: ReservationOutcome::OwnerDisconnected
            },
        ],
        closed
    );
    require_idle_slots(&metrics, &[("tenant-a", 4)]);

    assert!(queue
        .submit_close_reservations_of_owner(&test_key_a().owner)
        .unwrap()
        .is_empty());
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_SubmitOpenReservation_Rejections
#[test]
fn TestQueue_SubmitOpenReservation_Rejections() {
    let (queue, metrics) = new_test_queue(5);
    queue
        .submit_item_to_enqueue(
            "tenant-a",
            Box::new("plain-1"),
            "",
            0,
            Some(Box::new(|| {})),
        )
        .unwrap();
    queue
        .submit_open_reservation(test_key_a(), "tenant-a", "", 3, SystemTime::now())
        .unwrap();
    require_idle_slots(&metrics, &[("tenant-a", 3)]);

    let error = queue
        .submit_open_reservation(test_key_b(), "tenant-a", "", 2, SystemTime::now())
        .unwrap_err();
    assert_eq!(
        &crate::queue::queue::ReservationRejectedError {
            requested: 2,
            queued: 1,
            idle: 3,
            max_tenant_queue_size: 5
        },
        error.as_reservation_rejected().unwrap()
    );
    assert!(error.is_too_many_requests());
    assert!(matches!(
        queue.submit_open_reservation(test_key_a(), "tenant-a", "", 1, SystemTime::now()),
        Err(QueueError::ReservationExists)
    ));
    assert!(matches!(
        queue.submit_open_reservation(test_key_c(), "tenant-b", "", 6, SystemTime::now()),
        Err(QueueError::ReservationExceedsCap)
    ));
    assert!(matches!(
        queue.submit_open_reservation(test_key_c(), "tenant-b", "", 0, SystemTime::now()),
        Err(QueueError::InvalidReservationSlots)
    ));
    assert!(matches!(
        queue.submit_open_reservation(test_key_c(), "", "", 1, SystemTime::now()),
        Err(QueueError::InvalidTenantID)
    ));

    assert_eq!(
        1.0,
        counter_value(&metrics.rejected_reservations, "tenant-a")
    );
    assert_eq!(0.0, counter_value(&metrics.discarded_requests, "tenant-a"));
    assert_eq!(1, histogram_count(&metrics.reservation_slots));
    let histogram = metric_family(&metrics, "test_reservation_slots").unwrap();
    let sample_sum = histogram.get_metric()[0].get_histogram().get_sample_sum();
    assert_eq!(3.0, sample_sum);
    require_idle_slots(&metrics, &[("tenant-a", 3)]);
    assert_eq!(1, histogram_count(&metrics.enqueue_duration));
}

fn open_unstarted_reservation(queue: &Queue, key: ReservationKey, slots: usize, now: SystemTime) {
    queue
        .process_producer_operation_for_test(ProducerOperation {
            op: ProducerOpKind::OpenReservation,
            reservation_key: key,
            tenant_id: "tenant-a".into(),
            slots,
            now,
            ..ProducerOperation::default()
        })
        .unwrap();
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_SubmitReapReservations
#[test]
fn TestQueue_SubmitReapReservations() {
    const TIMEOUT: Duration = Duration::from_secs(1);
    let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);

    let (queue, _) = new_test_queue(5);
    queue
        .submit_open_reservation(test_key_a(), "tenant-a", "", 2, start)
        .unwrap();
    assert!(queue
        .submit_reap_reservations(start + TIMEOUT - Duration::from_nanos(1), TIMEOUT)
        .unwrap()
        .is_empty());
    assert_eq!(
        vec![ClosedReservation {
            id: "reservation-a".into(),
            tenant_id: "tenant-a".into(),
            root_query_id: String::new(),
            inserted: 0,
            released: 2,
            outcome: ReservationOutcome::TimedOut
        }],
        queue
            .submit_reap_reservations(start + TIMEOUT, TIMEOUT)
            .unwrap()
    );

    let (queue, _) = new_test_queue(5);
    let conn = register_test_consumer(&queue);
    queue
        .submit_open_reservation(test_key_a(), "tenant-a", "", 2, start)
        .unwrap();
    let callback_member = Arc::new(std::sync::Mutex::new(None));
    let callback_member_for_cb = callback_member.clone();
    queue
        .submit_item_into_reservation(
            test_key_a(),
            "tenant-a",
            Box::new("item-1"),
            "",
            0,
            start,
            Some(Box::new(move |reservation| {
                *callback_member_for_cb.lock().unwrap() = Some(reservation)
            })),
        )
        .unwrap();
    assert!(queue
        .submit_reap_reservations(start + 10 * TIMEOUT, TIMEOUT)
        .unwrap()
        .is_empty());

    assert_eq!(
        "item-1",
        *dequeue_test_item(&queue, &conn).downcast::<&str>().unwrap()
    );
    let member = callback_member.lock().unwrap().take().unwrap();
    member.item_finished(start + 10 * TIMEOUT + TIMEOUT / 2);

    assert!(queue
        .submit_reap_reservations(start + 11 * TIMEOUT, TIMEOUT)
        .unwrap()
        .is_empty());
    assert!(queue
        .submit_reap_reservations(
            start + 11 * TIMEOUT + TIMEOUT / 2 - Duration::from_nanos(1),
            TIMEOUT
        )
        .unwrap()
        .is_empty());
    assert_eq!(
        vec![ClosedReservation {
            id: "reservation-a".into(),
            tenant_id: "tenant-a".into(),
            root_query_id: String::new(),
            inserted: 1,
            released: 2,
            outcome: ReservationOutcome::TimedOut
        }],
        queue
            .submit_reap_reservations(start + 11 * TIMEOUT + TIMEOUT / 2, TIMEOUT)
            .unwrap()
    );

    let (queue, _) = new_test_queue(100);
    for index in 0..100 {
        let key = ReservationKey {
            owner: "frontend-1".into(),
            id: format!("reservation-{index:03}"),
        };
        queue
            .submit_open_reservation(key, "tenant-a", "", 1, start + Duration::from_nanos(index))
            .unwrap();
    }
    let closed = queue
        .submit_reap_reservations(start + TIMEOUT + Duration::from_nanos(49), TIMEOUT)
        .unwrap();
    let mut ids: Vec<_> = closed.into_iter().map(|closed| closed.id).collect();
    ids.sort();
    let expected: Vec<_> = (0..50)
        .map(|index| format!("reservation-{index:03}"))
        .collect();
    assert_eq!(expected, ids);
    assert_eq!(
        50,
        queue
            .submit_reap_reservations(start + TIMEOUT + Duration::from_nanos(100), TIMEOUT)
            .unwrap()
            .len()
    );

    let queue = new_unstarted_test_queue(100);
    for index in 0..100 {
        let key = ReservationKey {
            owner: "frontend-1".into(),
            id: format!("reservation-{index:03}"),
        };
        open_unstarted_reservation(&queue, key, 1, start);
    }
    for reservation in queue.state_for_test().reservations.values() {
        reservation
            .inflight
            .store(1, std::sync::atomic::Ordering::Release);
    }
    queue
        .process_producer_operation_for_test(ProducerOperation {
            op: ProducerOpKind::ReapReservations,
            now: start,
            timeout: TIMEOUT,
            ..ProducerOperation::default()
        })
        .unwrap();

    let state = queue.state_for_test();
    let mut next_checks = std::collections::HashSet::new();
    for reservation in state.reservations.values() {
        let next_check = reservation.next_check();
        assert!(next_check >= start + TIMEOUT / 2);
        assert!(next_check <= start + TIMEOUT);
        next_checks.insert(next_check);
    }
    assert!(next_checks.len() > 1);

    let (queue, _) = new_test_queue(5);
    assert!(matches!(
        queue.submit_reap_reservations(start, Duration::ZERO),
        Err(QueueError::InvalidReservationTimeout)
    ));
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_Reservation_FailedSendKeepsTheSlot
#[test]
fn TestQueue_Reservation_FailedSendKeepsTheSlot() {
    let queue = new_unstarted_test_queue(5);
    let now = SystemTime::now();
    queue
        .process_producer_operation_for_test(ProducerOperation {
            op: ProducerOpKind::OpenReservation,
            reservation_key: test_key_a(),
            tenant_id: "tenant-a".into(),
            slots: 2,
            now,
            ..ProducerOperation::default()
        })
        .unwrap();
    queue
        .process_producer_operation_for_test(ProducerOperation {
            op: ProducerOpKind::EnqueueIntoReservation,
            reservation_key: test_key_a(),
            tenant_id: "tenant-a".into(),
            item: Some(Box::new("item-1")),
            now,
            ..ProducerOperation::default()
        })
        .unwrap();

    let state = queue.state_for_test();
    let reservation = state.reservations[&test_key_a()].clone();
    assert_eq!(1, reservation.queued());
    assert_eq!(1, state.queue_broker.idle_slots_by_tenant["tenant-a"]);
    drop(state);

    let ctx = ConsumerContext::background();
    let conn = ConsumerWorkerConn::new_unregistered(ctx.clone(), "consumer-1");
    queue.process_consumer_worker_operation(crate::queue::queue::ConsumerWorkerOperation {
        conn: conn.clone(),
        operation: crate::queue::queue::ConsumerOperationType::RegisterConnection,
        done: None,
    });
    ctx.cancel();
    conn.set_worker_id(0);
    assert!(queue
        .try_send_next_item_for_consumer(&ConsumerWorkerDequeueRequest::new(conn, first_tenant())));

    let state = queue.state_for_test();
    assert_eq!(1, state.queue_broker.item_count());
    assert_eq!(1, reservation.queued());
    assert_eq!(1, state.queue_broker.idle_slots_by_tenant["tenant-a"]);
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_Reservation_ReturnsOccupancyToItsPriorValueOnEveryClosePath
#[test]
fn TestQueue_Reservation_ReturnsOccupancyToItsPriorValueOnEveryClosePath() {
    let queue = new_unstarted_test_queue(10);
    let now = SystemTime::now();
    queue
        .process_producer_operation_for_test(ProducerOperation {
            op: ProducerOpKind::Enqueue,
            tenant_id: "tenant-a".into(),
            item: Some(Box::new("plain-1")),
            ..ProducerOperation::default()
        })
        .unwrap();
    let before = {
        let state = queue.state_for_test();
        state.queue_broker.tenant_occupancy("tenant-a")
    };

    let closes = [
        ProducerOpKind::CompleteReservation,
        ProducerOpKind::AbortReservation,
        ProducerOpKind::CloseReservationsOfOwner,
        ProducerOpKind::ReapReservations,
    ];
    for op in closes {
        queue
            .process_producer_operation_for_test(ProducerOperation {
                op: ProducerOpKind::OpenReservation,
                reservation_key: test_key_a(),
                tenant_id: "tenant-a".into(),
                slots: 4,
                now,
                ..ProducerOperation::default()
            })
            .unwrap();
        assert_eq!(
            before + 4,
            queue
                .state_for_test()
                .queue_broker
                .tenant_occupancy("tenant-a")
        );

        let operation = ProducerOperation {
            op: op.clone(),
            reservation_key: test_key_a(),
            now: now + Duration::from_secs(3600),
            timeout: Duration::from_secs(1),
            ..ProducerOperation::default()
        };
        let result = queue
            .process_producer_operation_for_test(operation)
            .unwrap();
        assert_eq!(1, result.closed.len());
        let state = queue.state_for_test();
        assert_eq!(
            before,
            state.queue_broker.tenant_occupancy("tenant-a"),
            "op {op:?}"
        );
        assert!(state.queue_broker.idle_slots_by_tenant.is_empty());
        assert!(state.reservations.is_empty());
        assert!(state.reservations_by_owner.is_empty());
        assert!(state.reservation_heap.is_empty());
    }
}

// Upstream: pkg/queue/queue_reservation_test.go::TestReservationHeap_PopClearsTheIndex
#[test]
fn TestReservationHeap_PopClearsTheIndex() {
    let queue = new_unstarted_test_queue(10);
    let key = ReservationKey {
        owner: "frontend-1".into(),
        id: "reservation-1".into(),
    };
    open_unstarted_reservation(&queue, key.clone(), 1, SystemTime::UNIX_EPOCH);
    let reservation = queue.state_for_test().reservations[&key].clone();
    queue
        .process_producer_operation_for_test(ProducerOperation {
            op: ProducerOpKind::AbortReservation,
            reservation_key: key,
            ..ProducerOperation::default()
        })
        .unwrap();
    assert_eq!(-1, reservation.heap_index());
}

// Upstream: pkg/queue/queue_reservation_test.go::TestReservation_ItemFinished_NeverMovesTheActivityBack
#[test]
fn TestReservation_ItemFinished_NeverMovesTheActivityBack() {
    let reservation = Reservation::new(
        ReservationKey::default(),
        String::new(),
        String::new(),
        1,
        SystemTime::UNIX_EPOCH,
    );
    reservation
        .inflight
        .store(2, std::sync::atomic::Ordering::Release);
    reservation.item_finished(SystemTime::UNIX_EPOCH + Duration::from_nanos(20));
    reservation.item_finished(SystemTime::UNIX_EPOCH + Duration::from_nanos(10));
    assert_eq!(
        20,
        reservation
            .last_activity_after_open
            .load(std::sync::atomic::Ordering::Acquire)
    );
    assert_eq!(
        0,
        reservation
            .inflight
            .load(std::sync::atomic::Ordering::Acquire)
    );
}

// Upstream: pkg/queue/queue_reservation_test.go::TestIdleSlotsGauge
#[test]
fn TestIdleSlotsGauge() {
    let gauge = IdleSlotsGauge::new("test_idle_slots", "Idle slots.");
    gauge.set("tenant-a", 3);
    gauge.set("tenant-b", 1);
    gauge.set("tenant-b", 0);
    assert_eq!(
        vec![("tenant-a".to_string(), 3)],
        collect_gauge(&gauge)
            .into_iter()
            .map(|(tenant, value)| (tenant, value as usize))
            .collect::<Vec<_>>()
    );
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_StoppedQueue_RejectsReservationCalls
#[test]
fn TestQueue_StoppedQueue_RejectsReservationCalls() {
    let (queue, _) = new_test_queue(5);
    let queue_for_stop = queue.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime
            .block_on(crate::services::stop_and_await_terminated(
                crate::services::ServiceContext::background(),
                &queue_for_stop,
            ))
            .unwrap();
        std::mem::forget(runtime);
    })
    .join()
    .unwrap();

    assert!(matches!(
        queue.submit_open_reservation(test_key_a(), "tenant-a", "", 1, SystemTime::now()),
        Err(QueueError::Stopped)
    ));
    assert!(matches!(
        queue.submit_item_into_reservation(
            test_key_a(),
            "tenant-a",
            Box::new("item-1"),
            "",
            0,
            SystemTime::now(),
            Some(Box::new(|_| {}))
        ),
        Err(QueueError::Stopped)
    ));
    assert!(matches!(
        queue.submit_complete_reservation(test_key_a()),
        Err(QueueError::Stopped)
    ));
    assert!(matches!(
        queue.submit_abort_reservation(test_key_a()),
        Err(QueueError::Stopped)
    ));
    assert!(matches!(
        queue.submit_close_reservations_of_owner(&test_key_a().owner),
        Err(QueueError::Stopped)
    ));
    assert!(matches!(
        queue.submit_reap_reservations(SystemTime::now(), Duration::from_secs(1)),
        Err(QueueError::Stopped)
    ));
}

#[derive(Debug)]
struct MixedLoadItem {
    reservation: std::sync::Mutex<Option<Arc<Reservation>>>,
}

// Upstream: pkg/queue/queue_reservation_test.go::TestQueue_MixedPlainAndReservationLoad
#[test]
fn TestQueue_MixedPlainAndReservationLoad() {
    use rand::{Rng, SeedableRng};

    const MAX_OUTSTANDING_PER_TENANT: usize = 8;
    const CONSUMER_DELAY: Duration = Duration::from_micros(100);
    const PLAIN_PRODUCERS: usize = 2;
    const PLAIN_ITEMS_PER_PRODUCER: usize = 300;
    const RESERVATION_PRODUCERS: usize = 3;
    const RESERVATIONS_PER_PRODUCER: usize = 200;
    const MAX_SLOTS: usize = 3;
    const MAX_TOTAL: usize = 8;
    const CONSUMERS: usize = 2;

    let tenants = ["tenant-a", "tenant-b", "tenant-c"];
    let (queue, metrics) = new_test_queue(MAX_OUTSTANDING_PER_TENANT);
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let dequeued = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let rejected = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let reservation_rejected = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let admitted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let no_idle_slot = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let max_occupancy = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let idle_mismatches = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let consumer_ctx = ConsumerContext::background();
    let mut consumers_wg = Vec::new();
    for index in 0..CONSUMERS {
        let queue = queue.clone();
        let conn =
            ConsumerWorkerConn::new_unregistered(consumer_ctx.clone(), format!("consumer-{index}"));
        let queue_for_register = queue.clone();
        let conn = std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let conn = runtime
                .block_on(queue_for_register.await_register_consumer_worker_conn(conn))
                .unwrap();
            std::mem::forget(runtime);
            conn
        })
        .join()
        .unwrap();
        let dequeued = dequeued.clone();
        consumers_wg.push(std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let mut index = first_tenant();
            loop {
                let (item, next, result) = runtime.block_on(queue.await_item_for_consumer(
                    ConsumerWorkerDequeueRequest::new(conn.clone(), index),
                ));
                if result.is_err() {
                    break;
                }
                index = next;
                std::thread::sleep(CONSUMER_DELAY);
                let item = item.unwrap();
                if let Ok(item) = item.downcast::<MixedLoadItem>() {
                    if let Some(reservation) = item.reservation.lock().unwrap().as_ref() {
                        reservation.item_finished(SystemTime::now());
                    }
                }
                dequeued.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            }
            std::mem::forget(runtime);
        }));
    }

    let mut producers = Vec::new();
    for producer in 0..PLAIN_PRODUCERS {
        let queue = queue.clone();
        let accepted = accepted.clone();
        let rejected = rejected.clone();
        let max_occupancy = max_occupancy.clone();
        let idle_mismatches = idle_mismatches.clone();
        producers.push(std::thread::spawn(move || {
            let mut rng = rand::rngs::StdRng::seed_from_u64(producer as u64);
            for _ in 0..PLAIN_ITEMS_PER_PRODUCER {
                let tenant_id = tenants[rng.gen::<usize>() % tenants.len()];
                let result = queue.submit_item_to_enqueue(
                    tenant_id,
                    Box::new(0usize),
                    "",
                    0,
                    Some(Box::new(|| {})),
                );
                match result {
                    Ok(()) => {
                        accepted.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        record_occupancy(&queue, tenant_id, &max_occupancy, &idle_mismatches);
                    }
                    Err(error) if error.is_too_many_requests() => {
                        rejected.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        std::thread::sleep(CONSUMER_DELAY);
                    }
                    Err(error) => panic!("unexpected enqueue error: {error}"),
                }
            }
        }));
    }

    for producer in 0..RESERVATION_PRODUCERS {
        let queue = queue.clone();
        let accepted = accepted.clone();
        let reservation_rejected = reservation_rejected.clone();
        let admitted = admitted.clone();
        let no_idle_slot = no_idle_slot.clone();
        let max_occupancy = max_occupancy.clone();
        let idle_mismatches = idle_mismatches.clone();
        producers.push(std::thread::spawn(move || {
            let mut rng = rand::rngs::StdRng::seed_from_u64(100 + producer as u64);
            for reservation_index in 0..RESERVATIONS_PER_PRODUCER {
                let tenant_id = tenants[rng.gen::<usize>() % tenants.len()];
                let key = ReservationKey {
                    owner: format!("producer-{}", 100 + producer),
                    id: format!("reservation-{reservation_index}"),
                };
                let slots = 1 + rng.gen::<usize>() % MAX_SLOTS;
                let total = 1 + rng.gen::<usize>() % MAX_TOTAL;
                match queue.submit_open_reservation(
                    key.clone(),
                    tenant_id,
                    "",
                    slots,
                    SystemTime::now(),
                ) {
                    Err(error) if error.is_too_many_requests() => {
                        reservation_rejected.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        std::thread::sleep(CONSUMER_DELAY);
                        continue;
                    }
                    Err(error) => panic!("unexpected reservation error: {error}"),
                    Ok(()) => {}
                }
                admitted.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                let inserts = rng.gen::<usize>() % (total + 1);
                for _ in 0..inserts {
                    let item = Arc::new(MixedLoadItem {
                        reservation: std::sync::Mutex::new(None),
                    });
                    let callback_item = item.clone();
                    let result = queue.submit_item_into_reservation(
                        key.clone(),
                        tenant_id,
                        Box::new(item),
                        "",
                        0,
                        SystemTime::now(),
                        Some(Box::new(move |reservation| {
                            *callback_item.reservation.lock().unwrap() = Some(reservation);
                        })),
                    );
                    if matches!(result, Err(QueueError::ReservationNoIdleSlot)) {
                        no_idle_slot.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        std::thread::sleep(CONSUMER_DELAY);
                        continue;
                    }
                    if let Err(error) = result {
                        panic!("unexpected insert error: {error}");
                    }
                    accepted.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    record_occupancy(&queue, tenant_id, &max_occupancy, &idle_mismatches);
                }
                if rng.gen::<usize>() % 2 == 0 {
                    queue.submit_complete_reservation(key).unwrap();
                } else {
                    queue.submit_abort_reservation(key).unwrap();
                }
            }
        }));
    }
    for producer in producers {
        producer.join().unwrap();
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while dequeued.load(std::sync::atomic::Ordering::Acquire)
        != accepted.load(std::sync::atomic::Ordering::Acquire)
    {
        assert!(
            std::time::Instant::now() < deadline,
            "every accepted item must be dequeued; none may get stuck"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    consumer_ctx.cancel();
    for consumer in consumers_wg {
        consumer.join().unwrap();
    }

    assert!(rejected.load(std::sync::atomic::Ordering::Acquire) > 0);
    assert!(reservation_rejected.load(std::sync::atomic::Ordering::Acquire) > 0);
    assert!(admitted.load(std::sync::atomic::Ordering::Acquire) > 0);
    assert!(no_idle_slot.load(std::sync::atomic::Ordering::Acquire) > 0);
    assert_eq!(
        0,
        idle_mismatches.load(std::sync::atomic::Ordering::Acquire)
    );
    assert!(max_occupancy.load(std::sync::atomic::Ordering::Acquire) <= MAX_OUTSTANDING_PER_TENANT);
    require_idle_slots(&metrics, &[]);
    let state = queue.state_for_test();
    assert!(state.queue_broker.idle_slots_by_tenant.is_empty());
    assert!(state.reservations.is_empty());
    assert!(state.reservations_by_owner.is_empty());
    assert!(state.reservation_heap.is_empty());
    assert!(state
        .queue_broker
        .tenant_consumer_assignments
        .tenants_by_id
        .is_empty());
    for id in state
        .queue_broker
        .tenant_consumer_assignments
        .queuing_algorithm
        .tenant_id_order()
    {
        assert!(id.is_empty());
    }
}
